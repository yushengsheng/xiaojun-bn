"""Shared exchange control with explicit value, callback and cleanup adapters.

Desktop supplies Tk values and callbacks; Linux supplies Value and its event pump.
Window construction, dialogs, unlocking and shutdown finalization stay in each host.
"""
from __future__ import annotations

import threading
import time

from exchange_app_stocks import stock_payload
from exchange_logging import logger
from exchange_settings import (
    TRADE_SETTING_FIELDS, decimal_field_value, delay_value, normalized_entry_text,
    normalize_futures_margin_type, normalize_market_stop_mode, normalize_trade_account_type,
    normalize_trade_mode, parse_trade_mode_settings, rate_limit_wait_seconds_value,
    trade_setting_updates,
)
from exchange_constants import (
    FUTURES_MARGIN_TYPE_LABEL_CROSSED, FUTURES_MARGIN_TYPE_VALUE_TO_LABEL,
    MARKET_STOP_MODE_DEFAULT,
)
from shared_utils import dispatch_ui_callback


class ExchangeController:
    _normalized_entry_text = staticmethod(normalized_entry_text)
    _normalize_trade_account_type = staticmethod(normalize_trade_account_type)
    _normalize_trade_mode = staticmethod(normalize_trade_mode)
    _normalize_market_stop_mode = staticmethod(normalize_market_stop_mode)
    _normalize_futures_margin_type = staticmethod(normalize_futures_margin_type)
    _decimal_field_value = staticmethod(decimal_field_value)

    @staticmethod
    def _futures_margin_type_label(value) -> str:
        normalized = normalize_futures_margin_type(value)
        return FUTURES_MARGIN_TYPE_VALUE_TO_LABEL.get(normalized, FUTURES_MARGIN_TYPE_LABEL_CROSSED)

    def _delay_var_value(self, variable, default: int, placeholder: str) -> int:
        return delay_value(variable.get(), default, placeholder)

    def _rate_limit_wait_seconds_value(self) -> int:
        return rate_limit_wait_seconds_value(self.rate_limit_wait_var.get())

    def _collect_trade_mode_settings(
        self,
        *,
        trade_account_type_override=None,
        earn_amount_override=None,
        earn_amount_all_override=None,
        earn_auto_subscribe_override=None,
    ) -> dict[str, object]:
        overrides = {
            "trade_account_type": trade_account_type_override,
            "earn_amount": earn_amount_override,
            "earn_amount_all": earn_amount_all_override,
            "earn_auto_subscribe": earn_auto_subscribe_override,
        }
        values = {}
        for name in TRADE_SETTING_FIELDS:
            if overrides.get(name) is not None:
                values[name] = overrides[name]
                continue
            try:
                values[name] = getattr(self, name + "_var").get()
            except Exception:
                if name not in {"spot_rounds", "futures_rounds", "futures_leverage"}:
                    raise
                # Tk IntVar.get() rejects empty/invalid entry text before int().
                # Let the parser retain inactive-field defaults and active-mode errors.
                values[name] = None
        stop_mode_var = getattr(self, "market_stop_mode_var", None)
        values["market_stop_mode"] = stop_mode_var.get() if stop_mode_var is not None else MARKET_STOP_MODE_DEFAULT
        # Preserve desktop display writeback even when later numeric validation fails.
        for name, value in trade_setting_updates(values).items():
            getattr(self, name + "_var").set(value)
        return parse_trade_mode_settings(
            values, stock_settings=stock_payload(self),
            trade_account_type_override=trade_account_type_override,
            earn_amount_override=earn_amount_override,
            earn_amount_all_override=earn_amount_all_override,
            earn_auto_subscribe_override=earn_auto_subscribe_override,
        )

    def _cancel_after_token(self, attr_name: str) -> None:
        token = getattr(self, attr_name, None)
        if token is None:
            return
        setattr(self, attr_name, None)
        try:
            self.after_cancel(token)
        except Exception:
            pass

    def _start_managed_thread(self, target, *, args=(), kwargs=None, name: str = "app-bg", daemon: bool = True) -> threading.Thread:
        call_kwargs = dict(kwargs or {})

        def runner():
            try:
                target(*args, **call_kwargs)
            except Exception:
                logger.exception("交易所后台线程异常：%s", name)
            finally:
                current = threading.current_thread()
                with self._managed_threads_lock:
                    self._managed_threads.discard(current)

        thread = threading.Thread(target=runner, daemon=daemon, name=name)
        with self._managed_threads_lock:
            self._managed_threads.add(thread)
        try:
            thread.start()
        except Exception:
            with self._managed_threads_lock:
                self._managed_threads.discard(thread)
            raise
        return thread

    def _managed_threads_snapshot(self) -> list[threading.Thread]:
        current = threading.current_thread()
        with self._managed_threads_lock:
            return [t for t in self._managed_threads if t is not current and t.is_alive()]

    def _join_managed_threads(self, timeout_total: float = 1.0) -> None:
        deadline = time.monotonic() + max(0.0, float(timeout_total))
        while True:
            alive_threads = self._managed_threads_snapshot()
            if not alive_threads:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            per_thread = max(0.05, remaining / max(1, len(alive_threads)))
            for thread in alive_threads:
                thread.join(per_thread)

    def _background_shutdown_pending(self) -> bool:
        if self.worker_thread and self.worker_thread.is_alive():
            return True
        if self._managed_threads_snapshot():
            return True
        page = getattr(self, "onchain_page", None)
        if page is not None and (bool(getattr(page, "is_running", False)) or bool(getattr(page, "shutdown_pending", lambda: False)())):
            return True
        return False

    def _pending_cleanup_snapshot(self) -> list[object]:
        with self._cleanup_state_lock:
            return list(self._pending_strategy_cleanups.values())

    def _record_strategy_cleanup(self, strategy) -> None:
        with self._cleanup_state_lock:
            if strategy.cleanup_confirmed or getattr(strategy, "cleanup_exhausted", False):
                self._pending_strategy_cleanups.pop(id(strategy), None)
            else:
                self._pending_strategy_cleanups[id(strategy)] = strategy
        if not self._closing and strategy.stop_cleanup_requested and not getattr(strategy, "cleanup_exhausted", False):
            self._dispatch_ui(self._retry_pending_cleanups)

    def _retry_pending_cleanups(self) -> None:
        if self._cleanup_retry_running or not self._pending_cleanup_snapshot():
            return
        if not self._closing and not any(strategy.stop_cleanup_requested for strategy in self._pending_cleanup_snapshot()):
            return
        if self._background_shutdown_pending() or time.monotonic() < self._cleanup_retry_after:
            if not self._closing:
                self.after(500, self._retry_pending_cleanups)
            return
        self._cleanup_retry_running = True

        def retry():
            attempted = self._pending_cleanup_snapshot()
            try:
                for strategy in attempted:
                    if not self._closing and not strategy.stop_cleanup_requested:
                        continue
                    try:
                        strategy.retry_stop_cleanup()
                    except Exception as exc:
                        strategy.cleanup_error = str(exc)
                        logger.error("停止清理重试失败：%s", exc)
                    finally:
                        self._close_binance_client_instance(strategy.c)
                self._dispatch_ui(lambda: self.status_var.set("状态：清理失败" if any(
                    getattr(strategy, "cleanup_exhausted", False) for strategy in attempted
                ) else "状态：停止清理完成" if not self._pending_cleanup_snapshot() else "状态：正在清理"))
            finally:
                self._cleanup_retry_after = time.monotonic() + 2.0
                self._cleanup_retry_running = False
                if not self._closing:
                    self._dispatch_ui(self._retry_pending_cleanups)

        self._start_managed_thread(retry, name="exchange-stop-cleanup")

    def _dispatch_ui(self, callback, *, on_discard=None) -> None:
        if self._closing and on_discard is None:
            return
        dispatch_ui_callback(self, callback, root=self, on_discard=on_discard)
