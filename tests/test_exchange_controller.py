"""Settings and host-adapter boundaries; no clients, GUI or real settings files."""
from __future__ import annotations

from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
import threading
import tkinter as tk
from types import MappingProxyType, SimpleNamespace
import unittest
from unittest.mock import patch

from exchange_app_base import ExchangeAppBase
from exchange_auto_ladder import AutoLadderSettingsStore
from exchange_constants import (
    FUTURES_LEVERAGE_DEFAULT, FUTURES_MARGIN_TYPE_ISOLATED, FUTURES_ROUNDS_DEFAULT,
    LADDER_LAYOUT_DEFAULT, MARKET_STOP_MODE_DEFAULT, SPOT_ROUNDS_DEFAULT, TRADE_MODE_OPTIONS,
)
from exchange_controller import ExchangeController
from exchange_settings import parse_trade_mode_settings
from exchange_stocks import STOCK_FIELDS
from linux_exchange.runtime import HeadlessExchange, Value, field_schema


def settings(**changes):
    return {**{field["name"]: field["default"] for field in field_schema()}, **changes}


def view(raw):
    owner = SimpleNamespace(**{name + "_var": Value(value) for name, value in raw.items()
                               if not name.startswith("stock_")})
    owner.stock_vars = {name: Value(raw["stock_" + name]) for name in STOCK_FIELDS}
    return owner


def runtime():
    # Exercise real update/apply methods without constructing stores or proxy processes.
    owner = object.__new__(HeadlessExchange)
    owner.settings = settings()
    owner.__dict__.update(vars(view(owner.settings)))
    owner.settings_file = Path("unused-settings-file.json")
    owner.account_meta = {}
    owner.auto_ladder_settings_store = AutoLadderSettingsStore()
    owner._batch_task_active = False
    owner.worker_thread = None
    owner._cleanup_state_lock = threading.RLock()
    owner._pending_strategy_cleanups = {}
    owner._exchange_proxy_state_lock = threading.RLock()
    owner._sync_exchange_proxy_state()
    return owner


class ExchangeSettingsTests(unittest.TestCase):
    def test_pure_parser_import_and_use_do_not_require_tk_or_desktop_modules(self):
        script = """
import builtins
original_import = builtins.__import__
def checked_import(name, *args, **kwargs):
    if name.split('.')[0] in {'tkinter', 'exchange_app_base', 'exchange_app_stocks', 'exchange_logging', 'shared_utils'}:
        raise AssertionError('UI dependency: ' + name)
    return original_import(name, *args, **kwargs)
builtins.__import__ = checked_import
from exchange_settings import parse_trade_mode_settings
result = parse_trade_mode_settings(RAW)
assert result['spot_symbol'] == 'BNBUSDT'
""".replace("RAW", repr(settings()))
        completed = subprocess.run([sys.executable, "-B", "-c", script],
                                   cwd=Path(__file__).resolve().parents[1],
                                   capture_output=True, text=True, timeout=30)
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_all_supported_account_modes_parse_without_mutating_input(self):
        cases = [dict(trade_mode=mode) for mode in TRADE_MODE_OPTIONS]
        cases += [dict(trade_account_type="合约"), dict(trade_account_type="理财", earn_amount="2"),
                  dict(trade_account_type="股票")]
        for changes in cases:
            with self.subTest(changes=changes):
                raw = settings(premium_delta="0.01", bnb_fee_stop="0.001", **changes)
                before = deepcopy(raw)
                parsed = parse_trade_mode_settings(MappingProxyType(raw))
                self.assertEqual(parsed["trade_account_type"], raw["trade_account_type"])
                self.assertEqual(raw, before)

    def test_mode_overrides_leave_saved_values_unchanged(self):
        raw = settings(earn_asset=" usdc ", earn_amount="invalid")
        before = deepcopy(raw)
        parsed = parse_trade_mode_settings(raw, trade_account_type_override="理财",
                                          earn_amount_override="0", earn_amount_all_override=False,
                                          earn_auto_subscribe_override=True)
        self.assertTrue(parsed["earn_auto_subscribe_only"])
        self.assertEqual(parsed["earn_amount_value"], Decimal("0"))
        self.assertEqual(parsed["earn_asset"], "USDC")
        self.assertEqual(raw, before)

    def test_inactive_fields_still_keep_their_existing_fallbacks(self):
        raw = settings(trade_account_type="合约", spot_rounds="unused", futures_margin_type="逐仓")
        parsed = parse_trade_mode_settings(raw)
        self.assertEqual(parsed["stored_spot_rounds"], 20)
        self.assertEqual(parsed["futures_margin_type"], FUTURES_MARGIN_TYPE_ISOLATED)

    def test_validation_messages_and_stock_validation_remain_available(self):
        cases = [
            (dict(spot_rounds="invalid"), "市价模式下必须填写现货轮次"),
            (dict(trade_mode="自动分仓挂单", spot_rounds=0), "不支持0轮兑换"),
            (dict(trade_account_type="合约", futures_leverage=126), "合约杠杆必须在 1-125 之间"),
            (dict(trade_account_type="理财", earn_amount="0"), "理财存入数量必须大于 0"),
            (dict(bnb_topup_amount="NaN"), "预买BNB金额必须是有限数字"),
        ]
        for changes, message in cases:
            with self.subTest(changes=changes), self.assertRaisesRegex(RuntimeError, message):
                parse_trade_mode_settings(settings(**changes))
        with self.assertRaisesRegex(ValueError, "股票仅使用账户已有USDC支付"):
            parse_trade_mode_settings(settings(trade_account_type="股票"), stock_settings={"asset": "USDT"})

    def test_desktop_normalizes_before_a_later_validation_failure(self):
        owner = view(settings(spot_symbol=" bnb/usdt ", futures_symbol=" btc/usdt ",
                              earn_asset=" usdc ", ladder_layout="invalid", spot_rounds="invalid"))
        writes = []
        for name in ("spot_symbol", "ladder_layout", "futures_symbol", "earn_asset"):
            variable = getattr(owner, name + "_var")
            original_set = variable.set
            variable.set = lambda value, name=name, setter=original_set: (writes.append((name, value)), setter(value))
        with self.assertRaisesRegex(RuntimeError, "市价模式下必须填写现货轮次"):
            ExchangeAppBase._collect_trade_mode_settings(owner)
        self.assertEqual(writes, [("spot_symbol", "BNBUSDT"), ("ladder_layout", LADDER_LAYOUT_DEFAULT),
                                  ("futures_symbol", "BTCUSDT"), ("earn_asset", "USDC")])

    def test_desktop_snapshot_and_pure_parser_have_the_same_result(self):
        raw = settings(spot_symbol=" bnb/usdt ", futures_symbol=" btc/usdt ", earn_asset=" usdc ")
        owner = view(raw)
        del owner.market_stop_mode_var
        parsed = ExchangeAppBase._collect_trade_mode_settings(owner)
        self.assertEqual(parsed, parse_trade_mode_settings(raw))
        self.assertEqual(parsed["market_stop_mode"], MARKET_STOP_MODE_DEFAULT)
        self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")

    def test_only_explicit_controller_methods_are_shared(self):
        for name in ("_collect_trade_mode_settings", "_record_strategy_cleanup", "_start_managed_thread"):
            self.assertIs(getattr(ExchangeAppBase, name), getattr(ExchangeController, name))
            self.assertIs(getattr(HeadlessExchange, name), getattr(ExchangeController, name))
        for name in ("_build_ui", "_ensure_app_unlocked_before_load", "_on_close", "_finalize_close"):
            self.assertTrue(hasattr(ExchangeAppBase, name))
            self.assertFalse(hasattr(HeadlessExchange, name))


class DesktopTclSettingsTests(unittest.TestCase):
    def setUp(self):
        self.interpreter = tk.Tcl()

    def desktop_view(self, **changes):
        raw = settings(spot_symbol=" bnb/usdt ", futures_symbol=" btc/usdt ",
                       earn_asset=" usdc ", ladder_layout="invalid", **changes)
        owner = view(raw)
        for name in ("spot_rounds", "futures_rounds", "futures_leverage"):
            setattr(owner, name + "_var", tk.IntVar(master=self.interpreter, value=raw[name]))
        for name in ("spot_symbol", "futures_symbol", "earn_asset", "ladder_layout"):
            setattr(owner, name + "_var", tk.StringVar(master=self.interpreter, value=raw[name]))
        return owner

    def assert_normalized(self, owner):
        self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")
        self.assertEqual(owner.futures_symbol_var.get(), "BTCUSDT")
        self.assertEqual(owner.earn_asset_var.get(), "USDC")
        self.assertEqual(owner.ladder_layout_var.get(), LADDER_LAYOUT_DEFAULT)

    def test_real_intvars_preserve_normal_values_and_inactive_field_defaults(self):
        owner = self.desktop_view(spot_rounds=3, futures_rounds=4, futures_leverage=5)
        parsed = ExchangeAppBase._collect_trade_mode_settings(owner)
        self.assertEqual((parsed["spot_rounds"], parsed["futures_rounds"], parsed["futures_leverage"]), (3, 4, 5))
        self.assert_normalized(owner)
        for invalid in ("", "invalid"):
            cases = [
                dict(futures_rounds=invalid, futures_leverage=invalid),
                dict(trade_account_type="合约", spot_rounds=invalid),
                dict(trade_account_type="理财", earn_amount="1", spot_rounds=invalid,
                     futures_rounds=invalid, futures_leverage=invalid),
            ]
            for changes in cases:
                with self.subTest(changes=changes):
                    owner = self.desktop_view(**changes)
                    parsed = ExchangeAppBase._collect_trade_mode_settings(owner)
                    self.assertEqual(parsed["stored_spot_rounds"], SPOT_ROUNDS_DEFAULT)
                    self.assertEqual(parsed["stored_futures_rounds"], FUTURES_ROUNDS_DEFAULT)
                    self.assertEqual(parsed["futures_leverage"], FUTURES_LEVERAGE_DEFAULT)
                    self.assert_normalized(owner)

    def test_active_invalid_intvars_keep_chinese_errors_and_display_writeback(self):
        for invalid in ("", "invalid"):
            cases = [
                (dict(spot_rounds=invalid), "市价模式下必须填写现货轮次"),
                (dict(trade_mode="闪兑", spot_rounds=invalid), "闪兑模式下必须填写现货轮次"),
                (dict(trade_account_type="合约", futures_rounds=invalid), "合约模式下必须填写轮次"),
                (dict(trade_account_type="合约", futures_leverage=invalid), "合约杠杆格式不正确"),
            ]
            for changes, message in cases:
                with self.subTest(changes=changes):
                    owner = self.desktop_view(**changes)
                    field = next(name for name in ("spot_rounds", "futures_rounds", "futures_leverage")
                                 if changes.get(name) == invalid)
                    with self.assertRaises(tk.TclError):
                        getattr(owner, field + "_var").get()
                    with self.assertRaisesRegex(RuntimeError, "^" + message + "$"):
                        ExchangeAppBase._collect_trade_mode_settings(owner)
                    self.assert_normalized(owner)

    def test_overrides_skip_unreadable_desktop_variables(self):
        owner = self.desktop_view()
        for name, variable_type in (("trade_account_type", tk.StringVar), ("earn_amount", tk.StringVar),
                                    ("earn_amount_all", tk.BooleanVar), ("earn_auto_subscribe", tk.BooleanVar)):
            variable = variable_type(master=self.interpreter)
            setattr(owner, name + "_var", variable)
            self.interpreter.globalunsetvar(variable._name)
            with self.assertRaises((tk.TclError, ValueError)):
                variable.get()
        parsed = ExchangeAppBase._collect_trade_mode_settings(
            owner, trade_account_type_override="理财", earn_amount_override="0",
            earn_amount_all_override=False, earn_auto_subscribe_override=True,
        )
        self.assertTrue(parsed["earn_auto_subscribe_only"])
        self.assertEqual(parsed["earn_amount_value"], Decimal("0"))
        self.assert_normalized(owner)


class LinuxSettingsUpdateTests(unittest.TestCase):
    def test_idle_update_persists_before_changing_active_values(self):
        owner = runtime()
        before_auto = owner.auto_ladder_settings_store.snapshot()
        def save(_path, payload):
            self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")
            self.assertEqual(owner.auto_ladder_settings_store.snapshot(), before_auto)
            self.assertEqual(payload["settings"]["spot_symbol"], "ETHUSDT")
            self.assertEqual(payload["auto_ladder"]["stable_seconds"], "31")
        with patch("linux_exchange.runtime._save_authenticated_config", side_effect=save) as persist:
            owner.update_settings({"spot_symbol": "ETHUSDT"}, {"stable_seconds": "31"})
        persist.assert_called_once()
        self.assertEqual(owner.spot_symbol_var.get(), "ETHUSDT")
        self.assertEqual(owner.auto_ladder_settings_store.snapshot()[0].stable_seconds, 31)

    def test_busy_update_stages_ordinary_values_but_hot_updates_auto_ladder(self):
        owner = runtime()
        owner._batch_task_active = True
        with patch("linux_exchange.runtime._save_authenticated_config"):
            owner.update_settings({"spot_symbol": "ETHUSDT"}, {"stable_seconds": "31"})
        self.assertEqual(owner.settings["spot_symbol"], "ETHUSDT")
        self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")
        self.assertEqual(owner.auto_ladder_settings_store.snapshot()[0].stable_seconds, 31)
        owner._batch_task_active = False
        owner.apply_settings()
        self.assertEqual(owner.spot_symbol_var.get(), "ETHUSDT")

    def test_failed_persistence_restores_settings_and_never_changes_hot_state(self):
        for busy in (False, True):
            with self.subTest(busy=busy):
                owner = runtime()
                owner._batch_task_active = busy
                old = owner.settings
                old_auto = owner.auto_ladder_settings_store.snapshot()
                old_proxy = dict(owner._exchange_proxy_state)
                with patch("linux_exchange.runtime._save_authenticated_config", side_effect=OSError("save failed")):
                    with self.assertRaisesRegex(OSError, "save failed"):
                        owner.update_settings({"spot_symbol": "ETHUSDT"}, {"stable_seconds": "31"})
                self.assertIs(owner.settings, old)
                self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")
                self.assertEqual(owner.auto_ladder_settings_store.snapshot(), old_auto)
                self.assertEqual(owner._exchange_proxy_state, old_proxy)

    def test_invalid_updates_never_persist_or_mutate_current_state(self):
        changes = [{"spot_rounds": "invalid"}, {"max_threads": 129}, {"rate_limit_wait": 0},
                   {"min_delay": "3001", "max_delay": "3000"}, {"enable_withdraw": "false"},
                   {"unknown": "value"}, {"trade_account_type": "股票", "stock_asset": "USDT"}]
        for change in changes:
            with self.subTest(change=change):
                owner = runtime()
                old = owner.settings
                old_auto = owner.auto_ladder_settings_store.snapshot()
                with patch("linux_exchange.runtime._save_authenticated_config") as persist:
                    with self.assertRaises((ValueError, RuntimeError)):
                        owner.update_settings(change, {"stable_seconds": "31"})
                persist.assert_not_called()
                self.assertIs(owner.settings, old)
                self.assertEqual(owner.auto_ladder_settings_store.snapshot(), old_auto)
                self.assertEqual(owner.spot_symbol_var.get(), "BNBUSDT")


if __name__ == "__main__":
    unittest.main()
