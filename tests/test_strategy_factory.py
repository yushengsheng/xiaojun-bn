from dataclasses import FrozenInstanceError
from decimal import Decimal
import queue
import threading
import unittest
from unittest.mock import Mock, patch

from exchange_app_batch import ExchangeAppBatchMixin
from exchange_constants import (
    MARKET_STOP_MODE_BNB,
    MARKET_STOP_MODE_DEFAULT,
    TRADE_ACCOUNT_TYPE_EARN,
    TRADE_ACCOUNT_TYPE_FUTURES,
    TRADE_ACCOUNT_TYPE_SPOT,
    TRADE_MODE_AUTO_LADDER,
    TRADE_MODE_CONVERT,
    TRADE_MODE_MARKET,
    TRADE_MODE_OPTIONS,
)
from exchange_strategy_factory import TradeSettingsSnapshot


def trade_settings(**overrides):
    values = dict(
        trade_account_type=TRADE_ACCOUNT_TYPE_SPOT,
        spot_rounds="3", trade_mode=TRADE_MODE_MARKET,
        market_stop_mode=MARKET_STOP_MODE_BNB, market_stagger_enabled=True,
        premium_delta_value=Decimal("0.11"), premium_order_count="2",
        premium_append_threshold_value=Decimal("0.12"), premium_partial_fill=True,
        bnb_fee_stop_value=Decimal("0.001"), bnb_topup_amount_value=Decimal("9"),
        reprice_threshold_value=Decimal("0.13"), ladder_layout="买1卖2",
        ladder_min_pool_notional_value=Decimal("51"), ladder_sell_premium_enabled=True,
        ladder_sell_premium_value=Decimal("0.14"), futures_symbol="ETHUSDT",
        futures_rounds="4", futures_amount_value=Decimal("120"), futures_leverage="6",
        futures_margin_type="ISOLATED", futures_side="做空",
        earn_asset="USDT", earn_amount_value=Decimal("7"),
        earn_amount_all=False, earn_auto_subscribe=True, earn_auto_subscribe_only=False,
    )
    values.update(overrides)
    return values


class _Var:
    def __init__(self, value):
        self.value = value

    def get(self):
        return self.value

    def set(self, value):
        self.value = value


class _InlineThread:
    def __init__(self, target, args=(), **_kwargs):
        self.target, self.args = target, args

    def start(self):
        self.target(*self.args)

    def join(self):
        pass

    def is_alive(self):
        return False


class _ImmediateQueue(queue.Queue):
    def get(self, *args, **kwargs):
        return super().get(block=False)


class _ExecutionProbe(ExchangeAppBatchMixin):
    """Run both real entry points without GUI, persistence or network I/O."""

    def __init__(self, settings):
        self.settings = settings
        self.worker_thread = None
        self.thread_names = []
        for name, value in dict(
            trade_account_type=settings["trade_account_type"], api_key="test-key",
            api_secret="test-secret", spot_symbol="BTCUSDT", withdraw_buffer="0.25",
            min_delay="7", max_delay="13", usdt_timeout="1", max_threads="2",
            enable_withdraw=True, withdraw_addr="single-address", withdraw_net="BSC",
            withdraw_coin="usdt", status="",
        ).items():
            setattr(self, name + "_var", _Var(value))
        for name in (
            "btn_start", "btn_stop", "btn_run_accounts", "btn_query_all_assets",
            "btn_collect_bnb_combo", "btn_batch_withdraw", "btn_batch_redeem_earn",
            "btn_refresh", "btn_withdraw",
        ):
            setattr(self, name, Mock())
        for name in (
            "_close_binance_client_instance", "_replace_current_binance_client",
            "_set_account_manage_buttons_state", "_set_combo_states_for_run",
            "_set_retry_failed_button_state", "_begin_batch_summary_tracking",
            "_prepare_accounts_for_batch", "_set_account_batch_active",
            "_mark_batch_account_result", "_schedule_account_status",
            "_record_batch_withdraw_metric", "_record_batch_count_metric",
            "_on_worker_finished", "_record_strategy_cleanup", "record_withdraw", "random_sleep",
        ):
            setattr(self, name, Mock())
        self.client = Mock()
        self.client.normalize_price_delta.side_effect = lambda _symbol, value, **_kw: value
        self.client.resolve_spot_market_conversion.return_value = {"fromAsset": "BTC"}
        self.client.find_simple_earn_flexible_product.return_value = {"productId": "test-product"}
        self.client.subscribe_simple_earn_flexible_product.return_value = {"purchaseId": "test-purchase"}
        self._create_binance_client = Mock(return_value=self.client)
        self._ensure_trade_symbol_supported = Mock(return_value="USDT")
        self.wait_for_usdt = Mock(return_value=True)
        self._run_strategy_with_spot_statistics = Mock(return_value=({"withdraw_amount": 0}, ""))
        self._format_batch_strategy_completion_status = Mock(return_value=("done", True))
        self._exchange_success_status_text = lambda text: text
        self._exchange_error_status_text = lambda *args, **kw: str(args)
        self._format_amount = str
        self.progress = {}
        self.exchange_operation_journal = object()
        self.auto_ladder_settings_store = object()

    def _collect_trade_mode_settings(self):
        return self.settings

    @staticmethod
    def _delay_var_value(value, *_args):
        return int(value.get())

    @staticmethod
    def _rate_limit_wait_seconds_value():
        return 10

    @staticmethod
    def _exchange_proxy_route_text():
        return "test"

    @staticmethod
    def _dispatch_ui(callback, *, on_discard=None):
        callback()

    def _start_managed_thread(self, target, *, name):
        self.thread_names.append(name)
        thread = _InlineThread(target)
        thread.start()
        return thread

    @staticmethod
    def _account_batch_key(account):
        return account["api_key"]

    @staticmethod
    def _account_bnb_topup_enabled(account):
        return account.get("topup", True)

    @staticmethod
    def _account_display_index(account, fallback):
        return account.get("index", fallback)

    @staticmethod
    def _get_account_stop_event(account):
        return account.setdefault("stop", threading.Event())

    @staticmethod
    def _wait_batch_random_delay(*args, **kwargs):
        return True


def account(index=1, **overrides):
    row = dict(api_key=f"test-key-{index}", api_secret="test-secret",
               address=f"batch-address-{index}", network="ETH", index=index)
    row.update(overrides)
    return row


class StrategyFactoryTests(unittest.TestCase):
    def setUp(self):
        for target, kwargs in (
            ("requests.sessions.Session.request", {"side_effect": AssertionError("live HTTP forbidden")}),
            ("exchange_app_batch.threading.Thread", {"new": _InlineThread}),
            ("exchange_app_batch.queue.Queue", {"new": _ImmediateQueue}),
            ("exchange_app_batch.messagebox", {}),
            ("exchange_app_batch.logger", {}),
        ):
            patcher = patch(target, **kwargs)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _run(self, values, *, batch=False, rows=None, **options):
        probe = _ExecutionProbe(values)
        with patch("exchange_app_batch.Strategy") as strategy, patch(
            "exchange_app_batch.AutoLadderMarketObserver"
        ) as observer:
            if batch:
                probe.run_selected_accounts(rows or [account()], require_confirm=False, **options)
            else:
                probe.start_bot()
        return probe, [call.kwargs for call in strategy.call_args_list], observer

    def test_single_account_wait_can_be_stopped_before_initial_validation(self):
        probe = _ExecutionProbe(trade_settings())
        probe._start_managed_thread = Mock()
        probe._restore_batch_ui_to_idle = Mock()
        probe.start_bot()
        probe._ensure_trade_symbol_supported.assert_not_called()
        gate = probe._create_binance_client.call_args.kwargs["request_gate"]
        gate.pause(120)
        probe.stop_bot()
        def check(*args):
            if not gate.wait():
                raise RuntimeError("stopped")
        probe._ensure_trade_symbol_supported.side_effect = check
        probe._start_managed_thread.call_args.args[0]()
        probe._run_strategy_with_spot_statistics.assert_not_called()
        probe._close_binance_client_instance.assert_called_once_with(probe.client)
        probe._restore_batch_ui_to_idle.assert_called_once()

    def test_normal_entry_points_preserve_all_shared_parameters(self):
        cases = [(TRADE_ACCOUNT_TYPE_SPOT, mode) for mode in TRADE_MODE_OPTIONS]
        cases.append((TRADE_ACCOUNT_TYPE_FUTURES, TRADE_MODE_MARKET))
        for account_type, mode in cases:
            with self.subTest(account_type=account_type, mode=mode):
                values = trade_settings(trade_account_type=account_type, trade_mode=mode)
                single, single_calls, _ = self._run(values)
                batch, batch_calls, observer = self._run(values, batch=True)
                self.assertEqual(len(single_calls), 1)
                self.assertEqual(len(batch_calls), 1)
                left, right = single_calls[0], batch_calls[0]
                expected = dict(
                    spot_rounds=3, trade_account_type=account_type, trade_mode=mode,
                    market_stop_mode=MARKET_STOP_MODE_BNB,
                    premium_delta=Decimal("0.11"), premium_order_count=2,
                    premium_append_threshold=Decimal("0.12"), premium_partial_fill=True,
                    bnb_fee_stop_value=Decimal("0.001"), reprice_threshold_amount=Decimal("0.13"),
                    ladder_layout="买1卖2", ladder_min_pool_notional=Decimal("51"),
                    ladder_sell_premium_enabled=True, ladder_sell_premium=Decimal("0.14"),
                    futures_symbol="ETHUSDT", futures_rounds=4, futures_amount=Decimal("120"),
                    futures_leverage=6, futures_margin_type="ISOLATED", futures_side="做空",
                    spot_symbol="BTCUSDT", withdraw_coin="USDT", withdraw_fee_buffer=0.25,
                    enable_withdraw=True,
                )
                for key, value in expected.items():
                    self.assertEqual(left[key], value, key)
                    self.assertEqual(right[key], value, key)
                self.assertEqual(left["bnb_topup_amount"], Decimal("9"))
                self.assertEqual(right["bnb_topup_amount"], Decimal("9") if account_type == TRADE_ACCOUNT_TYPE_SPOT and mode != TRADE_MODE_CONVERT else Decimal("0"))
                self.assertEqual(single.thread_names, ["exchange-single-run"])
                self.assertEqual(batch.thread_names, ["exchange-batch-run"])
                for probe, kwargs, key in ((single, left, "test-key"), (batch, right, "test-key-1")):
                    self.assertIs(kwargs["client"], probe.client)
                    self.assertIs(kwargs["operation_journal"], probe.exchange_operation_journal)
                    self.assertEqual(kwargs["operation_scope"], probe._exchange_operation_scope(key))
                    self.assertIs(kwargs["cleanup_callback"], probe._record_strategy_cleanup)
                    probe._run_strategy_with_spot_statistics.assert_called_once()
                self.assertNotIn("market_stagger_lane_id", left)
                self.assertNotIn("auto_ladder_observer", left)
                self.assertEqual(right["market_stagger_lane_id"], 1)
                if mode == TRADE_MODE_AUTO_LADDER:
                    self.assertIs(left["auto_ladder_settings"], single.auto_ladder_settings_store)
                    self.assertIs(right["auto_ladder_settings"], batch.auto_ladder_settings_store)
                    self.assertIs(right["auto_ladder_observer"], observer.return_value)
                    observer.return_value.start.assert_called_once_with(batch.stop_event)
                    observer.return_value.close.assert_called_once()
                else:
                    self.assertIsNone(left["auto_ladder_settings"])
                    self.assertIsNone(right["auto_ladder_settings"])
                    self.assertIsNone(right["auto_ladder_observer"])

    def test_batch_account_overrides_and_stagger_stay_out_of_single_path(self):
        rows = [account(1), account(2)]
        probe, calls, _ = self._run(
            trade_settings(), batch=True, rows=rows,
            batch_enable_withdraw_override=False,
            batch_bnb_topup_account_keys_override={"test-key-2"},
        )
        self.assertEqual(len(calls), 2)
        self.assertEqual([c["bnb_topup_amount"] for c in calls], [Decimal("0"), Decimal("9")])
        coordinator = calls[0]["market_stagger_coordinator"]
        self.assertIsNotNone(coordinator)
        self.assertIs(calls[1]["market_stagger_coordinator"], coordinator)
        for index, kwargs in enumerate(calls, 1):
            self.assertFalse(kwargs["enable_withdraw"])
            self.assertEqual(kwargs["withdraw_address"], f"batch-address-{index}")
            self.assertEqual(kwargs["withdraw_network"], "ETH")
            kwargs["withdraw_callback"](Decimal("1.5"))
            probe.record_withdraw.assert_called_with(index, f"test-key-{index}", f"batch-address-{index}", 1.5)
        self.assertEqual(probe._create_binance_client.call_count, 3)
        gate = probe._create_binance_client.call_args_list[0].kwargs["request_gate"]
        self.assertTrue(all(c.kwargs["request_gate"] is gate for c in probe._create_binance_client.call_args_list))
        _, disabled, _ = self._run(trade_settings(), batch=True, batch_enable_bnb_topup_override=False)
        self.assertEqual(disabled[0]["bnb_topup_amount"], Decimal("0"))

    def test_callbacks_delays_and_stop_events_keep_entry_point_behavior(self):
        single, calls, _ = self._run(trade_settings())
        kwargs = calls[0]
        kwargs["withdraw_callback"](Decimal("1.5"))
        single.record_withdraw.assert_called_once_with(1, "test-key", "single-address", Decimal("1.5"))
        kwargs["sleep_fn"]()
        single.random_sleep.assert_called_once_with(7, 13)
        single.stop_event.set()
        kwargs["sleep_fn"]()
        single.random_sleep.assert_called_once()
        batch, calls, _ = self._run(trade_settings(), batch=True)
        with patch("exchange_app_batch.random.randint", return_value=13), patch(
            "exchange_app_batch.CombinedStopEvent.wait", return_value=False
        ) as wait:
            calls[0]["sleep_fn"]()
            wait.assert_called_once_with(0.013)
            batch.stop_event.set()
            calls[0]["sleep_fn"]()
            wait.assert_called_once()

    def test_snapshot_defaults_and_input_mutation_do_not_change_captured_values(self):
        values = trade_settings()
        for name in ("market_stop_mode", "earn_amount_all", "earn_auto_subscribe", "earn_auto_subscribe_only"):
            values.pop(name)
        snapshot = TradeSettingsSnapshot.from_mapping(values)
        values["spot_rounds"] = "99"
        self.assertEqual(snapshot.spot_rounds, 3)
        self.assertEqual(snapshot.market_stop_mode, MARKET_STOP_MODE_DEFAULT)
        self.assertFalse(snapshot.earn_amount_all)
        self.assertFalse(snapshot.earn_auto_subscribe)
        self.assertFalse(snapshot.earn_auto_subscribe_only)
        with self.assertRaises(FrozenInstanceError):
            snapshot.spot_rounds = 99

    def test_earn_entry_points_still_bypass_strategy_and_preserve_product_options(self):
        for auto_only in (False, True):
            for batch in (False, True):
                with self.subTest(batch=batch, auto_only=auto_only):
                    probe, calls, _ = self._run(
                        trade_settings(trade_account_type=TRADE_ACCOUNT_TYPE_EARN, earn_auto_subscribe_only=auto_only),
                        batch=batch,
                    )
                    self.assertEqual(calls, [])
                    if auto_only:
                        probe.client.set_simple_earn_flexible_auto_subscribe.assert_called_once_with("test-product", True)
                    else:
                        probe.client.subscribe_simple_earn_flexible_product.assert_called_once_with(
                            "test-product", Decimal("7"), source_account="SPOT", auto_subscribe=True,
                        )


if __name__ == "__main__":
    unittest.main()
