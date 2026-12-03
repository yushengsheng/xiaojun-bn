"""Keep batch facts immediate while rendering one current summary per UI tick."""
import threading
import tkinter as tk
import unittest
from decimal import Decimal
from unittest.mock import patch

from exchange_app_batch import ExchangeAppBatchMixin
from shared_utils import _drain_scheduled_ui_callbacks, stop_ui_bridge


class _SummaryHost(ExchangeAppBatchMixin):
    def __init__(self):
        self._closing = False
        self._batch_summary_lock = threading.Lock()
        self._current_batch_summary = None
        self._last_batch_retry = None
        self.worker_thread = None
        self._ui_bridge_started = True
        self._ui_main_thread_id = threading.get_ident()
        self.interpreter = tk.Tcl()
        self.exchange_batch_summary_var = tk.StringVar(self.interpreter)
        self.dialogs = []
        self.checkpoints = []
        self.builds = 0

    def _build_batch_summary_text(self, *args, **kwargs):
        self.builds += 1
        return super()._build_batch_summary_text(*args, **kwargs)

    def _show_batch_result_dialog(self, **kwargs):
        self.dialogs.append(kwargs)

    def batch_checkpoint(self, account, success):
        key = self._account_batch_key(account)
        self.checkpoints.append((key, success, self._current_batch_summary['results'][key]))


class BatchSummaryUpdateTests(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.clock = patch('shared_utils.time.monotonic', lambda: self.now)
        self.clock.start()
        self.addCleanup(self.clock.stop)
        self.host = _SummaryHost()
        self.accounts = [{'api_key': 'anonymous-%d' % i} for i in range(40)]

    def begin(self, runner='batch_withdraw'):
        self.host._begin_batch_summary_tracking(
            action_label='测试', runner=runner, retry_kwargs={'coin': 'BNB'},
            selected_accounts=self.accounts,
        )

    def drain(self):
        self.now += 0.051
        _drain_scheduled_ui_callbacks(self.host)

    def test_all_facts_and_checkpoints_are_immediate_display_is_coalesced(self):
        self.begin()
        for account in self.accounts:
            self.host._record_batch_withdraw_metric(account, '0.125', ' bnb ')
            self.host._record_batch_balance_metric(account, '2.50', 'usdt')
            self.host._mark_batch_account_result(account, True)
        self.assertEqual(self.host.builds, 0)
        self.assertEqual(len(self.host.checkpoints), 40)
        self.assertTrue(all(before is True for _, _, before in self.host.checkpoints))
        self.assertEqual(len(self.host._current_batch_summary['withdraw_by_account']), 40)
        self.drain()
        self.assertEqual(self.host.builds, 1)
        self.assertEqual(self.host.exchange_batch_summary_var.get(),
                         '结果汇总：成功40 | 失败0 | 提现总额=5 BNB | 余额总额=100 USDT')

    def test_amount_replacement_normalization_and_unknown_result(self):
        self.begin()
        account = self.accounts[0]
        self.host._record_batch_withdraw_metric(account, 9, 'BNB')
        self.host._record_batch_withdraw_metric(account, '0.75', 'usdt')
        self.host._record_batch_balance_metric(account, 'invalid', None)
        self.host._mark_batch_account_result({'api_key': 'unknown'}, True)
        self.assertEqual(self.host.checkpoints, [])
        self.assertEqual(self.host._current_batch_summary['withdraw_by_account'],
                         {'anonymous-0': (Decimal('0.75'), 'USDT')})
        self.drain()
        self.assertEqual(self.host.exchange_batch_summary_var.get(),
                         '结果汇总：成功0 | 失败0 | 提现总额=0.75 USDT | 余额总额=0')

    def test_all_runner_projections_preserve_expected_totals(self):
        cases = [
            ('batch_redeem_flexible_earn',
             [('redeemed_assets_by_account', 2), ('skipped_assets_by_account', 3),
              ('auto_disabled_by_account', 1)], '已赎回资产2 | 跳过资产3 | 关闭自动申购1'),
            ('batch_subscribe_flexible_earn', [], '理财存入总额=1.25 USDC'),
            ('batch_enable_flexible_earn_auto_subscribe',
             [('auto_enabled_by_account', 1)], '开启自动申购1'),
            ('batch_trade', [('market_failed_rounds_by_account', 2)],
             '提现总额=- | 余额总额=- | 现货市价失败轮次=2(账号1)'),
        ]
        for runner, counts, expected in cases:
            with self.subTest(runner=runner):
                self.begin(runner)
                for field, amount in counts:
                    self.host._record_batch_count_metric(self.accounts[0], field, amount)
                    self.host._record_batch_count_metric(self.accounts[1], field, -1)
                self.host._record_batch_amount_metric(self.accounts[0], 'earn_subscribe_by_account', '1.25', 'usdc')
                self.host._mark_batch_account_result(self.accounts[0], False)
                self.drain()
                self.assertEqual(self.host.exchange_batch_summary_var.get(),
                                 '结果汇总：成功0 | 失败1 | ' + expected)

    def test_finish_preserves_retry_and_final_display_after_pending_tick(self):
        self.begin()
        self.host._mark_batch_account_result(self.accounts[0], True)
        self.host._mark_batch_account_result(self.accounts[1], False)
        self.host._finish_batch_summary_tracking()
        final = self.host.exchange_batch_summary_var.get()
        self.assertIn('成功1 | 失败39', final)
        self.assertEqual(len(self.host._last_batch_retry['failed_account_keys']), 39)
        self.assertEqual(self.host._last_batch_retry['retry_kwargs'], {'coin': 'BNB'})
        self.assertEqual(self.host.dialogs[0]['failed_count'], 39)
        self.drain()
        self.assertEqual(self.host.exchange_batch_summary_var.get(), final)

    def test_overtaken_callback_reads_current_batch_and_stop_drops_it(self):
        self.begin()
        old_callback = self.host._ui_debounce_entries['exchange-batch-summary'][1]
        self.host._finish_batch_summary_tracking()
        self.begin('batch_enable_flexible_earn_auto_subscribe')
        self.host._record_batch_count_metric(self.accounts[0], 'auto_enabled_by_account', 1)
        old_callback()
        self.assertEqual(self.host.exchange_batch_summary_var.get(),
                         '结果汇总：成功0 | 失败0 | 开启自动申购1')
        previous_builds = self.host.builds
        self.host._closing = True
        stop_ui_bridge(self.host)
        self.drain()
        self.assertEqual(self.host.builds, previous_builds)

    def test_parallel_producers_preserve_every_account_fact(self):
        self.begin()
        def record(accounts):
            for account in accounts:
                self.host._record_batch_balance_metric(account, '0.01', 'BNB')
                self.host._mark_batch_account_result(account, True)
        workers = [threading.Thread(target=record, args=(self.accounts[i::4],)) for i in range(4)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
        self.assertEqual(len(self.host.checkpoints), 40)
        self.drain()
        self.assertEqual(self.host.exchange_batch_summary_var.get(),
                         '结果汇总：成功40 | 失败0 | 提现总额=- | 余额总额=0.4 BNB')


if __name__ == '__main__':
    unittest.main()
