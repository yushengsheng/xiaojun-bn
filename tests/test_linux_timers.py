"""Headless callback lifetime and scheduling; no accounts or network are opened."""
import itertools
from pathlib import Path
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from linux_exchange.runtime import HeadlessExchange


class LinuxTimerTests(unittest.TestCase):
    def setUp(self):
        self.owner = HeadlessExchange.__new__(HeadlessExchange)
        self.owner._timers = []
        self.owner._timer_ids = itertools.count(1)
        self.owner._timer_lock = threading.RLock()
        self.owner._pending_timer_tokens = set()
        self.now = 0.0
        clock = patch('linux_exchange.runtime.time.monotonic', side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def test_deadlines_equal_deadline_order_and_callback_arguments(self):
        calls = []
        self.owner.after(200, calls.append, 'last')
        self.owner.after(100, calls.append, 'first')
        self.owner.after(100, calls.append, 'second')
        self.now = 0.099
        self.owner.pump()
        self.assertEqual(calls, [])
        self.now = 0.1
        self.owner.pump()
        self.assertEqual(calls, ['first', 'second'])
        self.now = 0.2
        self.owner.pump()
        self.assertEqual(calls, ['first', 'second', 'last'])
        self.assertEqual(self.owner._timers, [])
        self.assertEqual(self.owner._pending_timer_tokens, set())

    def test_cancel_pending_unknown_completed_and_repeated_tokens(self):
        calls = []
        cancelled = self.owner.after(1, calls.append, 'cancelled')
        completed = self.owner.after(1, calls.append, 'completed')
        self.owner.after_cancel(cancelled)
        self.owner.after_cancel(cancelled)
        self.owner.after_cancel(-1)
        self.now = 1
        self.owner.pump()
        self.owner.after_cancel(completed)
        self.assertEqual(calls, ['completed'])
        self.assertEqual(self.owner._timers, [])
        self.assertEqual(self.owner._pending_timer_tokens, set())

    def test_ready_batch_is_unchanged_by_cancellation_from_another_callback(self):
        calls = []
        self.owner.after(1, lambda: self.owner.after_cancel(second))
        second = self.owner.after(1, calls.append, 'already-ready')
        self.now = 1
        self.owner.pump()
        self.assertEqual(calls, ['already-ready'])
        self.assertEqual(self.owner._pending_timer_tokens, set())

    def test_nested_callback_waits_for_next_pump_and_failure_does_not_skip_ready(self):
        calls = []

        def schedule_next():
            self.owner.after(0, calls.append, 'next-pump')
            self.now = 2
            raise ValueError('fixture callback failure')

        self.owner.after(0, schedule_next)
        self.owner.after(0, calls.append, 'same-pump')
        self.owner.pump()
        self.assertEqual(calls, [])
        self.now = 1
        with patch('linux_exchange.runtime.logger.exception') as report:
            self.owner.pump()
        report.assert_called_once_with('Linux 状态回调失败')
        self.assertEqual(calls, ['same-pump'])
        self.owner.pump()
        self.assertEqual(calls, ['same-pump', 'next-pump'])
        self.assertEqual(self.owner._pending_timer_tokens, set())

    def test_repeated_account_save_callbacks_release_their_timer_tokens(self):
        self.owner._accounts_save_after_token = None
        self.owner._loading_accounts = self.owner._closing = False
        self.owner.accounts = [object()]
        self.owner.account_store = SimpleNamespace(file_path=Path('unused-fixture.json'), save=Mock())
        self.owner.account_store.settings = SimpleNamespace(network='BSC')
        self.owner.acc_network_var = SimpleNamespace(get=lambda: 'BSC')
        self.owner._account_store_entries = Mock(return_value=['fixture-account'])
        for _ in range(1000):
            self.owner._schedule_accounts_save()
            self.now += 1
            self.owner.pump()
        self.assertEqual(self.owner.account_store.save.call_count, 1000)
        self.assertIsNone(self.owner._accounts_save_after_token)
        self.assertEqual(self.owner._timers, [])
        self.assertEqual(self.owner._pending_timer_tokens, set())


if __name__ == '__main__':
    unittest.main()
