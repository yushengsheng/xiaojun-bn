"""Derived progress refreshes share a UI batch; task state remains immediate."""
import threading
import tkinter as tk
import unittest
from unittest.mock import Mock, patch

from page_onchain_base import OnchainTransferPageBase
import shared_utils
import task_progress


class _Timers:
    _closing = False

    def __init__(self):
        self.next_token = 0
        self.callbacks = {}
        self.delays = []

    def after(self, delay, callback):
        self.next_token += 1
        self.callbacks[self.next_token] = callback
        self.delays.append(delay)
        return self.next_token

    def after_cancel(self, token):
        self.callbacks.pop(token, None)

    def fire(self, token):
        self.callbacks.pop(token)()

    def winfo_exists(self):
        return True


class _Owner:
    def __init__(self, threads=1):
        self.interpreter = tk.Tcl()
        self.progress_var = tk.StringVar(self.interpreter)
        self.displayed = []
        self.progress_var.trace_add('write', lambda *_: self.displayed.append(self.progress_var.get()))
        self.row_status = {}
        self.root = _Timers()
        self._ui_batch_size_override = threads
        self._closing = False
        self._ui_bridge_lock = threading.RLock()
        self._ui_bridge_started = True
        self._ui_main_thread_id = threading.get_ident()

    def _progress_store(self, _kind):
        return self.row_status

    def _ui_render_batch(self):
        return task_progress.batch_refresh(self)

    def begin(self, keys=('row-1',)):
        task_progress.begin(self, 'transfer', list(keys), amount_label='转账总额')
        self.displayed.clear()

    def update(self, key, status):
        self.row_status[key] = status
        task_progress.refresh_if_active(self, 'transfer', key)


class TaskProgressBatchTests(unittest.TestCase):
    def test_no_scope_preserves_existing_threshold_and_timer_delay(self):
        owner = _Owner(threads=4)
        owner.begin()
        for status in ('waiting', 'running', 'submitted'):
            owner.update('row-1', status)
        self.assertEqual(owner.displayed, [])
        self.assertEqual(owner.root.delays, [shared_utils.UI_BATCH_DELAY_MS])
        self.assertEqual(len(owner.root.callbacks), 1)
        owner.update('row-1', 'success')
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('成功1', owner.displayed[0])
        self.assertEqual(owner.root.callbacks, {})

    def test_batch_preserves_every_state_update_and_renders_last_snapshot_once(self):
        owner = _Owner()
        keys = ['row-' + str(i) for i in range(40)]
        owner.begin(keys)
        mutations = []
        with task_progress.batch_refresh(owner):
            for status in ('waiting', 'running', 'success'):
                for key in keys:
                    owner.update(key, status)
                    mutations.append((key, owner.row_status[key]))
            self.assertEqual(owner.displayed, [])
        self.assertEqual(len(mutations), 120)
        self.assertEqual(owner.row_status, dict.fromkeys(keys, 'success'))
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('成功40', owner.displayed[0])

    def test_below_threshold_keeps_original_timer_pending(self):
        owner = _Owner(threads=4)
        owner.begin()
        with task_progress.batch_refresh(owner):
            owner.update('row-1', 'success')
        self.assertEqual(owner.displayed, [])
        self.assertTrue(owner._progress_refresh_pending)
        owner.root.fire(owner._progress_refresh_token)
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('成功1', owner.displayed[0])

    def test_threshold_cancels_old_and_trailing_timers_before_final_render(self):
        owner = _Owner(threads=4)
        owner.begin()
        with task_progress.batch_refresh(owner):
            for index in range(5):
                task_progress.set_metrics(owner, balance_text=str(index))
            self.assertEqual(owner.displayed, [])
            self.assertEqual(len(owner.root.callbacks), 1)
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('余额总额=4', owner.displayed[0])
        self.assertEqual(owner.root.callbacks, {})
        self.assertFalse(owner._progress_refresh_pending)

    def test_due_timer_inside_batch_is_derived_from_last_status(self):
        owner = _Owner(threads=4)
        owner.begin()
        owner.update('row-1', 'running')
        with task_progress.batch_refresh(owner):
            owner.root.fire(owner._progress_refresh_token)
            owner.update('row-1', 'success')
            self.assertEqual(owner.displayed, [])
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('成功1', owner.displayed[0])
        self.assertEqual(owner.root.callbacks, {})

    def test_nested_finish_is_immediate_and_survives_outer_scope_exit(self):
        owner = _Owner()
        owner.begin()
        with task_progress.batch_refresh(owner):
            owner.update('row-1', 'running')
            with task_progress.batch_refresh(owner):
                owner.update('row-1', 'success')
                task_progress.finish(owner, 'transfer', 1, 0)
                self.assertEqual(len(owner.displayed), 1)
                self.assertIn('转账完成：总1', owner.displayed[-1])
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('转账完成：总1', owner.progress_var.get())

    def test_begin_and_metric_reset_remain_immediate_inside_batch(self):
        owner = _Owner()
        owner.begin()
        with task_progress.batch_refresh(owner):
            task_progress.set_metrics(owner, balance_text='old')
            task_progress.begin(owner, 'transfer', ['new-row'], amount_label='转账总额')
            self.assertEqual(len(owner.displayed), 1)
            self.assertNotIn('old', owner.displayed[-1])
            task_progress.set_metrics(owner, balance_text='new')
            task_progress.reset_metrics(owner)
            self.assertEqual(len(owner.displayed), 2)
            self.assertNotIn('new', owner.displayed[-1])
        self.assertEqual(len(owner.displayed), 2)

    def test_callback_error_propagates_and_releases_batch_scope(self):
        owner = _Owner()
        owner.begin()
        with self.assertRaisesRegex(ValueError, 'fixture callback failure'):
            with task_progress.batch_refresh(owner):
                owner.update('row-1', 'running')
                raise ValueError('fixture callback failure')
        self.assertEqual(owner._progress_refresh_batch_depth, 0)
        self.assertFalse(owner._progress_refresh_batch_pending)
        self.assertEqual(len(owner.displayed), 1)
        owner.update('row-1', 'success')
        self.assertEqual(len(owner.displayed), 2)

    def test_tail_render_error_is_logged_and_later_updates_still_render(self):
        owner = _Owner()
        owner.begin()
        with patch.object(task_progress, '_render_display', side_effect=RuntimeError('fixture widget failure')), \
                patch.object(task_progress.logger, 'exception') as report:
            with task_progress.batch_refresh(owner):
                owner.update('row-1', 'running')
        report.assert_called_once_with('UI render callback failed')
        self.assertEqual(owner._progress_refresh_batch_depth, 0)
        self.assertFalse(owner._progress_refresh_batch_pending)
        owner.update('row-1', 'success')
        self.assertEqual(len(owner.displayed), 1)

    def test_nested_real_flush_keeps_fifo_finish_and_callback_error_policy(self):
        owner = _Owner()
        owner.begin()
        events = []

        def first():
            events.append('first')
            owner.update('row-1', 'running')
            shared_utils.queue_ui_render(owner, lambda: events.append('nested'))
            shared_utils.flush_queued_ui_renders(owner)

        def broken():
            events.append('broken')
            raise ValueError('fixture callback failure')

        def finish():
            events.append('finish')
            owner.row_status['row-1'] = 'success'
            task_progress.finish(owner, 'transfer', 1, 0)

        for callback in (first, broken, finish):
            shared_utils.queue_ui_render(owner, callback)
        with patch.object(shared_utils.logger, 'exception') as report:
            shared_utils.flush_queued_ui_renders(owner)
        self.assertEqual(events, ['first', 'nested', 'broken', 'finish'])
        report.assert_called_once_with('UI render callback failed')
        self.assertEqual(len(owner.displayed), 1)
        self.assertIn('转账完成：总1', owner.displayed[0])

    def test_real_page_dispatch_status_and_finish_use_the_batch_scope(self):
        owner = OnchainTransferPageBase.__new__(OnchainTransferPageBase)
        _Owner.__init__(owner)
        owner.query_row_status = {}
        owner.row_recovery_status = {}
        owner.row_status_text_map = {}
        owner._update_row_view = Mock()
        mutations = []
        owner._dispatch_ui(lambda: owner._begin_progress('transfer', ['row-1']))
        for status in ('waiting', 'running', 'success'):
            def update(value=status):
                owner._set_status('row-1', value)
                mutations.append(owner.row_status['row-1'])
            owner._dispatch_ui(update)
        owner._dispatch_ui(lambda: owner._finish_progress('transfer', 1, 0))
        shared_utils.flush_queued_ui_renders(owner)
        self.assertEqual(mutations, ['waiting', 'running', 'success'])
        self.assertEqual(owner._update_row_view.call_count, 3)
        self.assertEqual(len(owner.displayed), 2, 'real page lost its UI batch hook')
        self.assertIn('转账进度', owner.displayed[0])
        self.assertIn('转账完成：总1', owner.displayed[-1])
        self.assertEqual(owner._progress_refresh_batch_depth, 0)


if __name__ == '__main__':
    unittest.main()
