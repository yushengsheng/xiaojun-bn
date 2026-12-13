"""Presentation batching uses real Tcl variables; no credentials or network calls."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gc
from types import SimpleNamespace
import threading
import tkinter as tk
import unittest
import weakref
from unittest.mock import Mock, patch

import exchange_app_accounts as accounts_module
from exchange_app_accounts import ExchangeAppAccountsMixin
from page_onchain import OnchainTransferPage
from page_onchain_base import OnchainTransferPageBase
import shared_utils as ui


class AccountView(ExchangeAppAccountsMixin):
    def __init__(self):
        self.interpreter = tk.Tcl()
        self.accounts = []
        self._account_tree_row_to_account = {}
        self.account_tree = Mock()
        self.account_tree.insert.side_effect = lambda *a, **kw: f'row-{len(self.accounts)}'
        self.acc_network_var = tk.StringVar(self.interpreter, 'BSC')
        self.btn_toggle_select_accounts = Mock()
        self._loading_accounts = False
        self._schedule_accounts_save = Mock()
        self._exchange_interaction = SimpleNamespace(showinfo=Mock(), showerror=Mock(), showwarning=Mock())
        self._focus_account_list_for_paste = Mock()
        self._refresh_account_list_hint = Mock()

    @contextmanager
    def variables(self):
        string_var, bool_var = tk.StringVar, tk.BooleanVar
        with patch.object(accounts_module.tk, 'StringVar', side_effect=lambda **kw: string_var(self.interpreter, **kw)), \
                patch.object(accounts_module.tk, 'BooleanVar', side_effect=lambda **kw: bool_var(self.interpreter, **kw)):
            yield

    def append(self, index, *, selected=True):
        return self._append_account_row(f'fixture-{index}', 'fixture-secret', '', 'BSC', selected=selected)


class AccountBatchTests(unittest.TestCase):
    def test_append_does_not_repaint_existing_rows_and_delete_releases_own_traces(self):
        owner = AccountView()
        with owner.variables():
            removed = owner.append(0)
            owner.account_tree.item.reset_mock()
            owner._import_accounts_from_text('fixture-1|value\nfixture-2|value', '测试')
            owner._import_accounts_from_text('fixture-2|duplicate', '测试')
        owner.account_tree.item.assert_not_called()
        reference = weakref.ref(removed["selected_var"])
        extra = removed["network_var"].trace_add("write", lambda *_: None)
        owner._exchange_interaction.askyesno = Mock(return_value=False)
        self.assertEqual(owner._delete_accounts([removed]), 0)
        self.assertEqual(len(reference().trace_info()), 1)
        self.assertEqual(owner._delete_accounts([removed, removed], require_confirm=False), 1)
        self.assertEqual(removed["network_var"].trace_info(), [(("write",), extra)])
        self.assertFalse(removed["bnb_topup_var"].trace_info())
        self.assertFalse(reference().trace_info())
        self.assertEqual([a["index_var"].get() for a in owner.accounts], ["1", "2"])
        self.assertEqual(owner._delete_accounts([removed], require_confirm=False), 0)
        del removed
        gc.collect()
        self.assertIsNone(reference())
        owner.account_tree.item.reset_mock()
        owner.accounts[0]["selected_var"].set(False)
        owner.account_tree.item.assert_called_once()

    def test_clear_accounts_releases_all_row_callbacks(self):
        owner = AccountView()
        owner._cancel_after_token = owner.clipboard_clear = Mock()
        owner.total_asset_results = {}
        with owner.variables():
            references = [weakref.ref(owner.append(i)["network_var"]) for i in range(32)]
        owner._clear_exchange_account_ui_state()
        gc.collect()
        self.assertTrue(all(ref() is None for ref in references))
        self.assertFalse(owner._account_tree_row_to_account)

    def test_import_preserves_order_deduplication_networks_and_selection(self):
        owner = AccountView()
        with owner.variables():
            first = owner.append(0, selected=False)
            owner.btn_toggle_select_accounts.reset_mock()
            self.assertEqual(owner._import_accounts_from_text(
                'fixture-0|ignored\nnew-a|secret-a||eth\nnew-b|secret-b\nnew-a|ignored', '测试'), 2)
        self.assertIs(owner.accounts[0], first)
        self.assertEqual([a['api_key'] for a in owner.accounts], ['fixture-0', 'new-a', 'new-b'])
        self.assertEqual([a['network'] for a in owner.accounts], ['BSC', 'ETH', 'BSC'])
        self.assertEqual([a['selected_var'].get() for a in owner.accounts], [False, True, True])
        self.assertEqual([a['index_var'].get() for a in owner.accounts], ['1', '2', '3'])
        self.assertEqual(owner._exchange_interaction.showinfo.call_args.args,
                         ('成功', '从测试导入账号数量：2\n已跳过重复 API：2'))
        self.assertEqual(owner.btn_toggle_select_accounts.config.call_count, 1)
        self.assertEqual(owner._schedule_accounts_save.call_count, 3)

    def test_load_and_bulk_selection_refresh_header_once(self):
        owner = AccountView()
        owner.account_store = SimpleNamespace(
            accounts=[SimpleNamespace(api_key=f'fixture-{i}', api_secret='secret', address='', network='BSC')
                      for i in range(80)], load=Mock(), last_load_notice='', file_path='fixture.json')
        with owner.variables():
            owner._load_accounts()
        self.assertFalse(owner._loading_accounts)
        self.assertEqual(owner.btn_toggle_select_accounts.config.call_count, 1)
        self.assertEqual(owner._schedule_accounts_save.call_count, 0)
        for method, expected in ((owner.deselect_all_accounts, False), (owner.select_all_accounts, True),
                                 (owner.toggle_select_all_accounts, False), (owner.toggle_select_all_accounts, True)):
            owner.btn_toggle_select_accounts.reset_mock()
            owner.account_tree.item.reset_mock()
            method()
            self.assertEqual([a['selected_var'].get() for a in owner.accounts], [expected] * 80)
            self.assertEqual(owner.btn_toggle_select_accounts.config.call_count, 1)
            self.assertEqual(owner.account_tree.item.call_count, 80)
            self.assertEqual(owner.btn_toggle_select_accounts.config.call_args.kwargs['text'],
                             '取消全选' if expected else '全选')
        owner.accounts[0]['selected_var'].set(False)
        self.assertEqual(owner.btn_toggle_select_accounts.config.call_args.kwargs['text'], '全选')

    def test_bulk_exception_releases_deferred_header_refresh(self):
        owner = AccountView()
        with owner.variables():
            owner.append(0)
        variable = owner.accounts[0]['selected_var']
        setter = variable.set
        with patch.object(variable, 'set', side_effect=RuntimeError('fixture selection failure')):
            with self.assertRaisesRegex(RuntimeError, 'fixture selection failure'):
                owner.deselect_all_accounts()
        owner.btn_toggle_select_accounts.reset_mock()
        setter(False)
        owner.btn_toggle_select_accounts.config.assert_called_once_with(text='全选')

    def test_empty_selection_header_is_unchanged(self):
        owner = AccountView()
        owner.toggle_select_all_accounts()
        owner.btn_toggle_select_accounts.config.assert_called_once_with(text='全选')


    def test_duplicate_only_import_keeps_existing_accounts(self):
        owner = AccountView()
        with owner.variables():
            original = owner.append(0, selected=False)
            owner._schedule_accounts_save.reset_mock()
            self.assertEqual(owner._import_accounts_from_text('fixture-0|ignored', '测试'), 0)
        self.assertEqual(owner.accounts, [original])
        self.assertFalse(original['selected_var'].get())
        owner._schedule_accounts_save.assert_not_called()
        self.assertEqual(owner._exchange_interaction.showinfo.call_args.args[0], '提示')

    def test_selection_reads_grow_linearly_without_a_cached_count(self):
        for size in (40, 160):
            owner = AccountView()
            owner.account_tree = None
            get = tk.BooleanVar.get
            reads = []
            with owner.variables(), patch.object(tk.BooleanVar, 'get', lambda var: (reads.append(1), get(var))[1]):
                owner._import_accounts_from_text('\n'.join(f'fixture-{i}|secret' for i in range(size)), '测试')
                self.assertLessEqual(len(reads), size * 2)
                reads.clear()
                owner.select_all_accounts()
                self.assertLessEqual(len(reads), size * 2)
                reads.clear()
                owner.deselect_all_accounts()
                self.assertLessEqual(len(reads), size * 2)

    def test_nested_refresh_scope_updates_only_after_outer_exit(self):
        owner = AccountView()
        with owner.variables(), owner._batch_account_selection_refresh():
            owner.append(0)
            with owner._batch_account_selection_refresh():
                owner.append(1)
            owner.btn_toggle_select_accounts.config.assert_not_called()
        owner.btn_toggle_select_accounts.config.assert_called_once_with(text='取消全选')


class OnchainTableTests(unittest.TestCase):
    def page(self, mode):
        page = OnchainTransferPage.__new__(OnchainTransferPage)
        interpreter = tk.Tcl()
        page.tree = Mock()
        page.tree.get_children.return_value = ()
        page._apply_import_target_view = page.log = Mock()
        page.mode_var = tk.StringVar(interpreter, mode)
        page.source_credential_var = tk.StringVar(interpreter, "fixture-source")
        page.target_address_var = tk.StringVar(interpreter, "target-a")
        page.client = SimpleNamespace(validate_evm_address=Mock(side_effect=lambda raw, _: raw.upper()))
        page.store = SimpleNamespace(
            multi_to_multi_pairs=[SimpleNamespace(source="fixture-source", target="target-a")],
            one_to_many_addresses=["target-a", "target-b"],
            many_to_one_sources=["fixture-source", "fixture-other"],
        )
        page.m2m_import_drafts = [dict(target="draft-target")]
        page.checked_row_keys = set()
        for name in ("source_balance_cache", "target_balance_cache", "row_status", "row_status_context",
                     "row_status_text_map", "query_row_status", "query_row_status_context",
                     "row_recovery_status", "row_recovery_context", "row_recovery_text_map"):
            setattr(page, name, {})
        return page

    def test_refresh_and_row_edits_share_columns_and_selection_preserves_drafts(self):
        for mode in (OnchainTransferPage.MODE_M2M, OnchainTransferPage.MODE_1M, OnchainTransferPage.MODE_M1):
            with self.subTest(mode=mode):
                page = self.page(mode)
                keys = page._active_row_keys()
                page.row_status[keys[0]] = "success"
                page.query_row_status[keys[0]] = "failed"
                page.row_recovery_status[keys[0]] = "submitted"
                page._refresh_tree()
                first = page.tree.insert.call_args_list[0].kwargs
                self.assertEqual(first["values"][3:6], ("target-a", "❌", "确认中"))
                self.assertNotIn("fixture-source", first["values"])
                page._update_row_view(keys[0])
                page.tree.item.assert_called_once_with(first["iid"], values=first["values"], tags=("st_failed",))
                page.tree.reset_mock()
                for checked in (True, False):
                    page.toggle_check_all()
                    self.assertEqual(page.checked_row_keys, set(keys) if checked else set())
                    self.assertEqual(page.checked_m2m_draft_rows, {0} if checked and mode == page.MODE_M2M else set())
                    self.assertEqual(page.tree.set.call_count, 2)
                    self.assertTrue(all(c.args[1:] == ("checked", "✓" if checked else "")
                                        for c in page.tree.set.call_args_list))
                    page.tree.delete.assert_not_called()
                    page.tree.insert.assert_not_called()
                    page.tree.reset_mock()

    def test_status_context_is_local_to_one_render(self):
        for mode in (OnchainTransferPage.MODE_M1, OnchainTransferPage.MODE_1M):
            with self.subTest(mode=mode):
                page = self.page(mode)
                keys = page._active_row_keys()
                context = "TARGET-A" if mode == page.MODE_M1 else "fixture-source"
                page.query_row_status = dict.fromkeys(keys, "failed")
                page.row_status_text_map = dict.fromkeys(keys, "custom")
                page.row_recovery_text_map = dict.fromkeys(keys, "recovery")
                for mapping in (page.query_row_status_context, page.row_status_context, page.row_recovery_context):
                    mapping.update(dict.fromkeys(keys, context))
                page._refresh_tree()
                self.assertEqual(page.tree.insert.call_args.kwargs["values"][4:6], ("custom", "recovery"))
                if mode == page.MODE_M1:
                    page.client.validate_evm_address.assert_called_once()
                    page.target_address_var.set("target-b")
                else:
                    page.source_credential_var.set("fixture-other")
                page._update_rows_view(keys)
                self.assertEqual(page.tree.item.call_count, len(keys))
                for row in page.tree.item.call_args_list:
                    self.assertEqual(row.kwargs["values"][4:6], ("-", "-"))
                    self.assertEqual(row.kwargs["tags"], ())


class TextView:
    def __init__(self, *, following=True):
        self.text = ''
        self.state = 'disabled'
        self.calls = Counter()
        self.following = following
        self.restored = []
        self.highlights = []
        self.thread_ids = []

    def _record(self, name):
        self.calls[name] += 1
        self.thread_ids.append(threading.get_ident())

    def winfo_class(self):
        self._record('class')
        return 'Text'

    def yview(self, *args):
        self._record('view')
        if args:
            self.restored.append(args[0])
        return (0.0, 1.0 if self.following else 0.5)

    def index(self, name):
        self._record('index')
        return '2.0' if name == '@0,0' else f'{self.text.count(chr(10)) + 1}.0'

    def configure(self, *, state):
        self._record('configure')
        self.state = state

    def tag_configure(self, *a, **kw):
        self._record('tag_configure')

    def tag_raise(self, *a):
        pass

    def tag_add(self, *args):
        self.highlights.append(args)

    def insert(self, _index, text):
        self._record('insert')
        self.text += text

    def delete(self, start, end):
        self._record('delete')
        self.text = ''.join(self.text.splitlines(keepends=True)[int(end.split('.')[0]) - 1:])

    def see(self, _index):
        self._record('see')


class LogView:
    log = OnchainTransferPageBase.log
    _is_problem_log_text = staticmethod(OnchainTransferPageBase._is_problem_log_text)
    _append_error_log_row = OnchainTransferPageBase._append_error_log_row

    def __init__(self):
        self.root = SimpleNamespace(after=Mock(return_value='timer'), after_cancel=Mock())
        self.log_tree = self.log_text = TextView()
        self.error_log_tree = self.error_log_text = TextView()
        self._closing = False
        ui.start_ui_bridge(self, root=self.root)


class LogBatchTests(unittest.TestCase):
    def test_two_log_destinations_are_separate_and_batched(self):
        owner = LogView()
        with patch('page_onchain_base.log_onchain_message') as disk:
            for i in range(650):
                owner.log(f'账号 #{i} RPC 错误 金额=1 USDT')
        self.assertEqual(disk.call_count, 650)
        self.assertEqual(owner.error_log_text.text, '')
        ui.flush_queued_ui_renders(owner)
        ui.flush_queued_log_rows(owner, owner.log_text)
        for widget in (owner.log_text, owner.error_log_text):
            self.assertEqual(len(widget.text.splitlines()), ui.LOG_MAX_ROWS)
            self.assertIn('账号 #649', widget.text)
            self.assertNotIn('账号 #0 ', widget.text)
            self.assertEqual(widget.calls['configure'], 2)
            self.assertEqual(widget.state, 'disabled')
            self.assertTrue(widget.highlights)
        owner.log('普通记录')
        ui._run_ui_bridge_tick(owner)
        self.assertIn('普通记录', owner.log_text.text)
        self.assertNotIn('普通记录', owner.error_log_text.text)
        ui.stop_ui_bridge(owner)

    def test_background_log_does_not_touch_widgets_and_keeps_thread_order(self):
        owner = LogView()
        main = threading.get_ident()
        owner.log_text.thread_ids.clear()
        owner.error_log_text.thread_ids.clear()
        def emit(worker):
            for i in range(25):
                owner.log(f'RPC 错误 worker={worker} item={i}')
        with patch('page_onchain_base.log_onchain_message'), ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(emit, range(4)))
        self.assertFalse(owner.log_text.thread_ids)
        self.assertFalse(owner.error_log_text.thread_ids)
        ui._run_ui_bridge_tick(owner)
        for widget in (owner.log_text, owner.error_log_text):
            self.assertEqual(set(widget.thread_ids), {main})
            self.assertEqual(len(widget.text.splitlines()), 100)
            for worker in range(4):
                self.assertEqual([int(row.rsplit('item=', 1)[1]) for row in widget.text.splitlines()
                                  if f'worker={worker} ' in row], list(range(25)))
        ui.stop_ui_bridge(owner)

    def test_history_scroll_redaction_and_explicit_flush_are_preserved(self):
        owner = LogView()
        widget = owner.error_log_text
        widget.following = False
        widget.text = ''.join(f'old-{i}\n' for i in range(ui.LOG_MAX_ROWS))
        with patch('page_onchain_base.log_onchain_message'):
            owner.log('RPC 错误 private_key=' + 'a' * 64)
        ui.flush_queued_ui_renders(owner)
        ui.flush_queued_log_rows(owner, owner.log_text)
        self.assertNotIn('a' * 64, widget.text)
        self.assertEqual(len(widget.text.splitlines()), ui.LOG_MAX_ROWS)
        self.assertEqual(widget.restored[-1], '1.0')
        self.assertEqual(widget.calls['see'], 0)
        ui.stop_ui_bridge(owner)

    def test_no_bridge_fallback_and_shutdown_are_preserved(self):
        widget = TextView()
        owner = SimpleNamespace(root=None, _closing=False)
        ui.queue_log_row(owner, widget, 'first')
        self.assertIn('first', widget.text)
        owner = LogView()
        with patch('page_onchain_base.log_onchain_message'):
            owner.log('RPC 错误 pending')
        ui.stop_ui_bridge(owner)
        ui.flush_queued_ui_renders(owner)
        ui.flush_queued_log_rows(owner, owner.log_text)
        self.assertEqual(owner.log_text.text, '')
        self.assertEqual(owner.error_log_text.text, '')
        owner._closing = True
        with patch('page_onchain_base.log_onchain_message') as disk:
            owner.log('RPC 错误 after-close')
        disk.assert_called_once()
        self.assertEqual(owner.log_text.text, '')
        self.assertEqual(owner.error_log_text.text, '')


    def test_multiline_and_problem_classification_keep_existing_content(self):
        owner = LogView()
        messages = ['普通记录', '完成，失败 0', 'RPC 错误 金额=2 USDT\n第二行', '失败：最终失败']
        with patch('page_onchain_base.log_onchain_message') as disk:
            for message in messages:
                owner.log(message)
        ui._run_ui_bridge_tick(owner)
        self.assertEqual([call.args[0] for call in disk.call_args_list], messages)
        self.assertNotIn('失败 0', owner.error_log_text.text)
        self.assertIn('RPC 错误 金额=2 USDT\n第二行\n', owner.error_log_text.text)
        self.assertIn('失败：最终失败', owner.error_log_text.text)
        self.assertEqual(len(owner.error_log_text.text.splitlines()), 3)
        ui.stop_ui_bridge(owner)

    def test_secondary_widget_failure_does_not_stop_the_bridge(self):
        owner = LogView()
        with patch('page_onchain_base.log_onchain_message'):
            owner.log('RPC 错误')
        with patch.object(owner.error_log_text, 'insert', side_effect=RuntimeError('fixture closed widget')), \
                self.assertLogs(ui.logger, level='ERROR'):
            ui._run_ui_bridge_tick(owner)
        self.assertIn('RPC 错误', owner.log_text.text)
        self.assertEqual(owner.error_log_text.state, 'disabled')
        self.assertTrue(owner._ui_bridge_started)
        self.assertEqual(owner._ui_bridge_token, 'timer')
        ui.stop_ui_bridge(owner)


class UIBridgeContractTests(unittest.TestCase):
    def test_phase_order_keyed_replacement_and_fifo_are_preserved(self):
        owner = LogView()
        events = []
        with patch.object(ui.time, 'monotonic', return_value=100):
            ui.schedule_ui_callback(owner, 'status', lambda: events.append('superseded'), delay_ms=1)
            ui.schedule_ui_callback(owner, 'status', lambda: events.append('latest'), delay_ms=1)
        ui.queue_ui_render(owner, lambda: events.append('first'), batch_size=999, delay_ms=999)
        ui.queue_ui_render(owner, lambda: events.append('second'))
        ui.queue_log_row(owner, owner.log_text, 'last')
        with patch.object(ui.time, 'monotonic', return_value=101), \
                patch.object(ui, 'append_log_rows', side_effect=lambda *a, **kw: events.append('logs')):
            ui._run_ui_bridge_tick(owner)
        self.assertEqual(events, ['latest', 'first', 'second', 'logs'])
        self.assertEqual(owner.root.after.call_args.args[0], ui.UI_BATCH_DELAY_MS)
        ui.stop_ui_bridge(owner)
        owner.root.after_cancel.assert_called_once_with('timer')

    def test_callbacks_queued_during_drain_wait_for_next_tick(self):
        owner = LogView()
        events = []
        def first():
            events.append('first')
            ui.queue_ui_render(owner, lambda: events.append('next'))
        ui.queue_ui_render(owner, first)
        ui.queue_ui_render(owner, lambda: events.append('second'))
        ui._run_ui_bridge_tick(owner)
        self.assertEqual(events, ['first', 'second'])
        ui._run_ui_bridge_tick(owner)
        self.assertEqual(events, ['first', 'second', 'next'])
        ui.stop_ui_bridge(owner)

    def test_callback_exception_does_not_discard_following_callbacks(self):
        owner = LogView()
        events = []
        ui.queue_ui_render(owner, Mock(side_effect=RuntimeError('fixture callback failure')))
        ui.queue_ui_render(owner, lambda: events.append('continued'))
        with self.assertLogs(ui.logger, level='ERROR'):
            ui._run_ui_bridge_tick(owner)
        self.assertEqual(events, ['continued'])
        ui.stop_ui_bridge(owner)

    def test_logs_enqueued_during_flush_are_kept_for_next_tick(self):
        owner = LogView()
        calls = []
        ui.queue_log_row(owner, owner.log_text, 'first')
        def append(widget, rows, **_kwargs):
            calls.append(list(rows))
            if rows == ['first']:
                ui.queue_log_row(owner, widget, 'next')
        with patch.object(ui, 'append_log_rows', side_effect=append):
            ui._run_ui_bridge_tick(owner)
            self.assertEqual(calls, [['first']])
            ui._run_ui_bridge_tick(owner)
        self.assertEqual(calls, [['first'], ['next']])
        ui.stop_ui_bridge(owner)

    def test_background_callbacks_still_require_main_thread_drain(self):
        owner = LogView()
        events = []
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(ui.queue_ui_render, owner, lambda: events.append(threading.get_ident())).result()
        self.assertEqual(events, [])
        ui._run_ui_bridge_tick(owner)
        self.assertEqual(events, [threading.get_ident()])
        ui.stop_ui_bridge(owner)
        ui.queue_ui_render(SimpleNamespace(root=None, _closing=False), lambda: events.append('immediate'))
        self.assertEqual(events[-1], 'immediate')


if __name__ == '__main__':
    unittest.main()
