"""UI resource handoff and failed thread startup; all HTTP stays anonymous."""
import json
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

import requests

from exchange_app_batch import ExchangeAppBatchMixin
from exchange_app_config import ExchangeAppConfigMixin
from exchange_controller import ExchangeController
from linux_exchange.runtime import Value
from page_onchain_base import OnchainTransferPageBase
import shared_utils as ui


class _BalanceOwner(ExchangeAppBatchMixin, ExchangeAppConfigMixin, ExchangeController):
    def __init__(self):
        self.client = None
        self.root = self
        self._closing = False
        self._managed_threads_lock = threading.RLock()
        self._managed_threads = set()
        self._ui_bridge_lock = threading.RLock()
        self._ui_bridge_started = True
        self._ui_main_thread_id = threading.get_ident()
        self.rate_limit_wait_var = Value('10')
        self.api_key_var = Value('fixture-key')
        self.api_secret_var = Value('fixture-secret')
        self.single_account_balances_var = Value('')
        self.started = []

    def _get_exchange_proxy_url(self):
        return ''

    def _exchange_proxy_route_text(self):
        return 'anonymous-direct'

    def winfo_exists(self):
        return True

    def _start_managed_thread(self, *args, **kwargs):
        thread = super()._start_managed_thread(*args, **kwargs)
        self.started.append(thread)
        return thread

    def wait(self):
        for thread in self.started:
            thread.join(5)
            if thread.is_alive():
                raise AssertionError('anonymous balance worker did not finish')


class _Session(requests.Session):
    created = []

    def __init__(self):
        super().__init__()
        self.close_calls = 0
        self.created.append(self)

    def close(self):
        self.close_calls += 1
        super().close()

    def send(self, request, **_kwargs):
        path = urlsplit(request.url).path
        if path.endswith('/time'):
            data = {'serverTime': int(time.time() * 1000)}
        elif path == '/api/v3/account':
            data = {'balances': [{'asset': 'USDT', 'free': '1.25', 'locked': '0'}]}
        elif path in {'/sapi/v1/asset/get-funding-asset', '/fapi/v2/balance', '/dapi/v1/balance'}:
            data = []
        else:
            raise AssertionError('non-query HTTP forbidden')
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(data).encode()
        response.url = request.url
        return response


class BalanceResourceTests(unittest.TestCase):
    def setUp(self):
        _Session.created = []
        session_patch = patch('exchange_binance_client.requests.Session', _Session)
        proxy_patch = patch('system_proxy.resolve_proxy_route', return_value=('direct', {}))
        session_patch.start()
        proxy_patch.start()
        self.addCleanup(session_patch.stop)
        self.addCleanup(proxy_patch.stop)
        self.owner = _BalanceOwner()
        self.addCleanup(self.owner._clear_current_binance_client)
        self.addCleanup(ui.stop_ui_bridge, self.owner)
        self.addCleanup(self.owner.wait)

    def refresh(self):
        self.owner.refresh_balances(silent=True)
        self.owner.wait()
        return _Session.created[-1]

    def test_real_balance_query_transfers_ownership_only_when_callback_runs(self):
        first = self.refresh()
        second = self.refresh()
        self.assertIsNone(self.owner.client)
        self.assertEqual([first.close_calls, second.close_calls], [0, 0])
        ui.flush_queued_ui_renders(self.owner)
        self.assertEqual(first.close_calls, 1)
        self.assertIs(self.owner.client.session, second)
        self.assertEqual(self.owner.single_account_balances_var.get(), 'USDT 1.25')
        ui.stop_ui_bridge(self.owner)
        self.assertEqual(second.close_calls, 0)
        self.owner._clear_current_binance_client()
        self.assertEqual(second.close_calls, 1)

    def test_closing_discards_all_queued_clients_once(self):
        for _ in range(20):
            self.refresh()
        self.owner._closing = True
        ui.stop_ui_bridge(self.owner)
        ui.stop_ui_bridge(self.owner)
        self.assertEqual([session.close_calls for session in _Session.created], [1] * 20)
        self.assertIsNone(self.owner.client)

    def test_close_between_worker_check_and_controller_dispatch_closes_client(self):
        dispatch = self.owner._dispatch_ui
        def close_then_dispatch(callback, **kwargs):
            self.owner._closing = True
            dispatch(callback, **kwargs)
        with patch.object(self.owner, '_dispatch_ui', side_effect=close_then_dispatch):
            session = self.refresh()
        self.assertEqual(session.close_calls, 1)
        self.assertIsNone(self.owner.client)

    def test_callback_failure_before_adoption_closes_unowned_client(self):
        session = self.refresh()
        with patch.object(self.owner, '_replace_current_binance_client', side_effect=ValueError('fixture adoption failure')), \
                self.assertLogs(ui.logger, level='ERROR'):
            ui.flush_queued_ui_renders(self.owner)
        self.assertEqual(session.close_calls, 1)
        self.assertIsNone(self.owner.client)

    def test_callback_failure_after_adoption_keeps_app_owned_client_open(self):
        session = self.refresh()
        with patch.object(self.owner.single_account_balances_var, 'set', side_effect=ValueError('fixture display failure')), \
                self.assertLogs(ui.logger, level='ERROR'):
            ui.flush_queued_ui_renders(self.owner)
        ui.stop_ui_bridge(self.owner)
        self.assertIs(self.owner.client.session, session)
        self.assertEqual(session.close_calls, 0)
        self.owner._clear_current_binance_client()
        self.assertEqual(session.close_calls, 1)


class UIResourceQueueTests(unittest.TestCase):
    def owner(self):
        root = SimpleNamespace(_closing=False, after=Mock(return_value='fixture-timer'), after_cancel=Mock(), winfo_exists=lambda: True)
        return SimpleNamespace(root=root, _closing=False, _ui_bridge_started=True,
                               _ui_bridge_lock=threading.RLock(), _ui_main_thread_id=threading.get_ident())

    def test_discard_during_ready_batch_keeps_other_callbacks_in_order(self):
        owner = self.owner()
        events = []
        def stop():
            events.append('first')
            ui.stop_ui_bridge(owner)
        ui.queue_ui_render(owner, stop)
        ui.queue_ui_render(owner, lambda: events.append('resource-used'), on_discard=lambda: events.append('discarded'))
        ui.queue_ui_render(owner, lambda: events.append('last'))
        ui.flush_queued_ui_renders(owner)
        self.assertEqual(events, ['first', 'discarded', 'last'])

    def test_stopped_queue_rejects_late_producer_and_can_restart_explicitly(self):
        owner = self.owner()
        entered, release = threading.Event(), threading.Event()
        callback, discard = Mock(), Mock()
        original = ui._ui_shutdown_requested
        def check(candidate):
            result = original(candidate)
            entered.set()
            self.assertTrue(release.wait(5))
            return result
        with patch.object(ui, '_ui_shutdown_requested', side_effect=check):
            producer = threading.Thread(target=ui.queue_ui_render, args=(owner, callback), kwargs={'on_discard': discard})
            producer.start()
            try:
                self.assertTrue(entered.wait(5))
                ui.stop_ui_bridge(owner)
            finally:
                release.set()
                producer.join(5)
        self.assertFalse(producer.is_alive())
        callback.assert_not_called()
        discard.assert_called_once_with()
        self.assertEqual(owner._ui_render_callbacks, [])
        ui.start_ui_bridge(owner)
        ui.queue_ui_render(owner, callback, on_discard=discard)
        ui.flush_queued_ui_renders(owner)
        callback.assert_called_once_with()
        discard.assert_called_once_with()
        ui.stop_ui_bridge(owner)

    def test_cleanup_failure_does_not_skip_later_cleanup_or_hold_queue_lock(self):
        owner = self.owner()
        bad = Mock(side_effect=ValueError('fixture cleanup failure'))
        events = []
        def cleanup():
            events.append('outer')
            ui.queue_ui_render(owner, Mock(), on_discard=lambda: events.append('nested'))
        ui.queue_ui_render(owner, Mock(), on_discard=bad)
        ui.queue_ui_render(owner, Mock(), on_discard=cleanup)
        with self.assertLogs(ui.logger, level='ERROR'):
            ui.stop_ui_bridge(owner)
        bad.assert_called_once_with()
        self.assertEqual(events, ['outer', 'nested'])

    def test_failed_execution_is_not_mistaken_for_discard_after_callback_entry(self):
        owner = self.owner()
        callback = Mock(side_effect=ValueError('fixture callback failure'))
        discard = Mock()
        ui.queue_ui_render(owner, callback, on_discard=discard)
        with self.assertLogs(ui.logger, level='ERROR'):
            ui.flush_queued_ui_renders(owner)
        ui.stop_ui_bridge(owner)
        callback.assert_called_once_with()
        discard.assert_not_called()

    def test_batch_scope_failure_discards_resources_that_never_started(self):
        owner = self.owner()
        owner._ui_render_batch = Mock(side_effect=ValueError('fixture batch entry failure'))
        callback, discard = Mock(), Mock()
        ui.queue_ui_render(owner, callback, on_discard=discard)
        with self.assertRaisesRegex(ValueError, 'fixture batch entry failure'):
            ui.flush_queued_ui_renders(owner)
        callback.assert_not_called()
        discard.assert_called_once_with()
        ui.stop_ui_bridge(owner)
        discard.assert_called_once_with()


class ManagedThreadStartTests(unittest.TestCase):
    def test_failed_starts_release_registry_and_later_start_still_runs(self):
        for name, start in (('exchange', ExchangeController._start_managed_thread),
                            ('onchain', OnchainTransferPageBase._start_managed_thread)):
            with self.subTest(name=name):
                owner = SimpleNamespace(_managed_threads_lock=threading.RLock(), _managed_threads=set(), client=Mock())
                target = Mock()
                with patch('threading.Thread.start', side_effect=RuntimeError('fixture thread start refusal')):
                    for _ in range(20):
                        with self.assertRaisesRegex(RuntimeError, 'fixture thread start refusal'):
                            start(owner, target)
                target.assert_not_called()
                self.assertEqual(owner._managed_threads, set())
                thread = start(owner, target)
                thread.join(5)
                self.assertFalse(thread.is_alive())
                target.assert_called_once_with()
                self.assertEqual(owner._managed_threads, set())
                if name == 'onchain':
                    owner.client.release_current_thread_rpc_session.assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
