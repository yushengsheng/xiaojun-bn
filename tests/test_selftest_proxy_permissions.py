"""Only proven local-bind restrictions may skip an offline proxy launch check."""
from __future__ import annotations

import errno
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
from contextlib import ExitStack

from exchange_proxy_runtime import ExchangeProxyRuntime, ProxyBindPermissionError
from exchange_selftest import _is_proxy_bind_permission_error
import exchange_selftest


class ProxySelftestPermissionTests(unittest.TestCase):
    def test_selftest_entry_uses_typed_permission_and_frozen_failure_rules(self):
        execute_denied = RuntimeError('fixture executable failed')
        execute_denied.__cause__ = PermissionError(errno.EACCES, 'permission denied', 'fixture-runtime')
        bind_denied = RuntimeError('fixture local bind failed')
        bind_denied.__cause__ = ProxyBindPermissionError(errno.EACCES, 'permission denied')
        cases = ((bind_denied, False, 0), (execute_denied, False, 1), (bind_denied, True, 1))
        for error, windows_frozen, expected in cases:
            with self.subTest(error=type(error.__cause__).__name__, windows_frozen=windows_frozen), ExitStack() as stack:
                client_type = stack.enter_context(patch.object(exchange_selftest, 'EvmClient'))
                client = client_type.return_value
                client.create_wallet.return_value = SimpleNamespace(address='fixture-address', private_key='fixture-key')
                client.address_from_private_key.return_value = 'fixture-address'
                client.normalize_address.side_effect = lambda value: value
                client.validate_evm_address.return_value = 'fixture-zero'
                stack.enter_context(patch.object(exchange_selftest, '_load_onchain_page_class', return_value=(object, None)))
                stack.enter_context(patch.object(exchange_selftest, '_run_offline_business_selftest_checks'))
                stack.enter_context(patch.object(exchange_selftest.requests, 'Session'))
                stack.enter_context(patch.object(ExchangeProxyRuntime, 'find_xray_executable', return_value=Path('fixture-xray')))
                stack.enter_context(patch.object(ExchangeProxyRuntime, 'find_sing_box_executable', return_value=Path('fixture-sing-box')))
                stack.enter_context(patch.object(ExchangeProxyRuntime, 'find_hysteria_executable', return_value=Path('fixture-hysteria')))
                launch = stack.enter_context(patch.object(ExchangeProxyRuntime, 'probe_backend_launch', side_effect=error))
                console = stack.enter_context(patch.object(exchange_selftest, '_emit_selftest_console'))
                platform_os = Mock(wraps=os)
                platform_os.name = 'nt' if windows_frozen else 'posix'
                stack.enter_context(patch.object(exchange_selftest, 'os', platform_os))
                stack.enter_context(patch.object(exchange_selftest.sys, 'frozen', windows_frozen, create=True))
                self.assertEqual(exchange_selftest.run_selftest(), expected)
                launch.assert_called()
                output = '\n'.join(call.args[0] for call in console.call_args_list)
                self.assertEqual('launch=skipped-permission' in output, expected == 0)
                self.assertEqual('SELFTEST FAILED:' in output, expected == 1)

    def test_real_bind_exception_chain_is_distinguished_from_execute_permission(self):
        for dual_protocol in (False, True):
            with self.subTest(dual_protocol=dual_protocol):
                sock = MagicMock()
                sock.__enter__.return_value = sock
                sock.bind.side_effect = PermissionError(errno.EACCES, 'fixture local bind denied')
                with patch('exchange_proxy_runtime.socket.socket', return_value=sock):
                    with self.assertRaises((ProxyBindPermissionError, RuntimeError)) as caught:
                        ExchangeProxyRuntime._allocate_local_port(require_udp=dual_protocol)
                self.assertTrue(_is_proxy_bind_permission_error(caught.exception))
                self.assertEqual(sock.bind.call_count, 32 if dual_protocol else 1)

    def test_probe_wraps_a_proven_bind_restriction_without_losing_its_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = ExchangeProxyRuntime(Path(directory))
            sock = MagicMock()
            sock.__enter__.return_value = sock
            sock.bind.side_effect = PermissionError(errno.EPERM, 'fixture local bind denied')
            with patch('exchange_proxy_runtime.socket.socket', return_value=sock), \
                    patch('exchange_proxy_runtime.subprocess.Popen') as start:
                with self.assertRaises(RuntimeError) as caught:
                    runtime.probe_backend_launch('sing-box')
            self.assertTrue(_is_proxy_bind_permission_error(caught.exception))
            start.assert_not_called()

    def test_proxy_execution_permission_error_is_not_a_bind_skip(self):
        with tempfile.TemporaryDirectory() as directory:
            executable = Path(directory) / 'fixture-native-runtime'
            executable.write_bytes(b'fixture-not-executable')
            executable.chmod(0o600)
            runtime = ExchangeProxyRuntime(Path(directory))
            with patch.object(runtime, '_allocate_local_port', return_value=23080), \
                    patch.object(runtime, 'find_sing_box_executable', return_value=executable), \
                    patch('exchange_proxy_runtime.subprocess.Popen', side_effect=PermissionError(
                        errno.EACCES, 'fixture execute denied', str(executable))):
                with self.assertRaises(RuntimeError) as caught:
                    runtime.probe_backend_launch('sing-box')
            self.assertIsInstance(caught.exception.__cause__, PermissionError)
            self.assertEqual(caught.exception.__cause__.filename, str(executable))
            self.assertFalse(_is_proxy_bind_permission_error(caught.exception))

    def test_unrelated_permission_text_or_exception_is_not_a_bind_skip(self):
        for error in (PermissionError(errno.EPERM, 'operation not permitted'),
                      RuntimeError('proxy executable: permission denied')):
            with self.subTest(error=type(error).__name__):
                wrapped = RuntimeError('fixture backend failed')
                wrapped.__cause__ = error
                self.assertFalse(_is_proxy_bind_permission_error(wrapped))

    def test_cyclic_unrelated_exception_chain_is_bounded(self):
        error = RuntimeError('fixture cycle')
        error.__cause__ = error
        self.assertFalse(_is_proxy_bind_permission_error(error))
