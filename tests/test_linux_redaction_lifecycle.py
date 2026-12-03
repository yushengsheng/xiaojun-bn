"""Exercise authenticated cache cleanup with real encrypted, isolated services."""
from pathlib import Path
import subprocess
import sys
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = r'''
from contextlib import ExitStack
import gc
import inspect
import logging
from pathlib import Path
import re
import socket
import sys
import tempfile
import threading
import weakref
from unittest.mock import patch

def forbid_network(*args, **kwargs):
    raise AssertionError('anonymous service test forbids network')
socket.socket.connect = forbid_network

from linux_exchange.worker import Service

with tempfile.TemporaryDirectory(prefix='redaction-lifecycle-') as temporary, ExitStack() as cleanup:
    cleanup.callback(logging.shutdown)
    folder = Path(temporary)
    token = folder / 'setup-token'
    token.write_text('anonymous-initialization-code')
    service = Service(folder / 'data', token)
    password = 'anonymous-test-password'

    def login(index):
        session = service.dispatch(dict(method='login', payload=dict(
            password=password, setup_token='anonymous-initialization-code', peer='login-' + str(index))))
        def call(method, **payload):
            payload.setdefault('peer', 'request-' + str(index))
            return service.dispatch(dict(method=method, payload=payload, **session))
        key, secret = 'anonymous-key-%04d' % index, 'anonymous-secret-%04d' % index
        call('accounts', accounts=[dict(api_key=key, api_secret=secret, network='BSC')])
        assert service.redact(key + ' ' + secret) == '*** ***'
        return call, key, secret

    if sys.argv[1] == 'repeated-lock':
        references = []
        previous = None
        for index in range(12):
            call, key, secret = login(index)
            if previous is not None:
                assert previous not in service._redact_pattern.pattern
            references.append(weakref.ref(service.runtime))
            call('lock', password=password, confirmed=True)
            assert service.runtime is None
            assert not service.lock.is_unlocked()
            assert not service.sessions
            assert (service._redact_runtime, service._redact_accounts, service._redact_pattern) == (None, None, None)
            gc.collect()
            assert all(reference() is None for reference in references)
            service.add_log('anonymous locked event', persist=False)
            assert service.logs[-1]['text'] == 'anonymous locked event'
            previous = key
        print('12 authenticated lock cycles: no retained runtime or Service cache')
    elif sys.argv[1] == 'concurrent-mask-lock':
        for index, pause_kind in enumerate(('sub', 'compile')):
            call, key, secret = login(index)
            runtime_ref = weakref.ref(service.runtime)
            paused, release, clearing, cleared = (threading.Event() for _ in range(4))
            messages, errors = [], []
            original_clear = service._clear_redaction_cache
            original_compile = re.compile
            lines, first_line = inspect.getsourcelines(Service.redact)
            sub_line = first_line + next(i for i, line in enumerate(lines) if '.sub(' in line)

            def wait_for_release():
                paused.set()
                if not release.wait(10):
                    raise AssertionError('redaction release timed out')

            def trace(frame, event, argument):
                if frame.f_code is Service.redact.__code__ and event == 'line' and frame.f_lineno == sub_line:
                    wait_for_release()
                return trace

            def compile_pattern(pattern, *args, **kwargs):
                if isinstance(pattern, str) and re.escape(key) in pattern:
                    wait_for_release()
                return original_compile(pattern, *args, **kwargs)

            def observe_clear():
                clearing.set()
                original_clear()
                cleared.set()

            def mask():
                try:
                    if pause_kind == 'sub':
                        sys.settrace(trace)
                    messages.append(service.redact(key + ' ' + secret))
                except Exception as error:
                    errors.append(type(error).__name__)
                finally:
                    sys.settrace(None)

            def close():
                try:
                    call('lock', password=password, confirmed=True)
                except Exception as error:
                    errors.append(type(error).__name__)

            if pause_kind == 'compile':
                service._clear_redaction_cache()
            compilation = patch.object(re, 'compile', side_effect=compile_pattern) if pause_kind == 'compile' else patch.object(re, 'compile', wraps=original_compile)
            masker, closer = threading.Thread(target=mask), threading.Thread(target=close)
            blocked = False
            with compilation, patch.object(service, '_clear_redaction_cache', side_effect=observe_clear):
                try:
                    masker.start()
                    assert paused.wait(5), 'redaction did not reach pause point'
                    closer.start()
                    assert clearing.wait(5), 'authenticated lock did not reach cache cleanup'
                    blocked = not cleared.wait(0.05)
                finally:
                    release.set()
                    masker.join(timeout=5)
                    if closer.ident is not None:
                        closer.join(timeout=5)
            assert blocked, 'cache cleanup overtook an in-flight redaction'
            assert not masker.is_alive() and not closer.is_alive()
            assert not errors, errors
            assert messages == ['*** ***']
            assert service.runtime is None
            assert (service._redact_runtime, service._redact_accounts, service._redact_pattern) == (None, None, None)
            gc.collect()
            assert runtime_ref() is None
            assert service.redact('anonymous after lock') == 'anonymous after lock'
        print('concurrent substitution and compilation finish before successful lock clears the cache')
    elif sys.argv[1] == 'failure-and-destroy':
        call, key, secret = login(0)
        runtime = service.runtime
        cache = (service._redact_runtime, service._redact_accounts, service._redact_pattern)
        for method in ('lock', 'destroy_accounts'):
            target = 'close_idle' if method == 'lock' else 'destroy_all_exchange_accounts'
            with patch.object(runtime, target, side_effect=OSError('anonymous close failure')):
                try:
                    call(method, password=password, confirmed=True)
                except OSError:
                    pass
                else:
                    raise AssertionError('expected failure')
            assert service.runtime is runtime and service.sessions and service.lock.is_unlocked()
            assert (service._redact_runtime, service._redact_accounts, service._redact_pattern) == cache
            assert service.redact(key + ' ' + secret) == '*** ***'
        runtime._batch_task_active = True
        try:
            call('lock', password=password, confirmed=True)
        except ValueError:
            pass
        else:
            raise AssertionError('running task was not protected')
        assert service.redact(key + ' ' + secret) == '*** ***'
        assert service._redact_runtime is runtime
        runtime._batch_task_active = False
        call('destroy_accounts', password=password, confirmed=True)
        assert service.runtime is runtime and not runtime.accounts
        assert (service._redact_runtime, service._redact_accounts, service._redact_pattern) == (None, None, None)
        service.add_log('anonymous post-destroy event', persist=False)
        assert service.logs[-1]['text'] == 'anonymous post-destroy event'
        call('lock', password=password, confirmed=True)
        assert service.runtime is None
        print('failed close/destroy and active tasks preserve masking; successful destroy clears credential cache')
    else:
        raise AssertionError('unknown fixture')
'''


class LinuxRedactionLifecycleTests(unittest.TestCase):
    def run_case(self, name):
        result = subprocess.run([sys.executable, '-B', '-c', SCRIPT, name], cwd=ROOT,
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_repeated_authenticated_locks_release_old_runtime_and_rebuild_cache(self):
        self.run_case('repeated-lock')

    def test_failed_lifecycle_and_active_tasks_preserve_redaction_until_success(self):
        self.run_case('failure-and-destroy')

    def test_concurrent_masking_and_compilation_cannot_outlive_successful_cache_cleanup(self):
        self.run_case('concurrent-mask-lock')


if __name__ == '__main__':
    unittest.main()
