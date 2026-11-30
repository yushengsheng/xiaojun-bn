"""Installation safety and release integrity without modifying host services."""
import argparse
from contextlib import ExitStack
import errno
import hashlib
import json
import os
from pathlib import Path
import socket
import shlex
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from linux_exchange import install
from tools import build_linux_release as packaging


class LinuxInstallTests(unittest.TestCase):
    def fixture(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return Path(directory.name)

    def test_host_injection_and_private_acme_addresses_rejected(self):
        for host in ('127.0.0.1', '10.0.0.1', '8.8.8.8;evil', 'a.example\n}', '../a.example', '::1'):
            with self.subTest(host=host), self.assertRaises(ValueError):
                install.validate_host(host)
        self.assertEqual(install.validate_host('panel.example.com'), 'panel.example.com')
        self.assertEqual(install.validate_host('127.0.0.1', True), '127.0.0.1')

    def test_installed_dependencies_are_not_upgraded_or_restarted(self):
        with patch.object(install.subprocess, 'run', return_value=argparse.Namespace(returncode=0, stdout='installed')), patch.object(install, 'run') as run:
            install.dependencies(False)
            run.assert_not_called()

    def test_install_subprocesses_have_a_bounded_deadline(self):
        with patch.object(install.subprocess, 'run') as run:
            install.run('apt-get', 'update')
        self.assertEqual(run.call_args.kwargs['timeout'], 900)

    @unittest.skipUnless(os.name == 'posix', 'Bash syntax is checked on Linux/macOS')
    def test_automatic_installer_bash_syntax_and_help(self):
        script = Path(__file__).resolve().parents[1] / 'install-linux.sh'
        subprocess.run(['bash', '-n', str(script)], check=True, timeout=10)
        result = subprocess.run(['bash', str(script), '--help'], check=True, capture_output=True, text=True, timeout=10)
        self.assertIn('--version vX.Y.Z', result.stdout)
        self.assertIn('--update', result.stdout)
        self.assertIn('--uninstall', result.stdout)

    @unittest.skipUnless(os.name == 'posix', 'Bash argument compatibility runs on Linux/macOS')
    def test_one_port_version_and_legacy_arguments_are_distinct(self):
        script = Path(__file__).resolve().parents[1] / 'install-linux.sh'
        parse = script.read_text(encoding='utf-8').split('if [[ "$EUID"')[0]
        parse += '\nprintf "%s\\n" "$action" "$version" "$credentials" ${args[@]+"${args[@]}"}\n'
        cases = [
            ([], ['auto', '', '0']),
            (['27483'], ['auto', '', '0', '--port', '27483']),
            (['27483', '--version', 'v1.1.90'], ['auto', 'v1.1.90', '0', '--port', '27483']),
            (['--version', 'v1.1.90', '--port', '27483'], ['auto', 'v1.1.90', '0', '--port', '27483']),
            (['panel.example.com', '27483', 'fixture-password'], ['auto', '', '1', '--host', 'panel.example.com', '--port', '27483']),
            (['panel.example.com', '27483', ''], ['auto', '', '1', '--host', 'panel.example.com', '--port', '27483']),
            (['--update'], ['update', '', '0']),
            (['--update', '--version', 'v1.1.90'], ['update', 'v1.1.90', '0']),
            (['--update', '--password', ''], ['update', '', '1']),
            (['--uninstall'], ['uninstall', '', '0']),
            (['--uninstall', '--check'], ['uninstall', '', '0', '--check']),
            (['--host', '', '--tls-cert', 'path with spaces'], ['auto', '', '0', '--host', '', '--tls-cert', 'path with spaces']),
        ]
        for arguments, expected in cases:
            with self.subTest(arguments=arguments):
                result = subprocess.run(['bash', '-c', parse, 'installer', *arguments], capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.splitlines(), expected)
        rejected = subprocess.run(['bash', '-c', parse, 'installer', '--update', '--retry-incomplete'], capture_output=True, text=True, timeout=10)
        self.assertNotEqual(rejected.returncode, 0)

    @unittest.skipUnless(os.name == 'posix', 'Bash legacy-deployment bridge runs on Linux/macOS')
    def test_new_shell_flags_work_with_old_deploy_without_new_options(self):
        script = (Path(__file__).resolve().parents[1] / 'install-linux.sh').read_text(encoding='utf-8')
        fixture = self.fixture().resolve()
        stage = fixture / 'stage'; source = stage / 'source'; package = source / 'linux_exchange'
        package.mkdir(parents=True)
        (package / '__init__.py').write_text('')
        (package / 'install.py').write_text(f'from pathlib import Path\nDATA=Path({str(fixture / "data")!r})\nCONFIG=Path({str(fixture / "config")!r})\n')
        (fixture / 'data').mkdir(); (fixture / 'config').mkdir()
        (fixture / 'data' / 'setup-token').write_text('disposable-setup-token')
        (fixture / 'config' / 'server.env').write_text('XIAOJUN_PUBLIC_ORIGIN=https://panel.example.com:27483\n')
        (package / 'deploy.py').write_text('''import argparse,json
from pathlib import Path
parser=argparse.ArgumentParser()
parser.add_argument('--source');parser.add_argument('--host');parser.add_argument('--port',type=int)
args=parser.parse_args()
root=Path(args.source).parents[1]
(root/'forwarded.json').write_text(json.dumps(vars(args)))
''')
        prefix = script.split('if [[ "$EUID"')[0]
        bridge = script[script.index('host_provided=0'):]
        commands = '\n'.join((f'stage={shlex.quote(str(stage))}',
            'curl() { printf "8.8.8.8"; }',
            f'python3() {{ {shlex.quote(sys.executable)} "$@"; }}'))
        cases = ((0, ['27483', '--version', 'v1.1.90']), (1, []), (1, ['--update']),
                 (1, ['--update', '--version', 'v1.1.90']))
        for existing, arguments in cases:
            with self.subTest(existing=existing, arguments=arguments):
                harness = prefix + commands + f'\nexisting={existing}\n' + bridge
                result = subprocess.run(['bash', '-c', harness, 'installer', *arguments], capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('/#setup=disposable-setup-token', result.stdout)
                forwarded = json.loads((fixture / 'forwarded.json').read_text())
                self.assertEqual(Path(forwarded['source']).resolve(), source.resolve())
                self.assertEqual(forwarded['host'], None if existing else '8.8.8.8')
                self.assertEqual(forwarded['port'], None if existing else 27483)

    def test_incomplete_uninstall_refuses_reinstall(self):
        root = self.fixture()
        (root / 'units').mkdir()
        backup = root / 'backups' / 'uninstalled-fixture'; backup.mkdir(parents=True)
        (backup / 'uninstall-incomplete.json').write_text('{}')
        args = argparse.Namespace(host='8.8.8.8', port=26483, backend_port=18880, tls_cert=None, tls_key=None)
        with ExitStack() as stack:
            for name, value in (('ROOT', root/'app'), ('CONFIG', root/'config'), ('DATA', root/'data'), ('UNITS', root/'units'), ('UNINSTALL_BACKUPS', root/'backups')):
                stack.enter_context(patch.object(install, name, value))
            stack.enter_context(patch.object(install.platform, 'system', return_value='Linux'))
            stack.enter_context(patch.object(install.platform, 'machine', return_value='x86_64'))
            stack.enter_context(patch.object(install.platform, 'freedesktop_os_release', return_value={'ID':'ubuntu','VERSION_ID':'24.04'}, create=True))
            stack.enter_context(patch.object(install.os, 'geteuid', return_value=0, create=True))
            stack.enter_context(patch.object(install.Path, 'is_dir', return_value=True))
            with self.assertRaisesRegex(ValueError, '未完成的卸载'):
                install.preflight(args)

    def test_auto_updates_defer_only_trading_worker_restart(self):
        directory = self.fixture() / 'needrestart'
        directory.mkdir()
        other = directory / 'other-service.conf'
        other.write_text('existing administrator policy')
        install.install_restart_guard(directory)
        content = (directory / 'xiaojun-exchange.conf').read_text()
        self.assertIn('$nrconf{override_rc}->{qr(^xiaojun-exchange-worker\\.service$)} = 0;', content)
        self.assertNotIn('blacklist_rc', content)
        self.assertEqual(other.read_text(), 'existing administrator policy')

    def test_only_missing_dependencies_are_installed(self):
        def status(command, **kwargs):
            return argparse.Namespace(returncode=0, stdout='installed' if command[-1] != 'python3-tk' else 'not-installed')
        with patch.object(install.subprocess, 'run', side_effect=status), patch.object(install, 'run') as run:
            install.dependencies(False)
            commands = [call.args for call in run.call_args_list]
            self.assertEqual(commands, [('apt-get','update'), ('apt-get','install','-y','--no-install-recommends','python3-tk')])
            self.assertEqual(run.call_args.kwargs['env']['NEEDRESTART_MODE'], 'l')

    def test_existing_install_refused_before_dependency_changes(self):
        root = self.fixture(); (root / 'existing').mkdir()
        args = argparse.Namespace(host='8.8.8.8', port=26483, backend_port=18880, tls_cert=None, tls_key=None)
        with ExitStack() as stack:
            for name, value in (('ROOT', root/'existing'), ('CONFIG', root/'config'), ('DATA', root/'data'), ('UNITS', root/'units')):
                stack.enter_context(patch.object(install, name, value))
            stack.enter_context(patch.object(install.platform, 'system', return_value='Linux'))
            stack.enter_context(patch.object(install.platform, 'machine', return_value='x86_64'))
            stack.enter_context(patch.object(install.platform, 'freedesktop_os_release', return_value={'ID':'ubuntu','VERSION_ID':'24.04'}, create=True))
            stack.enter_context(patch.object(install.os, 'geteuid', return_value=0, create=True))
            stack.enter_context(patch.object(install.Path, 'is_dir', return_value=True))
            dependencies = stack.enter_context(patch.object(install, 'dependencies'))
            with self.assertRaisesRegex(ValueError, '已有安装'):
                install.preflight(args)
            dependencies.assert_not_called()

    @unittest.skipUnless(sys.platform == 'linux', 'Linux wildcard/listener bind semantics differ from macOS')
    def test_conflicting_ports_rejected_without_killing_listener(self):
        for family, address in ((socket.AF_INET, '127.0.0.1'), (socket.AF_INET6, '::1')):
            if family == socket.AF_INET6 and not socket.has_ipv6:
                continue
            for reuse in (0, 1):
                with self.subTest(family=family, reuse=reuse), socket.socket(family) as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, reuse)
                    sock.bind((address, 0)); sock.listen(); sock.settimeout(2)
                    port = sock.getsockname()[1]
                    other = 26483 if port != 26483 else 26484
                    with self.assertRaisesRegex(ValueError, rf'TCP {port} '):
                        install.validate_ports(port, other, False)
                    with socket.create_connection((address, port), timeout=2):
                        accepted, _ = sock.accept()
                        accepted.close()
        with self.assertRaises(ValueError):
            install.validate_ports(18880, 18880, False)

    @unittest.skipUnless(sys.platform == 'linux', 'Exercise Linux TIME_WAIT with real TCP sockets')
    def test_closed_server_time_wait_does_not_block_reinstall(self):
        for family, address in ((socket.AF_INET, '127.0.0.1'), (socket.AF_INET6, '::1')):
            if family == socket.AF_INET6 and not socket.has_ipv6:
                continue
            with self.subTest(family=family):
                with socket.create_server((address, 0), family=family) as listener:
                    listener.settimeout(2)
                    port = listener.getsockname()[1]
                    with socket.create_connection((address, port), timeout=2) as client:
                        accepted, _ = listener.accept()
                        with accepted:
                            accepted.settimeout(2)
                            accepted.shutdown(socket.SHUT_WR)
                            self.assertEqual(client.recv(1), b'')
                            client.shutdown(socket.SHUT_WR)
                            self.assertEqual(accepted.recv(1), b'')
                # Reproduce the old bind-only probe against an actually closed
                # server, then verify the new probe accepts the same endpoint.
                with socket.socket(family) as plain:
                    with self.assertRaises(OSError) as caught:
                        plain.bind((address, port))
                self.assertEqual(caught.exception.errno, errno.EADDRINUSE)
                with socket.socket(family) as free:
                    free.bind((address, 0))
                    other = free.getsockname()[1]
                self.assertNotEqual(port, other)
                install.validate_ports(port, other, False)

    def test_manifest_tampering_and_traversal_rejected(self):
        root = self.fixture(); (root/'version.txt').write_text('v1.2.3')
        expected = hashlib.sha256((root/'version.txt').read_bytes()).hexdigest()
        manifest = root/'linux-release-manifest.json'
        manifest.write_text(json.dumps({'version.txt': expected}))
        self.assertEqual(install.verify_payload(root)[0], 'v1.2.3')
        (root/'version.txt').write_text('v1.2.4')
        with self.assertRaises(ValueError): install.verify_payload(root)
        manifest.write_text(json.dumps({'../outside': expected}))
        with self.assertRaises(ValueError): install.verify_payload(root)

    def test_nginx_is_isolated_and_custom_tls_does_not_bind_80(self):
        custom = install.nginx_config('panel.example.com', 27483, 19880, '/etc/app/cert.pem', '/etc/app/key.pem', False)
        self.assertIn('listen 27483 ssl', custom)
        self.assertIn('127.0.0.1:19880', custom)
        self.assertNotIn('listen 80;', custom)
        self.assertIn('/run/xiaojun-exchange-nginx/nginx.pid', custom)
        self.assertIn('error_log /var/log/xiaojun-exchange-nginx/error.log', custom)
        self.assertNotIn('/var/log/nginx/', custom)
        challenge = install.nginx_config('8.8.8.8', 26483, 18880)
        self.assertIn('listen 80;', challenge)
        self.assertNotIn('listen 26483', challenge)
        self.assertNotIn('PANEL_SERVER', custom)

    def test_release_contains_only_source_and_verified_binaries(self):
        output = self.fixture()
        with patch.object(packaging, 'proxy_binary', return_value=b'fake-test-executable'):
            asset = packaging.build('v1.2.3', output)
        with tarfile.open(asset) as archive:
            members = archive.getmembers()
            self.assertTrue(all(m.isfile() and not (m.mode & 0o7000) for m in members))
            names = {m.name for m in members}
            self.assertIn('linux_exchange/install.py', names)
            self.assertIn('linux_exchange/uninstall.py', names)
            self.assertIn('exchange_interaction.py', names)
            self.assertIn('ARCHITECTURE.md', names)
            self.assertIn('bin/sing-box', names)
            self.assertFalse(any(p.startswith(('data/', '.linux-tests/', '.venv/', '.git/')) for p in names))
            manifest = json.load(archive.extractfile('linux-release-manifest.json'))
            for name, expected in manifest.items():
                self.assertEqual(hashlib.sha256(archive.extractfile(name).read()).hexdigest(), expected)
        sums = (output/'SHA256SUMS').read_text()
        self.assertIn(hashlib.sha256(asset.read_bytes()).hexdigest(), sums)
        self.assertNotIn('__RELEASE_VERSION__', (output/'install-linux.sh').read_text(encoding='utf-8'))

    def test_runtime_digest_mismatch_blocks_packaging(self):
        root = self.fixture(); (root/'xray').write_bytes(b'wrong')
        with self.assertRaisesRegex(ValueError, 'digest mismatch'):
            packaging.proxy_binary('xray', {'executable_sha256':'0'*64}, root)


if __name__ == '__main__':
    unittest.main()
