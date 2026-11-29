"""Real filesystem/private-data transactions with simulated systemd boundaries."""
from contextlib import ExitStack, redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from linux_exchange import deploy, install, uninstall

REPO = Path(__file__).resolve().parents[1]


class LinuxUninstallTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name).resolve()
        self.root, self.config, self.data, self.units, self.backups = (self.base / name for name in ('app', 'config', 'data', 'units', 'backups'))
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        for name, value in (('ROOT', self.root), ('CONFIG', self.config), ('DATA', self.data), ('UNITS', self.units)):
            value.mkdir()
            self.stack.enter_context(patch.object(install, name, value))
        self.stack.enter_context(patch.object(uninstall, 'BACKUPS', self.backups))
        self.stack.enter_context(patch.object(uninstall, 'EXTRAS', ()))
        self.stack.enter_context(patch.object(deploy, 'sync_directory'))
        self.stack.enter_context(redirect_stdout(io.StringIO()))
        old = self.root / 'releases' / 'v1.1.90'
        templates = old / 'linux_exchange' / 'deploy'; templates.mkdir(parents=True)
        self.states = {}
        for template in (REPO / 'linux_exchange' / 'deploy').iterdir():
            if template.suffix not in {'.service', '.timer'}:
                continue
            shutil.copyfile(template, templates / template.name)
            shutil.copyfile(template, self.units / template.name)
            running = template.name in (deploy.WORKER, deploy.WEB, install.NGINX_UNIT) or template.suffix == '.timer'
            self.states[template.name] = dict(LoadState='loaded', ActiveState='active' if running else 'inactive',
                SubState=('waiting' if template.suffix == '.timer' else 'running') if running else 'dead',
                UnitFileState='enabled' if running else 'static', FragmentPath=str(self.units / template.name), DropInPaths='')
            if template.suffix == '.service':
                self.states[template.name]['MainPID'] = '1234' if running else '0'
        (self.config / 'server.env').write_text('XIAOJUN_PUBLIC_ORIGIN=https://panel.example.com:26483\n')
        (self.data / 'accounts-fixture').write_bytes(b'encrypted fixture')
        self.stack.enter_context(patch.object(deploy, 'installed_release', return_value=(old, 'v1.1.90', {})))
        self.command = self.stack.enter_context(patch.object(deploy, 'systemctl', side_effect=self.systemctl))
        self.idle = self.stack.enter_context(patch.object(deploy, 'require_idle'))
        self.wait = self.stack.enter_context(patch.object(deploy, 'wait_healthy'))

    def systemctl(self, *args):
        action = args[0]
        if action == 'show':
            if '--property=DropInPaths' in args:
                return ''
            return '\n'.join(f'{key}={value}' for key, value in self.states[args[1]].items())
        if action in ('start', 'stop'):
            for name in args[1:]:
                running = action == 'start'
                self.states[name].update(ActiveState='active' if running else 'inactive',
                    SubState=('waiting' if name.endswith('.timer') else 'running') if running else 'dead')
                if name.endswith('.service'):
                    self.states[name]['MainPID'] = '1234' if running else '0'
        if action in ('enable', 'disable'):
            self.states[args[1]]['UnitFileState'] = 'enabled' if action == 'enable' else 'disabled'
        return ''

    def test_check_does_not_stop_or_archive(self):
        uninstall.uninstall(check=True)
        self.assertFalse(self.backups.exists())
        self.assertFalse(any(call.args[0] in ('stop', 'disable') for call in self.command.call_args_list))

    def test_stopped_timer_has_no_service_pid_property(self):
        timer = 'xiaojun-exchange-cert-renew.timer'
        self.states[timer].update(ActiveState='inactive', SubState='dead', UnitFileState='disabled')
        uninstall.require_stopped(timer)
        uninstall.uninstall(check=True)
        self.assertFalse(self.backups.exists())

    def test_missing_service_pid_or_timer_state_refuses_before_stopping(self):
        for name, field in ((deploy.WORKER, 'MainPID'), ('xiaojun-exchange-cert-renew.timer', 'SubState')):
            with self.subTest(name=name):
                value = self.states[name].pop(field)
                try:
                    with self.assertRaisesRegex(ValueError, '服务配置'):
                        uninstall.uninstall()
                    self.assertFalse(self.backups.exists())
                    self.assertFalse(any(call.args[0] == 'stop' for call in self.command.call_args_list))
                finally:
                    self.states[name][field] = value

    def test_busy_or_unknown_state_does_not_stop_worker(self):
        self.idle.side_effect = ValueError('busy')
        with self.assertRaisesRegex(ValueError, 'busy'):
            uninstall.uninstall()
        self.assertFalse(self.backups.exists())
        self.assertFalse(any(call.args[0] == 'stop' for call in self.command.call_args_list))
        self.idle.side_effect = None
        self.states[deploy.WORKER]['ActiveState'] = 'deactivating'
        with self.assertRaisesRegex(ValueError, '服务状态'):
            uninstall.uninstall()

    def test_worker_becoming_busy_after_web_stop_restores_web_without_stopping_worker(self):
        self.idle.side_effect = [None, ValueError('busy')]
        with self.assertRaisesRegex(ValueError, '已恢复原安装'):
            uninstall.uninstall()
        self.assertNotIn(('stop', deploy.WORKER), [call.args for call in self.command.call_args_list])
        self.assertEqual(self.states[deploy.WEB]['ActiveState'], 'active')
        self.assertTrue((self.data / 'accounts-fixture').exists())
        self.assertEqual(len(list(self.backups.glob('*/uninstall-rolled-back.json'))), 1)

    def test_unknown_unit_or_custom_dropin_refuses_uninstall(self):
        extra = self.units / 'xiaojun-exchange-unknown.service'; extra.write_text('unknown')
        with self.assertRaisesRegex(ValueError, '未知'):
            uninstall.prepare()
        extra.unlink()
        self.states[deploy.WORKER]['DropInPaths'] = '/fixture/custom.conf'
        with self.assertRaisesRegex(ValueError, '服务配置'):
            uninstall.prepare()

    def test_cross_filesystem_archive_refuses_before_stopping_services(self):
        original_stat = Path.stat
        def different_filesystem(path, **kwargs):
            info = original_stat(path, **kwargs)
            if path == self.data:
                values = list(info); values[2] += 1
                return os.stat_result(values)
            return info
        with patch.object(Path, 'stat', different_filesystem), self.assertRaisesRegex(ValueError, '不同文件系统'):
            uninstall.prepare()
        self.assertFalse(self.backups.exists())
        self.assertFalse(any(call.args[0] == 'stop' for call in self.command.call_args_list))

    def test_overlapping_data_directory_refuses_before_stopping_services(self):
        nested = self.config / 'nested-data'; nested.mkdir()
        with patch.object(install, 'DATA', nested), self.assertRaisesRegex(ValueError, '重叠'):
            uninstall.prepare()
        self.assertFalse(self.backups.exists())

    def test_all_data_is_archived_and_original_password_opens_real_encrypted_recovery(self):
        from app_lock import AppLockManager
        from operation_journal import OperationJournal
        from secret_box import SecretBox
        box = SecretBox(self.data / '.secret.key')
        lock = AppLockManager(self.data / 'app_lock.json', box, scrypt_n=2**12)
        lock.setup_password('original-fixture-password')
        secret = box.encrypt('fixture-api-secret')
        (self.data / 'encrypted-account').write_text(secret)
        journal = OperationJournal(self.data / 'operation-journal.json', secret_box=box)
        identity = journal.begin('exchange-order', 'fixture-account', {'order_id': 'fixture-order'})
        lock.lock()
        before = {path.relative_to(self.data): path.read_bytes() for path in self.data.iterdir()}
        uninstall.uninstall()
        self.assertFalse(any(path.exists() for path in (self.root, self.config, self.data)))
        self.assertEqual(list(self.units.iterdir()), [])
        record = next(self.backups.glob('*/uninstall-complete.json'))
        manifest = json.loads(record.read_text())
        archived = record.parent / manifest['paths'][str(self.data)]
        self.assertEqual({path.relative_to(archived): path.read_bytes() for path in archived.iterdir()}, before)
        restored_box = SecretBox(archived / '.secret.key')
        restored_lock = AppLockManager(archived / 'app_lock.json', restored_box)
        restored_lock.unlock('original-fixture-password')
        self.assertEqual(restored_box.decrypt((archived / 'encrypted-account').read_text()), 'fixture-api-secret')
        self.assertEqual(OperationJournal(archived / 'operation-journal.json', secret_box=restored_box).active_entries()[0]['id'], identity)
        self.data.mkdir()
        fresh = AppLockManager(self.data / 'app_lock.json', SecretBox(self.data / '.secret.key'), scrypt_n=2**12)
        self.assertFalse(fresh.is_configured())
        fresh.setup_password('new-fixture-password')
        self.assertFalse((self.data / 'encrypted-account').exists())
        with self.assertRaises(Exception):
            fresh.unlock('original-fixture-password')
        restored_lock.unlock('original-fixture-password')

    def test_move_failure_restores_every_original_and_enabled_service(self):
        rename = Path.rename
        def fail_once(path, destination):
            if path == self.data:
                raise OSError('injected archive failure')
            return rename(path, destination)
        before = {path: path.read_bytes() for folder in (self.root, self.config, self.data, self.units) for path in folder.rglob('*') if path.is_file()}
        with patch.object(Path, 'rename', fail_once), self.assertRaisesRegex(ValueError, '已恢复原安装'):
            uninstall.uninstall()
        self.assertTrue(all(path.read_bytes() == content for path, content in before.items()))
        for name in (deploy.WORKER, deploy.WEB, install.NGINX_UNIT):
            self.assertEqual(self.states[name]['ActiveState'], 'active')
            self.assertEqual(self.states[name]['UnitFileState'], 'enabled')
        self.wait.assert_called_once()

    def test_failed_rollback_keeps_private_recovery_manifest_and_data(self):
        rename = Path.rename
        def fail_restore(path, destination):
            if path == self.data or Path(destination) == self.config:
                raise OSError('injected move or restore failure')
            return rename(path, destination)
        with patch.object(Path, 'rename', fail_restore), self.assertRaisesRegex(ValueError, '回退未完成'):
            uninstall.uninstall()
        marker = next(self.backups.glob('*/uninstall-incomplete.json'))
        records = json.loads(marker.read_text())['paths']
        self.assertTrue((marker.parent / records[str(self.config)] / 'server.env').exists())
        self.assertEqual((self.data / 'accounts-fixture').read_bytes(), b'encrypted fixture')
        self.assertNotIn(('start', deploy.WORKER), [call.args for call in self.command.call_args_list])

    def test_complete_manifest_sync_failure_and_rollback_failure_keep_reinstall_blocked(self):
        rename = Path.rename
        def fail_restore(path, destination):
            if path.name.startswith('item-'):
                raise OSError('injected rollback failure after complete manifest')
            return rename(path, destination)
        def fail_complete_sync(path):
            if (path / 'uninstall-complete.json').exists():
                raise OSError('injected complete manifest fsync failure')
        with patch.object(Path, 'rename', fail_restore), patch.object(deploy, 'sync_directory', side_effect=fail_complete_sync), self.assertRaisesRegex(ValueError, '回退未完成'):
            uninstall.uninstall()
        marker = next(self.backups.glob('*/uninstall-incomplete.json'))
        self.assertTrue((marker.parent / 'uninstall-complete.json').exists())
        self.assertFalse(any(path.exists() for path in (self.root, self.config, self.data)))
        with patch.object(install, 'UNINSTALL_BACKUPS', self.backups), self.assertRaisesRegex(ValueError, '未完成的卸载'):
            install.require_no_incomplete_uninstall()

    @unittest.skipUnless(os.name == 'posix', 'POSIX symlinks and mode checks')
    def test_symlink_backup_and_interrupted_archive_refuse_before_stopping_services(self):
        outside = self.base / 'outside'; outside.mkdir()
        self.backups.symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, '符号链接'):
            uninstall.prepare()
        self.backups.unlink(); self.backups.mkdir(mode=0o700)
        folder = self.backups / 'uninstalled-fixture'; folder.mkdir()
        (folder / 'uninstall-incomplete.json').write_text('{}')
        original_stat = Path.stat
        def root_owned_backup(path, **kwargs):
            info = original_stat(path, **kwargs)
            if path == self.backups:
                values = list(info); values[4] = 0
                return os.stat_result(values)
            return info
        with patch.object(Path, 'stat', root_owned_backup), self.assertRaisesRegex(ValueError, '未完成'):
            uninstall.prepare()
        self.assertFalse(any(call.args[0] == 'stop' for call in self.command.call_args_list))


if __name__ == '__main__':
    unittest.main()
