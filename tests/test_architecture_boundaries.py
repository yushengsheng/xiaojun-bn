"""Keep shared execution and persistence independent of desktop composition."""
from pathlib import Path
import ast
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace

from secret_box import SecretBox
import stores
import exchange_app_config


ROOT = Path(__file__).resolve().parents[1]


class ArchitectureBoundaryTests(unittest.TestCase):
    def test_shared_exchange_modules_import_their_dependencies_from_the_owner(self):
        for name in ('exchange_app_accounts', 'exchange_app_batch', 'exchange_app_config',
                     'exchange_app_stocks', 'exchange_app_auto_ladder', 'linux_exchange/runtime'):
            with self.subTest(module=name):
                tree = ast.parse((ROOT / (name + '.py')).read_text(encoding='utf-8-sig'))
                for node in ast.walk(tree):
                    if isinstance(node, ast.ImportFrom):
                        self.assertNotEqual(node.module, 'exchange_app_base')
                    elif isinstance(node, ast.Import):
                        self.assertNotIn('exchange_app_base', [item.name for item in node.names])

    def test_linux_execution_import_does_not_load_desktop_composition(self):
        script = '''
import importlib.abc, sys
blocked = {'exchange_app_base', 'exchange_app', 'page_onchain', 'page_onchain_base'}
class Boundary(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname in blocked:
            raise AssertionError('desktop composition imported: ' + fullname)
sys.meta_path.insert(0, Boundary())
from linux_exchange.runtime import HeadlessExchange
from linux_exchange.worker import Service
assert not blocked.intersection(sys.modules)
'''
        result = subprocess.run([sys.executable, '-B', '-c', script], cwd=ROOT,
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)


class ConfigurationOwnershipTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.box = SecretBox(self.root / '.secret.key')
        secret_patch = patch.object(stores, 'SECRET_BOX', self.box)
        secret_patch.start()
        self.addCleanup(secret_patch.stop)

    def test_encrypted_config_snapshot_restores_primary_and_backup(self):
        path = self.root / 'settings.json'
        original = {'value': 'private-fixture-value'}
        stores._save_authenticated_config(path, original)
        snapshot = stores._read_text_snapshot(path)
        self.assertNotIn(original['value'], snapshot)
        stores._save_authenticated_config(path, {'value': 'replacement'})
        stores._restore_text_snapshot(path, snapshot)
        self.assertEqual(path.read_text(encoding='utf-8'), snapshot)
        self.assertEqual(path.with_suffix('.json.bak').read_text(encoding='utf-8'), snapshot)
        self.assertEqual(stores._load_authenticated_config(path, validator=stores._require_dict_payload)[0], original)

    def test_absent_snapshot_removes_only_new_primary_and_backup(self):
        path = self.root / 'settings.json'
        other = self.root / 'other.json'
        other.write_text('preserve', encoding='utf-8')
        self.assertIsNone(stores._read_text_snapshot(path))
        stores._save_authenticated_config(path, {'value': 1})
        stores._restore_text_snapshot(path, None)
        self.assertFalse(path.exists())
        self.assertFalse(path.with_suffix('.json.bak').exists())
        self.assertEqual(other.read_text(encoding='utf-8'), 'preserve')
        stores._restore_text_snapshot(path, None)

    def test_failed_primary_replacement_keeps_previous_encrypted_config(self):
        path = self.root / 'settings.json'
        stores._save_authenticated_config(path, {'value': 1})
        previous = path.read_bytes()
        backup = path.with_suffix('.json.bak').read_bytes()
        with patch.object(stores.os, 'replace', side_effect=OSError('fixture replacement failure')):
            with self.assertRaisesRegex(OSError, 'fixture replacement failure'):
                stores._save_authenticated_config(path, {'value': 2})
        self.assertEqual(path.read_bytes(), previous)
        self.assertEqual(path.with_suffix('.json.bak').read_bytes(), backup)
        self.assertEqual(list(self.root.glob('*.tmp')), [])

    def test_backup_only_config_survives_failed_two_file_save(self):
        for backup_only in ('strategy', 'proxy'):
            with self.subTest(backup_only=backup_only):
                folder = self.root / backup_only
                strategy = folder / 'strategy.json'
                proxy = folder / 'proxy.json'
                old_values = {strategy: {'mode': 'previous'}, proxy: {'proxy': 'previous'}}
                old_bytes = {}
                for path, value in old_values.items():
                    stores._save_authenticated_config(path, value)
                    old_bytes[path] = path.read_bytes()
                (strategy if backup_only == 'strategy' else proxy).unlink()
                notice = SimpleNamespace(showinfo=Mock(), showerror=Mock())
                owner = SimpleNamespace(_exchange_interaction=notice,
                    _strategy_config_payload=lambda: {'mode': 'new'},
                    _exchange_proxy_config_payload=lambda: {'proxy': 'new'})
                replace = stores.os.replace
                failed = False

                def fail_second_config_once(source, destination):
                    nonlocal failed
                    if Path(destination) == proxy and not failed:
                        failed = True
                        raise OSError('fixture second configuration failure')
                    return replace(source, destination)

                with patch.object(exchange_app_config, 'STRATEGY_CONFIG_FILE', strategy), \
                        patch.object(exchange_app_config, 'EXCHANGE_PROXY_CONFIG_FILE', proxy), \
                        patch.object(stores.os, 'replace', side_effect=fail_second_config_once):
                    exchange_app_config.ExchangeAppConfigMixin.save_strategy_config(owner)
                self.assertTrue(failed)
                notice.showinfo.assert_not_called()
                notice.showerror.assert_called_once()
                self.assertIn('fixture second configuration failure', notice.showerror.call_args.args[1])
                for path, value in old_values.items():
                    self.assertEqual(path.read_bytes(), old_bytes[path])
                    self.assertEqual(path.with_suffix('.json.bak').read_bytes(), old_bytes[path])
                    self.assertEqual(stores._load_authenticated_config(path)[0], value)

    def test_backup_snapshot_read_failure_stops_before_any_save(self):
        path = self.root / 'strategy.json'
        stores._save_authenticated_config(path, {'mode': 'previous'})
        previous = path.read_bytes()
        path.unlink()
        read = Path.read_text

        def unreadable_backup(candidate, *args, **kwargs):
            if candidate == path.with_suffix('.json.bak'):
                raise PermissionError('fixture unreadable backup')
            return read(candidate, *args, **kwargs)

        notice = SimpleNamespace(showinfo=Mock(), showerror=Mock())
        owner = SimpleNamespace(_exchange_interaction=notice,
            _strategy_config_payload=lambda: {'mode': 'new'},
            _exchange_proxy_config_payload=lambda: {'proxy': 'new'})
        with patch.object(exchange_app_config, 'STRATEGY_CONFIG_FILE', path), \
                patch.object(Path, 'read_text', unreadable_backup), \
                patch.object(exchange_app_config, '_save_authenticated_config') as save:
            exchange_app_config.ExchangeAppConfigMixin.save_strategy_config(owner)
        save.assert_not_called()
        self.assertFalse(path.exists())
        self.assertEqual(path.with_suffix('.json.bak').read_bytes(), previous)
        notice.showinfo.assert_not_called()
        self.assertIn('fixture unreadable backup', notice.showerror.call_args.args[1])


if __name__ == '__main__':
    unittest.main()
