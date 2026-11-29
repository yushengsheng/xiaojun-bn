"""All Linux lifecycle entrypoints share one bounded, reentrant deployment lock."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from linux_exchange import install

REPO = Path(__file__).resolve().parents[1]


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux flock and inherited shell descriptors')
class LinuxDeploymentLockTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.lock_path = Path(temporary.name) / 'deployment.lock'
        self.patch = patch.object(install, 'DEPLOY_LOCK', self.lock_path)
        self.patch.start(); self.addCleanup(self.patch.stop)
        self.environment = {**os.environ, 'PYTHONPATH': str(REPO), 'PYTHONDONTWRITEBYTECODE': '1'}

    def child(self, code, *args):
        return subprocess.run([sys.executable, '-c', code, str(self.lock_path), *args],
            capture_output=True, text=True, timeout=15, env=self.environment)

    def test_direct_install_deploy_and_uninstall_refuse_an_occupied_lock(self):
        code = '''
import sys
from pathlib import Path
from unittest.mock import patch
from linux_exchange import install,deploy,uninstall
install.DEPLOY_LOCK=Path(sys.argv[1])
module={'install':install,'deploy':deploy,'uninstall':uninstall}[sys.argv[2]]
with patch.object(install.os,'geteuid',return_value=0):
    status=module.main(['--check','--host','panel.example.com'] if module is install else ['--check'])
assert status==1
'''
        with install.deployment_lock():
            for entry in ('install', 'deploy', 'uninstall'):
                result = self.child(code, entry)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('另一个安装、更新或卸载', result.stderr)

    def test_nested_lock_keeps_other_process_blocked_until_outer_exit(self):
        probe = '''
import sys
from pathlib import Path
from linux_exchange import install
install.DEPLOY_LOCK=Path(sys.argv[1])
try:
    with install.deployment_lock(): pass
except ValueError:
    print('BLOCKED')
else:
    print('ACQUIRED')
'''
        with install.deployment_lock():
            with install.deployment_lock():
                self.assertEqual(self.child(probe).stdout.strip(), 'BLOCKED')
            self.assertEqual(self.child(probe).stdout.strip(), 'BLOCKED')
        self.assertEqual(self.child(probe).stdout.strip(), 'ACQUIRED')

    def test_shell_inherited_lock_is_reused_without_unlocking_the_parent(self):
        child = '''
import sys
from pathlib import Path
from linux_exchange import install
install.DEPLOY_LOCK=Path(sys.argv[1])
with install.deployment_lock():
    with install.deployment_lock(): pass
print('INHERITED')
'''
        probe = '''
import fcntl,sys
with open(sys.argv[1],'a') as stream:
    try: fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError: print('PARENT STILL LOCKED')
    else: raise AssertionError('child released the shell lock')
'''
        for already_locked in (True, False):
            with self.subTest(already_locked=already_locked):
                initial = 'flock -n 9' if already_locked else ':'
                shell = f'set -eu; exec 9>"$1"; {initial}; "$2" -c "$3" "$1"; "$2" -c "$4" "$1"'
                result = subprocess.run(['bash', '-c', shell, 'lock-fixture', str(self.lock_path), sys.executable, child, probe],
                    capture_output=True, text=True, timeout=15, env=self.environment)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.splitlines(), ['INHERITED', 'PARENT STILL LOCKED'])


if __name__ == '__main__':
    unittest.main()
