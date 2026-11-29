from __future__ import annotations

import contextlib
import importlib.metadata
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import venv

from tools import windows_launcher as launcher


ROOT = Path(__file__).resolve().parents[1]
CRYPTO_BACKENDS = ("cryptography.hazmat.primitives.ciphers.aead", "Crypto.Cipher.AES")


class WindowsLauncherTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="windows launcher ")
        self.addCleanup(temporary.cleanup)
        # TEMP can use Windows 8.3 names or macOS /var symlinks; launch resolves it.
        self.root = Path(temporary.name).resolve()
        self.python = self.root / ".venv" / "Scripts" / "python.exe"
        self.python.parent.mkdir(parents=True)
        self.python.touch()
        (self.root / "小军bn.py").write_text("raise AssertionError('never run in unit tests')", encoding="utf-8")
        self.available = set(launcher.REQUIRED_IMPORTS) | {CRYPTO_BACKENDS[1]}
        self.install_code = 0
        self.install_repairs = True
        self.virtual = True
        self.commands = []
        self.imported = []
        self.addCleanup(patch.stopall)
        patch.object(launcher, "_runtime_candidates", return_value=[self.python]).start()

    def _fake_run(self, command, root, timeout, **kwargs):
        self.commands.append(command)
        self.assertEqual(root, self.root)
        self.assertGreater(timeout, 0)
        if "pip" in command:
            if self.install_code == 0 and self.install_repairs:
                self.available.update(launcher.REQUIRED_IMPORTS)
                self.available.add(CRYPTO_BACKENDS[1])
            return subprocess.CompletedProcess(command, self.install_code, "")
        probe = command[command.index("-c") + 1]

        def import_module(name):
            self.imported.append(name)
            if name not in self.available:
                raise ImportError(name)
            return SimpleNamespace(AESGCM=object())

        output = io.StringIO()
        with (patch("importlib.import_module", side_effect=import_module),
              patch.object(sys, "argv", ["-c", *command[command.index("-c") + 2:]]),
              patch.object(sys, "prefix", "fixture-venv" if self.virtual else sys.base_prefix),
              contextlib.redirect_stdout(output)):
            try:
                exec(probe, {})
            except SystemExit as exc:
                return subprocess.CompletedProcess(command, int(exc.code), output.getvalue())
        return subprocess.CompletedProcess(command, 0, output.getvalue())

    def test_existing_importable_dependencies_do_not_require_lock_version_or_install(self):
        self.python.with_name("pythonw.exe").touch()
        with (patch.object(launcher, "_run", side_effect=self._fake_run),
              patch("importlib.metadata.version", side_effect=AssertionError("Existing runtime versions need not match a new lock")),
              patch.object(launcher.subprocess, "Popen") as spawn):
            self.assertEqual(launcher.launch(self.root), 0)
        self.assertFalse(any("pip" in command for command in self.commands))
        self.assertEqual(self.imported, [*launcher.REQUIRED_IMPORTS, *CRYPTO_BACKENDS])
        self.assertEqual(spawn.call_args.args[0],
                         [str(self.python.with_name("pythonw.exe")), str(self.root / "小军bn.py")])
        self.assertEqual(spawn.call_args.kwargs["stdout"], subprocess.DEVNULL)
        self.assertTrue(all("-I" not in command for command in self.commands))

    def test_either_crypto_backend_is_sufficient(self):
        for backend in CRYPTO_BACKENDS:
            with self.subTest(backend=backend):
                self.available = set(launcher.REQUIRED_IMPORTS) | {backend}
                with patch.object(launcher, "_run", side_effect=self._fake_run):
                    self.assertEqual(launcher.prepare_runtime(self.root), self.python)
        self.assertFalse(any("pip" in command for command in self.commands))

    def test_old_python_cannot_be_reselected_or_used_for_installation(self):
        fallback = self.root / "healthy python.exe"

        def run(command, *args, **kwargs):
            version = (3, 10, 0) if Path(command[0]) == self.python else (3, 11, 0)
            with patch.object(sys, "version_info", version):
                return self._fake_run(command, *args, **kwargs)

        with patch.object(launcher, "_run", side_effect=run):
            with self.assertRaisesRegex(launcher.LaunchError, "No usable"):
                launcher.prepare_runtime(self.root)
            with patch.object(launcher, "_runtime_candidates", return_value=[self.python, fallback]):
                self.assertEqual(launcher.prepare_runtime(self.root), fallback)
        self.assertFalse(any("pip" in command for command in self.commands))
        self.assertEqual(self.imported, [*launcher.REQUIRED_IMPORTS, *CRYPTO_BACKENDS])

    def test_tkinter_is_required_for_desktop_runtime(self):
        self.available.remove("tkinter")
        with patch.object(launcher, "_run", side_effect=self._fake_run):
            self.assertEqual(launcher._runtime_status(self.python, self.root), {"ready": False, "virtual": True})

    def test_debug_propagates_application_failure(self):
        with (patch.object(launcher, "_run", side_effect=self._fake_run),
              patch.object(launcher.subprocess, "call", return_value=7) as run):
            self.assertEqual(launcher.launch(self.root, debug=True), 7)
        self.assertEqual(run.call_args.args[0], [str(self.python), str(self.root / "小军bn.py")])

    def test_all_missing_dependencies_install_with_hashes_then_recheck(self):
        for virtual in (True, False):
            with self.subTest(virtual=virtual):
                self.virtual = virtual
                self.available.clear()
                self.commands.clear()
                with patch.object(launcher, "_run", side_effect=self._fake_run):
                    self.assertEqual(launcher.prepare_runtime(self.root), self.python)
                installs = [command for command in self.commands if "pip" in command]
                self.assertEqual(len(installs), 1)
                self.assertIn("--require-hashes", installs[0])
                self.assertIn("--no-user" if virtual else "--user", installs[0])
                self.assertNotIn("--user" if virtual else "--no-user", installs[0])
                self.assertEqual(installs[0][-1], str(self.root / "requirements.lock"))
                self.assertEqual(len(self.commands), 3)

    def test_install_failure_never_starts_application(self):
        self.available.clear()
        self.install_code = 1
        with (patch.object(launcher, "_run", side_effect=self._fake_run),
              patch.object(launcher.subprocess, "Popen") as spawn):
            with self.assertRaisesRegex(launcher.LaunchError, "installation failed"):
                launcher.launch(self.root)
        spawn.assert_not_called()

    def test_successful_pip_exit_without_working_imports_never_starts(self):
        self.available.clear()
        self.install_repairs = False
        with (patch.object(launcher, "_run", side_effect=self._fake_run),
              patch.object(launcher.subprocess, "Popen") as spawn):
            with self.assertRaisesRegex(launcher.LaunchError, "after installation"):
                launcher.launch(self.root)
        spawn.assert_not_called()

    def test_probe_timeout_does_not_install_or_start(self):
        with (patch.object(launcher, "_run", side_effect=launcher.LaunchError("Runtime preparation timed out")) as run,
              patch.object(launcher.subprocess, "Popen") as spawn):
            with self.assertRaisesRegex(launcher.LaunchError, "No usable"):
                launcher.launch(self.root)
        self.assertEqual(run.call_count, 1)
        spawn.assert_not_called()

    def test_failed_or_ambiguous_probe_output_never_selects_runtime(self):
        valid = launcher.PROBE_PREFIX + json.dumps({'ready': True, 'virtual': False})
        for code, output in ((1, valid), (0, valid + '\n' + valid),
                             (0, '{"ready": true, "virtual": false}'),
                             (0, launcher.PROBE_PREFIX + '{"ready": 1, "virtual": false}'),
                             (0, launcher.PROBE_PREFIX + 'invalid JSON')):
            with self.subTest(code=code, output=output):
                with patch.object(launcher, '_run', return_value=subprocess.CompletedProcess([], code, output)):
                    self.assertIsNone(launcher._runtime_status(self.python, self.root))

    def test_install_timeout_does_not_start(self):
        self.available.clear()
        def run(command, *args, **kwargs):
            if "pip" in command:
                raise launcher.LaunchError("Runtime preparation timed out after 600 seconds.")
            return self._fake_run(command, *args, **kwargs)
        with patch.object(launcher, "_run", side_effect=run), patch.object(launcher.subprocess, "Popen") as spawn:
            with self.assertRaisesRegex(launcher.LaunchError, "timed out"):
                launcher.launch(self.root)
        spawn.assert_not_called()

    def test_inherited_pip_settings_cannot_redirect_install(self):
        with patch.dict(os.environ, {"PIP_TARGET": "somewhere else", "PIP_USER": "1",
                                     "PYTHONUSERBASE": "fixture-user-site"}):
            runtime_env = launcher._environment()
            env = launcher._environment(installing=True)
        self.assertFalse("PIP_TARGET" in env)
        self.assertFalse("PIP_USER" in env)
        self.assertEqual(env["PIP_CONFIG_FILE"], os.devnull)
        self.assertEqual(env.get("PYTHONUSERBASE"), "fixture-user-site")
        self.assertEqual(runtime_env.get("PYTHONUSERBASE"), "fixture-user-site")


@unittest.skipUnless(os.name == "nt", "Windows runtime layout")
class WindowsRealHelperTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="real helper 中文 with spaces ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "tools").mkdir()
        shutil.copy2(ROOT / "tools" / "windows_launcher.py", self.root / "tools" / "windows_launcher.py")
        # This is the real helper; only the application and package/network boundaries are fixtures.
        (self.root / "小军bn.py").write_text(
            "import json,sys,requests,Crypto\nfrom pathlib import Path\n"
            "Path('app-started.json').write_text(json.dumps({'python':sys.executable,"
            "'requests':requests.__file__,'crypto':Crypto.__file__}))\n"
            "print('REAL_HELPER_APP_OK')\nprint('中文程序输出')\n", encoding="utf-8")
        # If a regression invokes real pip, parsing must fail before any network or installation.
        (self.root / "requirements.lock").write_text("invalid requirement for fixture only\n", encoding="utf-8")
        self.env = {key: value for key, value in os.environ.items()
                    if key.upper() != "PATH" and not key.upper().startswith(("PYTHON", "PIP_"))}
        self.system32 = Path(os.environ["SystemRoot"]) / "System32"
        self.env["PATH"] = str(self.system32)
        self.env["APPDATA"] = str(self.root / "private user data")
        self.env["PYTHONUSERBASE"] = str(self.root / "private user site")
        self.env["PYTHONDONTWRITEBYTECODE"] = "1"
        self.env["PYTHONUTF8"] = "1"
        self.env["PYTHONIOENCODING"] = "utf-8"
        # Keep discovery from reaching a real system py launcher.
        shutil.copy2(self.system32 / "where.exe", self.root / "py.exe")

    def _venv(self, path):
        venv.EnvBuilder(with_pip=False).create(path)
        return path / "Scripts" / "python.exe", path / "Lib" / "site-packages"

    def _packages(self, site, *, ready=True):
        site.mkdir(parents=True, exist_ok=True)
        if ready:
            for name in launcher.REQUIRED_IMPORTS:
                (site / (name + ".py")).write_text("__version__ = 'old-but-compatible'\n", encoding="utf-8")
            crypto = site / "Crypto" / "Cipher"
            crypto.mkdir(parents=True)
            (crypto.parent / "__init__.py").write_text("", encoding="utf-8")
            (crypto / "__init__.py").write_text("", encoding="utf-8")
            (crypto / "AES.py").write_text("fixture = True\n", encoding="utf-8")
        (site / "cryptography.py").write_text("raise RuntimeError('Broken cryptography; Crypto is usable')\n", encoding="utf-8")
        (site / "pip.py").write_text(
            "from pathlib import Path\nPath('pip-invoked').write_text('unexpected install')\nraise SystemExit(1)\n",
            encoding="utf-8")

    def _driver(self, *, timeout=None, debug=True):
        # Do not probe a host base environment: the test controls only its current and PATH runtimes.
        driver = self.root / "driver.py"
        driver.write_text(
            "import importlib.util,sys\nfrom pathlib import Path\n"
            "sys._base_executable = sys.executable\n"
            "p=Path('tools/windows_launcher.py')\n"
            "spec=importlib.util.spec_from_file_location('real_windows_launcher',p)\n"
            "module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)\n"
            + (f"module.PROBE_TIMEOUT={timeout!r}\n" if timeout is not None else "")
            + f"raise SystemExit(module.main({['--debug'] if debug else []!r}))\n", encoding="utf-8")
        return driver

    def _run(self, python, entry):
        return subprocess.run([str(python), "-B", str(entry), "--debug"], cwd=self.root, env=self.env,
                              capture_output=True, text=True, encoding="utf-8", errors="replace",
                              stdin=subprocess.DEVNULL, timeout=40)

    def test_incomplete_project_environment_uses_ready_path_runtime_without_install(self):
        project_python, project_site = self._venv(self.root / ".venv")
        self._packages(project_site, ready=False)
        fallback_python, fallback_site = self._venv(self.root / "fallback python")
        self._packages(fallback_site)
        self.env["PATH"] = os.pathsep.join([str(fallback_python.parent), str(self.system32)])
        result = self._run(project_python, self._driver())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        started = json.loads((self.root / "app-started.json").read_text())
        self.assertEqual(Path(started["python"]), fallback_python)
        self.assertIn("REAL_HELPER_APP_OK", result.stdout)
        self.assertFalse((self.root / "pip-invoked").exists())
        self.assertNotIn("Installing", result.stdout)

    def test_user_site_with_only_crypto_starts_without_creating_or_updating_environment(self):
        base_python = Path(getattr(sys, "_base_executable", sys.executable))
        probe = subprocess.run([str(base_python), "-B", "-c", "import site; print(site.getusersitepackages())"],
                               cwd=self.root, env=self.env, capture_output=True, text=True,
                               encoding="utf-8", check=True, timeout=15)
        user_site = Path(probe.stdout.strip())
        self.assertTrue(user_site.is_relative_to(self.root))
        self._packages(user_site)
        result = self._run(base_python, self.root / "tools" / "windows_launcher.py")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        started = json.loads((self.root / "app-started.json").read_text())
        self.assertEqual(Path(started["python"]), base_python)
        self.assertTrue(Path(started["requests"]).is_relative_to(user_site))
        self.assertTrue(Path(started["crypto"]).is_relative_to(user_site))
        self.assertFalse((self.root / ".venv").exists())
        self.assertFalse((self.root / "pip-invoked").exists())
        self.assertNotIn("Installing", result.stdout)

    def test_real_failed_install_does_not_start_app(self):
        python, site = self._venv(self.root / ".venv")
        self._packages(site, ready=False)
        result = self._run(python, self._driver())
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("installation failed", result.stderr)
        self.assertTrue((self.root / "pip-invoked").exists())
        self.assertFalse((self.root / "app-started.json").exists())

    def test_site_and_import_warnings_do_not_reinstall_or_block_real_helper(self):
        python, site = self._venv(self.root / '.venv')
        self._packages(site)
        (site / 'sitecustomize.py').write_text(
            "import atexit,sys,warnings\n"
            "print('site banner', end='')\n"
            "warnings.warn('benign site warning')\n"
            "atexit.register(lambda: print('site shutdown message', file=sys.stderr))\n",
            encoding='utf-8')
        (site / 'requests.py').write_text(
            "import warnings\nwarnings.warn('benign import warning')\n", encoding='utf-8')
        result = self._run(python, self._driver())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('REAL_HELPER_APP_OK', result.stdout)
        self.assertTrue((self.root / 'app-started.json').is_file())
        self.assertFalse((self.root / 'pip-invoked').exists())

    def test_debug_entry_with_broken_project_executable_reaches_real_helper_and_path_runtime(self):
        broken = self.root / ".venv" / "Scripts" / "python.exe"
        broken.parent.mkdir(parents=True)
        shutil.copy2(self.system32 / "where.exe", broken)
        fallback_python, fallback_site = self._venv(self.root / "fallback python")
        self._packages(fallback_site)
        self.env["PATH"] = os.pathsep.join([str(fallback_python.parent), str(self.system32)])
        shutil.copy2(ROOT / "调试启动.bat", self.root)
        shutil.copy2(ROOT / "launch_hidden.vbs", self.root)
        result = subprocess.run(
            [str(self.system32 / "cmd.exe"), "/d", "/c", str(self.root / "调试启动.bat")],
            cwd=self.root, env=self.env, capture_output=True, text=True, encoding="utf-8", errors="replace",
            stdin=subprocess.DEVNULL, timeout=40,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("REAL_HELPER_APP_OK", result.stdout)
        started = json.loads((self.root / "app-started.json").read_text())
        self.assertIn("中文程序输出", result.stdout)
        self.assertEqual(Path(started["python"]), fallback_python)
        self.assertFalse((self.root / "pip-invoked").exists())

    def test_real_probe_timeout_does_not_install_or_start_app(self):
        python, site = self._venv(self.root / ".venv")
        self._packages(site)
        (site / "sitecustomize.py").write_text(
            "import sys,time\nif sys.argv[0] == '-c': time.sleep(5)\n", encoding="utf-8")
        result = self._run(python, self._driver(timeout=0.1))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("No usable", result.stderr)
        self.assertFalse((self.root / "pip-invoked").exists())
        self.assertFalse((self.root / "app-started.json").exists())

    def test_debug_entry_hanging_project_probe_falls_back_and_kills_child(self):
        _, site = self._venv(self.root / ".venv")
        self._packages(site)
        fallback, fallback_site = self._venv(self.root / "fallback python")
        self._packages(fallback_site)
        self.env["PATH"] = os.pathsep.join([str(fallback.parent), str(self.system32)])
        for name in ("调试启动.bat", "launch_hidden.vbs"):
            shutil.copy2(ROOT / name, self.root)
        # Inject a stalled command at the pre-Python probe boundary; retain the
        # real WSH deadline, process-tree cleanup, fallback and helper execution.
        script = self.root / "launch_hidden.vbs"
        text = script.read_text(encoding="utf-8")
        text = text.replace('probe = "import sys;',
            'probe = "import sys,subprocess,time; from pathlib import Path; '
            "(Path('probe-child.pid').write_text(str(subprocess.Popen([sys.executable,'-I','-S','-c',"
            "'import time; time.sleep(25)']).pid)),time.sleep(25)) if '.venv' in sys.executable else None;")
        script.write_text(text, encoding="utf-8")
        started_at = time.monotonic()
        result = subprocess.run(
            [str(self.system32 / "cmd.exe"), "/d", "/c", str(self.root / "调试启动.bat")],
            cwd=self.root, env=self.env, capture_output=True, text=True, encoding="utf-8", errors="replace",
            stdin=subprocess.DEVNULL, timeout=22,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertLess(time.monotonic() - started_at, 22)
        self.assertIn("REAL_HELPER_APP_OK", result.stdout)
        assert_windows_process_exited(self, int((self.root / "probe-child.pid").read_text()))
        self.assertFalse((self.root / "pip-invoked").exists())

    def test_version_probe_skips_site_hooks_but_runtime_keeps_them(self):
        _, site = self._venv(self.root / ".venv")
        self._packages(site)
        (site / "sitecustomize.py").write_text(
            "import sys\nfrom pathlib import Path\n"
            "if sys.argv[0] == '-c' and len(sys.argv)>1:\n"
            " name='runtime-site-hook' if sys.argv[1].startswith('[') else 'unexpected-probe-site-hook'\n"
            " Path(name).touch()\n"
            "elif sys.argv[0].endswith('windows_launcher.py'):\n"
            " Path('unexpected-helper-site-hook').touch()\n"
            "elif sys.argv[0].endswith('小军bn.py'):\n"
            " Path('application-site-hook').touch()\n", encoding="utf-8")
        for name in ("调试启动.bat", "launch_hidden.vbs"):
            shutil.copy2(ROOT / name, self.root)
        result = subprocess.run(
            [str(self.system32 / "cmd.exe"), "/d", "/c", str(self.root / "调试启动.bat")],
            cwd=self.root, env=self.env, capture_output=True, text=True, encoding="utf-8", errors="replace",
            stdin=subprocess.DEVNULL, timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse((self.root / "unexpected-probe-site-hook").exists())
        self.assertFalse((self.root / "unexpected-helper-site-hook").exists())
        self.assertTrue((self.root / "runtime-site-hook").exists())
        self.assertTrue((self.root / "application-site-hook").exists())

    def test_application_lifetime_is_not_limited_by_preparation_job(self):
        python, site = self._venv(self.root / ".venv")
        self._packages(site)
        (self.root / "小军bn.py").write_text(
            "import os,time\nfrom pathlib import Path\n"
            "mode=os.environ['FIXTURE_LIFECYCLE']\n"
            "Path('running-'+mode).write_text(str(os.getpid()))\n"
            "time.sleep(1.8)\nPath('done-'+mode).touch()\nraise SystemExit(7)\n", encoding="utf-8")
        for debug in (True, False):
            mode = "debug" if debug else "hidden"
            with self.subTest(mode=mode):
                self.env["FIXTURE_LIFECYCLE"] = mode
                result = self._run(python, self._driver(timeout=0.8, debug=debug))
                self.assertEqual(result.returncode, 7 if debug else 0, result.stdout + result.stderr)
                started = self.root / ("running-" + mode)
                done = self.root / ("done-" + mode)
                deadline = time.monotonic() + 5
                while not started.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(started.exists())
                if not debug:
                    self.assertFalse(done.exists(), "hidden launcher must return while its app remains running")
                while not done.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(done.exists(), "application was killed with the preparation worker")
                assert_windows_process_exited(self, int(started.read_text()))


def assert_windows_process_exited(test, pid):
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.OpenProcess(0x100000, False, pid)
    if not handle:
        test.assertEqual(ctypes.get_last_error(), 87)  # PID no longer exists
        return
    try:
        test.assertEqual(kernel.WaitForSingleObject(handle, 2000), 0, "owned descendant still running")
    finally:
        kernel.CloseHandle(handle)


@unittest.skipUnless(os.name == "nt", "Windows preparation jobs")
class WindowsPreparationProcessTests(unittest.TestCase):
    def test_timeout_cleans_descendants_in_capture_and_debug_modes(self):
        with tempfile.TemporaryDirectory(prefix="preparation tree 中文 ") as tmp:
            root = Path(tmp)
            parent = (
                "import subprocess,sys,time; from pathlib import Path; "
                "p=subprocess.Popen([sys.executable,'-I','-S','-c','import time; time.sleep(20)']); "
                "Path('child.pid').write_text(str(p.pid)); print('READY',flush=True); time.sleep(20)"
            )
            outsider = subprocess.Popen([sys.executable, "-I", "-S", "-c", "import time; time.sleep(30)"],
                                        creationflags=subprocess.CREATE_NO_WINDOW)
            try:
                for capture in (True, False):
                    with self.subTest(capture=capture):
                        started = time.monotonic()
                        with self.assertRaisesRegex(launcher.LaunchError, "timed out"):
                            launcher._run([sys.executable, "-I", "-S", "-c", parent], root, 2, capture=capture)
                        self.assertLess(time.monotonic() - started, 9)
                        assert_windows_process_exited(self, int((root / "child.pid").read_text()))
                        self.assertIsNone(outsider.poll())
            finally:
                outsider.kill()
                outsider.wait(timeout=5)

    def test_exited_parent_cannot_leave_descendant_holding_output_pipe(self):
        with tempfile.TemporaryDirectory(prefix="preparation exited parent ") as tmp:
            root = Path(tmp)
            command = (
                "import subprocess,sys; from pathlib import Path; "
                "p=subprocess.Popen([sys.executable,'-I','-S','-c','import time; time.sleep(20)']); "
                "Path('child.pid').write_text(str(p.pid)); print('DONE',flush=True)"
            )
            started = time.monotonic()
            with self.assertRaisesRegex(launcher.LaunchError, "timed out"):
                launcher._run([sys.executable, "-I", "-S", "-c", command], root, 2)
            self.assertLess(time.monotonic() - started, 9)
            assert_windows_process_exited(self, int((root / "child.pid").read_text()))

    def test_success_also_releases_preparation_descendants(self):
        with tempfile.TemporaryDirectory(prefix="preparation success ") as tmp:
            root = Path(tmp)
            command = (
                "import subprocess,sys; from pathlib import Path; "
                "p=subprocess.Popen([sys.executable,'-I','-S','-c','import time; time.sleep(20)'],"
                "stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); "
                "Path('child.pid').write_text(str(p.pid)); print('DONE',flush=True)"
            )
            result = launcher._run([sys.executable, "-I", "-S", "-c", command], root, 5)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout.strip(), "DONE")
            assert_windows_process_exited(self, int((root / "child.pid").read_text()))

    def test_job_assignment_failure_cannot_start_requested_command(self):
        @contextlib.contextmanager
        def unavailable_job():
            yield SimpleNamespace(AssignProcessToJobObject=lambda *args: False), 0
        with tempfile.TemporaryDirectory(prefix="preparation assignment ") as tmp:
            root = Path(tmp)
            with patch.object(launcher, "_preparation_job", unavailable_job):
                with self.assertRaises(launcher.LaunchError):
                    launcher._run([sys.executable, "-c", "from pathlib import Path; Path('started').touch()"], root, 2)
            self.assertFalse((root / "started").exists())

@unittest.skipUnless(os.name == "nt", "Windows script hosts only")
class WindowsEntryPointTests(unittest.TestCase):
    def _write_entry_fixture(self, root):
        shutil.copy2(ROOT / "launch_hidden.vbs", root)
        shutil.copy2(ROOT / "调试启动.bat", root)
        (root / "tools").mkdir()
        # A harmless stand-in records real entry-point arguments; no GUI or pip is run.
        (root / "tools" / "windows_launcher.py").write_text(
            "import json,os,sys\nfrom pathlib import Path\n"
            "Path('dispatch.json').write_text(json.dumps([sys.executable,sys.argv[1:]]))\n"
            "print('DISPATCH_DIAGNOSTIC_OK')\n"
            "print('中文诊断输出')\n"
            "sys.exit(int(os.environ.get('LAUNCHER_FIXTURE_EXIT', '0')))\n", encoding="utf-8")

    def test_vbs_and_batch_dispatch_shared_helper_using_project_environment(self):
        with tempfile.TemporaryDirectory(prefix="windows entry 中文 with spaces ") as temp:
            root = Path(temp)
            venv.EnvBuilder(with_pip=False).create(root / ".venv")
            self._write_entry_fixture(root)
            commands = [
                (["cscript", "//nologo", str(root / "launch_hidden.vbs")], []),
                ([os.environ.get("COMSPEC", "cmd.exe"), "/d", "/c", str(root / "调试启动.bat")], ["--debug"]),
            ]
            for command, expected in commands:
                with self.subTest(command=command[0]):
                    result = subprocess.run(command, cwd=root, capture_output=True, text=True,
                                            encoding="utf-8", errors="replace", stdin=subprocess.DEVNULL, timeout=30)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    executable, arguments = json.loads((root / "dispatch.json").read_text())
                    self.assertEqual(Path(executable), root / ".venv" / "Scripts" / "python.exe")
                    self.assertEqual(arguments, expected)
                    if expected:
                        self.assertIn("DISPATCH_DIAGNOSTIC_OK", result.stdout)
                        self.assertIn("中文诊断输出", result.stdout)

    def test_failed_py_launcher_falls_back_to_path_and_preserves_debug_exit(self):
        with tempfile.TemporaryDirectory(prefix="windows fallback 中文 with spaces ") as temp:
            root = Path(temp)
            # A leftover executable may exist while being unable to run Python.
            broken = root / ".venv" / "Scripts" / "python.exe"
            broken.parent.mkdir(parents=True)
            system32 = Path(os.environ["SystemRoot"]) / "System32"
            shutil.copy2(system32 / "where.exe", broken)
            fallback = root / "fallback python"
            venv.EnvBuilder(with_pip=False).create(fallback)
            self._write_entry_fixture(root)
            # where.exe rejects Python's -3 option: this gives the real WSH process
            # an empty failed py probe, independent of any installed system launcher.
            shutil.copy2(system32 / "where.exe", root / "py.exe")
            env = {key: value for key, value in os.environ.items() if key.upper() != "PATH"}
            env["PATH"] = os.pathsep.join([str(broken.parent), str(fallback / "Scripts"), str(system32)])
            env["LAUNCHER_FIXTURE_EXIT"] = "7"
            commands = [
                ([str(system32 / "cscript.exe"), "//nologo", str(root / "launch_hidden.vbs")], []),
                ([str(system32 / "cmd.exe"), "/d", "/c", str(root / "调试启动.bat")], ["--debug"]),
            ]
            for command, expected in commands:
                with self.subTest(command=command[0]):
                    result = subprocess.run(
                        command, cwd=root, env=env, capture_output=True, text=True, errors="replace",
                        stdin=subprocess.DEVNULL, timeout=30,
                    )
                    self.assertEqual(result.returncode, 7, result.stdout + result.stderr)
                    if expected:
                        self.assertIn("DISPATCH_DIAGNOSTIC_OK", result.stdout)
                    executable, arguments = json.loads((root / "dispatch.json").read_text())
                    self.assertEqual(Path(executable), fallback / "Scripts" / "python.exe")
                    self.assertEqual(arguments, expected)

    def test_invalid_local_install_does_not_hide_healthy_local_install(self):
        with tempfile.TemporaryDirectory(prefix="local Python fallback 中文 ") as temp:
            root = Path(temp)
            system32 = Path(os.environ["SystemRoot"]) / "System32"
            local = root / "local apps" / "Programs" / "Python"
            broken = local / "Python9999" / "python.exe"
            broken.parent.mkdir(parents=True)
            shutil.copy2(system32 / "where.exe", broken)
            fallback = local / "Python311"
            venv.EnvBuilder(with_pip=False).create(fallback)
            # User installs place python.exe directly in the version folder.
            local_link = local / "Python311" / "python.exe"
            shutil.copy2(fallback / "Scripts" / "python.exe", local_link)
            self._write_entry_fixture(root)
            shutil.copy2(system32 / "where.exe", root / "py.exe")
            env = {key: value for key, value in os.environ.items() if key.upper() not in ("PATH", "LOCALAPPDATA")}
            env["PATH"] = str(system32)
            env["LOCALAPPDATA"] = str(root / "local apps")
            result = subprocess.run(
                [str(system32 / "cmd.exe"), "/d", "/c", str(root / "调试启动.bat")],
                cwd=root, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace",
                stdin=subprocess.DEVNULL, timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            executable, arguments = json.loads((root / "dispatch.json").read_text())
            self.assertEqual(Path(executable), local_link)
            self.assertEqual(arguments, ["--debug"])


if __name__ == "__main__":
    unittest.main()
