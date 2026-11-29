"""Shared standard-library bootstrap for the Windows source launchers."""

from __future__ import annotations

import argparse
import contextlib
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
PROBE_TIMEOUT = 30
INSTALL_TIMEOUT = 600
REQUIRED_IMPORTS = ("requests", "socks", "eth_account", "eth_utils", "tkinter")
PROBE_PREFIX = "XIAOJUN_RUNTIME_PROBE:"


class LaunchError(RuntimeError):
    pass


def _environment(*, installing: bool = False) -> dict[str, str]:
    env = os.environ.copy()
    if installing:
        # Keep an explicitly selected user site, but prevent pip target redirection.
        env = {key: value for key, value in env.items()
               if key.upper() == "PYTHONUSERBASE" or not key.upper().startswith(("PYTHON", "PIP_"))}
        env["PIP_CONFIG_FILE"] = os.devnull
    env.update(PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    return env


def _run(command: list[str], root: Path, timeout: int, *, capture: bool = True,
         hidden: bool = True, installing: bool = False) -> subprocess.CompletedProcess[str]:
    try:
        if os.name == "nt":
            return _run_windows_preparation(command, root, timeout, capture=capture,
                                            hidden=hidden, installing=installing)
        return subprocess.run(
            command, cwd=root, env=_environment(installing=installing), text=True, encoding="utf-8", errors="replace",
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.STDOUT if capture else None,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if hidden else 0,
            timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise LaunchError(f"Runtime preparation timed out after {timeout} seconds.") from exc
    except OSError as exc:
        raise LaunchError("Could not run the Python runtime. Check the project .venv.") from exc


@contextlib.contextmanager
def _preparation_job():
    # Job ownership survives an intermediate process exiting. Only this preparation
    # worker and its descendants join; the interactive application never does.
    class BasicLimits(ctypes.Structure):
        _fields_ = [("process_time", ctypes.c_int64), ("job_time", ctypes.c_int64),
                    ("flags", wintypes.DWORD), ("min_working_set", ctypes.c_size_t),
                    ("max_working_set", ctypes.c_size_t), ("active_processes", wintypes.DWORD),
                    ("affinity", ctypes.c_size_t), ("priority", wintypes.DWORD),
                    ("scheduling", wintypes.DWORD)]

    class ExtendedLimits(ctypes.Structure):
        _fields_ = [("basic", BasicLimits), ("io", ctypes.c_uint64 * 6),
                    ("process_memory", ctypes.c_size_t), ("job_memory", ctypes.c_size_t),
                    ("peak_process_memory", ctypes.c_size_t), ("peak_job_memory", ctypes.c_size_t)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        limits = ExtendedLimits()
        limits.basic.flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
            raise ctypes.WinError(ctypes.get_last_error())
        yield kernel, job
    finally:
        kernel.CloseHandle(job)


def _run_windows_preparation(command, root, timeout, *, capture, hidden, installing):
    process = None
    try:
        with _preparation_job() as (kernel, job):
            # -S prevents site hooks before the worker has joined its job. The
            # actual command retains the existing runtime's site configuration.
            process = subprocess.Popen(
                [sys.executable, "-I", "-S", "-X", "utf8", str(Path(__file__).resolve()),
                 *(["--debug"] if not hidden else []), "--prepare-worker", *command],
                cwd=root, env=_environment(installing=installing), text=True, encoding="utf-8", errors="replace",
                stdin=subprocess.PIPE, stdout=subprocess.PIPE if capture else None,
                stderr=subprocess.STDOUT if capture else None,
                creationflags=subprocess.CREATE_NO_WINDOW if hidden else 0,
            )
            if not kernel.AssignProcessToJobObject(job, int(process._handle)):
                raise ctypes.WinError(ctypes.get_last_error())
            # The worker cannot spawn the requested command until assignment succeeds.
            output, _ = process.communicate("ready\n", timeout=timeout)
            return subprocess.CompletedProcess(command, process.returncode, output)
    finally:
        # Closing the job kills descendants even if their immediate parent exited.
        if process is not None:
            if process.poll() is None:
                process.kill()
            try:
                process.communicate(timeout=5)
            finally:
                for stream in (process.stdin, process.stdout, process.stderr):
                    if stream is not None:
                        stream.close()


def _probe_json(result: subprocess.CompletedProcess[str]):
    # Site hooks and imports may emit harmless stdout/stderr messages.
    rows = [line[len(PROBE_PREFIX):] for line in (result.stdout or "").splitlines()
            if line.startswith(PROBE_PREFIX)]
    if result.returncode != 0 or len(rows) != 1:
        raise ValueError("The runtime probe did not return a unique successful result.")
    return json.loads(rows[0])


def _runtime_status(python: Path, root: Path) -> dict[str, bool] | None:
    # Existing installations may use user-site packages and either crypto backend.
    # Probe actual imports with the same site configuration used to run the app.
    probe = """
import importlib,json,sys
if sys.version_info < (3, 11):
    raise SystemExit(1)
ready = True
try:
    for name in json.loads(sys.argv[1]):
        importlib.import_module(name)
    for name, attribute in (('cryptography.hazmat.primitives.ciphers.aead', 'AESGCM'),
                            ('Crypto.Cipher', 'AES')):
        try:
            if attribute == 'AES':
                importlib.import_module(name + '.AES')
            else:
                getattr(importlib.import_module(name), attribute)
            break
        except Exception:
            pass
    else:
        ready = False
except Exception:
    ready = False
print('\\nXIAOJUN_RUNTIME_PROBE:' + json.dumps({'ready': ready, 'virtual': sys.prefix != sys.base_prefix}))
"""
    try:
        result = _run([str(python), "-B", "-c", probe, json.dumps(REQUIRED_IMPORTS)],
                      root, PROBE_TIMEOUT)
        status = _probe_json(result)
        if isinstance(status, dict):
            if type(status.get("ready")) is bool and type(status.get("virtual")) is bool:
                return status
    except (LaunchError, ValueError, TypeError):
        pass
    return None


def _runtime_candidates(root: Path):
    candidates = [root / ".venv" / "Scripts" / "python.exe", Path(sys.executable),
                  Path(getattr(sys, "_base_executable", sys.executable))]
    seen = set()

    def unique(candidate):
        if candidate.name.lower() == "pythonw.exe":
            candidate = candidate.with_name("python.exe")
        key = os.path.normcase(str(candidate.resolve()))
        if key not in seen and candidate.is_file():
            seen.add(key)
            return candidate
        return None

    for candidate in candidates:
        candidate = unique(candidate)
        if candidate is not None:
            yield candidate

    py_launcher = shutil.which("py")
    if py_launcher:
        try:
            result = _run([py_launcher, "-3", "-I", "-S", "-X", "utf8", "-c",
                           "import json,sys; print('\\nXIAOJUN_RUNTIME_PROBE:' + json.dumps(sys.executable))"],
                          root, PROBE_TIMEOUT)
            executable = _probe_json(result)
            if isinstance(executable, str) and executable:
                candidate = unique(Path(executable))
                if candidate is not None:
                    yield candidate
        except (LaunchError, ValueError, TypeError):
            pass
    path_python = shutil.which("python")
    if path_python:
        candidate = unique(Path(path_python))
        if candidate is not None:
            yield candidate


def prepare_runtime(root: Path, *, debug: bool = False) -> Path:
    install_target = None
    for python in _runtime_candidates(root):
        status = _runtime_status(python, root)
        if status is None:
            continue
        if status["ready"]:
            return python
        if install_target is None:
            install_target = (python, status["virtual"])
    if install_target is None:
        raise LaunchError("No usable Python runtime was found. Run the debug launcher for diagnostics.")

    python, virtual = install_target
    if debug:
        print("[INFO] Installing missing runtime dependencies from requirements.lock...", flush=True)
    command = [str(python), "-B", "-m", "pip", "--isolated", "install",
               "--no-user" if virtual else "--user", "--disable-pip-version-check",
               "--no-input", "--require-hashes", "--retries", "2", "--timeout", "30",
               "-r", str(root / "requirements.lock")]
    result = _run(command, root, INSTALL_TIMEOUT, capture=not debug, hidden=not debug, installing=True)
    if result.returncode != 0:
        raise LaunchError("Dependency installation failed; the application was not started.")
    status = _runtime_status(python, root)
    if status is None or not status["ready"]:
        raise LaunchError("Runtime dependency imports still fail after installation.")
    return python


def launch(root: Path = ROOT, *, debug: bool = False) -> int:
    root = root.resolve()
    target = root / "小军bn.py"
    if not target.is_file():
        raise LaunchError("Main script was not found.")
    python = prepare_runtime(root, debug=debug)
    if debug:
        # The application is interactive and deliberately has no preparation timeout.
        return subprocess.call([str(python), str(target)], cwd=root, env=_environment())
    pythonw = python.with_name("pythonw.exe")
    executable = pythonw if pythonw.is_file() else python
    subprocess.Popen(
        [str(executable), str(target)], cwd=root, env=_environment(),
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), close_fds=True,
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--prepare-worker", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.prepare_worker is not None:
        if not args.prepare_worker or sys.stdin.readline() != "ready\n":
            return 1
        return subprocess.call(args.prepare_worker, stdin=subprocess.DEVNULL,
                               creationflags=0 if args.debug else getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        return launch(debug=args.debug)
    except (LaunchError, OSError) as exc:
        message = str(exc) if isinstance(exc, LaunchError) else "Cannot access the project runtime files."
        if args.debug:
            print(f"[ERROR] {message}", file=sys.stderr, flush=True)
        elif os.name == "nt":
            ctypes.windll.user32.MessageBoxW(0, message + "\nRun the debug launcher for diagnostics.",
                                           "Launch Failed", 0x10)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
