#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import unittest
import tempfile
import json
import os
import socket
from contextlib import ExitStack
from pathlib import Path
import threading
from unittest.mock import MagicMock, Mock, patch

from exchange_proxy_runtime import ExchangeProxyRuntime
from secret_box import SecretBox
from sensitive_data import redact_sensitive_text


class PinnedProxyRuntimeTests(unittest.TestCase):
    def test_nested_bundle_finds_files_after_same_named_directories(self) -> None:
        for backend in ('sing-box', 'hysteria', 'xray'):
            for windows_names in (False, True):
                with self.subTest(backend=backend, windows_names=windows_names), tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
                    root = Path(directory)
                    bundled = root / 'bundle'
                    folder = bundled / 'bin' / backend
                    folder.mkdir(parents=True)
                    names = [backend + '.exe', backend] if windows_names else [backend, backend + '.exe']
                    executable = folder / names[0]
                    executable.write_bytes(b'fixture-native-runtime')
                    stack.enter_context(patch('exchange_proxy_runtime.BUNDLE_DIR', bundled))
                    stack.enter_context(patch('exchange_proxy_runtime.APP_DIR', root / 'installed'))
                    stack.enter_context(patch('exchange_proxy_runtime.DATA_DIR', root / 'data'))
                    stack.enter_context(patch.object(Path, 'home', return_value=root / 'home'))
                    stack.enter_context(patch('exchange_proxy_runtime.shutil.which', return_value=None))
                    stack.enter_context(patch.dict(os.environ, {'SING_BOX_PATH': '', 'HYSTERIA_PATH': '', 'XRAY_PATH': ''}))
                    stack.enter_context(patch.object(ExchangeProxyRuntime, '_candidate_executable_names', return_value=names))
                    stack.enter_context(patch.object(ExchangeProxyRuntime, '_ensure_sing_box_runtime', side_effect=AssertionError('unexpected download')))
                    stack.enter_context(patch.object(ExchangeProxyRuntime, '_ensure_hysteria_runtime', side_effect=AssertionError('unexpected download')))
                    find = getattr(ExchangeProxyRuntime, 'find_' + backend.replace('-', '_') + '_executable')
                    self.assertEqual(find(), executable)

    def test_directory_override_falls_back_but_regular_file_keeps_its_priority(self) -> None:
        for backend, setting in (('sing-box', 'SING_BOX_PATH'), ('hysteria', 'HYSTERIA_PATH'), ('xray', 'XRAY_PATH')):
            with self.subTest(backend=backend), tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
                root = Path(directory)
                invalid = root / 'directory-override'
                invalid.mkdir()
                fallback = root / 'fixture-runtime'
                fallback.write_bytes(b'fixture-native-runtime')
                stack.enter_context(patch.dict(os.environ, {setting: str(invalid)}))
                stack.enter_context(patch('exchange_proxy_runtime.shutil.which', return_value=None))
                candidates = '_candidate_' + backend.replace('-', '_') + '_paths'
                stack.enter_context(patch.object(ExchangeProxyRuntime, candidates, return_value=[invalid, fallback]))
                find = getattr(ExchangeProxyRuntime, 'find_' + backend.replace('-', '_') + '_executable')
                self.assertEqual(find(), fallback)
                regular = root / 'non-executable-file'
                regular.write_bytes(b'fixture-explicit-runtime')
                regular.chmod(0o600)
                override = {setting: str(regular)}
                if backend != 'xray':
                    override[setting.removesuffix('_PATH') + '_EXECUTABLE_SHA256'] = ExchangeProxyRuntime._file_sha256(regular)
                with patch.dict(os.environ, override):
                    self.assertEqual(find(), regular, 'an existing file must retain its original permission error')

    def test_unavailable_udp_does_not_block_the_sing_box_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            runtime = ExchangeProxyRuntime(Path(directory))
            windows_os = Mock(wraps=os)
            windows_os.name = "nt"
            def allocate(*, require_udp=False):
                if require_udp:
                    raise RuntimeError("test UDP unavailable")
                return 23081
            with patch("exchange_proxy_runtime.os", windows_os), \
                 patch.object(runtime, "_allocate_local_port", side_effect=allocate) as ports, \
                 patch.object(runtime, "_hidden_process_kwargs", return_value={}), \
                 patch.object(runtime, "find_xray_executable") as xray, \
                 patch.object(runtime, "find_sing_box_executable", return_value=Path(directory) / "sing-box"), \
                 patch.object(runtime, "_wait_ready"), \
                 patch("exchange_proxy_runtime.subprocess.Popen") as start:
                self.assertEqual(runtime.ensure_proxy("ss://YWVzLTEyOC1nY206cGFzcw==@example.com:443"), "http://127.0.0.1:23081")
                self.assertEqual([call.kwargs["require_udp"] for call in ports.call_args_list], [True, False])
                self.assertEqual(runtime._backend, "sing-box")
                xray.assert_not_called()
                start.assert_called_once()
                runtime.stop()

    def test_dual_protocol_port_can_be_bound_by_tcp_and_udp(self) -> None:
        port = ExchangeProxyRuntime._allocate_local_port(require_udp=True)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as tcp, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
            tcp.bind(("127.0.0.1", port))
            udp.bind(("127.0.0.1", port))

    def test_dual_protocol_allocation_skips_a_port_rejected_by_tcp(self) -> None:
        sockets = [MagicMock() for _ in range(4)]
        for sock in sockets:
            sock.__enter__.return_value = sock
        sockets[0].getsockname.return_value = ("127.0.0.1", 50001)
        sockets[1].bind.side_effect = PermissionError(10013, "test reserved port")
        sockets[2].getsockname.return_value = ("127.0.0.1", 50002)
        with patch("exchange_proxy_runtime.socket.socket", side_effect=sockets) as factory:
            self.assertEqual(ExchangeProxyRuntime._allocate_local_port(require_udp=True), 50002)
        self.assertEqual([call.args[1] for call in factory.call_args_list], [socket.SOCK_DGRAM, socket.SOCK_STREAM] * 2)
        sockets[1].bind.assert_called_once_with(("127.0.0.1", 50001))
        sockets[3].bind.assert_called_once_with(("127.0.0.1", 50002))
        for sock in sockets:
            sock.__exit__.assert_called_once()

    def test_dual_protocol_allocation_fails_after_bounded_bind_attempts(self) -> None:
        sock = MagicMock()
        sock.__enter__.return_value = sock
        sock.bind.side_effect = PermissionError(10013, "test bind denied")
        with patch("exchange_proxy_runtime.socket.socket", return_value=sock):
            with self.assertRaisesRegex(RuntimeError, "TCP/UDP") as caught:
                ExchangeProxyRuntime._allocate_local_port(require_udp=True)
        self.assertEqual(sock.bind.call_count, 32)
        self.assertIsInstance(caught.exception.__cause__, PermissionError)

    def test_xray_probe_requires_dual_protocol_port(self) -> None:
        for backend in ("xray", "sing-box", "hysteria"):
            with self.subTest(backend=backend), tempfile.TemporaryDirectory() as directory:
                runtime = ExchangeProxyRuntime(Path(directory))
                with patch.object(runtime, "_allocate_local_port", return_value=23080) as allocate, \
                     patch.object(runtime, "find_xray_executable", return_value=Path(directory) / "xray"), \
                     patch.object(runtime, "find_sing_box_executable", return_value=Path(directory) / "sing-box"), \
                     patch.object(runtime, "find_hysteria_executable", return_value=Path(directory) / "hysteria"), \
                     patch.object(runtime, "_wait_local_port_ready"), \
                     patch("exchange_proxy_runtime.subprocess.Popen") as start:
                    self.assertEqual(runtime.probe_backend_launch(backend), backend)
                    allocate.assert_called_once_with(require_udp=backend == "xray")
                    start.return_value.terminate.assert_called_once()

    HYSTERIA2_URI = (
        "hysteria2://secret-auth@example.com:443/?insecure=1&"
        "pinSHA256=EB%3A70%3A12%3ABF%3A67%3AA3%3A93%3A89%3A95%3ACF%3A84%3A70%3A25%3A20%3A25%3A24%3A"
        "68%3ACF%3ADC%3A0A%3AC3%3A11%3A22%3A33%3A44%3A55%3A66%3A77%3A88%3A99%3AAA%3ABB&"
        "sni=ucloud-hy2.local#UCloud-HY2"
    )

    def test_pinned_asset_uses_fixed_url_and_sha256(self) -> None:
        with patch.object(ExchangeProxyRuntime, "_runtime_platform_tag", return_value="darwin"), patch.object(
            ExchangeProxyRuntime, "_runtime_arch_tag", return_value="arm64"
        ):
            name, url, digest = ExchangeProxyRuntime._pinned_sing_box_asset()
        self.assertEqual(name, "sing-box-1.13.5-darwin-arm64.tar.gz")
        self.assertIn("/releases/download/v1.13.5/", url)
        self.assertEqual(digest, "sha256:7700717680c2aa6eb9b034d7114fd16d6f205039255ea406fdd6eb7e3b93d991")

    def test_unknown_architecture_is_not_downloaded_from_latest(self) -> None:
        with patch.object(ExchangeProxyRuntime, "_runtime_platform_tag", return_value="linux"), patch.object(
            ExchangeProxyRuntime, "_runtime_arch_tag", return_value="mips64"
        ):
            with self.assertRaisesRegex(RuntimeError, "固定 sing-box"):
                ExchangeProxyRuntime._pinned_sing_box_asset()

    def test_hysteria_asset_uses_fixed_official_release_and_sha256(self) -> None:
        with patch.object(ExchangeProxyRuntime, "_runtime_platform_tag", return_value="windows"), patch.object(
            ExchangeProxyRuntime, "_runtime_arch_tag", return_value="amd64"
        ):
            name, url, digest = ExchangeProxyRuntime._pinned_hysteria_asset()
        self.assertEqual(name, "hysteria-windows-amd64.exe")
        self.assertIn("apernet/hysteria/releases/download/app/v2.9.2", url)
        self.assertEqual(digest, "sha256:103c7258384d0ebbf0d19ca4bec50d6cb9b0b7be33f5b76f004fed0a8805ff9f")

    def test_hysteria2_uri_and_full_certificate_pin_are_preserved(self) -> None:
        self.assertEqual(ExchangeProxyRuntime.validate_hysteria2_uri(self.HYSTERIA2_URI), self.HYSTERIA2_URI)
        with tempfile.TemporaryDirectory(prefix="xiaojun-hysteria-config-test-") as tmpdir:
            runtime = ExchangeProxyRuntime(Path(tmpdir))
            config_path = runtime._write_hysteria_config(self.HYSTERIA2_URI, 12345)
            payload = json.loads(config_path.read_text(encoding="utf-8"))
        self.assertEqual(payload["server"], self.HYSTERIA2_URI)
        self.assertEqual(payload["http"], {"listen": "127.0.0.1:12345"})
        self.assertIs(payload["fastOpen"], True)
        self.assertNotIn("tls", payload)

    def test_hysteria2_rejects_invalid_certificate_pin(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "证书指纹无效"):
            ExchangeProxyRuntime.validate_hysteria2_uri("hy2://auth@example.com/?pinSHA256=EB%3A70")

    def test_hysteria2_accepts_official_multi_port_format(self) -> None:
        uri = "hysteria2://auth@example.com:123,5000-6000/?insecure=1"
        self.assertEqual(ExchangeProxyRuntime.validate_hysteria2_uri(uri), uri)

    def test_hysteria2_uri_is_redacted_as_one_secret(self) -> None:
        redacted = redact_sensitive_text(f"proxy={self.HYSTERIA2_URI}")
        self.assertNotIn("secret-auth", redacted)
        self.assertNotIn("pinSHA256", redacted)
        self.assertNotIn("ucloud-hy2.local", redacted)

    def test_runtime_snapshot_does_not_return_ss_source(self) -> None:
        runtime = ExchangeProxyRuntime.__new__(ExchangeProxyRuntime)
        runtime._lock = threading.RLock()
        runtime._backend = "sing-box"
        runtime._raw_source = "ss://sensitive-proxy-source"
        runtime._local_proxy_url = "http://127.0.0.1:12345"
        snapshot = runtime.snapshot()
        self.assertNotIn("raw_source", snapshot)
        self.assertTrue(snapshot["source_configured"])

    def test_cached_runtime_requires_authenticated_manifest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-proxy-runtime-test-") as tmpdir:
            executable = Path(tmpdir) / "sing-box"
            executable.write_bytes(b"trusted-runtime")
            local_box = SecretBox(Path(tmpdir) / ".secret.key")
            with patch("exchange_proxy_runtime.SECRET_BOX", local_box):
                ExchangeProxyRuntime._write_sing_box_manifest(executable)
                self.assertTrue(ExchangeProxyRuntime._verify_cached_sing_box(executable))
                self.assertNotIn("trusted-runtime", ExchangeProxyRuntime._sing_box_manifest_path(executable).read_text(encoding="utf-8"))

                executable.write_bytes(b"modified-runtime")
                self.assertFalse(ExchangeProxyRuntime._verify_cached_sing_box(executable))

    def test_cached_hysteria_runtime_requires_authenticated_manifest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-hysteria-runtime-test-") as tmpdir:
            executable = Path(tmpdir) / "hysteria"
            executable.write_bytes(b"trusted-hysteria-runtime")
            local_box = SecretBox(Path(tmpdir) / ".secret.key")
            with patch("exchange_proxy_runtime.SECRET_BOX", local_box):
                ExchangeProxyRuntime._write_hysteria_manifest(executable)
                self.assertTrue(ExchangeProxyRuntime._verify_cached_hysteria(executable))
                executable.write_bytes(b"modified-runtime")
                self.assertFalse(ExchangeProxyRuntime._verify_cached_hysteria(executable))

    def test_darwin_runtime_is_adhoc_signed_after_verified_download(self) -> None:
        executable = Path("/tmp/sing-box")
        completed = type("Completed", (), {"returncode": 0, "stderr": "", "stdout": ""})()
        with patch("exchange_proxy_runtime.sys.platform", "darwin"), patch.object(Path, "is_file", return_value=True), patch(
            "exchange_proxy_runtime.subprocess.run", return_value=completed
        ) as run:
            ExchangeProxyRuntime._prepare_darwin_runtime(executable)
        run.assert_called_once_with(
            [str(Path("/usr/bin/codesign")), "--force", "--sign", "-", str(executable)],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )

    def test_explicit_runtime_hash_override_is_optional_but_enforced_when_set(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-proxy-runtime-test-") as tmpdir:
            executable = Path(tmpdir) / "sing-box"
            executable.write_bytes(b"trusted-runtime")
            digest = ExchangeProxyRuntime._file_sha256(executable)
            with patch.dict("exchange_proxy_runtime.os.environ", {"SING_BOX_EXECUTABLE_SHA256": digest}, clear=False):
                ExchangeProxyRuntime._verify_external_sing_box_override(executable)
            with patch.dict("exchange_proxy_runtime.os.environ", {"SING_BOX_EXECUTABLE_SHA256": "0" * 64}, clear=False):
                with self.assertRaisesRegex(RuntimeError, "哈希校验失败"):
                    ExchangeProxyRuntime._verify_external_sing_box_override(executable)

    def test_windows_pid_probe_distinguishes_running_exited_and_access_denied(self) -> None:
        def kernel_with_exit_code(exit_code: int):
            kernel = Mock()
            kernel.OpenProcess.return_value = 123
            kernel.GetExitCodeProcess.side_effect = lambda _handle, output: setattr(
                output._obj,
                "value",
                exit_code,
            ) or 1
            return kernel

        running_kernel = kernel_with_exit_code(259)
        self.assertTrue(
            ExchangeProxyRuntime._windows_pid_is_alive(
                12345,
                kernel32=running_kernel,
                get_last_error=lambda: 0,
            )
        )
        running_kernel.CloseHandle.assert_called_once_with(123)

        exited_kernel = kernel_with_exit_code(0)
        self.assertFalse(
            ExchangeProxyRuntime._windows_pid_is_alive(
                12345,
                kernel32=exited_kernel,
                get_last_error=lambda: 0,
            )
        )

        denied_kernel = Mock()
        denied_kernel.OpenProcess.return_value = 0
        self.assertTrue(
            ExchangeProxyRuntime._windows_pid_is_alive(
                12345,
                kernel32=denied_kernel,
                get_last_error=lambda: 5,
            )
        )
        self.assertFalse(
            ExchangeProxyRuntime._windows_pid_is_alive(
                12345,
                kernel32=denied_kernel,
                get_last_error=lambda: 87,
            )
        )

    def test_windows_process_enumeration_parses_pid_and_command_line(self) -> None:
        completed = type(
            "Completed",
            (),
            {
                "returncode": 0,
                "stdout": "54321\tC:\\runtime\\sing-box.exe run -c C:\\data\\exchange.json\n",
            },
        )()
        with patch("exchange_proxy_runtime.os.name", "nt"), patch.object(
            ExchangeProxyRuntime,
            "_hidden_process_kwargs",
            return_value={},
        ), patch("exchange_proxy_runtime.subprocess.run", return_value=completed) as run:
            processes = ExchangeProxyRuntime._runtime_process_commands()

        self.assertEqual(
            processes,
            [(54321, "C:\\runtime\\sing-box.exe run -c C:\\data\\exchange.json")],
        )
        self.assertEqual(run.call_args.args[0][0], "powershell.exe")

    def test_stale_runtime_cleanup_stops_matching_process_and_removes_config(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-proxy-cleanup-test-") as tmpdir:
            runtime = ExchangeProxyRuntime(Path(tmpdir), runtime_name="exchange")
            config_path = Path(tmpdir) / "exchange_ss_proxy_12345_0123456789.json"
            config_path.write_text("{}", encoding="utf-8")
            command = f"/trusted/sing-box run -c {config_path}"
            with patch.object(runtime, "_pid_is_alive", side_effect=lambda pid: int(pid) != 12345), patch.object(
                runtime, "_runtime_process_commands", return_value=[(54321, command)]
            ), patch.object(runtime, "_terminate_runtime_processes", return_value=set()) as terminate:
                result = runtime.cleanup_stale_runtime()

            self.assertEqual(result, (1, 1))
            self.assertFalse(config_path.exists())
            terminate.assert_called_once_with({54321})

    def test_stale_runtime_cleanup_does_not_touch_active_owner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-proxy-cleanup-test-") as tmpdir:
            runtime = ExchangeProxyRuntime(Path(tmpdir), runtime_name="exchange")
            config_path = Path(tmpdir) / f"exchange_ss_proxy_{os.getpid()}_0123456789.json"
            config_path.write_text("{}", encoding="utf-8")
            with patch.object(runtime, "_runtime_process_commands") as process_commands, patch.object(
                runtime, "_terminate_runtime_processes"
            ) as terminate:
                result = runtime.cleanup_stale_runtime()

            self.assertEqual(result, (0, 0))
            self.assertTrue(config_path.exists())
            process_commands.assert_not_called()
            terminate.assert_not_called()

    def test_stale_runtime_cleanup_keeps_config_when_process_cannot_stop(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-proxy-cleanup-test-") as tmpdir:
            runtime = ExchangeProxyRuntime(Path(tmpdir), runtime_name="exchange")
            config_path = Path(tmpdir) / "exchange_hysteria2_proxy_12345_0123456789.json"
            config_path.write_text("{}", encoding="utf-8")
            command = f"/trusted/hysteria -c {config_path}"
            with patch.object(runtime, "_pid_is_alive", side_effect=lambda pid: int(pid) != 12345), patch.object(
                runtime, "_runtime_process_commands", return_value=[(54321, command)]
            ), patch.object(runtime, "_terminate_runtime_processes", return_value={54321}):
                result = runtime.cleanup_stale_runtime()

            self.assertEqual(result, (0, 0))
            self.assertTrue(config_path.exists())


if __name__ == "__main__":
    unittest.main()
