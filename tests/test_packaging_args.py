#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from tools.pyinstaller_common_args import HIDDEN_IMPORTS, common_pyinstaller_args


class PyInstallerArgsTests(unittest.TestCase):
    def test_hidden_imports_include_split_selftest_modules(self) -> None:
        required = {
            "app_defaults",
            "input_validation",
            "secure_config",
            "operation_journal",
            "daily_logging",
            "process_lock",
            "config_transaction",
            "exchange_funds_recovery",
            "exchange_order_recovery",
            "exchange_interaction",
            "exchange_stocks",
            "exchange_app_stocks",
            "exchange_account_destruction",
            "secure_delete",
            "selftest_basic_checks",
            "selftest_gui_checks",
            "selftest_online_checks",
            "eth_account",
            "eth_utils",
        }
        self.assertTrue(required.issubset(set(HIDDEN_IMPORTS)))

    def test_common_args_are_flat_and_stable(self) -> None:
        with tempfile.TemporaryDirectory(prefix="xiaojun-packaging-test-") as tmpdir:
            version_file = Path(tmpdir) / "version.txt"
            version_file.write_text("v-test", encoding="utf-8")
            args = common_pyinstaller_args(version_file=version_file)
        self.assertEqual(len(args), len([item for item in args if isinstance(item, str)]))
        self.assertEqual(args.count("--hidden-import"), len(HIDDEN_IMPORTS))
        self.assertEqual(len(HIDDEN_IMPORTS), len(set(HIDDEN_IMPORTS)))
        self.assertIn(f"{version_file}{os.pathsep}.", args)

    def test_hooks_preserve_runtime_resources_without_collecting_package_sources(self) -> None:
        args = common_pyinstaller_args(version_file=Path("/missing/version.txt"))
        options = list(zip(args, args[1:]))
        self.assertNotIn("--collect-all", args)
        self.assertEqual(options.count(("--collect-data", "eth_account")), 1)
        self.assertEqual(options.count(("--collect-data", "eth_utils")), 1)
        self.assertEqual(options.count(("--copy-metadata", "cytoolz")), 1)

    def test_build_compiler_and_optional_schema_debugger_are_not_bundled(self) -> None:
        args = common_pyinstaller_args(version_file=Path("/missing/version.txt"))
        excluded = [args[index + 1] for index, value in enumerate(args) if value == "--exclude-module"]
        self.assertEqual(set(excluded), {"setuptools", "rich"})

    def test_runtime_requirement_metadata_retains_dependency_notices(self) -> None:
        args = common_pyinstaller_args(version_file=Path("/missing/version.txt"))
        roots = [args[index + 1] for index, value in enumerate(args) if value == "--recursive-copy-metadata"]
        self.assertEqual(set(roots), {"requests", "cryptography", "eth-account", "PySocks"})
        self.assertEqual(len(roots), len(set(roots)))

    def test_common_args_skip_missing_optional_version_file(self) -> None:
        args = common_pyinstaller_args(version_file=Path("/missing/version.txt"))
        self.assertNotIn("--add-data", args)


if __name__ == "__main__":
    unittest.main()
