#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VERSION_FILE_NAME = "version.txt"

HIDDEN_IMPORTS = (
    "page_onchain",
    "api_clients",
    "eth_account",
    "eth_utils",
    "app_defaults",
    "exchange_binance_client",
    "app_paths",
    "app_lock",
    "app_version",
    "core_models",
    "shared_utils",
    "input_validation",
    "stores",
    "secret_box",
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
    "table_import_utils",
    "task_progress",
    "retry_utils",
    "system_proxy",
)

# Standard hooks own native libraries, CA certificates and dependency metadata.
# These EVM packages also load wordlists, trusted setup and network data at runtime.
COLLECT_DATA = ("eth_account", "eth_utils")
COPY_METADATA = ("cytoolz",)
# Keep licences and notices by following the runtime distributions' requirements.
RECURSIVE_METADATA = ("requests", "cryptography", "eth-account", "PySocks")
# The application loads precompiled libraries and does not compile CFFI modules
# or call Pydantic's optional Rich schema debugger.
EXCLUDED_MODULES = ("setuptools", "rich")


def common_pyinstaller_args(*, version_file: Path | None = None) -> list[str]:
    """Return portable build arguments without requiring a local release tag file."""
    args = [
        "--noconfirm",
        "--clean",
        "--windowed",
        "--noupx",
    ]
    for module_name in HIDDEN_IMPORTS:
        args.extend(("--hidden-import", module_name))
    for package_name in COLLECT_DATA:
        args.extend(("--collect-data", package_name))
    for package_name in COPY_METADATA:
        args.extend(("--copy-metadata", package_name))
    for package_name in RECURSIVE_METADATA:
        args.extend(("--recursive-copy-metadata", package_name))
    for module_name in EXCLUDED_MODULES:
        args.extend(("--exclude-module", module_name))
    candidate = Path(version_file) if version_file is not None else ROOT / VERSION_FILE_NAME
    if candidate.is_file():
        args.extend(("--add-data", f"{candidate}{os.pathsep}."))
    return args


def main() -> int:
    for item in common_pyinstaller_args():
        print(item)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
