"""Protect onchain dependency ownership and the normal page composition."""
from __future__ import annotations

import ast
from dataclasses import fields
import importlib
from pathlib import Path
import unittest
from unittest.mock import Mock

from onchain_imports import OnchainImportMixin
from onchain_query import OnchainQueryMixin
from onchain_relay_runner import _RelayBatchItem, _relay_confirm_auto_sweep
from onchain_relay_wallets import RelayWalletRecord
from onchain_transfer_runner import OnchainTransferRunnerMixin
from onchain_wallets import OnchainWalletMixin
from page_onchain import OnchainTransferPage
from page_onchain_base import OnchainTransferPageBase


_REPO_ROOT = Path(__file__).resolve().parents[1]
_RELAY_TRANSIENT_DEFAULTS = {
    "_last_forward_gas_fee_wei": 0,
    "_auto_sweep_value_wei": 0,
    "_auto_sweep_pending": False,
    "_auto_sweep_submission_attempted": False,
    "_auto_sweep_target": "",
    "_auto_sweep_txid": "",
    "_auto_sweep_nonce": None,
    "_auto_sweep_submitted_value_wei": 0,
}


def _relay_item() -> _RelayBatchItem:
    record = RelayWalletRecord(
        created_at="", expires_at="", network="BSC", source="source",
        target="target", relay_address="relay", private_key="test-key",
        status="created", batch_id="batch",
    )
    return _RelayBatchItem(
        index=1, row_key="row", source_raw="source", target="target",
        source_private_key="test-key", source_addr="source", relay_record=record,
        relay_private_key="test-key", prefix="[1/1]", relay_name="relay",
        target_name="target", source_label="source", amount_text="1", value_units=1,
    )


class OnchainArchitectureTests(unittest.TestCase):
    def test_mixins_do_not_import_the_gui_base_or_composition_entry(self):
        for filename in (
            "onchain_imports.py", "onchain_query.py",
            "onchain_transfer_runner.py", "onchain_wallets.py",
        ):
            with self.subTest(filename=filename):
                tree = ast.parse((_REPO_ROOT / filename).read_text(encoding="utf-8-sig"))
                imports = set()
                for node in ast.walk(tree):
                    if isinstance(node, ast.ImportFrom):
                        imports.add(node.module)
                    elif isinstance(node, ast.Import):
                        imports.update(alias.name for alias in node.names)
                self.assertTrue(imports.isdisjoint({"page_onchain", "page_onchain_base"}))

    def test_direct_dependencies_keep_the_legacy_facade_objects(self):
        facade = importlib.import_module("page_onchain_base")
        for module_name, names in (
            ("onchain_imports", "Decimal InvalidOperation ONCHAIN_DATA_FILE OnchainPairEntry OnchainSettings Path messagebox re"),
            ("onchain_query", "Decimal EvmToken WithdrawRuntimeParams messagebox queue set_ui_batch_size threading"),
            ("onchain_transfer_runner", "Decimal InvalidOperation WithdrawRuntimeParams messagebox queue random_decimal_between set_ui_batch_size threading"),
            ("onchain_wallets", "BOTH END LEFT RIGHT VERTICAL bind_paste_shortcuts merge_column_values messagebox tk ttk"),
        ):
            module = importlib.import_module(module_name)
            for name in names.split():
                with self.subTest(module=module_name, name=name):
                    self.assertIs(getattr(module, name), getattr(facade, name))

    def test_normal_page_entry_keeps_its_mixin_call_chain(self):
        for name, owner in (
            ("start_batch_transfer", OnchainTransferRunnerMixin),
            ("start_query_balance", OnchainQueryMixin),
            ("open_wallet_generator", OnchainWalletMixin),
            ("import_from_clipboard", OnchainImportMixin),
            ("__init__", OnchainTransferPageBase),
        ):
            with self.subTest(name=name):
                self.assertIs(getattr(OnchainTransferPage, name), getattr(owner, name))

    def test_relay_confirmation_and_accounting_state_stays_with_each_item(self):
        active = _relay_item()
        untouched = _relay_item()
        active._last_forward_gas_fee_wei = 11
        active._auto_sweep_value_wei = 23
        active._auto_sweep_pending = True
        active._auto_sweep_submission_attempted = True
        active._auto_sweep_target = "another-target"
        active._auto_sweep_txid = "submitted-transaction"
        active._auto_sweep_nonce = 7
        active._auto_sweep_submitted_value_wei = 29
        for name, value in _RELAY_TRANSIENT_DEFAULTS.items():
            with self.subTest(name=name):
                self.assertEqual(getattr(untouched, name), value)
        self.assertEqual(active, untouched)
        self.assertEqual(repr(active), repr(untouched))
        for item_field in fields(_RelayBatchItem):
            if item_field.name in _RELAY_TRANSIENT_DEFAULTS:
                self.assertFalse(item_field.init)

    def test_confirmation_of_an_unsubmitted_item_does_not_call_rpc_or_persist(self):
        owner, params = Mock(), Mock()
        _relay_confirm_auto_sweep(owner, params, _relay_item())
        self.assertEqual(owner.mock_calls, [])
        self.assertEqual(params.mock_calls, [])


if __name__ == "__main__":
    unittest.main()
