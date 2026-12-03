"""Selection stays linear while retaining validation and persistence order."""
from __future__ import annotations

import threading
from pathlib import Path
from types import MethodType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from linux_exchange.runtime import HeadlessExchange, Value
from linux_exchange.worker import Service
from tests import test_linux_frontend as frontend


class CountingAccounts(list):
    def __iter__(self):
        for account in super().__iter__():
            self.visited += 1
            yield account


class LinuxSelectionTests(unittest.TestCase):
    def fixture(self, count=3, *, busy=False):
        accounts = CountingAccounts(dict(id=f"fixture-{i}", selected_var=Value(False),
                                        bnb_topup_var=Value(True)) for i in range(count))
        accounts.visited = 0
        runtime = SimpleNamespace(accounts=accounts, busy=busy, account_meta={}, save_settings=Mock())
        runtime.selected_accounts = MethodType(HeadlessExchange.selected_accounts, runtime)
        service = Service.__new__(Service)
        service.runtime, service.dialog_context = runtime, threading.local()
        service.authenticate = Mock(return_value=("fixture-session", {}))
        return service, runtime

    def select(self, service, rows):
        return service.dispatch({"method": "selection", "payload": {"accounts": rows}})

    def row(self, index, *, selected=True, topup=False):
        return dict(id=f"fixture-{index}", selected=selected, bnb_topup=topup)

    def test_bulk_selection_visits_the_account_list_at_most_twice(self):
        service, runtime = self.fixture(2000, busy=True)
        result = self.select(service, [self.row(i) for i in range(2000)])
        self.assertEqual(result, dict(saved=True, next_run=True))
        self.assertLessEqual(runtime.accounts.visited, 2 * len(runtime.accounts))
        runtime.save_settings.assert_called_once_with()
        self.assertTrue(all(a["selected_var"].get() for a in runtime.accounts))
        self.assertFalse(any(a["bnb_topup_var"].get() for a in runtime.accounts))

    def test_duplicate_ids_keep_last_values_and_save_before_updating_variables(self):
        service, runtime = self.fixture()
        runtime.account_meta = {"fixture-2": {"selected": False, "bnb_topup": True}}
        saved = []
        runtime.save_settings.side_effect = lambda: saved.append((
            dict(runtime.account_meta), [a["selected_var"].get() for a in runtime.accounts]))
        rows = [self.row(1), self.row(0), self.row(1, selected=False, topup=True)]
        self.assertEqual(self.select(service, rows), dict(saved=True, next_run=False))
        self.assertEqual(list(runtime.account_meta), ["fixture-2", "fixture-1", "fixture-0"])
        self.assertEqual(runtime.account_meta["fixture-1"], dict(selected=False, bnb_topup=True))
        self.assertEqual(saved, [(dict(runtime.account_meta), [False, False, False])])
        self.assertEqual([a["selected_var"].get() for a in runtime.accounts], [True, False, False])
        runtime.save_settings.assert_called_once_with()

    def test_invalid_rows_preserve_validation_order_and_leave_all_state_unchanged(self):
        invalid_cases = [
            ([self.row(0), self.row(99)], ValueError, "参与账号不存在"),
            ([self.row(0, selected=1), self.row(99)], ValueError, "账号开关格式无效"),
            ([self.row(99, selected=1)], ValueError, "参与账号不存在"),
            ([self.row(0), self.row(1, topup="true")], ValueError, "账号开关格式无效"),
            ([self.row(0), {"id": [], "selected": True, "bnb_topup": False}], TypeError, "unhashable"),
        ]
        for rows, error, message in invalid_cases:
            with self.subTest(rows=rows):
                service, runtime = self.fixture()
                previous = {"fixture-0": dict(selected=False, bnb_topup=True)}
                runtime.account_meta = dict(previous)
                with self.assertRaisesRegex(error, message):
                    self.select(service, rows)
                self.assertEqual(runtime.account_meta, previous)
                self.assertEqual([a["selected_var"].get() for a in runtime.accounts], [False] * 3)
                runtime.save_settings.assert_not_called()
                self.assertFalse(service.dialog_context.control)

    def test_save_failure_restores_metadata_and_leaves_variables_unchanged(self):
        service, runtime = self.fixture()
        previous = {"fixture-0": dict(selected=False, bnb_topup=True)}
        runtime.account_meta = dict(previous)
        runtime.save_settings.side_effect = OSError("fixture save failure")
        with self.assertRaisesRegex(OSError, "fixture save failure"):
            self.select(service, [self.row(0), self.row(2)])
        self.assertEqual(runtime.account_meta, previous)
        self.assertEqual([a["selected_var"].get() for a in runtime.accounts], [False] * 3)
        self.assertTrue(all(a["bnb_topup_var"].get() for a in runtime.accounts))
        runtime.save_settings.assert_called_once_with()

    def test_empty_selection_keeps_the_existing_single_save(self):
        service, runtime = self.fixture()
        self.assertEqual(self.select(service, []), dict(saved=True, next_run=False))
        self.assertEqual(runtime.account_meta, {})
        runtime.save_settings.assert_called_once_with()

    def test_browser_select_all_checks_selection_once_and_keeps_order(self):
        injection = b"""
window.addEventListener('load',async()=>{
 const oldState=state,oldSelection=selection;
 try{
  let captured;
  selection=async rows=>{captured=rows;};
  for(const mode of ['all','mixed','empty']){
   const accounts=Array.from({length:mode==='empty'?0:2000},(_,i)=>({id:'fixture-'+i,selected:mode==='all'||i<1999,bnb_topup:i%2===0}));
   let calls=0,visited=0;
   accounts.every=predicate=>{calls++;return Array.prototype.every.call(accounts,(a,i)=>{visited++;return predicate(a,i,accounts);});};
   state={...oldState,accounts};await $('select-all').onclick();
   if(calls>1||visited>accounts.length)throw Error('select all scanned '+visited+' rows in '+calls+' checks for '+mode);
   if(captured.length!==accounts.length)throw Error('select all omitted accounts');
   for(let i=0;i<captured.length;i++)if(captured[i].id!==accounts[i].id||captured[i].selected!==(mode!=='all')||captured[i].bnb_topup!==accounts[i].bnb_topup)throw Error('select all changed order or flags');
  }
 }finally{state=oldState;selection=oldSelection;}
});
"""
        read = Path.read_bytes

        def instrument(path):
            source = read(path)
            return source + injection if path == frontend.STATIC / "app.js" else source

        with patch.object(Path, "read_bytes", instrument):
            frontend.LinuxFrontendTests("test_browser_renders_idle_and_busy_and_opens_dialogs").test_browser_renders_idle_and_busy_and_opens_dialogs()
