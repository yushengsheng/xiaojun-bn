"""Host interaction contracts without stores, credentials, windows or network."""
from __future__ import annotations

import logging
import os
from pathlib import Path
import queue
import sys
import threading
import tkinter as tk
from tkinter import messagebox
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from exchange_interaction import interaction_for
from linux_exchange.worker import Service, ServiceInteraction


class ExchangeInteractionTests(unittest.TestCase):
    def test_worker_construction_does_not_replace_desktop_dialogs(self):
        dialogs = {name: getattr(messagebox, name) for name in ("showinfo", "showwarning", "showerror", "askyesno")}
        lock = Mock()
        with patch("linux_exchange.worker.configure_data_directory", return_value=Path("unused-data")), \
                patch.dict(sys.modules, {"app_lock": SimpleNamespace(APP_LOCK=lock)}), patch.dict(os.environ):
            service = Service("unused-data", "unused-token")
        self.assertIs(service.interaction.context, service.dialog_context)
        lock.lock.assert_called_once_with()
        for name, original in dialogs.items():
            self.assertIs(getattr(messagebox, name), original)

    def test_desktop_default_uses_current_dialog_and_uninitialized_tk_is_safe(self):
        owner = object.__new__(tk.Tk)
        with patch.object(messagebox, "showinfo", return_value="desktop") as notice:
            self.assertEqual(interaction_for(owner, messagebox).showinfo("title", "message"), "desktop")
        notice.assert_called_once_with("title", "message")
        replaced_module = SimpleNamespace(showinfo=Mock(return_value="replaced"))
        self.assertEqual(interaction_for(owner, replaced_module).showinfo("title", "message"), "replaced")

    def test_instance_override_does_not_consult_tk_attribute_forwarding(self):
        owner = object.__new__(tk.Tk)
        interaction = Mock()
        owner._exchange_interaction = interaction
        self.assertIs(interaction_for(owner, messagebox), interaction)
        self.assertIs(interaction_for(SimpleNamespace(), messagebox), messagebox)

    def test_service_notice_results_and_request_errors_preserve_host_behavior(self):
        for control in (False, True):
            for method, expected in (("showinfo", True), ("showwarning", True), ("showerror", False)):
                with self.subTest(control=control, method=method):
                    log = Mock()
                    context = threading.local()
                    context.control = control
                    interaction = ServiceInteraction(log, context)
                    call = getattr(interaction, method)
                    if control and method != "showinfo":
                        with self.assertRaisesRegex(ValueError, "^message$"):
                            call("title", "message", parent=object())
                        log.assert_not_called()
                    else:
                        self.assertIs(call("title", "message", parent=object()), expected)
                        log.assert_called_once_with("message")

    def test_confirmation_and_control_are_isolated_between_threads_and_instances(self):
        context = threading.local()
        context.control = context.confirmed = True
        log = Mock()
        interaction = ServiceInteraction(log, context)
        other = ServiceInteraction(Mock(), threading.local())
        self.assertTrue(interaction.askyesno("title", "message"))
        self.assertFalse(other.askyesno("title", "message"))
        observed = []

        def background():
            observed.append(interaction.askyesno("title", "message"))
            observed.append(interaction.showerror("title", "background error"))

        worker = threading.Thread(target=background)
        worker.start()
        worker.join(2)
        self.assertFalse(worker.is_alive())
        self.assertEqual(observed, [False, False])
        log.assert_called_once_with("background error")
        self.assertTrue(interaction.askyesno("title", "message"))

    def test_dispatch_scopes_confirmation_and_clears_context_after_success_or_error(self):
        service = object.__new__(Service)
        service.runtime = object()
        service.authenticate = Mock(return_value=("session", {}))
        service.dialog_context = threading.local()
        service.interaction = ServiceInteraction(Mock(), service.dialog_context)
        service.state = lambda _since: service.interaction.askyesno("title", "message")
        for confirmed, expected in ((True, True), (False, False), (1, False)):
            with self.subTest(confirmed=confirmed):
                self.assertIs(service.dispatch({"method": "state", "payload": {"confirmed": confirmed}}), expected)
                self.assertFalse(service.dialog_context.control)
                self.assertFalse(service.dialog_context.confirmed)
        service.state = lambda _since: service.interaction.showwarning("title", "rejected")
        with self.assertRaisesRegex(ValueError, "^rejected$"):
            service.dispatch({"method": "state", "payload": {"confirmed": True}})
        self.assertFalse(service.dialog_context.control)
        self.assertFalse(service.dialog_context.confirmed)

    def test_runtime_receives_instance_interaction_without_modifying_desktop_dialogs(self):
        service = object.__new__(Service)
        service.runtime = None
        service.command_file = Path("unused-command-file")
        service.run_file = Path("unused-run-file")
        context = threading.local()
        service.interaction = ServiceInteraction(Mock(), context)
        runtime = SimpleNamespace()
        construct = Mock(return_value=runtime)
        dialogs = {name: getattr(messagebox, name) for name in ("showinfo", "showwarning", "showerror", "askyesno")}
        modules = {
            "linux_exchange.runtime": SimpleNamespace(HeadlessExchange=construct),
            "exchange_logging": SimpleNamespace(log_queue=queue.Queue(),
                                                logger=logging.Logger("interaction-test"),
                                                TkLogHandler=logging.Handler),
            "stores": SimpleNamespace(_load_authenticated_config=Mock(), config_or_backup_exists=lambda _path: False),
        }
        with patch.dict(sys.modules, modules):
            service._load_runtime()
        construct.assert_called_once_with(interaction=service.interaction)
        self.assertIs(service.runtime, runtime)
        self.assertEqual(runtime.batch_checkpoint, service._checkpoint_account)
        for name, original in dialogs.items():
            self.assertIs(getattr(messagebox, name), original)


if __name__ == "__main__":
    unittest.main()
