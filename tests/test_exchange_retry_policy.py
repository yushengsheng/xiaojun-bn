#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import threading
import time
import unittest

import requests

from types import SimpleNamespace
from unittest.mock import patch
from exchange_binance_client import BinanceAPIError, BinanceClient, SharedRateLimitGate
from retry_utils import RetryPolicy, run_with_retries


class _RequestRetryProbe(BinanceClient):
    def __init__(self, request_gate=None, request_stop_event=None):
        self.reset_count = 0
        self._request_gate = request_gate
        self._request_stop_event = request_stop_event
        self.spot = "https://api.binance.com"

    def _reset_session_after_transport_error(self) -> None:
        self.reset_count += 1


class ExchangeRetryPolicyTests(unittest.TestCase):
    def test_generic_retry_helper_retries_exact_attempt_count(self):
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            if calls < 4:
                raise RuntimeError("temporary")
            return "ok"

        result = run_with_retries(
            action,
            policy=RetryPolicy(attempts=10, delay_seconds=0),
            should_retry=lambda _exc: True,
        )

        self.assertEqual(result, "ok")
        self.assertEqual(calls, 4)

    def test_binance_permission_error_retries_with_request_policy(self):
        probe = _RequestRetryProbe()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            if calls < 3:
                raise BinanceAPIError(-2015, "Invalid API-key, IP, or permissions for action.")
            return {"ok": True}

        result = probe._run_request_with_retry(action, max_retries=10, delay=0)

        self.assertEqual(result, {"ok": True})
        self.assertEqual(calls, 3)

    def test_binance_permission_error_never_exceeds_three_requests(self):
        probe = _RequestRetryProbe()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            raise BinanceAPIError(-2015, "Invalid API-key, IP, or permissions for action.")

        with self.assertRaises(BinanceAPIError):
            probe._run_request_with_retry(action, max_retries=10, delay=0)

        self.assertEqual(calls, 3)

    def test_non_retryable_binance_error_still_fails_immediately(self):
        probe = _RequestRetryProbe()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            raise BinanceAPIError(-2010, "Account has insufficient balance")

        with self.assertRaises(BinanceAPIError):
            probe._run_request_with_retry(action, max_retries=10, delay=0)

        self.assertEqual(calls, 1)

    def test_shared_gate_retries_same_request_without_consuming_regular_attempt(self):
        probe = _RequestRetryProbe(SharedRateLimitGate(0.02))
        calls = 0
        started_at = time.monotonic()

        def action():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise BinanceAPIError(-1003, "Too many requests queued.")
            return {"ok": True}

        result = probe._run_request_with_retry(
            action,
            max_retries=1,
            delay=0,
            base=probe.spot,
            path="/api/v3/order",
        )

        self.assertEqual(result, {"ok": True})
        self.assertEqual(calls, 2)
        self.assertGreaterEqual(time.monotonic() - started_at, 0.015)

    def test_shared_gate_honors_longer_retry_after_header(self):
        probe = _RequestRetryProbe(SharedRateLimitGate(0.01))
        response = requests.Response()
        response.status_code = 429
        response.headers["Retry-After"] = "0.04"
        error = requests.exceptions.HTTPError("429 Too Many Requests", response=response)
        calls = 0
        started_at = time.monotonic()

        def action():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise error
            return "ok"

        self.assertEqual(
            probe._run_request_with_retry(
                action,
                max_retries=1,
                delay=0,
                base=probe.spot,
                path="/api/v3/account",
            ),
            "ok",
        )
        self.assertEqual(calls, 2)
        self.assertGreaterEqual(time.monotonic() - started_at, 0.03)

    def test_shared_gate_blocks_all_clients_in_same_batch(self):
        gate = SharedRateLimitGate(0.04)
        probes = [_RequestRetryProbe(gate), _RequestRetryProbe(gate)]
        completed: list[int] = []
        gate.pause()
        started_at = time.monotonic()

        def run_probe(index: int) -> None:
            probes[index]._run_request_with_retry(
                lambda: completed.append(index),
                max_retries=1,
                delay=0,
            )

        threads = [threading.Thread(target=run_probe, args=(index,)) for index in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=1)

        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(sorted(completed), [0, 1])
        self.assertGreaterEqual(time.monotonic() - started_at, 0.03)

    def test_convert_busy_code_is_scoped_to_convert_endpoint(self):
        convert_probe = _RequestRetryProbe(SharedRateLimitGate(0.01))
        convert_calls = 0

        def convert_action():
            nonlocal convert_calls
            convert_calls += 1
            if convert_calls == 1:
                raise BinanceAPIError(-1004, "Server is busy")
            return "ok"

        self.assertEqual(
            convert_probe._run_request_with_retry(
                convert_action,
                max_retries=1,
                delay=0,
                base=convert_probe.spot,
                path="/sapi/v1/convert/getQuote",
            ),
            "ok",
        )
        self.assertEqual(convert_calls, 2)

        futures_probe = _RequestRetryProbe(SharedRateLimitGate(0.01))
        with self.assertRaises(BinanceAPIError):
            futures_probe._run_request_with_retry(
                lambda: (_ for _ in ()).throw(BinanceAPIError(-1004, "Duplicate IP")),
                max_retries=1,
                delay=0,
                base="https://fapi.binance.com",
                path="/fapi/v1/order",
            )

    def test_shared_gate_wait_is_interruptible_by_batch_stop(self):
        stop_event = threading.Event()
        gate = SharedRateLimitGate(1, stop_event=stop_event)
        probe = _RequestRetryProbe(gate)
        gate.pause()
        stop_event.set()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            return "unexpected"

        with self.assertRaisesRegex(RuntimeError, "停止信号"):
            probe._run_request_with_retry(action, max_retries=1, delay=0)
        self.assertEqual(calls, 0)

    def test_shared_gate_wait_is_interruptible_by_account_stop(self):
        batch_stop = threading.Event()
        account_stop = threading.Event()
        gate = SharedRateLimitGate(1, stop_event=batch_stop)
        probe = _RequestRetryProbe(gate, request_stop_event=account_stop)
        gate.pause()
        account_stop.set()

        with self.assertRaisesRegex(RuntimeError, "停止信号"):
            probe._run_request_with_retry(lambda: "unexpected", max_retries=1, delay=0)

    def test_shared_gate_checks_stop_after_cooldown_has_elapsed(self):
        stop_event = threading.Event()
        gate = SharedRateLimitGate(0, stop_event=stop_event)
        probe = _RequestRetryProbe(gate)
        stop_event.set()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            return "unexpected"

        with self.assertRaisesRegex(RuntimeError, "停止信号"):
            probe._run_request_with_retry(action, max_retries=1, delay=0)
        self.assertEqual(calls, 0)

    def test_cleanup_request_can_pass_gate_after_stop(self):
        stop_event = threading.Event()
        gate = SharedRateLimitGate(0, stop_event=stop_event)
        probe = _RequestRetryProbe(gate, request_stop_event=stop_event)
        stop_event.set()
        calls = 0

        def action():
            nonlocal calls
            calls += 1
            return "cancelled"

        result = probe._run_request_with_retry(
            action,
            max_retries=1,
            delay=0,
            ignore_stop_event=True,
        )

        self.assertEqual(result, "cancelled")
        self.assertEqual(calls, 1)

    def test_cleanup_context_allows_followup_requests_after_stop(self):
        stop_event = threading.Event()
        probe = _RequestRetryProbe(SharedRateLimitGate(0), request_stop_event=stop_event)
        stop_event.set()

        with probe.cleanup_requests_after_stop():
            result = probe._run_request_with_retry(lambda: "cleaned", max_retries=1, delay=0)

        self.assertEqual(result, "cleaned")
        with self.assertRaisesRegex(RuntimeError, "停止信号"):
            probe._run_request_with_retry(lambda: "unexpected", max_retries=1, delay=0)

    def test_longest_limit_survives_stopped_task_and_shorter_reply(self):
        owner = SimpleNamespace()
        stop = threading.Event()
        first = SharedRateLimitGate.for_task(owner, 10, stop_event=stop)
        sibling = SharedRateLimitGate.for_task(owner, 10)
        independent = SharedRateLimitGate.for_task(SimpleNamespace(), 10)
        with patch("exchange_binance_client.time") as clock:
            clock.time.return_value = 1800000000
            clock.monotonic.return_value = 50

            def advance(delay):
                clock.monotonic.return_value += delay

            clock.sleep.side_effect = advance
            probe = _RequestRetryProbe(first)
            exc = BinanceAPIError(-1003, "IP banned until 1800000120000.", status_code=418, retry_after=6)
            limited, delay = probe._shared_rate_limit_details(exc, base="", path="")
            self.assertTrue(limited)
            first.pause(delay)
            stop.set()
            self.assertFalse(first.wait())
            self.assertTrue(independent.wait())
            sibling.pause(20)
            clock.sleep.assert_not_called()
            self.assertTrue(SharedRateLimitGate.for_task(owner, 10).wait())
            clock.sleep.assert_called_once_with(120)

    def test_http_deadlines_fallback_and_retry_after(self):
        gate = SharedRateLimitGate(10)
        probe = _RequestRetryProbe(gate)
        response = requests.Response()
        response.status_code = 418
        response._content = b"IP banned until 1800000120"
        error = requests.HTTPError(response=response)
        with patch("exchange_binance_client.time.time", return_value=1800000000):
            for value, expected in (("30", 120), ("130", 130), ("nan", 120), ("inf", 120),
                                    ("invalid", 120), ("Fri, 15 Jan 2027 08:02:10 GMT", 130)):
                with self.subTest(header=value):
                    response.headers["Retry-After"] = value
                    self.assertEqual(probe._shared_rate_limit_details(error, base="", path=""), (True, expected))
            response._content = b"IP banned until 1799999000."
            response.headers.clear()
            self.assertEqual(gate.pause(probe._shared_rate_limit_details(error, base="", path="")[1]), 10)

    def test_public_query_and_signed_time_sync_respect_limits(self):
        with patch.object(BinanceClient, "_build_session"), patch("exchange_binance_client.time") as clock:
            clock.monotonic.return_value = 0
            clock.time.return_value = 1800000000
            def advance(delay):
                clock.monotonic.return_value += delay
                clock.time.return_value += delay
            clock.sleep.side_effect = advance
            client = BinanceClient("fixture", "fixture", request_gate=SharedRateLimitGate(10))
            def reply(code, body):
                response = requests.Response()
                response.status_code = code
                response._content = body
                return response
            events = []
            replies = iter([
                reply(400, b'{"code":-1003,"msg":"banned until 1800000120000"}'),
                reply(200, b'{"ok":true}'),
                reply(429, b"rate limited"), reply(200, b'{"serverTime":1800000130000}'),
                reply(200, b'{"balance":1}'),
            ])
            def get(url, **kwargs):
                events.append(clock.monotonic())
                return next(replies)
            client.session.get.side_effect = get
            with patch.object(BinanceClient, "_shared_server_time_offset_ms", {}):
                self.assertTrue(client.public_get_query(client.spot, "/api/v3/time", max_retries=1)["ok"])
                self.assertEqual(client.request_query(client.spot, "GET", "/api/v3/account", max_retries=1), {"balance":1})
            self.assertEqual(events, [0, 120, 120, 130, 130])

if __name__ == "__main__":
    unittest.main()
