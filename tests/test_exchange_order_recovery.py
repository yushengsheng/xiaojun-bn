import unittest
from exchange_order_recovery import (
    ORDER_TERMINAL_STATUSES, ORDER_UNFILLED_TERMINAL_STATUSES,
    exchange_operation_scope, order_terminal_status, validate_order_identity,
)


class ExchangeOrderIdentityTests(unittest.TestCase):
    def test_terminal_orders_include_expired_in_match_but_not_partial_fills(self):
        from exchange_binance_client import BinanceClient
        from exchange_strategy import Strategy

        for status in ("FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"):
            with self.subTest(status=status):
                self.assertIn(status, BinanceClient.ORDER_TERMINAL_STATUSES)
                self.assertTrue(order_terminal_status(status.lower()))
                self.assertTrue(Strategy._order_terminal_status(" " + status + " "))
                self.assertEqual(status in ORDER_UNFILLED_TERMINAL_STATUSES, status != "FILLED")
        for status in (None, "", "NEW", "PARTIALLY_FILLED", "PENDING_CANCEL", "UNKNOWN"):
            with self.subTest(status=status):
                self.assertFalse(order_terminal_status(status))
                self.assertFalse(Strategy._order_terminal_status(status))
        self.assertIs(BinanceClient.ORDER_TERMINAL_STATUSES, ORDER_TERMINAL_STATUSES)

    def test_scope_never_contains_api_key(self):
        self.assertNotIn("plain-api-key", exchange_operation_scope("plain-api-key"))

    def test_order_identity_rejects_unrelated_replies(self):
        for changes in ({"orderId": "102"}, {"symbol": "ETHUSDT"}, {"clientOrderId": "other"}, {"side": "SELL"}):
            row = {"orderId": "101", "symbol": "BTCUSDT", "clientOrderId": "original", "side": "BUY", **changes}
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                validate_order_identity(row, symbol="BTCUSDT", order_id="101", client_order_id="original", side="BUY")
