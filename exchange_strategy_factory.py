#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping

from exchange_constants import MARKET_STOP_MODE_DEFAULT


@dataclass(frozen=True)
class TradeSettingsSnapshot:
    """Validated settings captured before starting either execution path."""

    trade_account_type: str
    spot_rounds: int
    trade_mode: str
    market_stop_mode: str
    premium_delta_value: Decimal | None
    premium_order_count: int
    premium_append_threshold_value: Decimal | None
    premium_partial_fill: bool
    bnb_fee_stop_value: Decimal | None
    bnb_topup_amount_value: Decimal | None
    reprice_threshold_value: Decimal | None
    ladder_layout: str
    ladder_min_pool_notional_value: Decimal | None
    ladder_sell_premium_enabled: bool
    ladder_sell_premium_value: Decimal | None
    futures_symbol: str
    futures_rounds: int
    futures_amount_value: Decimal | None
    futures_leverage: int
    futures_margin_type: str
    futures_side: str
    earn_asset: str
    earn_amount_value: Decimal | None
    earn_amount_all: bool
    earn_auto_subscribe: bool
    earn_auto_subscribe_only: bool

    @classmethod
    def from_mapping(cls, trade_settings: Mapping[str, object]) -> TradeSettingsSnapshot:
        return cls(
            trade_account_type=str(trade_settings["trade_account_type"]),
            spot_rounds=int(trade_settings["spot_rounds"]),
            trade_mode=str(trade_settings["trade_mode"]),
            market_stop_mode=str(trade_settings.get("market_stop_mode", MARKET_STOP_MODE_DEFAULT)),
            premium_delta_value=trade_settings["premium_delta_value"],
            premium_order_count=int(trade_settings["premium_order_count"]),
            premium_append_threshold_value=trade_settings["premium_append_threshold_value"],
            premium_partial_fill=bool(trade_settings["premium_partial_fill"]),
            bnb_fee_stop_value=trade_settings["bnb_fee_stop_value"],
            bnb_topup_amount_value=trade_settings["bnb_topup_amount_value"],
            reprice_threshold_value=trade_settings["reprice_threshold_value"],
            ladder_layout=str(trade_settings["ladder_layout"]),
            ladder_min_pool_notional_value=trade_settings["ladder_min_pool_notional_value"],
            ladder_sell_premium_enabled=bool(trade_settings["ladder_sell_premium_enabled"]),
            ladder_sell_premium_value=trade_settings["ladder_sell_premium_value"],
            futures_symbol=str(trade_settings["futures_symbol"]),
            futures_rounds=int(trade_settings["futures_rounds"]),
            futures_amount_value=trade_settings["futures_amount_value"],
            futures_leverage=int(trade_settings["futures_leverage"]),
            futures_margin_type=str(trade_settings["futures_margin_type"]),
            futures_side=str(trade_settings["futures_side"]),
            earn_asset=str(trade_settings["earn_asset"]),
            earn_amount_value=trade_settings["earn_amount_value"],
            earn_amount_all=bool(trade_settings.get("earn_amount_all")),
            earn_auto_subscribe=bool(trade_settings.get("earn_auto_subscribe")),
            earn_auto_subscribe_only=bool(trade_settings.get("earn_auto_subscribe_only")),
        )


def create_strategy(strategy_type, settings: TradeSettingsSnapshot, *, bnb_topup_amount, **runtime_options):
    """Keep account, callback and batch overrides owned by the caller."""
    return strategy_type(
        spot_rounds=settings.spot_rounds,
        trade_account_type=settings.trade_account_type,
        trade_mode=settings.trade_mode,
        market_stop_mode=settings.market_stop_mode,
        premium_delta=settings.premium_delta_value,
        premium_order_count=settings.premium_order_count,
        premium_append_threshold=settings.premium_append_threshold_value,
        premium_partial_fill=settings.premium_partial_fill,
        bnb_fee_stop_value=settings.bnb_fee_stop_value,
        reprice_threshold_amount=settings.reprice_threshold_value,
        ladder_layout=settings.ladder_layout,
        ladder_min_pool_notional=settings.ladder_min_pool_notional_value,
        ladder_sell_premium_enabled=settings.ladder_sell_premium_enabled,
        ladder_sell_premium=settings.ladder_sell_premium_value,
        futures_symbol=settings.futures_symbol,
        futures_rounds=settings.futures_rounds,
        futures_amount=settings.futures_amount_value,
        futures_leverage=settings.futures_leverage,
        futures_margin_type=settings.futures_margin_type,
        futures_side=settings.futures_side,
        bnb_topup_amount=bnb_topup_amount,
        **runtime_options,
    )
