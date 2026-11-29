"""Exchange setting parsing shared by desktop and Linux, without UI state or I/O."""
from __future__ import annotations

from decimal import Decimal

from exchange_binance_client import BinanceClient
from exchange_constants import (
    FUTURES_LEVERAGE_DEFAULT,
    FUTURES_MARGIN_TYPE_DEFAULT,
    FUTURES_MARGIN_TYPE_LABEL_TO_VALUE,
    FUTURES_MARGIN_TYPE_OPTIONS,
    FUTURES_ROUNDS_DEFAULT,
    FUTURES_SIDE_DEFAULT,
    FUTURES_SIDE_OPTIONS,
    LADDER_LAYOUT_DEFAULT,
    LADDER_LAYOUT_OPTIONS,
    LADDER_MIN_POOL_NOTIONAL_DEFAULT,
    LADDER_SELL_PREMIUM_DEFAULT,
    MARKET_STOP_MODE_BNB,
    MARKET_STOP_MODE_DEFAULT,
    MARKET_STOP_MODE_OPTIONS,
    PREMIUM_APPEND_THRESHOLD_DEFAULT,
    PREMIUM_ORDER_COUNT_DEFAULT,
    REPRICE_THRESHOLD_DEFAULT,
    SPOT_ROUNDS_DEFAULT,
    TRADE_ACCOUNT_TYPE_DEFAULT,
    TRADE_ACCOUNT_TYPE_EARN,
    TRADE_ACCOUNT_TYPE_OPTIONS,
    TRADE_ACCOUNT_TYPE_SPOT,
    TRADE_MODE_AUTO_LADDER,
    TRADE_MODE_CONVERT,
    TRADE_MODE_DEFAULT,
    TRADE_MODE_LADDER,
    TRADE_MODE_MARKET,
    TRADE_MODE_OPTIONS,
    TRADE_MODE_PREMIUM,
)
from exchange_stocks import STOCK_FIELDS, STOCK_TYPE, StockSettings
from input_validation import MAX_WAIT_SECONDS, bounded_int, finite_decimal


TRADE_SETTING_FIELDS = (
    "trade_account_type",
    "trade_mode",
    "market_stagger_enabled",
    "spot_symbol",
    "spot_rounds",
    "futures_rounds",
    "premium_delta",
    "premium_order_count",
    "premium_append_threshold",
    "premium_partial_fill",
    "bnb_fee_stop",
    "bnb_topup_amount",
    "reprice_threshold",
    "ladder_layout",
    "ladder_min_pool_notional",
    "ladder_sell_premium_enabled",
    "ladder_sell_premium",
    "futures_symbol",
    "futures_amount",
    "futures_margin_type",
    "futures_side",
    "earn_asset",
    "earn_amount",
    "earn_amount_all",
    "earn_auto_subscribe",
    "futures_leverage",
)


def normalized_entry_text(value, *placeholders):
    text = str(value or "").strip()
    return "" if text in set(placeholders) else text


def normalize_trade_account_type(value) -> str:
    text = str(value or "").strip()
    return text if text in TRADE_ACCOUNT_TYPE_OPTIONS else TRADE_ACCOUNT_TYPE_DEFAULT


def normalize_trade_mode(value) -> str:
    text = str(value or "").strip()
    return text if text in TRADE_MODE_OPTIONS else TRADE_MODE_DEFAULT


def normalize_market_stop_mode(value) -> str:
    text = str(value or "").strip()
    return text if text in MARKET_STOP_MODE_OPTIONS else MARKET_STOP_MODE_DEFAULT


def normalize_futures_margin_type(value) -> str:
    text = str(value or "").strip()
    if not text:
        return FUTURES_MARGIN_TYPE_DEFAULT
    upper_text = text.upper()
    if upper_text in FUTURES_MARGIN_TYPE_OPTIONS:
        return upper_text
    return FUTURES_MARGIN_TYPE_LABEL_TO_VALUE.get(text, FUTURES_MARGIN_TYPE_DEFAULT)


def decimal_field_value(raw_value, field_label: str, *, min_value: Decimal | str | int | float = Decimal("0")) -> Decimal:
    text = str(raw_value or "").strip()
    if not text:
        raise RuntimeError(f"{field_label}不能为空")
    return finite_decimal(text, field_label, minimum=min_value)


def delay_value(raw_value, default: int, placeholder: str) -> int:
    text = normalized_entry_text(raw_value, placeholder)
    if not text:
        return int(default)
    return bounded_int(text, f"{placeholder}延迟(毫秒)", minimum=0, maximum=MAX_WAIT_SECONDS * 1000)


def rate_limit_wait_seconds_value(raw_value) -> int:
    try:
        value = int(str(raw_value or "").strip())
    except Exception as exc:
        raise RuntimeError("限流等待秒数格式不正确") from exc
    if value < 1 or value > 3600:
        raise RuntimeError("限流等待秒数必须在 1-3600 之间")
    return value


def trade_setting_updates(values):
    """Return the existing display normalizations, including before validation fails."""
    updates = {}
    raw = str(values["spot_symbol"] or "")
    normalized = BinanceClient.normalize_trade_symbol(raw)
    if raw.strip() and raw != normalized:
        updates["spot_symbol"] = normalized
    layout = str(values["ladder_layout"] or LADDER_LAYOUT_DEFAULT).strip()
    if layout not in LADDER_LAYOUT_OPTIONS:
        updates["ladder_layout"] = LADDER_LAYOUT_DEFAULT
    raw = str(values["futures_symbol"] or "")
    normalized = BinanceClient.normalize_trade_symbol(raw)
    if raw.strip() and raw != normalized:
        updates["futures_symbol"] = normalized
    raw = str(values["earn_asset"] or "")
    normalized = raw.strip().upper()
    if raw.strip() and raw != normalized:
        updates["earn_asset"] = normalized
    return updates


def parse_trade_mode_settings(
    values,
    *,
    stock_settings=None,
    trade_account_type_override=None,
    earn_amount_override=None,
    earn_amount_all_override=None,
    earn_auto_subscribe_override=None,
) -> dict[str, object]:
    stock_settings = {**STOCK_FIELDS, **(stock_settings or {})}
    account_type_raw = (
        values["trade_account_type"]
        if trade_account_type_override is None
        else trade_account_type_override
    )
    trade_account_type = normalize_trade_account_type(account_type_raw)
    mode = normalize_trade_mode(values["trade_mode"])
    market_stop_mode = normalize_market_stop_mode(
        values.get("market_stop_mode", MARKET_STOP_MODE_DEFAULT)
    )
    market_stagger_enabled = bool(values["market_stagger_enabled"])
    spot_symbol_raw = str(values["spot_symbol"] or "")
    spot_symbol = BinanceClient.normalize_trade_symbol(spot_symbol_raw)
    try:
        stored_rounds = int(values["spot_rounds"])
    except Exception:
        stored_rounds = SPOT_ROUNDS_DEFAULT
    try:
        stored_futures_rounds = int(values["futures_rounds"])
    except Exception:
        stored_futures_rounds = FUTURES_ROUNDS_DEFAULT

    premium_text = str(values["premium_delta"] or "").strip()
    premium_order_count_text = str(values["premium_order_count"] or PREMIUM_ORDER_COUNT_DEFAULT).strip()
    premium_append_threshold_text = str(values["premium_append_threshold"] or "").strip()
    premium_partial_fill = bool(values["premium_partial_fill"])
    fee_stop_text = str(values["bnb_fee_stop"] or "").strip()
    bnb_topup_text = str(values["bnb_topup_amount"] or "").strip()
    reprice_threshold_text = str(values["reprice_threshold"] or "").strip()
    ladder_layout = str(values["ladder_layout"] or LADDER_LAYOUT_DEFAULT).strip()
    if ladder_layout not in LADDER_LAYOUT_OPTIONS:
        ladder_layout = LADDER_LAYOUT_DEFAULT
    ladder_min_pool_notional_text = str(
        values["ladder_min_pool_notional"] or LADDER_MIN_POOL_NOTIONAL_DEFAULT
    ).strip()
    ladder_sell_premium_enabled = bool(values["ladder_sell_premium_enabled"])
    ladder_sell_premium_text = str(
        values["ladder_sell_premium"] or LADDER_SELL_PREMIUM_DEFAULT
    ).strip()
    futures_symbol_raw = str(values["futures_symbol"] or "")
    futures_symbol = BinanceClient.normalize_trade_symbol(futures_symbol_raw)
    futures_amount_text = str(values["futures_amount"] or "").strip()
    futures_margin_type = normalize_futures_margin_type(values["futures_margin_type"])
    futures_side = str(values["futures_side"] or FUTURES_SIDE_DEFAULT).strip()
    earn_asset_raw = str(values["earn_asset"] or "")
    earn_asset = earn_asset_raw.strip().upper()
    earn_amount_raw = values["earn_amount"] if earn_amount_override is None else earn_amount_override
    earn_amount_text = str(earn_amount_raw or "").strip()
    earn_amount_all = bool(
        values["earn_amount_all"]
        if earn_amount_all_override is None
        else earn_amount_all_override
    )
    earn_auto_subscribe = bool(
        values["earn_auto_subscribe"]
        if earn_auto_subscribe_override is None
        else earn_auto_subscribe_override
    )
    earn_auto_subscribe_only = False
    premium_value: Decimal | None = None
    premium_order_count = PREMIUM_ORDER_COUNT_DEFAULT
    premium_append_threshold_value = Decimal(PREMIUM_APPEND_THRESHOLD_DEFAULT)
    fee_stop_value: Decimal | None = None
    bnb_topup_value = Decimal("0")
    reprice_threshold_value = Decimal(REPRICE_THRESHOLD_DEFAULT)
    ladder_min_pool_notional_value = Decimal(LADDER_MIN_POOL_NOTIONAL_DEFAULT)
    ladder_sell_premium_value = Decimal(LADDER_SELL_PREMIUM_DEFAULT)
    futures_rounds = stored_futures_rounds if stored_futures_rounds > 0 else FUTURES_ROUNDS_DEFAULT
    futures_amount_value: Decimal | None = None
    earn_amount_value: Decimal | None = None
    try:
        futures_leverage = int(values["futures_leverage"])
    except Exception:
        futures_leverage = FUTURES_LEVERAGE_DEFAULT

    if trade_account_type == TRADE_ACCOUNT_TYPE_SPOT:
        if not spot_symbol:
            raise RuntimeError("现货交易对不能为空")
        if not bnb_topup_text:
            bnb_topup_text = "0"
        if not reprice_threshold_text:
            reprice_threshold_text = REPRICE_THRESHOLD_DEFAULT
        bnb_topup_value = decimal_field_value(bnb_topup_text, "预买BNB金额", min_value=0)
        reprice_threshold_value = decimal_field_value(reprice_threshold_text, "重挂阈值", min_value=0)
        if mode in {TRADE_MODE_LADDER, TRADE_MODE_AUTO_LADDER}:
            ladder_min_pool_notional_value = decimal_field_value(
                ladder_min_pool_notional_text,
                "最小分仓成交额",
                min_value=0,
            )
            if ladder_min_pool_notional_value <= 0:
                raise RuntimeError("最小分仓成交额必须大于 0")
            if ladder_sell_premium_enabled:
                ladder_sell_premium_value = decimal_field_value(
                    ladder_sell_premium_text,
                    "卖出溢价",
                    min_value=0,
                )
                if ladder_sell_premium_value <= 0:
                    raise RuntimeError("勾选溢价挂卖时，卖出溢价必须大于 0")

        if mode in {TRADE_MODE_MARKET, TRADE_MODE_CONVERT}:
            try:
                runtime_rounds = int(values["spot_rounds"])
            except Exception as exc:
                raise RuntimeError(f"{mode}模式下必须填写现货轮次") from exc
            if runtime_rounds < 0:
                raise RuntimeError(f"{mode}模式下现货轮次必须大于等于 0")
            if mode == TRADE_MODE_MARKET and market_stop_mode == MARKET_STOP_MODE_BNB:
                fee_stop_value = decimal_field_value(
                    fee_stop_text,
                    "剩余bnb手续费",
                    min_value=0,
                )
                if fee_stop_value <= 0:
                    raise RuntimeError("剩余bnb手续费必须大于 0")
        else:
            runtime_rounds = stored_rounds if stored_rounds >= 0 else SPOT_ROUNDS_DEFAULT
            if mode == TRADE_MODE_AUTO_LADDER and runtime_rounds == 0:
                raise RuntimeError("自动分仓挂单模式不支持0轮兑换，请将现货轮次设为1或更大")
            if runtime_rounds != 0:
                effective_fee_stop_text = fee_stop_text
                if mode in {TRADE_MODE_LADDER, TRADE_MODE_AUTO_LADDER} and not effective_fee_stop_text:
                    effective_fee_stop_text = "0"
                fee_stop_value = decimal_field_value(
                    effective_fee_stop_text,
                    "剩余bnb手续费",
                    min_value=0,
                )
                if mode == TRADE_MODE_PREMIUM:
                    premium_value = decimal_field_value(premium_text, "溢价", min_value=0)
                    if not premium_append_threshold_text:
                        premium_append_threshold_text = PREMIUM_APPEND_THRESHOLD_DEFAULT
                    try:
                        premium_order_count = int(premium_order_count_text)
                    except Exception as exc:
                        raise RuntimeError("笔数格式不正确") from exc
                    if premium_order_count < 0:
                        raise RuntimeError("笔数不能小于 0")
                    premium_append_threshold_value = decimal_field_value(
                        premium_append_threshold_text,
                        "追加挂单",
                        min_value=0,
                    )
    elif trade_account_type == STOCK_TYPE:
        runtime_rounds = stored_rounds if stored_rounds >= 0 else SPOT_ROUNDS_DEFAULT
        StockSettings.parse(dict(stock_settings))
    elif trade_account_type == TRADE_ACCOUNT_TYPE_EARN:
        runtime_rounds = stored_rounds if stored_rounds >= 0 else SPOT_ROUNDS_DEFAULT
        if not earn_asset:
            raise RuntimeError("理财币种不能为空")
        if earn_amount_all:
            earn_amount_value = None
        else:
            earn_amount_value = (
                decimal_field_value(earn_amount_text, "理财存入数量", min_value=0)
                if earn_amount_text
                else Decimal("0")
            )
            if earn_amount_value <= 0:
                if earn_auto_subscribe:
                    earn_auto_subscribe_only = True
                else:
                    raise RuntimeError("理财存入数量必须大于 0")
    else:
        runtime_rounds = stored_rounds if stored_rounds > 0 else SPOT_ROUNDS_DEFAULT
        try:
            futures_rounds = int(values["futures_rounds"])
        except Exception as exc:
            raise RuntimeError("合约模式下必须填写轮次") from exc
        if futures_rounds < 1:
            raise RuntimeError("合约轮次必须大于等于 1")
        if not futures_symbol:
            raise RuntimeError("合约交易对不能为空")
        futures_amount_value = decimal_field_value(futures_amount_text, "合约下单金额", min_value=0)
        if futures_amount_value <= 0:
            raise RuntimeError("合约下单金额必须大于 0")
        try:
            futures_leverage = int(values["futures_leverage"])
        except Exception as exc:
            raise RuntimeError("合约杠杆格式不正确") from exc
        if futures_leverage < 1 or futures_leverage > 125:
            raise RuntimeError("合约杠杆必须在 1-125 之间")
        futures_margin_type = normalize_futures_margin_type(futures_margin_type)
        if futures_side not in FUTURES_SIDE_OPTIONS:
            futures_side = FUTURES_SIDE_DEFAULT

    return {
        "trade_account_type": trade_account_type,
        "stock_settings": dict(stock_settings),
        "trade_mode": mode,
        "market_stop_mode": market_stop_mode,
        "market_stagger_enabled": market_stagger_enabled,
        "spot_rounds": runtime_rounds,
        "stored_spot_rounds": stored_rounds,
        "spot_symbol": spot_symbol,
        "premium_delta": premium_text,
        "premium_delta_value": premium_value,
        "premium_order_count": premium_order_count,
        "premium_append_threshold": premium_append_threshold_text,
        "premium_append_threshold_value": premium_append_threshold_value,
        "premium_partial_fill": premium_partial_fill,
        "bnb_fee_stop": fee_stop_text,
        "bnb_fee_stop_value": fee_stop_value,
        "bnb_topup_amount": bnb_topup_text,
        "bnb_topup_amount_value": bnb_topup_value,
        "reprice_threshold": reprice_threshold_text,
        "reprice_threshold_value": reprice_threshold_value,
        "ladder_layout": ladder_layout,
        "ladder_min_pool_notional": ladder_min_pool_notional_text,
        "ladder_min_pool_notional_value": ladder_min_pool_notional_value,
        "ladder_sell_premium_enabled": ladder_sell_premium_enabled,
        "ladder_sell_premium": ladder_sell_premium_text,
        "ladder_sell_premium_value": ladder_sell_premium_value,
        "futures_symbol": futures_symbol,
        "futures_rounds": futures_rounds,
        "stored_futures_rounds": stored_futures_rounds,
        "futures_amount": futures_amount_text,
        "futures_amount_value": futures_amount_value,
        "futures_leverage": futures_leverage,
        "futures_margin_type": futures_margin_type,
        "futures_side": futures_side,
        "earn_asset": earn_asset,
        "earn_amount": earn_amount_text,
        "earn_amount_value": earn_amount_value,
        "earn_amount_all": earn_amount_all,
        "earn_auto_subscribe": earn_auto_subscribe,
        "earn_auto_subscribe_only": earn_auto_subscribe_only,
    }
