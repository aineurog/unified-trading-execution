"""Exact bidirectional market mapping for the CCXT adapter.

CCXT exposes a ``markets`` mapping keyed by unified symbol. Each entry carries
the venue id, product family, base and quote assets, contract rules, and
precision. This module resolves a UTE :class:`Instrument` to exactly one
market, builds an :class:`Instrument` from a market, and maps trading rules to
:class:`InstrumentSpec`.

Precision is interpreted through the exchange wide ``precisionMode``. A tick
size and a number of decimal places mean different things, so the mode is never
guessed. Significant digit precision cannot be turned into a fixed step and is
rejected rather than approximated. Fractional contract sizes cannot be
represented by the integer UTE multiplier and are rejected for the same reason.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import IntEnum

from unified_trading_execution.ccxt.numeric import as_decimal, decimal_places
from unified_trading_execution.ccxt.profiles import CcxtMarketType
from unified_trading_execution.errors import (
    InvalidSymbolError,
    PlatformError,
    UnsupportedProfileError,
)
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec

_NO_MAXIMUM = Decimal("Infinity")


class CcxtPrecisionMode(IntEnum):
    """CCXT's exchange wide precision interpretation.

    Values match the CCXT constants so a raw ``exchange.precisionMode`` can be
    coerced without importing the vendor SDK.
    """

    DECIMAL_PLACES = 2
    SIGNIFICANT_DIGITS = 3
    TICK_SIZE = 4


def coerce_precision_mode(value: object) -> CcxtPrecisionMode:
    """Return the CCXT precision mode for a raw client value."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise PlatformError(f"CCXT client has an invalid precisionMode: {value!r}")
    try:
        return CcxtPrecisionMode(value)
    except ValueError as exc:
        raise PlatformError(f"CCXT client has an unknown precisionMode: {value!r}") from exc


def resolve_market(
    instrument: Instrument,
    markets: Mapping[str, Mapping[str, object]],
    *,
    market_type: CcxtMarketType,
    subtype: str | None = None,
) -> Mapping[str, object]:
    """Return the one market matching *instrument* for the profile product.

    ``platform_symbol`` may hold the CCXT unified symbol or the venue id and
    narrows the match. A match must also agree on base, quote, settlement
    currency, expiry, and contract size. Zero matches and ambiguous matches are
    rejected; the caller never receives a best guess.
    """
    _require_supported_product(market_type)
    _validate_subtype(market_type, subtype)
    _require_asset_class(instrument, market_type)

    matches: list[Mapping[str, object]] = []
    for market in markets.values():
        if not isinstance(market, Mapping):
            raise PlatformError("CCXT markets entry is not a mapping")
        if _matches_market(instrument, market, market_type, subtype):
            matches.append(market)

    label = _instrument_label(instrument)
    if not matches:
        raise InvalidSymbolError(
            f"No CCXT {market_type.value} market matches {label}"
            + (f" (subtype {subtype})" if subtype is not None else "")
        )
    if len(matches) > 1:
        raise InvalidSymbolError(
            f"CCXT {market_type.value} market for {label} is ambiguous; "
            "set platform_symbol explicitly"
        )
    return matches[0]


def instrument_from_market(
    market: Mapping[str, object],
) -> Instrument:
    """Build the canonical UTE instrument for one CCXT market entry."""
    market_type = _market_type(market)
    base = _text(market, "base")
    quote = _text(market, "quote")
    symbol = _text(market, "symbol")
    label = _market_label(market)

    if market_type == "spot":
        return Instrument(
            symbol=base,
            quote_currency=quote,
            asset_class=AssetClass.SPOT,
            platform_symbol=symbol,
        )

    if market_type in ("swap", "future"):
        settle = _text(market, "settle")
        expiry = None if market_type == "swap" else _expiry_date(market, label)
        return Instrument(
            symbol=base,
            quote_currency=quote,
            asset_class=AssetClass.FUTURES,
            currency=settle,
            expiry=expiry,
            multiplier=_contract_size(market, label),
            platform_symbol=symbol,
        )

    if market_type == "option":
        raise UnsupportedProfileError(f"CCXT option markets are not supported: {label}")
    raise InvalidSymbolError(f"Unsupported CCXT market type {market_type!r} for {label}")


def parse_instrument_spec(
    market: Mapping[str, object],
    *,
    precision_mode: object,
    market_type: CcxtMarketType,
) -> InstrumentSpec:
    """Map one market's precision and limits to an :class:`InstrumentSpec`."""
    label = _market_label(market)
    mode = coerce_precision_mode(precision_mode)
    precision = _mapping(market, "precision", label)
    tick_size = _precision_step(mode, precision.get("price"), field="price", label=label)
    lot_size = _precision_step(mode, precision.get("amount"), field="amount", label=label)

    limits = _mapping_or_empty(market.get("limits"), "limits", label)
    amount_limits = _mapping_or_empty(limits.get("amount"), "amount limits", label)
    cost_limits = _mapping_or_empty(limits.get("cost"), "cost limits", label)

    min_qty = _bound(amount_limits.get("min"), field="amount.min", label=label, default=Decimal(0))
    max_qty = _bound(
        amount_limits.get("max"),
        field="amount.max",
        label=label,
        default=_NO_MAXIMUM,
    )
    min_notional = _bound(
        cost_limits.get("min"),
        field="cost.min",
        label=label,
        default=Decimal(0),
    )
    if min_qty > max_qty:
        raise PlatformError(f"CCXT amount.min exceeds amount.max for {label}")

    max_leverage: Decimal | None = None
    if market_type is not CcxtMarketType.SPOT:
        leverage_limits = _mapping_or_empty(limits.get("leverage"), "leverage limits", label)
        raw_leverage = leverage_limits.get("max")
        if raw_leverage is not None:
            max_leverage = _bound(raw_leverage, field="leverage.max", label=label)
            if max_leverage <= 0:
                raise PlatformError(f"CCXT leverage.max must be positive for {label}")

    return InstrumentSpec(
        tick_size=tick_size,
        lot_size=lot_size,
        min_qty=min_qty,
        max_qty=max_qty,
        min_notional=min_notional,
        price_precision=decimal_places(tick_size),
        qty_precision=decimal_places(lot_size),
        max_leverage=max_leverage,
        min_stop_distance=None,
    )


def _require_supported_product(market_type: CcxtMarketType) -> None:
    if market_type is CcxtMarketType.OPTION:
        raise UnsupportedProfileError("CCXT option profiles are not supported")


def _validate_subtype(market_type: CcxtMarketType, subtype: str | None) -> None:
    if subtype is None:
        return
    if market_type is CcxtMarketType.SPOT:
        raise UnsupportedProfileError(f"Spot profiles cannot declare subtype {subtype!r}")
    if subtype not in ("linear", "inverse"):
        raise UnsupportedProfileError(
            f"Unsupported CCXT futures subtype {subtype!r}; expected linear or inverse"
        )


def _require_asset_class(instrument: Instrument, market_type: CcxtMarketType) -> None:
    expected = AssetClass.SPOT if market_type is CcxtMarketType.SPOT else AssetClass.FUTURES
    if instrument.asset_class is not expected:
        raise InvalidSymbolError(
            f"Instrument {_instrument_label(instrument)} has asset class "
            f"{instrument.asset_class.value}, not {expected.value}"
        )


def _matches_market(
    instrument: Instrument,
    market: Mapping[str, object],
    market_type: CcxtMarketType,
    subtype: str | None,
) -> bool:
    if market.get("type") != market_type.value:
        return False
    if market.get("active") is False:
        return False

    if instrument.platform_symbol is not None and instrument.platform_symbol not in (
        market.get("symbol"),
        market.get("id"),
    ):
        return False

    base = market.get("base")
    quote = market.get("quote")
    if not isinstance(base, str) or not isinstance(quote, str):
        return False
    if base.upper() != instrument.symbol:
        return False
    if quote.upper() != (instrument.quote_currency or ""):
        return False

    if market_type is CcxtMarketType.SPOT:
        return (
            instrument.currency is None
            and instrument.expiry is None
            and instrument.multiplier is None
        )

    if subtype == "linear" and market.get("linear") is not True:
        return False
    if subtype == "inverse" and market.get("inverse") is not True:
        return False

    if instrument.currency is not None:
        settle = market.get("settle")
        if not isinstance(settle, str) or settle.upper() != instrument.currency:
            return False

    raw_expiry = market.get("expiry")
    if market_type is CcxtMarketType.SWAP:
        if raw_expiry is not None or instrument.expiry is not None:
            return False
    else:
        if instrument.expiry != _expiry_date(market, _market_label(market)):
            return False

    raw_size = market.get("contractSize")
    if raw_size is None or instrument.multiplier is None:
        return False
    try:
        size = as_decimal(raw_size, field="contractSize")
    except ValueError:
        return False
    return size == Decimal(instrument.multiplier)


def _precision_step(
    mode: CcxtPrecisionMode,
    value: object,
    *,
    field: str,
    label: str,
) -> Decimal:
    if value is None:
        raise PlatformError(f"CCXT precision.{field} is missing for {label}")
    try:
        raw = as_decimal(value, field=f"precision.{field}")
    except ValueError as exc:
        raise PlatformError(f"CCXT precision.{field} is invalid for {label}") from exc

    if mode is CcxtPrecisionMode.TICK_SIZE:
        if raw <= 0:
            raise PlatformError(f"CCXT precision.{field} must be positive for {label}")
        return raw

    if mode is CcxtPrecisionMode.DECIMAL_PLACES:
        if raw < 0 or raw != raw.to_integral_value():
            raise PlatformError(
                f"CCXT precision.{field} must be a non negative integer for {label}"
            )
        return Decimal(1).scaleb(-int(raw))

    raise PlatformError(
        f"CCXT significant digit precision is not supported for {label}; "
        "a fixed step cannot be derived"
    )


def _bound(
    value: object,
    *,
    field: str,
    label: str,
    default: Decimal | None = None,
) -> Decimal:
    if value is None:
        if default is None:
            raise PlatformError(f"CCXT limits.{field} is required for {label}")
        return default
    try:
        parsed = as_decimal(value, field=f"limits.{field}")
    except ValueError as exc:
        raise PlatformError(f"CCXT limits.{field} is invalid for {label}") from exc
    if parsed < 0:
        raise PlatformError(f"CCXT limits.{field} must not be negative for {label}")
    return parsed


def _contract_size(market: Mapping[str, object], label: str) -> int:
    raw_size = market.get("contractSize")
    if raw_size is None:
        raise PlatformError(f"CCXT market has no contractSize: {label}")
    try:
        size = as_decimal(raw_size, field="contractSize")
    except ValueError as exc:
        raise PlatformError(f"CCXT contractSize is invalid for {label}") from exc
    if size <= 0:
        raise PlatformError(f"CCXT contractSize must be positive for {label}")
    if size != size.to_integral_value():
        raise PlatformError(
            f"CCXT contractSize {size} cannot be represented as an integer multiplier: {label}"
        )
    return int(size)


def _expiry_date(market: Mapping[str, object], label: str) -> date:
    raw_expiry = market.get("expiry")
    if isinstance(raw_expiry, bool) or not isinstance(raw_expiry, (int, float)):
        raise PlatformError(f"CCXT dated future has no valid expiry: {label}")
    milliseconds = int(raw_expiry)
    if milliseconds <= 0:
        raise PlatformError(f"CCXT dated future expiry must be positive: {label}")
    try:
        return datetime.fromtimestamp(milliseconds / 1000, tz=UTC).date()
    except (OverflowError, OSError, ValueError) as exc:
        raise PlatformError(f"CCXT dated future expiry is invalid: {label}") from exc


def _market_type(market: Mapping[str, object]) -> str:
    value = market.get("type")
    if not isinstance(value, str) or not value.strip():
        raise InvalidSymbolError("CCXT market has no type")
    return value


def _text(market: Mapping[str, object], key: str) -> str:
    value = market.get(key)
    if not isinstance(value, str) or not value.strip():
        raise PlatformError(f"CCXT market has invalid {key}: {_market_label(market)}")
    return value


def _mapping(market: Mapping[str, object], key: str, label: str) -> Mapping[str, object]:
    value = market.get(key)
    if not isinstance(value, Mapping):
        raise PlatformError(f"CCXT {key} is missing or invalid for {label}")
    return value


def _mapping_or_empty(value: object, field: str, label: str) -> Mapping[str, object]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise PlatformError(f"CCXT {field} is invalid for {label}")
    return value


def _market_label(market: Mapping[str, object]) -> str:
    for key in ("symbol", "id"):
        value = market.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return "<unknown market>"


def _instrument_label(instrument: Instrument) -> str:
    if instrument.quote_currency is None:
        return instrument.symbol
    return f"{instrument.symbol}/{instrument.quote_currency}"
