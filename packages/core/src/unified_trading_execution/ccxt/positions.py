"""Translate CCXT account balances and position legs into core types.

CCXT returns floats; every number crosses this boundary through the string based
``Decimal`` path. A position entry becomes exactly one :class:`Position` — a
hedged account that reports two legs for one symbol yields two positions, and
they are never combined. A missing venue position id stays ``None`` rather than
being synthesized from symbol and side, because symbol and side alone do not
identify a position lifetime and must never unlock trailing.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal

from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.position import Balance, Position


def parse_balances(
    response: Mapping[str, object],
    *,
    updated_at: datetime,
) -> dict[str, Balance]:
    """Map a CCXT ``fetch_balance`` response to one :class:`Balance` per currency.

    Only the unified ``free``, ``used``, and ``total`` maps are read; the raw
    ``info`` payload is ignored. Zero balances are dropped because the core
    mirror records an explicit zero when a held currency disappears from the
    platform snapshot. A currency whose ``total`` disagrees with ``free + used``
    is rejected rather than silently reconciled.
    """
    if updated_at.tzinfo is None:
        raise ValueError("updated_at must be timezone-aware (UTC)")

    free_map = _currency_map(response.get("free"), "free")
    used_map = _currency_map(response.get("used"), "used")
    total_map = _currency_map(response.get("total"), "total")

    currencies = set(free_map) | set(used_map) | set(total_map)
    balances: dict[str, Balance] = {}
    for currency in sorted(currencies):
        free = _decimal_or_zero(free_map.get(currency), f"free.{currency}")
        used = _decimal_or_zero(used_map.get(currency), f"used.{currency}")
        raw_total = total_map.get(currency)
        total = (
            free + used if raw_total is None else _decimal_or_zero(raw_total, f"total.{currency}")
        )
        if total != free + used:
            raise PlatformError(
                f"CCXT balance for {currency} violates free + used == total: "
                f"{free} + {used} != {total}"
            )
        if total == 0 and free == 0 and used == 0:
            continue
        balances[currency] = Balance(
            currency=currency,
            free=free,
            used=used,
            total=total,
            updated_at=updated_at,
        )
    return balances


def parse_position(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    fallback_time: datetime,
) -> Position:
    """Build one :class:`Position` from a CCXT unified position entry.

    ``quantity`` is signed (positive long, negative short) and expressed in
    CCXT's unified amount unit, which is what ``create_order`` accepts for the
    same market. When the venue reports a ``contractSize`` it must agree with
    the instrument's multiplier; a disagreement is rejected rather than guessed.

    ``position_id`` is the venue position id verbatim and is ``None`` when the
    venue omits it. ``opened_at`` is the venue's own open timestamp and is
    ``None`` when the venue does not report one; it is never synthesized.
    """
    if fallback_time.tzinfo is None:
        raise ValueError("fallback_time must be timezone-aware (UTC)")

    raw_contracts = entry.get("contracts")
    if raw_contracts is None or raw_contracts == "":
        raise PlatformError("CCXT position entry is missing its contracts quantity")
    contracts = _decimal(raw_contracts, "contracts")

    quantity = _signed_quantity(contracts, entry.get("side"))
    _require_contract_size(entry.get("contractSize"), instrument)

    entry_price = entry.get("entryPrice")
    if entry_price is None or entry_price == "":
        average_entry_price = Decimal("0")
    else:
        average_entry_price = _decimal(entry_price, "entryPrice")
        if average_entry_price < 0:
            raise PlatformError("CCXT position entry has a negative entry price")

    opened_at = _timestamp_ms(entry.get("timestamp"))
    updated_at = _timestamp_ms(entry.get("lastUpdateTimestamp")) or opened_at or fallback_time

    position_id = entry.get("id")
    if not isinstance(position_id, str) or not position_id.strip():
        position_id = None

    return Position(
        instrument=instrument,
        quantity=quantity,
        average_entry_price=average_entry_price,
        updated_at=updated_at,
        position_id=position_id,
        opened_at=opened_at,
    )


def _signed_quantity(contracts: Decimal, side: object) -> Decimal:
    if side is None or side == "":
        return contracts
    if side not in ("long", "short"):
        raise PlatformError(f"CCXT position entry has an unknown side {side!r}")
    if contracts < 0:
        raise PlatformError("CCXT position entry has a negative contracts quantity")
    return contracts if side == "long" else -contracts


def _require_contract_size(raw_contract_size: object, instrument: Instrument) -> None:
    if instrument.asset_class is not AssetClass.FUTURES or instrument.multiplier is None:
        return
    if raw_contract_size is None or raw_contract_size == "":
        return
    contract_size = _decimal(raw_contract_size, "contractSize")
    if contract_size != Decimal(instrument.multiplier):
        raise PlatformError(
            f"CCXT position contract size {contract_size} does not match instrument "
            f"multiplier {instrument.multiplier}"
        )


def _currency_map(value: object, field: str) -> Mapping[str, object]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise PlatformError(f"CCXT balance {field} is not a mapping")
    return value


def _decimal_or_zero(value: object, field: str) -> Decimal:
    if value is None or value == "":
        return Decimal("0")
    return _decimal(value, field)


def _decimal(value: object, field: str) -> Decimal:
    try:
        return as_decimal(value, field=field)
    except ValueError as exc:
        raise PlatformError(f"CCXT position or balance has invalid {field}: {value!r}") from exc


def _timestamp_ms(value: object) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise PlatformError(f"CCXT timestamp is invalid: {value!r}")
    try:
        milliseconds = int(value)
    except (TypeError, ValueError) as exc:
        raise PlatformError(f"CCXT timestamp is invalid: {value!r}") from exc
    if milliseconds <= 0:
        return None
    try:
        return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise PlatformError(f"CCXT timestamp is invalid: {value!r}") from exc
