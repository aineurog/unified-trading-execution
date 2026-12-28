"""Translate CCXT account balances and position legs into core types.

CCXT returns floats; every number crosses this boundary through the string based
``Decimal`` path. A position entry becomes exactly one :class:`Position` — a
hedged account that reports two legs for one symbol yields two positions, and
they are never combined. A missing venue position id stays ``None`` rather than
being synthesized from symbol and side, because symbol and side alone do not
identify a position lifetime and must never unlock trailing. The documented
exception is Bitget UTA, whose payloads carry no position id at all: the adapter
derives one qualified by the venue-reported open time instead
(:func:`bitget_position_leg_id`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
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


def bitget_position_leg_id(entry: Mapping[str, object]) -> str | None:
    """Return the derived leg id for a Bitget UTA position entry, or ``None``.

    UTA position payloads carry no venue position id; the venue identifies a
    leg by symbol, position side and open time — the same ``holdSide`` key
    ``place-pos-tpsl`` uses. The id is ``{symbol}:{side}:{createdTime ms}`` and
    the venue-reported open time keeps it unique per position lifetime, so
    closing and reopening the same side yields a different id.
    """
    symbol = entry.get("symbol")
    side = entry.get("side")
    created = _bitget_created_time_ms(entry)
    if (
        not isinstance(symbol, str)
        or not symbol.strip()
        or side not in ("long", "short")
        or created is None
    ):
        return None
    return f"{symbol}:{side}:{created}"


def gate_position_leg_id(entry: Mapping[str, object]) -> str | None:
    """Return the derived leg id for a Gate USDT-M position entry, or ``None``.

    Gate reports no unified position id (``parse_position`` hardcodes it to
    ``None``), so the leg is identified by contract, side, and the venue open
    time CCXT maps to ``timestamp`` — the same lifetime qualification Bitget
    UTA uses. A stream entry without ``timestamp`` yields ``None`` and is
    dropped downstream rather than guessed.
    """
    symbol = entry.get("symbol")
    side = entry.get("side")
    opened = _timestamp_ms_raw(entry.get("timestamp"))
    if (
        not isinstance(symbol, str)
        or not symbol.strip()
        or side not in ("long", "short")
        or opened is None
    ):
        return None
    return f"{symbol}:{side}:{opened}"


def apply_gate_position_identity(position: Position, entry: Mapping[str, object]) -> Position:
    """Return *position* with the Gate derived leg id when the venue omits one."""
    position_id = position.position_id
    if position_id is None:
        position_id = gate_position_leg_id(entry)
    if position_id == position.position_id:
        return position
    return replace(position, position_id=position_id)


def derive_position_leg_id(entry: Mapping[str, object]) -> str | None:
    """Return the derived leg id for a Derive position entry, or ``None``.

    Derive reports ``id=None`` and ``creation_timestamp=0``, so no venue
    identifier or open time exists to qualify a leg. One-way mode keeps
    exactly one signed position per instrument inside a subaccount, so the
    leg identity is the subaccount plus the unified symbol; a direction flip
    keeps the same id so owned protective legs stay attached to the position
    they protect. The subaccount is read from ``info.subaccount_id``, which
    the behavior injects from the portfolio row because the venue omits it
    on the position row itself.
    """
    symbol = entry.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        return None
    info = entry.get("info")
    subaccount = info.get("subaccount_id") if isinstance(info, Mapping) else None
    if subaccount is not None and str(subaccount).strip():
        return f"{subaccount}:{symbol}"
    return symbol


def apply_derive_position_identity(position: Position, entry: Mapping[str, object]) -> Position:
    """Return *position* with the Derive derived leg id when the venue omits one."""
    position_id = position.position_id
    if position_id is None:
        position_id = derive_position_leg_id(entry)
    if position_id == position.position_id:
        return position
    return replace(position, position_id=position_id)


def grvt_position_leg_id(entry: Mapping[str, object]) -> str | None:
    """Return the derived leg id for a GRVT swap position entry, or ``None``.

    GRVT reports no position id; ``event_time`` is a nanosecond update stamp,
    not an open time, so a leg cannot be lifetime-qualified the way Gate or
    Bitget legs are. The account is one-way net per instrument per
    subaccount, so the leg identity is the subaccount id plus the unified
    symbol; a direction flip keeps the same id so position protection stays
    attached to the position it protects. The subaccount is read from
    ``info.sub_account_id``, which the venue reports on every position row.
    """
    symbol = entry.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        return None
    info = entry.get("info")
    subaccount = info.get("sub_account_id") if isinstance(info, Mapping) else None
    if subaccount is not None and str(subaccount).strip():
        return f"{subaccount}:{symbol}"
    return symbol


def apply_grvt_position_identity(position: Position, entry: Mapping[str, object]) -> Position:
    """Return *position* with the GRVT derived leg id and honest open time.

    ``event_time`` is a nanosecond update stamp, so ccxt's ``timestamp`` —
    and therefore ``opened_at`` — reports the last update, not when the leg
    opened. The venue exposes no open time, so ``opened_at`` is cleared
    rather than misreported.
    """
    position_id = position.position_id
    if position_id is None:
        position_id = grvt_position_leg_id(entry)
    opened_at = None
    if position_id == position.position_id and opened_at == position.opened_at:
        return position
    return replace(position, position_id=position_id, opened_at=opened_at)


def _timestamp_ms_raw(value: object) -> int | None:
    """Return a CCXT millisecond timestamp as ``int``, or ``None``."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    if not isinstance(value, (int, float, str)):
        return None
    try:
        milliseconds = int(value)
    except (TypeError, ValueError):
        return None
    return milliseconds if milliseconds > 0 else None


def apply_bitget_position_identity(position: Position, entry: Mapping[str, object]) -> Position:
    """Return *position* with Bitget UTA identity fields filled in.

    Fills ``position_id`` from :func:`bitget_position_leg_id` when the venue
    reported none, and replaces ``opened_at`` with the venue ``createdTime``:
    ccxt maps the UTA ``timestamp`` to ``updatedTime``, which drifts on every
    update and cannot identify when the leg opened.
    """
    position_id = position.position_id
    if position_id is None:
        position_id = bitget_position_leg_id(entry)
    opened_at = _bitget_opened_at(entry) or position.opened_at
    if position_id == position.position_id and opened_at == position.opened_at:
        return position
    return replace(position, position_id=position_id, opened_at=opened_at)


def _bitget_created_time_ms(entry: Mapping[str, object]) -> int | None:
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    created = info.get("createdTime")
    if created is None or created == "" or isinstance(created, bool):
        return None
    if not isinstance(created, (int, float, str)):
        return None
    try:
        milliseconds = int(created)
    except (TypeError, ValueError):
        return None
    return milliseconds if milliseconds > 0 else None


def _bitget_opened_at(entry: Mapping[str, object]) -> datetime | None:
    created = _bitget_created_time_ms(entry)
    if created is None:
        return None
    try:
        return datetime.fromtimestamp(created / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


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
    if contract_size != instrument.multiplier:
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
