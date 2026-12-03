"""Owned protective algo orders for OKX linear swaps.

OKX exposes no position TP/SL endpoint at the pinned release. Protection is
expressed as algorithm orders on the venue: ``conditional`` for one side and
``oco`` for both, with ``closeFraction="1"`` so a trigger closes the whole net
position. The venue accepts ``closeFraction`` only for reduce only futures or
swap orders in net mode, and only for stop market orders, so this module
supports market execution on trigger and rejects limit triggers.

Every identifier is derived from the position and its side, which lets a read
or clear after a restart find the adapter's own orders without local state. A
protective order is not a user order and never enters the order mirror.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal

from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import entry_client_order_id
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.order import TpSlAttachment

_PROTECTION_ID_PREFIX = "ute"
_POSITION_HASH_CHARS = 16
_CONTENT_HASH_CHARS = 8
_MARKET_ORDER_PRICES = frozenset({"", "-1"})
_BASIS_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "last",
    TrailingBasis.MARK: "mark",
}
_TYPE_BASES: dict[str, TrailingBasis] = {value: key for key, value in _BASIS_TYPES.items()}
_OKX_CLOSE_FRACTION = "1"
_ORDER_TYPE_OCO = "oco"
_ORDER_TYPE_CONDITIONAL = "conditional"


@dataclass(frozen=True, slots=True)
class OkxProtectionOrder:
    """The arguments of one protective ``create_order`` call."""

    symbol: str
    order_type: str
    side: str
    amount: str
    params: dict[str, object]


@dataclass(frozen=True, slots=True)
class ParsedOkxProtection:
    """The protection sides read back from one owned algo order."""

    take_profit: TpSlAttachment | None
    stop_loss: TpSlAttachment | None
    take_profit_basis: TrailingBasis | None
    stop_loss_basis: TrailingBasis | None


def okx_protection_prefix(position_id: str) -> str:
    """Return the identifier prefix that marks orders owned for one position."""
    if not position_id or not position_id.strip():
        raise ValueError("position_id must be a non empty string")
    digest = hashlib.sha256(position_id.encode("utf-8")).hexdigest()
    return f"{_PROTECTION_ID_PREFIX}{digest[:_POSITION_HASH_CHARS]}"


def okx_protection_client_order_id(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> str:
    """Return the ``algoClOrdId`` for one protective order.

    The id nests the position prefix, a side mask, and a short hash of the
    trigger content, so a replacement at a different price gets a different id
    and an unchanged request stays idempotent. It stays under the 32 character
    OKX cap and uses only alphanumeric characters.
    """
    prefix = okx_protection_prefix(position_id)
    if take_profit_price is None and stop_loss_price is None:
        raise ValueError("at least one protective side is required")
    if take_profit_price is not None and stop_loss_price is not None:
        mask = "o"
    elif take_profit_price is not None:
        mask = "t"
    else:
        mask = "s"
    content = "|".join(
        (
            f"tp={take_profit_price or ''}",
            f"tpType={take_profit_type or ''}",
            f"sl={stop_loss_price or ''}",
            f"slType={stop_loss_type or ''}",
        )
    )
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return f"{prefix}{mask}{digest[:_CONTENT_HASH_CHARS]}"


def build_okx_protection_order(
    *,
    position_id: str,
    symbol: str,
    quantity: Decimal,
    amount: str,
    take_profit_price: str | None,
    stop_loss_price: str | None,
    take_profit_basis: TrailingBasis | None = None,
    stop_loss_basis: TrailingBasis | None = None,
    margin_mode: str | None = None,
) -> OkxProtectionOrder:
    """Translate one protective request for the OKX algo endpoint.

    ``take_profit_price`` and ``stop_loss_price`` are already formatted by the
    connected client. ``quantity`` is the signed position quantity, which sets
    the protective side to the opposite direction. The order type is ``oco``
    when both sides are present and ``conditional`` for one side.
    """
    if take_profit_price is None and stop_loss_price is None:
        raise ValueError("at least one of take profit or stop loss is required")
    if quantity == 0:
        raise ValueError("a protective order needs a non zero position quantity")

    take_profit_type = basis_type(take_profit_basis) if take_profit_price else None
    stop_loss_type = basis_type(stop_loss_basis) if stop_loss_price else None
    client_order_id = okx_protection_client_order_id(
        position_id,
        take_profit_price=take_profit_price,
        stop_loss_price=stop_loss_price,
        take_profit_type=take_profit_type,
        stop_loss_type=stop_loss_type,
    )

    params: dict[str, object] = {
        "algoClOrdId": client_order_id,
        "closeFraction": _OKX_CLOSE_FRACTION,
        "reduceOnly": True,
    }
    if margin_mode is not None:
        params["marginMode"] = margin_mode
    if take_profit_price is not None:
        params["takeProfitPrice"] = take_profit_price
        if take_profit_type is not None:
            params["tpTriggerPxType"] = take_profit_type
    if stop_loss_price is not None:
        params["stopLossPrice"] = stop_loss_price
        if stop_loss_type is not None:
            params["slTriggerPxType"] = stop_loss_type

    return OkxProtectionOrder(
        symbol=symbol,
        order_type=(
            _ORDER_TYPE_OCO if take_profit_price and stop_loss_price else _ORDER_TYPE_CONDITIONAL
        ),
        side="sell" if quantity > 0 else "buy",
        amount=amount,
        params=params,
    )


def basis_type(basis: TrailingBasis | None) -> str | None:
    """Return the OKX trigger price type for a basis, or ``None`` to omit it."""
    if basis is None:
        return None
    return _BASIS_TYPES.get(basis)


def parse_okx_protection_entry(entry: Mapping[str, object]) -> ParsedOkxProtection:
    """Read the protection sides from one owned OKX algo order.

    A limit trigger is rejected rather than approximated, because the adapter
    only places market on trigger orders and a limit would behave differently.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("OKX protective order is missing its raw payload")

    take_profit = _attachment(info, trigger_key="tpTriggerPx", order_key="tpOrdPx")
    stop_loss = _attachment(info, trigger_key="slTriggerPx", order_key="slOrdPx")
    return ParsedOkxProtection(
        take_profit=take_profit,
        stop_loss=stop_loss,
        take_profit_basis=_basis(info.get("tpTriggerPxType")) if take_profit else None,
        stop_loss_basis=_basis(info.get("slTriggerPxType")) if stop_loss else None,
    )


def is_okx_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="okx")
    if not isinstance(candidate, str):
        return False
    return candidate.startswith(okx_protection_prefix(position_id))


def _attachment(
    info: Mapping[str, object],
    *,
    trigger_key: str,
    order_key: str,
) -> TpSlAttachment | None:
    raw_trigger = info.get(trigger_key)
    if raw_trigger is None or raw_trigger == "":
        return None
    trigger = _positive_decimal(raw_trigger, trigger_key)
    raw_order = info.get(order_key)
    if raw_order is not None and raw_order not in ("", "-1"):
        raise PlatformError(
            f"OKX protective order uses a limit execution price in {order_key}; "
            "only market on trigger is supported"
        )
    return TpSlAttachment(trigger_price=trigger)


def _positive_decimal(value: object, field: str) -> Decimal:
    try:
        parsed = as_decimal(value, field=field)
    except ValueError as exc:
        raise PlatformError(f"OKX protective order has an invalid {field}: {value!r}") from exc
    if parsed <= 0:
        raise PlatformError(f"OKX protective order has a non positive {field}: {parsed}")
    return parsed


def _basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _TYPE_BASES.get(value.strip().lower())
