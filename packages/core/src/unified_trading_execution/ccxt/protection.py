"""Owned protective orders for linear swap positions.

OKX exposes no position TP/SL endpoint at the pinned release. Protection is
expressed as algorithm orders on the venue: ``conditional`` for one side and
``oco`` for both, with ``closeFraction="1"`` so a trigger closes the whole net
position. The venue accepts ``closeFraction`` only for reduce only futures or
swap orders in net mode, and only for stop market orders, so this module
supports market execution on trigger and rejects limit triggers.

Bitget Classic expresses protection as ``pos_profit``/``pos_loss`` TPSL plan
orders. UTA uses one full-position ``tpsl`` strategy order. Both paths use
market execution on trigger and identifiers owned by the protected position.

Every identifier is derived from the position and its side, which lets a read
or clear after a restart find the adapter's own orders without local state. A
protective order is not a user order and never enters the order mirror.
"""

from __future__ import annotations

import hashlib
import re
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
class ParsedProtection:
    """The protection sides read back from owned protective orders."""

    take_profit: TpSlAttachment | None
    stop_loss: TpSlAttachment | None
    take_profit_basis: TrailingBasis | None
    stop_loss_basis: TrailingBasis | None


def _protection_prefix(position_id: str) -> str:
    if not position_id or not position_id.strip():
        raise ValueError("position_id must be a non empty string")
    digest = hashlib.sha256(position_id.encode("utf-8")).hexdigest()
    return f"{_PROTECTION_ID_PREFIX}{digest[:_POSITION_HASH_CHARS]}"


def okx_protection_prefix(position_id: str) -> str:
    """Return the identifier prefix that marks orders owned for one position."""
    return _protection_prefix(position_id)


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
    prefix = _protection_prefix(position_id)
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


def parse_okx_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read the protection sides from one owned OKX algo order.

    A limit trigger is rejected rather than approximated, because the adapter
    only places market on trigger orders and a limit would behave differently.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("OKX protective order is missing its raw payload")

    take_profit = _attachment(info, trigger_key="tpTriggerPx", order_key="tpOrdPx")
    stop_loss = _attachment(info, trigger_key="slTriggerPx", order_key="slOrdPx")
    return ParsedProtection(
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
    return candidate.startswith(_protection_prefix(position_id))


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
        raise PlatformError(f"protective order has an invalid {field}: {value!r}") from exc
    if parsed <= 0:
        raise PlatformError(f"protective order has a non positive {field}: {parsed}")
    return parsed


def _basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _TYPE_BASES.get(value.strip().lower())


# ---------------------------------------------------------------------------
# Bitget position TPSL plan orders
# ---------------------------------------------------------------------------

_BITGET_PROFIT_PLAN = "pos_profit"
_BITGET_LOSS_PLAN = "pos_loss"
_BITGET_TPSL_PLAN_TYPES = frozenset({_BITGET_PROFIT_PLAN, _BITGET_LOSS_PLAN})
_BITGET_TRIGGER_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "fill_price",
    TrailingBasis.MARK: "mark_price",
}
_BITGET_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _BITGET_TRIGGER_TYPES.items()
}
_BITGET_UTA_TRIGGER_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "market",
    TrailingBasis.MARK: "mark",
}
_BITGET_UTA_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _BITGET_UTA_TRIGGER_TYPES.items()
}


def bitget_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``stopSurplusClientOid``/``stopLossClientOid`` for one position.

    Each side gets its own deterministic id carrying the position prefix, a
    side mask, and a hash of that side's trigger content, so an unchanged
    request stays idempotent and a reprice gets fresh ids. Both stay under
    the 32 character ``clientOid`` cap.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}t{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}s{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def bitget_uta_protection_client_order_id(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> str:
    """Return the client id for one UTA full-position TPSL strategy order."""
    prefix = _protection_prefix(position_id)
    content = "|".join(
        (
            f"tp={take_profit_price or ''}",
            f"tpType={take_profit_type or ''}",
            f"sl={stop_loss_price or ''}",
            f"slType={stop_loss_type or ''}",
        )
    )
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return f"{prefix}u{digest[:_CONTENT_HASH_CHARS]}"


def _bitget_hold_side(quantity: Decimal, *, hedged: bool) -> str:
    """Return the Bitget ``holdSide`` naming the protected position side."""
    if hedged:
        return "long" if quantity > 0 else "short"
    return "buy" if quantity > 0 else "sell"


def _bitget_trigger_type(basis: TrailingBasis | None) -> str | None:
    if basis is None:
        return None
    return _BITGET_TRIGGER_TYPES.get(basis)


def build_bitget_position_tpsl_request(
    *,
    position_id: str,
    venue_symbol: str,
    product_type: str,
    margin_coin: str,
    quantity: Decimal,
    hedged: bool,
    take_profit_price: str | None,
    stop_loss_price: str | None,
    take_profit_basis: TrailingBasis | None = None,
    stop_loss_basis: TrailingBasis | None = None,
) -> dict[str, object]:
    """Build the ``place-pos-tpsl`` body for one position's protection.

    ``venue_symbol`` is the venue market id (``DOGEUSDT``), ``product_type``
    and ``margin_coin`` the Bitget product fields. Sizes and execute prices
    stay empty so each side protects the whole position at market on
    trigger; ``quantity`` only fixes the protected side through
    ``holdSide``.
    """
    if take_profit_price is None and stop_loss_price is None:
        raise ValueError("at least one of take profit or stop loss is required")
    if quantity == 0:
        raise ValueError("a protective order needs a non zero position quantity")

    take_profit_type = _bitget_trigger_type(take_profit_basis) if take_profit_price else None
    stop_loss_type = _bitget_trigger_type(stop_loss_basis) if stop_loss_price else None
    take_profit_id, stop_loss_id = bitget_protection_client_order_ids(
        position_id,
        take_profit_price=take_profit_price,
        stop_loss_price=stop_loss_price,
        take_profit_type=take_profit_type,
        stop_loss_type=stop_loss_type,
    )

    request: dict[str, object] = {
        "marginCoin": margin_coin,
        "productType": product_type,
        "symbol": venue_symbol,
        "holdSide": _bitget_hold_side(quantity, hedged=hedged),
    }
    if take_profit_price is not None:
        request["stopSurplusTriggerPrice"] = take_profit_price
        request["stopSurplusClientOid"] = take_profit_id
        if take_profit_type is not None:
            request["stopSurplusTriggerType"] = take_profit_type
    if stop_loss_price is not None:
        request["stopLossTriggerPrice"] = stop_loss_price
        request["stopLossClientOid"] = stop_loss_id
        if stop_loss_type is not None:
            request["stopLossTriggerType"] = stop_loss_type
    return request


def build_bitget_uta_position_tpsl_request(
    *,
    position_id: str,
    venue_symbol: str,
    product_type: str,
    quantity: Decimal,
    hedged: bool,
    margin_mode: str | None = None,
    take_profit_price: str | None,
    stop_loss_price: str | None,
    take_profit_basis: TrailingBasis | None = None,
    stop_loss_basis: TrailingBasis | None = None,
) -> dict[str, object]:
    """Build a full-position TPSL request for Bitget UTA strategy trading."""
    if take_profit_price is None and stop_loss_price is None:
        raise ValueError("at least one of take profit or stop loss is required")
    if quantity == 0:
        raise ValueError("a protective order needs a non zero position quantity")

    take_profit_type = (
        _bitget_uta_trigger_type(take_profit_basis) if take_profit_price is not None else None
    )
    stop_loss_type = (
        _bitget_uta_trigger_type(stop_loss_basis) if stop_loss_price is not None else None
    )
    request: dict[str, object] = {
        "category": product_type,
        "symbol": venue_symbol,
        "type": "tpsl",
        "tpslMode": "full",
        "side": "sell" if quantity > 0 else "buy",
        "clientOid": bitget_uta_protection_client_order_id(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=take_profit_type,
            stop_loss_type=stop_loss_type,
        ),
    }
    request["posSide"] = "long" if quantity > 0 else "short"
    if not hedged:
        request["reduceOnly"] = "yes"
    if margin_mode is not None:
        request["marginMode"] = margin_mode
    if take_profit_price is not None:
        request.update(
            {
                "takeProfit": take_profit_price,
                "tpOrderType": "market",
            }
        )
        if take_profit_type is not None:
            request["tpTriggerBy"] = take_profit_type
    if stop_loss_price is not None:
        request.update(
            {
                "stopLoss": stop_loss_price,
                "slOrderType": "market",
            }
        )
        if stop_loss_type is not None:
            request["slTriggerBy"] = stop_loss_type
    return request


def parse_bitget_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read protection from a Bitget Classic TPSL plan or UTA strategy order.

    Classic protection is limited to ``pos_profit``/``pos_loss`` whole-position
    plans. A limit execute price is rejected; only market execution on trigger
    is placed.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Bitget protective order is missing its raw payload")

    if info.get("type") == "tpsl":
        take_profit = _bitget_uta_attachment(
            info,
            trigger_key="takeProfit",
            order_type_key="tpOrderType",
            limit_price_key="tpLimitPrice",
        )
        stop_loss = _bitget_uta_attachment(
            info,
            trigger_key="stopLoss",
            order_type_key="slOrderType",
            limit_price_key="slLimitPrice",
        )
        return ParsedProtection(
            take_profit=take_profit,
            stop_loss=stop_loss,
            take_profit_basis=_bitget_uta_basis(info.get("tpTriggerBy")) if take_profit else None,
            stop_loss_basis=_bitget_uta_basis(info.get("slTriggerBy")) if stop_loss else None,
        )

    plan_type = info.get("planType")
    trigger = _positive_decimal(info.get("triggerPrice"), "triggerPrice")
    raw_execute = info.get("executePrice")
    if raw_execute not in (None, "", "0", "-1", 0):
        raise PlatformError(
            "Bitget protective order uses a limit execution price; "
            "only market on trigger is supported"
        )
    basis = _bitget_basis(info.get("triggerType"))
    attachment = TpSlAttachment(trigger_price=trigger)
    if plan_type == _BITGET_PROFIT_PLAN:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    if plan_type == _BITGET_LOSS_PLAN:
        return ParsedProtection(
            take_profit=None,
            stop_loss=attachment,
            take_profit_basis=None,
            stop_loss_basis=basis,
        )
    raise PlatformError(f"Bitget protective order has unsupported plan type {plan_type!r}")


def is_bitget_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's TPSL orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="bitget")
    if not isinstance(candidate, str):
        return False
    return candidate.startswith(_protection_prefix(position_id))


def bitget_protection_plan_type(entry: Mapping[str, object]) -> str:
    """Return the cancel ``planType`` for one owned TPSL plan order."""
    info = entry.get("info")
    plan_type = info.get("planType") if isinstance(info, Mapping) else None
    if plan_type not in _BITGET_TPSL_PLAN_TYPES:
        raise PlatformError(f"Bitget protective order has unsupported plan type {plan_type!r}")
    return str(plan_type)


def _bitget_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _BITGET_TYPE_BASES.get(value.strip().lower())


def _bitget_uta_trigger_type(basis: TrailingBasis | None) -> str | None:
    if basis is None:
        return None
    return _BITGET_UTA_TRIGGER_TYPES.get(basis)


def _bitget_uta_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _BITGET_UTA_TYPE_BASES.get(value.strip().lower())


def _bitget_uta_attachment(
    info: Mapping[str, object],
    *,
    trigger_key: str,
    order_type_key: str,
    limit_price_key: str,
) -> TpSlAttachment | None:
    raw_trigger = info.get(trigger_key)
    if raw_trigger is None or raw_trigger == "":
        return None
    trigger = _positive_decimal(raw_trigger, trigger_key)
    order_type = info.get(order_type_key)
    limit_price = info.get(limit_price_key)
    if order_type not in (None, "", "market") or limit_price not in (None, "", "0", "-1", 0):
        raise PlatformError(
            "Bitget UTA protective order uses limit execution; "
            "only market execution on trigger is supported"
        )
    return TpSlAttachment(trigger_price=trigger)


# ---------------------------------------------------------------------------
# Gate linear swap position protection (owned price_orders trigger legs)
# ---------------------------------------------------------------------------
#
# Gate has no position TP/SL endpoint on the unified path. Protection is two
# ordinary ``price_orders`` trigger orders per position — a stop leg and a
# take profit leg — each reduce only at market on trigger, owned through a
# deterministic ``t-ute<hash>`` client id so reads and clears survive a
# restart without local state.

_GATE_PROTECTION_TEXT_PREFIX = "t-ute"
_GATE_POSITION_HASH_CHARS = 12
_GATE_CONTENT_HASH_CHARS = 8
# ``t-ute`` + 12 lowercase hex + side mask + 8 lowercase hex. Regular client
# ids are base64url and could share the prefix, so only the full shape counts.
_GATE_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_GATE_PROTECTION_TEXT_PREFIX}[0-9a-f]{{{_GATE_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_GATE_CONTENT_HASH_CHARS}}}$"
)
_GATE_BASIS_PRICE_TYPES: dict[TrailingBasis, int] = {
    TrailingBasis.LAST: 0,
    TrailingBasis.MARK: 1,
}
_GATE_PRICE_TYPE_BASES: dict[int, TrailingBasis] = {
    value: key for key, value in _GATE_BASIS_PRICE_TYPES.items()
}
_GATE_MASK_TAKE_PROFIT = "t"
_GATE_MASK_STOP_LOSS = "s"
_GATE_ID_MASK_INDEX = len(_GATE_PROTECTION_TEXT_PREFIX) + _GATE_POSITION_HASH_CHARS


def gate_protection_text(entry: Mapping[str, object]) -> str | None:
    """Return the raw ``text`` a Gate order or trade entry carries, if any."""
    candidate = entry.get("clientOrderId")
    if isinstance(candidate, str) and candidate.strip():
        return candidate.strip()
    info = entry.get("info")
    if isinstance(info, Mapping):
        initial = info.get("initial")
        if isinstance(initial, Mapping):
            initial_text = initial.get("text")
            if isinstance(initial_text, str) and initial_text.strip():
                return initial_text.strip()
        raw_text = info.get("text")
        if isinstance(raw_text, str) and raw_text.strip():
            return raw_text.strip()
    return None


def gate_is_protection_text(candidate: str | None) -> bool:
    """Whether a raw ``text`` value belongs to the adapter's protection scheme."""
    return (
        isinstance(candidate, str) and _GATE_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def gate_protection_prefix(position_id: str) -> str:
    """Return the ``text`` prefix marking orders owned for one Gate position."""
    if not position_id or not position_id.strip():
        raise ValueError("position_id must be a non empty string")
    digest = hashlib.sha256(position_id.encode("utf-8")).hexdigest()
    return f"{_GATE_PROTECTION_TEXT_PREFIX}{digest[:_GATE_POSITION_HASH_CHARS]}"


def gate_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``text`` ids for one position's two protective price orders.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids. Both stay under Gate's
    28 character ``text`` cap.
    """
    prefix = gate_protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_GATE_MASK_TAKE_PROFIT}{digest[:_GATE_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_GATE_MASK_STOP_LOSS}{digest[:_GATE_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def is_gate_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    text = gate_protection_text(entry)
    return (
        gate_is_protection_text(text)
        and text is not None
        and text.startswith(gate_protection_prefix(position_id))
    )


def gate_trigger_price_type(basis: TrailingBasis | None) -> int | None:
    """Return the Gate ``price_type`` for a basis, or ``None`` to use the default."""
    if basis is None:
        return None
    price_type = _GATE_BASIS_PRICE_TYPES.get(basis)
    if price_type is None:
        raise PlatformError(f"Gate trigger basis {basis.value!r} is not supported")
    return price_type


def parse_gate_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned Gate protective price order.

    The side mask inside the deterministic ``text`` id says whether the leg is
    the take profit or the stop loss; the trigger block carries the price,
    rule, and ``price_type``. A limit execution price is rejected because the
    adapter only places market on trigger legs.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Gate protective order is missing its raw payload")
    trigger = info.get("trigger")
    if not isinstance(trigger, Mapping):
        raise PlatformError("Gate protective order is missing its trigger block")

    text = gate_protection_text(entry)
    if not gate_is_protection_text(text):
        raise PlatformError(f"Gate protective order has an unreadable client id: {text!r}")
    assert text is not None
    mask = text[_GATE_ID_MASK_INDEX]
    if mask not in (_GATE_MASK_TAKE_PROFIT, _GATE_MASK_STOP_LOSS):
        raise PlatformError(f"Gate protective order has an unreadable side mask: {text!r}")

    unified_price = entry.get("price")
    initial = info.get("initial")
    initial_price = initial.get("price") if isinstance(initial, Mapping) else None
    if (unified_price not in (None, "")) or initial_price not in (None, "", "0"):
        raise PlatformError(
            "Gate protective order uses a limit execution price; "
            "only market on trigger is supported"
        )

    raw_price = trigger.get("price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _gate_basis(trigger.get("price_type"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _GATE_MASK_TAKE_PROFIT:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _gate_basis(value: object) -> TrailingBasis | None:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return None
    try:
        price_type = int(value)
    except (TypeError, ValueError):
        return None
    return _GATE_PRICE_TYPE_BASES.get(price_type)


# ---------------------------------------------------------------------------
# BingX linear swap position protection (owned trigger legs)
# ---------------------------------------------------------------------------
#
# BingX has no position TPSL object; position rows carry no protection
# fields. Protection is two ordinary trigger orders per position — a
# ``STOP_MARKET`` leg and a ``TAKE_PROFIT_MARKET`` leg — each reduce only at
# market on trigger, placed through the ``stopLossPrice``/``takeProfitPrice``
# order params which the venue binds to the open position. Ownership is
# marked by a deterministic ``ute<hash>`` client id so reads and clears
# survive a restart without local state.

_BINGX_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_PROTECTION_ID_PREFIX}[0-9a-f]{{{_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_CONTENT_HASH_CHARS}}}$"
)
_BINGX_WORKING_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "CONTRACT_PRICE",
    TrailingBasis.MARK: "MARK_PRICE",
}
_BINGX_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _BINGX_WORKING_TYPES.items()
}
_BINGX_MASK_TAKE_PROFIT = "t"
_BINGX_MASK_STOP_LOSS = "s"
_BINGX_ID_MASK_INDEX = len(_PROTECTION_ID_PREFIX) + _POSITION_HASH_CHARS
_BINGX_TRIGGER_TYPES = frozenset({"STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT"})


def bingx_protection_prefix(position_id: str) -> str:
    """Return the client id prefix marking orders owned for one BingX position."""
    return _protection_prefix(position_id)


def bingx_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``clientOrderId`` values for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_BINGX_MASK_TAKE_PROFIT}{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_BINGX_MASK_STOP_LOSS}{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def bingx_working_type(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``workingType`` for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    working_type = _BINGX_WORKING_TYPES.get(basis)
    if working_type is None:
        raise PlatformError(f"BingX trigger basis {basis.value!r} is not supported")
    return working_type


def bingx_is_protection_id(candidate: object) -> bool:
    """Whether a client order id value belongs to the BingX protection scheme.

    User client ids are UUIDs sent as 32 hex characters, which can never
    match the ``ute<hash>`` shape, so the pattern alone is sufficient to
    recognize a leg without knowing its position.
    """
    return (
        isinstance(candidate, str) and _BINGX_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def is_bingx_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="bingx")
    return (
        bingx_is_protection_id(candidate)
        and isinstance(candidate, str)
        and candidate.startswith(bingx_protection_prefix(position_id))
    )


def parse_bingx_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned BingX protective trigger order.

    The side mask inside the deterministic client id says whether the leg is
    the take profit or the stop loss; the raw ``info.type`` says which venue
    trigger type it is and ``info.stopPrice``/``info.workingType`` carry the
    trigger. A limit execution price is rejected because the adapter only
    places market on trigger legs.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("BingX protective order is missing its raw payload")

    candidate = entry_client_order_id(entry, exchange_id="bingx")
    if not isinstance(candidate, str) or _BINGX_PROTECTION_ID_PATTERN.fullmatch(candidate) is None:
        raise PlatformError(f"BingX protective order has an unreadable client id: {candidate!r}")
    mask = candidate[_BINGX_ID_MASK_INDEX]
    if mask not in (_BINGX_MASK_TAKE_PROFIT, _BINGX_MASK_STOP_LOSS):
        raise PlatformError(f"BingX protective order has an unreadable side mask: {candidate!r}")

    raw_type = info.get("type")
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _BINGX_TRIGGER_TYPES:
        raise PlatformError(
            f"BingX protective order has unsupported type {raw_type!r}; "
            "only market on trigger is supported"
        )
    venue_type = raw_type.strip().upper()
    if venue_type in ("STOP", "TAKE_PROFIT"):
        raise PlatformError(
            "BingX protective order uses a limit execution price; "
            "only market on trigger is supported"
        )

    raw_price = info.get("stopPrice")
    if raw_price in (None, ""):
        raise PlatformError("BingX protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _bingx_basis(info.get("workingType"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _BINGX_MASK_TAKE_PROFIT:
        if venue_type != "TAKE_PROFIT_MARKET":
            raise PlatformError(
                f"BingX protective order side mask disagrees with type {venue_type!r}"
            )
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    if venue_type != "STOP_MARKET":
        raise PlatformError(f"BingX protective order side mask disagrees with type {venue_type!r}")
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _bingx_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _BINGX_TYPE_BASES.get(value.strip().upper())


# ---------------------------------------------------------------------------
# Derive linear swap position protection (owned trigger legs)
# ---------------------------------------------------------------------------
#
# Derive has no attached TP/SL and its trigger orders live in a separate
# namespace (``get_trigger_orders`` / ``cancel_trigger_order``). Protection is
# two owned reduce only trigger legs per position — a ``stoploss`` leg and a
# ``takeprofit`` leg — each a limit order carrying ``trigger_price`` at mark,
# owned through a deterministic ``ute<hash>`` client id so reads and clears
# survive a restart without local state. The venue only supports the mark
# trigger basis.

_DERIVE_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_PROTECTION_ID_PREFIX}[0-9a-f]{{{_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_CONTENT_HASH_CHARS}}}$"
)
_DERIVE_BASIS_PRICE_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.MARK: "mark",
}
_DERIVE_PRICE_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _DERIVE_BASIS_PRICE_TYPES.items()
}
_DERIVE_MASK_TAKE_PROFIT = "t"
_DERIVE_MASK_STOP_LOSS = "s"
_DERIVE_ID_MASK_INDEX = len(_PROTECTION_ID_PREFIX) + _POSITION_HASH_CHARS
_DERIVE_TRIGGER_TYPES = frozenset({"stoploss", "takeprofit"})
_DERIVE_TRIGGER_FOR_MASK = {
    _DERIVE_MASK_TAKE_PROFIT: "takeprofit",
    _DERIVE_MASK_STOP_LOSS: "stoploss",
}


def derive_protection_prefix(position_id: str) -> str:
    """Return the client id prefix marking orders owned for one Derive position."""
    return _protection_prefix(position_id)


def derive_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``label`` ids for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_DERIVE_MASK_TAKE_PROFIT}{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_DERIVE_MASK_STOP_LOSS}{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def derive_trigger_price_type(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``trigger_price_type`` for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    price_type = _DERIVE_BASIS_PRICE_TYPES.get(basis)
    if price_type is None:
        raise PlatformError(f"Derive trigger basis {basis.value!r} is not supported")
    return price_type


def derive_is_protection_id(candidate: object) -> bool:
    """Whether a client order id value belongs to the Derive protection scheme.

    User client ids are UUIDs sent as 32 hex characters, which can never
    match the ``ute<hash>`` shape, so the pattern alone is sufficient to
    recognize a leg without knowing its position.
    """
    return (
        isinstance(candidate, str)
        and _DERIVE_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def is_derive_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="derive")
    return (
        derive_is_protection_id(candidate)
        and isinstance(candidate, str)
        and candidate.startswith(derive_protection_prefix(position_id))
    )


def parse_derive_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned Derive protective trigger order.

    The side mask inside the deterministic ``label`` id says whether the leg
    is the take profit or the stop loss; ``info.trigger_type`` must agree and
    ``info.trigger_price`` carries the trigger at mark. The venue has no
    market on trigger order type, so the leg's limit price is the trigger
    price itself.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Derive protective order is missing its raw payload")

    candidate = entry_client_order_id(entry, exchange_id="derive")
    if not isinstance(candidate, str) or _DERIVE_PROTECTION_ID_PATTERN.fullmatch(candidate) is None:
        raise PlatformError(f"Derive protective order has an unreadable client id: {candidate!r}")
    mask = candidate[_DERIVE_ID_MASK_INDEX]
    if mask not in (_DERIVE_MASK_TAKE_PROFIT, _DERIVE_MASK_STOP_LOSS):
        raise PlatformError(f"Derive protective order has an unreadable side mask: {candidate!r}")

    raw_type = info.get("trigger_type")
    if not isinstance(raw_type, str) or raw_type.strip().lower() not in _DERIVE_TRIGGER_TYPES:
        raise PlatformError(
            f"Derive protective order has unsupported trigger type {raw_type!r}; "
            "only stoploss and takeprofit legs are placed"
        )
    venue_type = raw_type.strip().lower()
    if venue_type != _DERIVE_TRIGGER_FOR_MASK[mask]:
        raise PlatformError(
            f"Derive protective order side mask disagrees with trigger type {venue_type!r}"
        )

    raw_price = info.get("trigger_price")
    if raw_price in (None, ""):
        raise PlatformError("Derive protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _derive_basis(info.get("trigger_price_type"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _DERIVE_MASK_TAKE_PROFIT:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _derive_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _DERIVE_PRICE_TYPE_BASES.get(value.strip().lower())


# ---------------------------------------------------------------------------
# Deribit linear swap position protection (owned trigger legs)
# ---------------------------------------------------------------------------
#
# Deribit has no attached position TP/SL object; protection is two ordinary
# trigger orders per position — a ``stop_market`` leg and a ``take_market``
# leg — each reduce only at market on trigger, placed through the
# ``stopLossPrice``/``takeProfitPrice`` order params which CCXT maps to the
# venue ``stop_*``/``take_*`` order types. Ownership is marked by a
# deterministic ``ute<hash>`` client id carried in the venue ``label`` field
# so reads and clears survive a restart without local state. The venue
# reports the trigger basis in ``info.trigger`` and the trigger price in
# ``info.trigger_price``; the unified parse drops both, so the raw fields are
# authoritative here.

_DERIBIT_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_PROTECTION_ID_PREFIX}[0-9a-f]{{{_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_CONTENT_HASH_CHARS}}}$"
)
_DERIBIT_BASIS_TRIGGERS: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "last_price",
    TrailingBasis.MARK: "mark_price",
}
_DERIBIT_TRIGGER_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _DERIBIT_BASIS_TRIGGERS.items()
}
_DERIBIT_MASK_TAKE_PROFIT = "t"
_DERIBIT_MASK_STOP_LOSS = "s"
_DERIBIT_ID_MASK_INDEX = len(_PROTECTION_ID_PREFIX) + _POSITION_HASH_CHARS
_DERIBIT_TRIGGER_FOR_MASK = {
    _DERIBIT_MASK_TAKE_PROFIT: "take_market",
    _DERIBIT_MASK_STOP_LOSS: "stop_market",
}
_DERIBIT_TRIGGER_TYPES = frozenset(_DERIBIT_TRIGGER_FOR_MASK.values())


def deribit_protection_prefix(position_id: str) -> str:
    """Return the ``label`` prefix marking orders owned for one Deribit position."""
    return _protection_prefix(position_id)


def deribit_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``label`` ids for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_DERIBIT_MASK_TAKE_PROFIT}{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_DERIBIT_MASK_STOP_LOSS}{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def deribit_trigger_basis(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``trigger`` value for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    trigger = _DERIBIT_BASIS_TRIGGERS.get(basis)
    if trigger is None:
        raise PlatformError(f"Deribit trigger basis {basis.value!r} is not supported")
    return trigger


def deribit_is_protection_id(candidate: object) -> bool:
    """Whether a client order id value belongs to the Deribit protection scheme.

    User client ids are UUIDs sent as 32 hex characters, which can never
    match the ``ute<hash>`` shape, so the pattern alone is sufficient to
    recognize a leg without knowing its position.
    """
    return (
        isinstance(candidate, str)
        and _DERIBIT_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def is_deribit_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="deribit")
    return (
        deribit_is_protection_id(candidate)
        and isinstance(candidate, str)
        and candidate.startswith(deribit_protection_prefix(position_id))
    )


def parse_deribit_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned Deribit protective trigger order.

    The side mask inside the deterministic ``label`` id says whether the leg
    is the take profit or the stop loss; ``info.order_type`` must agree and
    ``info.trigger_price``/``info.trigger`` carry the trigger. Only market on
    trigger legs are placed, so a ``*_limit`` or ``trailing_stop`` order type
    is rejected.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Deribit protective order is missing its raw payload")

    candidate = entry_client_order_id(entry, exchange_id="deribit")
    if (
        not isinstance(candidate, str)
        or _DERIBIT_PROTECTION_ID_PATTERN.fullmatch(candidate) is None
    ):
        raise PlatformError(f"Deribit protective order has an unreadable client id: {candidate!r}")
    mask = candidate[_DERIBIT_ID_MASK_INDEX]
    if mask not in (_DERIBIT_MASK_TAKE_PROFIT, _DERIBIT_MASK_STOP_LOSS):
        raise PlatformError(f"Deribit protective order has an unreadable side mask: {candidate!r}")

    raw_type = info.get("order_type")
    if not isinstance(raw_type, str) or raw_type.strip() not in _DERIBIT_TRIGGER_TYPES:
        raise PlatformError(
            f"Deribit protective order has unsupported order type {raw_type!r}; "
            "only market on trigger is supported"
        )
    venue_type = raw_type.strip()
    if venue_type != _DERIBIT_TRIGGER_FOR_MASK[mask]:
        raise PlatformError(
            f"Deribit protective order side mask disagrees with order type {venue_type!r}"
        )

    raw_price = info.get("trigger_price")
    if raw_price in (None, ""):
        raise PlatformError("Deribit protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _deribit_basis(info.get("trigger"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _DERIBIT_MASK_TAKE_PROFIT:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _deribit_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _DERIBIT_TRIGGER_BASES.get(value.strip())


# ---------------------------------------------------------------------------
# BloFin linear swap position protection (owned algo trigger legs)
# ---------------------------------------------------------------------------
#
# BloFin has no position TPSL object the adapter reads back; protection is
# two owned reduce only market on trigger algo orders per position, placed
# through the ``stopLossPrice``/``takeProfitPrice`` order params which CCXT
# routes to ``trade/order-algo`` as ``orderType=trigger``. The venue reports
# both legs identically — there is no stop versus take profit order type —
# so ownership and side live only in the deterministic ``ute<hash>`` client
# id, which the algo listings and streams echo verbatim.

_BLOFIN_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_PROTECTION_ID_PREFIX}[0-9a-f]{{{_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_CONTENT_HASH_CHARS}}}$"
)
_BLOFIN_BASIS_PRICE_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "last",
    TrailingBasis.MARK: "mark",
}
_BLOFIN_PRICE_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _BLOFIN_BASIS_PRICE_TYPES.items()
}
_BLOFIN_MASK_TAKE_PROFIT = "t"
_BLOFIN_MASK_STOP_LOSS = "s"
_BLOFIN_ID_MASK_INDEX = len(_PROTECTION_ID_PREFIX) + _POSITION_HASH_CHARS
_BLOFIN_MARKET_ORDER_PRICES = frozenset({"", "-1", "0", "0.0"})


def blofin_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``clientOrderId`` values for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids. The venue caps
    ``clientOrderId`` at 32 alphanumeric characters; the 28 character shape
    fits without truncation.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_BLOFIN_MASK_TAKE_PROFIT}{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_BLOFIN_MASK_STOP_LOSS}{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def blofin_trigger_price_type(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``triggerPriceType`` for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    price_type = _BLOFIN_BASIS_PRICE_TYPES.get(basis)
    if price_type is None:
        raise PlatformError(f"BloFin trigger basis {basis.value!r} is not supported")
    return price_type


def blofin_is_protection_id(candidate: object) -> bool:
    """Whether a client order id value belongs to the BloFin protection scheme.

    User client ids are UUIDs sent as 32 hex characters, which can never
    match the ``ute<hash>`` shape, so the pattern alone is sufficient to
    recognize a leg without knowing its position.
    """
    return (
        isinstance(candidate, str)
        and _BLOFIN_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def is_blofin_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    candidate = entry_client_order_id(entry, exchange_id="blofin")
    return (
        blofin_is_protection_id(candidate)
        and isinstance(candidate, str)
        and candidate.startswith(_protection_prefix(position_id))
    )


def parse_blofin_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned BloFin protective algo trigger order.

    The side mask inside the deterministic client id says whether the leg is
    the take profit or the stop loss; the venue reports both as
    ``orderType=trigger`` with no distinguishing field, so the mask is the
    only side evidence. ``info.triggerPrice`` carries the trigger and
    ``info.triggerPriceType`` the basis. Only market on trigger legs are
    placed, so a resting ``orderPrice`` is rejected.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("BloFin protective order is missing its raw payload")

    candidate = entry_client_order_id(entry, exchange_id="blofin")
    if not isinstance(candidate, str) or _BLOFIN_PROTECTION_ID_PATTERN.fullmatch(candidate) is None:
        raise PlatformError(f"BloFin protective order has an unreadable client id: {candidate!r}")
    mask = candidate[_BLOFIN_ID_MASK_INDEX]
    if mask not in (_BLOFIN_MASK_TAKE_PROFIT, _BLOFIN_MASK_STOP_LOSS):
        raise PlatformError(f"BloFin protective order has an unreadable side mask: {candidate!r}")

    raw_type = info.get("orderType")
    if not isinstance(raw_type, str) or raw_type.strip() != "trigger":
        raise PlatformError(
            f"BloFin protective order has unsupported order type {raw_type!r}; "
            "only market on trigger is supported"
        )
    raw_order_price = info.get("orderPrice")
    if (
        raw_order_price is not None
        and str(raw_order_price).strip() not in _BLOFIN_MARKET_ORDER_PRICES
    ):
        raise PlatformError(
            "BloFin protective order uses a limit execution price; "
            "only market on trigger is supported"
        )

    raw_price = info.get("triggerPrice")
    if raw_price in (None, ""):
        raise PlatformError("BloFin protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _blofin_basis(info.get("triggerPriceType"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _BLOFIN_MASK_TAKE_PROFIT:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _blofin_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _BLOFIN_PRICE_TYPE_BASES.get(value.strip().lower())


# ---------------------------------------------------------------------------
# GRVT linear swap position protection (native close_position TPSL)
# ---------------------------------------------------------------------------
#
# GRVT has a venue-native position TP/SL: a trigger order whose
# ``metadata.trigger.tpsl.close_position`` flag is set closes the whole net
# position on trigger and must be reduce only. The venue reports it on the
# same ``open_orders``/``order_history`` listings as book orders, in the algo
# ``0x0103...`` id space, so ownership and side are read straight off the raw
# payload — no client id is needed to recognize a leg. ``trigger_type`` is
# position relative (``STOP_LOSS``/``TAKE_PROFIT`` name the protection side
# regardless of order direction), ``trigger_by`` carries the price basis
# (``LAST``/``MARK``/``INDEX``), and ``trigger_price`` the trigger. Only
# market on trigger legs are placed.

_GRVT_BASIS_TRIGGER_BY: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "LAST",
    TrailingBasis.MARK: "MARK",
}
_GRVT_TRIGGER_BY_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _GRVT_BASIS_TRIGGER_BY.items()
}
_GRVT_TRIGGER_TYPES = frozenset({"STOP_LOSS", "TAKE_PROFIT"})


def grvt_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the numeric ``client_order_id`` values for one position's legs.

    GRVT accepts numeric client order ids only, so the deterministic
    ``ute<hash>`` shape used by other venues cannot be sent. Each side gets a
    uint64-range decimal derived from a hash of the position id and that
    side's trigger content, so an unchanged request stays idempotent and a
    reprice gets fresh ids. The venue rejects ``close_position`` orders from
    API clients (error 2117), so legs are sized reduce only triggers; their
    ids carry the ``2**63`` high bit — order ids from
    ``to_grvt_client_order_id`` are masked below it — which is what marks a
    leg as position protection.
    """
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"{position_id}|tp={take_profit_price}|tpType={take_profit_type or ''}"
        take_profit_id = _grvt_protection_cid(content)
    if stop_loss_price is not None:
        content = f"{position_id}|sl={stop_loss_price}|slType={stop_loss_type or ''}"
        stop_loss_id = _grvt_protection_cid(content)
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def grvt_trigger_price_type(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``trigger_by`` value for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    trigger_by = _GRVT_BASIS_TRIGGER_BY.get(basis)
    if trigger_by is None:
        raise PlatformError(f"GRVT trigger basis {basis.value!r} is not supported")
    return trigger_by


_GRVT_PROTECTION_CID_BASE = 1 << 63


def _grvt_protection_cid(content: str) -> str:
    """Return a deterministic uint64 client id with the protection high bit set."""
    digest = hashlib.sha256(content.encode()).digest()
    low = int.from_bytes(digest[:8], "big") & (_GRVT_PROTECTION_CID_BASE - 1)
    return str(_GRVT_PROTECTION_CID_BASE | low)


def grvt_is_protection_entry(entry: Mapping[str, object]) -> bool:
    """Whether *entry* is a GRVT position protection trigger order.

    The venue rejects ``close_position`` orders from API clients, so legs
    are sized reduce only triggers whose deterministic client ids carry the
    ``2**63`` high bit — order ids never reach it. The venue flag is still
    honored for completeness.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return False
    metadata = info.get("metadata")
    if not isinstance(metadata, Mapping):
        return False
    trigger = metadata.get("trigger")
    if not isinstance(trigger, Mapping):
        return False
    tpsl = trigger.get("tpsl")
    if not isinstance(tpsl, Mapping):
        return False
    if tpsl.get("close_position") is True:
        return True
    client_order_id = metadata.get("client_order_id")
    if isinstance(client_order_id, str) and client_order_id.strip().isdigit():
        return int(client_order_id) >= _GRVT_PROTECTION_CID_BASE
    return False


def parse_grvt_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one GRVT protective trigger order.

    ``trigger_type`` names the protection side directly (``STOP_LOSS`` /
    ``TAKE_PROFIT``), ``tpsl.trigger_price`` carries the trigger and
    ``tpsl.trigger_by`` the basis. Only market on trigger legs are placed;
    a non zero ``limit_price`` on the leg is rejected.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("GRVT protective order is missing its raw payload")

    metadata = info.get("metadata")
    trigger = metadata.get("trigger") if isinstance(metadata, Mapping) else None
    tpsl = trigger.get("tpsl") if isinstance(trigger, Mapping) else None
    if not isinstance(tpsl, Mapping):
        raise PlatformError("GRVT protective order is missing its trigger payload")

    raw_type = trigger.get("trigger_type") if isinstance(trigger, Mapping) else None
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _GRVT_TRIGGER_TYPES:
        raise PlatformError(
            f"GRVT protective order has unsupported trigger type {raw_type!r}; "
            "only market on trigger STOP_LOSS and TAKE_PROFIT legs are placed"
        )

    legs = info.get("legs")
    if isinstance(legs, list) and legs:
        first = legs[0]
        if isinstance(first, Mapping):
            raw_limit = first.get("limit_price")
            if raw_limit not in (None, "", "0", "0.0"):
                raise PlatformError(
                    "GRVT protective order uses a limit execution price; "
                    "only market on trigger is supported"
                )

    raw_price = tpsl.get("trigger_price")
    if raw_price in (None, ""):
        raise PlatformError("GRVT protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _grvt_basis(tpsl.get("trigger_by"))
    attachment = TpSlAttachment(trigger_price=price)
    if raw_type.strip().upper() == "TAKE_PROFIT":
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _grvt_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _GRVT_TRIGGER_BY_BASES.get(value.strip().upper())


# ---------------------------------------------------------------------------
# Bitfinex linear swap
# ---------------------------------------------------------------------------
#
# Bitfinex has no position TP/SL endpoint, so protection is expressed as owned
# reduce only orders on the single order space: the stop loss is a market on
# trigger ``STOP`` order and the take profit is a resting reduce only
# ``LIMIT`` order (the venue's only trigger primitive fires on the adverse
# side, so a profit target cannot be a stop). Both carry deterministic
# ``ute<hash>`` client ids which ``to_bitfinex_client_order_id`` maps into the
# venue ``cid`` integer space with the ``2**44`` protection bit set — regular
# ids hash below it — so a venue echo is recognized by magnitude alone.

_BITFINEX_PROTECTION_CID_BASE = 1 << 44


def bitfinex_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``ute`` client ids for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"{prefix}|tp={take_profit_price}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}t{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"{prefix}|sl={stop_loss_price}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}s{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def bitfinex_is_protection_entry(entry: Mapping[str, object]) -> bool:
    """Whether *entry* is one of the adapter's Bitfinex protective orders.

    Order rows are positional lists; ``cid`` at index 2 is the JSON integer
    the venue echoes. Protection legs carry the ``2**44`` flag bit, which
    regular hashed ids never reach.
    """
    info = entry.get("info")
    if not isinstance(info, list) or len(info) <= 2:
        return False
    raw_cid = info[2]
    if isinstance(raw_cid, bool):
        return False
    if isinstance(raw_cid, int):
        return raw_cid >= _BITFINEX_PROTECTION_CID_BASE
    if isinstance(raw_cid, str) and raw_cid.strip().isdigit():
        return int(raw_cid) >= _BITFINEX_PROTECTION_CID_BASE
    return False


def parse_bitfinex_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one Bitfinex protective order row.

    The leg kind is told apart by the raw order type at index 8: ``STOP``
    (with its trigger at index 16) is the stop loss and ``LIMIT`` is the
    take profit, whose resting price doubles as its trigger. Any other type
    under a protection cid is rejected rather than guessed.
    """
    info = entry.get("info")
    if not isinstance(info, list) or len(info) <= 16:
        raise PlatformError("Bitfinex protective order is missing its raw payload")
    raw_type = info[8]
    base_type = (
        raw_type.strip().removeprefix("EXCHANGE ").strip().upper()
        if isinstance(raw_type, str)
        else ""
    )
    if base_type == "STOP":
        kind = "sl"
    elif base_type == "LIMIT":
        kind = "tp"
    else:
        raise PlatformError(
            f"Bitfinex protective order has unsupported type {raw_type!r}; "
            "only STOP stop loss and LIMIT take profit legs are placed"
        )
    raw_price = info[16]
    if raw_price in (None, ""):
        raise PlatformError("Bitfinex protective order is missing its price")
    attachment = TpSlAttachment(trigger_price=_positive_decimal(raw_price, "trigger price"))
    if kind == "tp":
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=None,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=None,
    )


# ---------------------------------------------------------------------------
# Nado
# ---------------------------------------------------------------------------

_NADO_REQUEST_ID_FLAG = 1 << 52
_NADO_X18 = Decimal(10) ** 18


def nado_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``ute`` client ids for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids. The venue codec turns the
    ``ute`` prefix into the ``2**52`` request id flag.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"{prefix}|tp={take_profit_price}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}t{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"{prefix}|sl={stop_loss_price}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}s{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def _nado_request_id(entry: Mapping[str, object]) -> int | None:
    """Return the echoed integer request id on a Nado order row, if any.

    Regular order rows carry ``info.id``; trigger service rows nest the
    place order under ``info.order`` where ``id`` sits beside ``digest``.
    Archive rows echo no request id at all.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    candidates: list[object] = [info.get("id")]
    nested = info.get("order")
    if isinstance(nested, Mapping):
        candidates.append(nested.get("id"))
    for raw in candidates:
        if isinstance(raw, int) and not isinstance(raw, bool):
            return raw
        if isinstance(raw, float) and raw.is_integer():
            return int(raw)
        if isinstance(raw, str) and raw.strip().isdigit():
            return int(raw.strip())
    return None


def nado_is_protection_entry(entry: Mapping[str, object]) -> bool:
    """Whether *entry* is one of the adapter's Nado protective orders.

    Protective legs are placed with a request id carrying the ``2**52``
    flag, which the venue echoes on open order rows in both the regular and
    the trigger space. Regular hashed ids never reach the flag.
    """
    request_id = _nado_request_id(entry)
    return request_id is not None and request_id >= _NADO_REQUEST_ID_FLAG


def _nado_x18(value: object, field: str) -> Decimal | None:
    """Return an x18 fixed point field as a decimal, or ``None``."""
    if value is None or value == "":
        return None
    try:
        parsed = as_decimal(value, field=field)
    except ValueError:
        return None
    return parsed / _NADO_X18


def parse_nado_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one Nado protective trigger order row.

    Every leg is a trigger order, so the kind cannot come from the order
    type. It is derived from the leg side and the oracle trigger direction:
    a sell leg (closing a long) takes profit on ``oracle_price_above`` and
    stops out on ``oracle_price_below``; a buy leg mirrors that. Any other
    shape under a flagged request id is rejected rather than guessed.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Nado protective order is missing its raw payload")
    place = info.get("order")
    if not isinstance(place, Mapping):
        raise PlatformError("Nado protective order is not a trigger order row")
    raw_order = place.get("order")
    trigger = place.get("trigger")
    if not isinstance(raw_order, Mapping) or not isinstance(trigger, Mapping):
        raise PlatformError("Nado protective order is missing its signed order")
    amount = _nado_x18(raw_order.get("amount"), "amount")
    if amount is None or amount == 0:
        raise PlatformError("Nado protective order is missing its amount")
    sell_leg = amount < 0
    price_trigger = trigger.get("price_trigger")
    requirement = (
        price_trigger.get("price_requirement") if isinstance(price_trigger, Mapping) else None
    )
    if not isinstance(requirement, Mapping):
        raise PlatformError("Nado protective order is missing its trigger condition")
    above = _nado_x18(requirement.get("oracle_price_above"), "oracle_price_above")
    below = _nado_x18(requirement.get("oracle_price_below"), "oracle_price_below")
    if (above is None) == (below is None):
        raise PlatformError("Nado protective order has an ambiguous trigger condition")
    trigger_price = above if above is not None else below
    assert trigger_price is not None
    if sell_leg:
        kind = "tp" if above is not None else "sl"
    else:
        kind = "sl" if above is not None else "tp"
    limit_price = _nado_x18(raw_order.get("priceX18"), "priceX18")
    attachment = TpSlAttachment(trigger_price=trigger_price, limit_price=limit_price)
    if kind == "tp":
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=None,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=None,
    )


# ---------------------------------------------------------------------------
# Aster linear swap position protection (owned trigger legs)
# ---------------------------------------------------------------------------
#
# Aster has no attached position TP/SL object; protection is two ordinary
# reduce only market on trigger orders per position in the same order space —
# a ``STOP_MARKET`` leg for the stop loss (via ``stopLossPrice``/``triggerPrice``)
# and a ``TAKE_PROFIT_MARKET`` leg for the take profit (via ``takeProfitPrice``).
# The venue echoes ``clientOrderId`` verbatim, so ownership is a deterministic
# ``ute<hash>`` id that survives a restart without local state. The trigger
# basis rides on ``workingType``: ``CONTRACT_PRICE`` (last) is the venue
# default, ``MARK_PRICE`` selects the mark.

_ASTER_PROTECTION_ID_PATTERN = re.compile(
    rf"^{_PROTECTION_ID_PREFIX}[0-9a-f]{{{_POSITION_HASH_CHARS}}}"
    rf"[ts][0-9a-f]{{{_CONTENT_HASH_CHARS}}}$"
)
_ASTER_BASIS_WORKING_TYPES: dict[TrailingBasis, str] = {
    TrailingBasis.LAST: "CONTRACT_PRICE",
    TrailingBasis.MARK: "MARK_PRICE",
}
_ASTER_WORKING_TYPE_BASES: dict[str, TrailingBasis] = {
    value: key for key, value in _ASTER_BASIS_WORKING_TYPES.items()
}
_ASTER_MASK_TAKE_PROFIT = "t"
_ASTER_MASK_STOP_LOSS = "s"
_ASTER_ID_MASK_INDEX = len(_PROTECTION_ID_PREFIX) + _POSITION_HASH_CHARS
_ASTER_TYPE_FOR_MASK = {
    _ASTER_MASK_TAKE_PROFIT: "TAKE_PROFIT_MARKET",
    _ASTER_MASK_STOP_LOSS: "STOP_MARKET",
}
_ASTER_TRIGGER_TYPES = frozenset(_ASTER_TYPE_FOR_MASK.values())


def aster_protection_prefix(position_id: str) -> str:
    """Return the ``clientOrderId`` prefix marking orders owned for one Aster position."""
    return _protection_prefix(position_id)


def aster_protection_client_order_ids(
    position_id: str,
    *,
    take_profit_price: str | None = None,
    stop_loss_price: str | None = None,
    take_profit_type: str | None = None,
    stop_loss_type: str | None = None,
) -> tuple[str | None, str | None]:
    """Return the ``clientOrderId`` ids for one position's two protective legs.

    Each side gets a deterministic id carrying the position prefix, a side
    mask, and a hash of that side's trigger content, so an unchanged request
    stays idempotent and a reprice gets fresh ids.
    """
    prefix = _protection_prefix(position_id)
    take_profit_id = stop_loss_id = None
    if take_profit_price is not None:
        content = f"tp={take_profit_price}|tpType={take_profit_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        take_profit_id = f"{prefix}{_ASTER_MASK_TAKE_PROFIT}{digest[:_CONTENT_HASH_CHARS]}"
    if stop_loss_price is not None:
        content = f"sl={stop_loss_price}|slType={stop_loss_type or ''}"
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        stop_loss_id = f"{prefix}{_ASTER_MASK_STOP_LOSS}{digest[:_CONTENT_HASH_CHARS]}"
    if take_profit_id is None and stop_loss_id is None:
        raise ValueError("at least one protective side is required")
    return take_profit_id, stop_loss_id


def aster_trigger_working_type(basis: TrailingBasis | None) -> str | None:
    """Return the venue ``workingType`` for a basis, or ``None`` for the default."""
    if basis is None:
        return None
    working_type = _ASTER_BASIS_WORKING_TYPES.get(basis)
    if working_type is None:
        raise PlatformError(f"Aster trigger basis {basis.value!r} is not supported")
    return working_type


def aster_is_protection_id(candidate: object) -> bool:
    """Whether a client order id value belongs to the Aster protection scheme.

    User client ids are UUIDs, which can never match the ``ute<hash>`` shape,
    so the pattern alone is sufficient to recognize a leg without knowing its
    position.
    """
    return (
        isinstance(candidate, str) and _ASTER_PROTECTION_ID_PATTERN.fullmatch(candidate) is not None
    )


def is_aster_protection_entry(entry: Mapping[str, object], *, position_id: str) -> bool:
    """Whether *entry* is one of the adapter's protective orders for *position_id*."""
    candidate = entry_client_order_id(entry)
    return (
        aster_is_protection_id(candidate)
        and isinstance(candidate, str)
        and candidate.startswith(aster_protection_prefix(position_id))
    )


def parse_aster_protection_entry(entry: Mapping[str, object]) -> ParsedProtection:
    """Read one owned Aster protective trigger order.

    The side mask inside the deterministic ``clientOrderId`` says whether the
    leg is the take profit or the stop loss; ``info.origType`` must agree and
    ``info.stopPrice``/``info.workingType`` carry the trigger. Only market on
    trigger legs are placed, so a ``STOP``/``TAKE_PROFIT`` limit type or a
    ``TRAILING_STOP_MARKET`` is rejected.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        raise PlatformError("Aster protective order is missing its raw payload")

    candidate = entry_client_order_id(entry)
    if not isinstance(candidate, str) or _ASTER_PROTECTION_ID_PATTERN.fullmatch(candidate) is None:
        raise PlatformError(f"Aster protective order has an unreadable client id: {candidate!r}")
    mask = candidate[_ASTER_ID_MASK_INDEX]
    if mask not in (_ASTER_MASK_TAKE_PROFIT, _ASTER_MASK_STOP_LOSS):
        raise PlatformError(f"Aster protective order has an unreadable side mask: {candidate!r}")

    raw_type = info.get("origType") or info.get("type")
    if not isinstance(raw_type, str) or raw_type.strip().upper() not in _ASTER_TRIGGER_TYPES:
        raise PlatformError(
            f"Aster protective order has unsupported order type {raw_type!r}; "
            "only market on trigger is supported"
        )
    venue_type = raw_type.strip().upper()
    if venue_type != _ASTER_TYPE_FOR_MASK[mask]:
        raise PlatformError(
            f"Aster protective order side mask disagrees with order type {venue_type!r}"
        )

    raw_price = info.get("stopPrice")
    if raw_price in (None, ""):
        raise PlatformError("Aster protective order is missing its trigger price")
    price = _positive_decimal(raw_price, "trigger price")
    basis = _aster_basis(info.get("workingType"))
    attachment = TpSlAttachment(trigger_price=price)
    if mask == _ASTER_MASK_TAKE_PROFIT:
        return ParsedProtection(
            take_profit=attachment,
            stop_loss=None,
            take_profit_basis=basis,
            stop_loss_basis=None,
        )
    return ParsedProtection(
        take_profit=None,
        stop_loss=attachment,
        take_profit_basis=None,
        stop_loss_basis=basis,
    )


def _aster_basis(value: object) -> TrailingBasis | None:
    if not isinstance(value, str):
        return None
    return _ASTER_WORKING_TYPE_BASES.get(value.strip().upper())
