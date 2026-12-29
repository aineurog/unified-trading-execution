"""Pure translation between unified orders and CCXT order payloads.

Two profiles are reviewed today. Kraken spot expresses stop and stop limit
orders through CCXT's ``stopLossPrice`` conditional namespace, which Kraken
turns into ``stop-loss`` and ``stop-loss-limit`` order types. OKX linear swaps
express the same order types through a trigger order: ``triggerPrice`` plus the
algo client order id. Every other exchange, market family, or subtype is
rejected until its own mapping is documented and tested.

Numeric values reach this module already formatted by the connected client's
precision helpers, so no float is ever stringified here. Responses are parsed
through the centralized string based ``Decimal`` path.
"""

from __future__ import annotations

import base64
import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.profiles import CcxtMarketType
from unified_trading_execution.errors import (
    InvalidOrderError,
    PlatformError,
    UnsupportedOrderTypeError,
    UnsupportedProfileError,
)
from unified_trading_execution.types.enums import (
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.order import OrderResult, UnifiedOrder

_UUID_DASHED = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_UUID_PLAIN = re.compile(r"^[0-9a-fA-F]{32}$")
_OKX_HEX = re.compile(r"^[0-9a-fA-F]{32}$")
_BITGET_HEX = re.compile(r"^[0-9a-fA-F]{32}$")
_KRAKEN_FREE_TEXT = re.compile(r"^[A-Za-z0-9._:-]{1,18}$")

_KRAKEN_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC}),
}

# OKX trigger orders ignore time in force: CCXT overrides ordType to ``trigger``
# before the ioc/fok branch can reach the wire, so only GTC is honest there.
_OKX_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# Bitget plan orders carry no time in force of their own; the triggered child
# order executes with the plan's execution type, so only GTC is honest for
# stops. Regular orders map time in force to the venue ``force`` field.
_BITGET_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# Gate trigger orders live in the ``price_orders`` space and carry no time in
# force of their own; the spawned child executes IOC at market, so only GTC is
# honest for stops. Regular orders map time in force to the venue ``tif``,
# which supports gtc, ioc, and poc for futures — never FOK.
_GATE_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# BingX trigger orders share the regular order space and carry no time in
# force of their own; the spawned child executes at market, so only GTC is
# honest for stops. Regular orders map time in force to the venue field.
_BINGX_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# Derive trigger orders are always limit orders carrying a ``trigger_price``;
# there is no market on trigger order type, so unified STOP is not declared.
# Only ``gtc`` was verified on the wire; ``ioc``/``fok``/``post_only`` stay
# undeclared until probed.
_DERIVE_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# Deribit trigger orders are native ``stop_market``/``stop_limit`` types in
# the regular order space and carry no time in force of their own beyond the
# venue default. Regular limit orders accept ``immediate_or_cancel`` and
# ``fill_or_kill``; market orders take no time in force.
_DERIBIT_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# BloFin trigger orders live in the ``orders-algo`` space as ``orderType``
# ``trigger`` and carry no time in force; the fired order executes at market
# or at the resting price, so only GTC is honest for stops. Regular orders
# express IOC and FOK as the venue ``ioc``/``fok`` order types.
_BLOFIN_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

_KRANKEN_STATUS: dict[str, OrderStatus] = {
    "pending": OrderStatus.PENDING,
    "pending_new": OrderStatus.PENDING,
    "new": OrderStatus.OPEN,
    "open": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "closed": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "cancelled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
}

_OKX_STATUS: dict[str, OrderStatus] = {
    "live": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "partially_effective": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "effective": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "mmp_canceled": OrderStatus.CANCELLED,
    "order_failed": OrderStatus.REJECTED,
}

_UNIFIED_STATUS: dict[str, OrderStatus] = {
    "open": OrderStatus.OPEN,
    "closed": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "cancelled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
}

# Gate reports lifecycle in ``info.finish_as``: ``_new`` while resting,
# ``filled``/``cancelled`` for regular orders, and ``succeeded`` for a price
# order whose trigger fired (the spawned child owns the fill from there, the
# same terminal state Bitget reports as ``triggered``).
_GATE_FINISH_AS: dict[str, OrderStatus] = {
    "_new": OrderStatus.OPEN,
    "open": OrderStatus.OPEN,
    "filled": OrderStatus.FILLED,
    "succeeded": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "failed": OrderStatus.REJECTED,
}

# BingX reports the raw lifecycle in ``info.status`` on REST rows and
# ``info.X`` on stream pushes. ``TRIGGERED`` is the parent terminal state
# after a trigger fires; the spawned child owns the fill from there, the
# same terminal state Gate reports as ``succeeded``.
_BINGX_STATUS: dict[str, OrderStatus] = {
    "new": OrderStatus.OPEN,
    "pending": OrderStatus.OPEN,
    "working": OrderStatus.OPEN,
    "running": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "triggered": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "cancelled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
    "failed": OrderStatus.REJECTED,
}

# Derive reports the raw lifecycle in ``info.order_status``: ``open`` and
# ``untriggered`` for resting orders (regular and trigger), ``filled``,
# ``cancelled``, and ``expired`` for terminal rows in ``get_order_history``.
_DERIVE_STATUS: dict[str, OrderStatus] = {
    "open": OrderStatus.OPEN,
    "untriggered": OrderStatus.OPEN,
    "pending": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "partial": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
    "failed": OrderStatus.REJECTED,
}

# BloFin reports the raw lifecycle in ``info.state`` on order, algo, and TPSL
# rows alike: ``live`` while resting, ``filled``/``effective`` at terminal
# success, ``canceled``/``order_failed`` for the other endings.
_BLOFIN_STATUS: dict[str, OrderStatus] = {
    "live": OrderStatus.OPEN,
    "pending": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "effective": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "cancelled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "order_failed": OrderStatus.REJECTED,
    "rejected": OrderStatus.REJECTED,
}

# Deribit reports the raw lifecycle in ``info.order_state``: ``open`` and
# ``untriggered`` for resting orders (regular and trigger), ``filled``,
# ``cancelled``, ``expired``, and ``rejected`` for terminal rows.
_DERIBIT_STATUS: dict[str, OrderStatus] = {
    "open": OrderStatus.OPEN,
    "untriggered": OrderStatus.OPEN,
    # ``triggered`` is the in place fire transition: the trigger condition
    # hit and the order is now a live working order, so it reports OPEN
    # until its own lifecycle reaches a terminal state.
    "triggered": OrderStatus.OPEN,
    "pending": OrderStatus.OPEN,
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "rejected": OrderStatus.REJECTED,
}

# GRVT trigger orders carry no time in force of their own; the venue accepts
# GTT/IOC/FOK on the spawned order and only GTC was verified resting, so stops
# declare GTC only. Market orders are taker only on the venue — GTC maps to
# the default GTT the venue treats as immediate for ``is_market`` orders.
_GRVT_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.STOP_LIMIT: frozenset({TimeInForce.GTC}),
}

# GRVT reports the raw lifecycle in ``info.state.status``: ``PENDING`` for a
# resting trigger that has not reached the book, ``OPEN`` for a working book
# order, ``FILLED``/``CANCELLED``/``REJECTED`` terminal. Canceled algo rows in
# ``order_history`` carry the degenerate ``UNSPECIFIED`` state with empty
# per-leg arrays — the only UNSPECIFIED rows observed are canceled triggers.
_GRVT_STATUS: dict[str, OrderStatus] = {
    "pending": OrderStatus.PENDING,
    "open": OrderStatus.OPEN,
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
    "rejected": OrderStatus.REJECTED,
    "expired": OrderStatus.EXPIRED,
    "unspecified": OrderStatus.CANCELLED,
}

# Orderly (WOOFi Pro) reports regular orders in ``info.status`` (``NEW``,
# ``FILLED``, ``CANCELLED``, ``PARTIALLY_FILLED``) and algo orders in
# ``info.algo_status``/``algoStatus`` (``NEW``, ``TRIGGERED``, ``FILLED``,
# ``CANCELLED``, ``CANCEL_SENT``, ``FAIL*``). ``TRIGGERED`` is the in-place
# fire transition — the condition hit and the child order now owns execution,
# so the parent reports a terminal-ish state once its children resolve.
_WOOFI_STATUS: dict[str, OrderStatus] = {
    "new": OrderStatus.OPEN,
    "open": OrderStatus.OPEN,
    "pending": OrderStatus.PENDING,
    "triggered": OrderStatus.OPEN,
    "cancel_sent": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "partial_fill": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
    "expired": OrderStatus.EXPIRED,
    "fail": OrderStatus.REJECTED,
    "fail_trigger": OrderStatus.REJECTED,
    "fail_execute": OrderStatus.REJECTED,
    "rejected": OrderStatus.REJECTED,
}

# Bitfinex client ids are JSON integers and the ``--cid`` probe verified the
# venue accepts ``cid <= 2**45`` (35184372088832) and rejects anything above.
# The codec therefore hashes into 44 payload bits with the top bit (``2**44``)
# marking owned protection legs, so every generated id stays below the bound.
# Regular numeric passthrough stops below the flag bit so a user supplied id
# can never collide with the protection band.
_BITFINEX_CID_PAYLOAD_MASK = 2**44 - 1
_BITFINEX_PROTECTION_FLAG = 2**44
_BITFINEX_CID_MAX = 2**44 - 1

# Bitfinex futures order types carry their time in force in the type itself:
# ``IOC`` and ``FOK`` are order types that require a price and never rest.
# ``STOP`` is a market on trigger order; ``STOP LIMIT`` is rejected by the
# venue on every tested variant, so it is never declared. ``TRAILING STOP``
# exists on the venue but the unified model has no trailing order type.
_BITFINEX_TIME_IN_FORCE: dict[OrderType, frozenset[TimeInForce]] = {
    OrderType.MARKET: frozenset({TimeInForce.GTC}),
    OrderType.LIMIT: frozenset({TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}),
    OrderType.STOP: frozenset({TimeInForce.GTC}),
    OrderType.STOP_LIMIT: frozenset(),
}

# Bitfinex reports the raw lifecycle in order row index 13: ``ACTIVE`` while
# resting, ``EXECUTED @ px(amt)`` on a fill, ``CANCELED`` plus the
# self cancelling variants ``IOC CANCELED``/``FILLORKILL CANCELED``/
# ``POSTONLY CANCELED``, ``PARTIALLY FILLED @ ...`` for partials, and
# ``RSN_*`` reason codes for venue side cancellations.
_BITFINEX_STATUS: dict[str, OrderStatus] = {
    "active": OrderStatus.OPEN,
    "partially filled": OrderStatus.PARTIALLY_FILLED,
    "executed": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELLED,
    "ioc canceled": OrderStatus.CANCELLED,
    "fillorkill canceled": OrderStatus.CANCELLED,
    "postonly canceled": OrderStatus.CANCELLED,
    "insufficient": OrderStatus.CANCELLED,
    "rsn_dust": OrderStatus.REJECTED,
    "rsn_pause": OrderStatus.REJECTED,
    "rsn_pos_notfound": OrderStatus.CANCELLED,
}

# Bitget collapses every partial fill into unified ``open`` just like OKX, so
# the venue's own status field is read first. ``not_trigger`` is a live plan
# order waiting for its trigger; ``triggered`` means the plan fired and its
# child order owns the execution from there.
_BITGET_STATUS: dict[str, OrderStatus] = {
    "live": OrderStatus.OPEN,
    "new": OrderStatus.OPEN,
    "init": OrderStatus.OPEN,
    "not_trigger": OrderStatus.OPEN,
    "partial_fill": OrderStatus.PARTIALLY_FILLED,
    "partially_fill": OrderStatus.PARTIALLY_FILLED,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "triggered": OrderStatus.FILLED,
    "full_fill": OrderStatus.FILLED,
    "filled": OrderStatus.FILLED,
    "executed": OrderStatus.FILLED,
    "fail_trigger": OrderStatus.REJECTED,
    "fail_execute": OrderStatus.REJECTED,
    "cancel": OrderStatus.CANCELLED,
    "cancelled": OrderStatus.CANCELLED,
    "canceled": OrderStatus.CANCELLED,
}


@dataclass(frozen=True, slots=True)
class CcxtOrderRequest:
    """The arguments of one CCXT ``create_order`` call."""

    symbol: str
    order_type: str
    side: str
    amount: str
    price: str | None
    params: dict[str, object]


def to_kraken_client_order_id(client_order_id: str) -> str:
    """Return a Kraken accepted ``cl_ord_id`` for a unified client order ID.

    Kraken accepts a dashed or plain UUID verbatim, or free text of at most 18
    ASCII characters. A UUID is normalized to lowercase so the same core ID
    resolves to the same venue ID before and after a restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.lower()
    if _KRAKEN_FREE_TEXT.fullmatch(client_order_id):
        return client_order_id
    raise InvalidOrderError(
        "Kraken client_order_id must be a UUID or 1-18 characters using only "
        "letters, digits, '.', '_', ':', or '-'"
    )


def to_okx_client_order_id(client_order_id: str) -> str:
    """Return a 32 character OKX client order ID for a unified client order ID.

    OKX caps ``clOrdId`` and ``algoClOrdId`` at 32 alphanumeric characters, so
    a dashed UUID is sent without its dashes. Free text is rejected rather than
    truncated, because truncation would break the round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _OKX_HEX.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "OKX client_order_id must be a UUID; OKX accepts at most 32 alphanumeric "
        "characters and the adapter never truncates an identifier"
    )


def from_okx_client_order_id(candidate: str) -> str:
    """Return the unified form of an OKX client order ID.

    A 32 character value is rewritten as the dashed UUID the core issued, so a
    venue echo joins back to the stored record. Anything else is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_bitget_client_order_id(client_order_id: str) -> str:
    """Return a Bitget accepted ``clientOid`` for a unified client order ID.

    Bitget caps ``clientOid`` at 32 characters, so a dashed UUID is sent
    without its dashes. Free text is rejected rather than truncated, because
    truncation would break the round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _BITGET_HEX.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "Bitget client_order_id must be a UUID; Bitget accepts at most 32 "
        "alphanumeric characters and the adapter never truncates an identifier"
    )


def from_bitget_client_order_id(candidate: str) -> str:
    """Return the unified form of a Bitget client order ID.

    A 32 character value is rewritten as the dashed UUID the core issued, so a
    venue echo joins back to the stored record. Anything else is left verbatim.
    """
    if _BITGET_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_gate_client_order_id(client_order_id: str) -> str:
    """Return a Gate accepted ``text`` client order id for a unified client order ID.

    Gate caps ``text`` at 28 characters and requires the ``t-`` prefix. ccxt
    only adds the prefix when the value does not already start with ``t``, so
    a dashed UUID is sent as ``t-`` plus the URL-safe base64 of its 16 raw
    bytes: 24 characters inside the venue charset, and reversible so a venue
    echo joins back to the stored record after a restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        raw = client_order_id.replace("-", "")
        encoded = base64.urlsafe_b64encode(bytes.fromhex(raw)).decode("ascii").rstrip("=")
        return f"t-{encoded}"
    raise InvalidOrderError(
        "Gate client_order_id must be a UUID; Gate ``text`` accepts at most 28 "
        "characters and the adapter never truncates an identifier"
    )


def from_gate_client_order_id(candidate: str) -> str:
    """Return the unified form of a Gate ``text`` client order id.

    Only ``t-`` prefixed values are considered: a body that decodes to exactly
    16 bytes is rewritten as the dashed UUID core issued, anything else is
    returned verbatim so foreign texts stay visible instead of being guessed.
    """
    text = candidate.strip()
    if not text.startswith("t-"):
        return candidate
    decoded = _decode_gate_client_order_id(text[2:])
    return decoded if decoded is not None else candidate


def _decode_gate_client_order_id(body: str) -> str | None:
    if not body:
        return None
    padded = body + "=" * (-len(body) % 4)
    try:
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
    except (ValueError, UnicodeEncodeError):
        return None
    if len(raw) != 16:
        return None
    hexed = raw.hex()
    return f"{hexed[0:8]}-{hexed[8:12]}-{hexed[12:16]}-{hexed[16:20]}-{hexed[20:32]}"


def _gate_id_key(value: str) -> str:
    """Canonical key for comparing a Gate venue id with a unified client id."""
    if value.startswith("t-"):
        decoded = _decode_gate_client_order_id(value[2:])
        if decoded is not None:
            return decoded.replace("-", "").lower()
        return value
    if _UUID_DASHED.fullmatch(value) or _UUID_PLAIN.fullmatch(value):
        return value.replace("-", "").lower()
    return value


def to_bingx_client_order_id(client_order_id: str) -> str:
    """Return a BingX accepted ``clientOrderId`` for a unified client order ID.

    BingX echoes ``clientOrderId`` verbatim on orders, fills, and streams, but
    the swap endpoint caps it at 32 characters. A dashed UUID is sent as its
    32 lowercase hex characters — reversible so a venue echo joins back to the
    stored record after a restart. Free text is rejected rather than
    truncated, because truncation would break the round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "BingX client_order_id must be a UUID; BingX accepts at most 32 "
        "characters and the adapter never truncates an identifier"
    )


def from_bingx_client_order_id(candidate: str) -> str:
    """Return the unified form of a BingX ``clientOrderId``.

    A 32 character hex value is rewritten as the dashed UUID core issued, so a
    venue echo joins back to the stored record. Anything else — including the
    adapter's own ``ute<hash>`` protection ids — is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_derive_client_order_id(client_order_id: str) -> str:
    """Return a Derive accepted ``label`` for a unified client order ID.

    Derive echoes ``label`` verbatim on orders, trades, history, and streams,
    but the venue caps it well under the 36 characters of a dashed UUID. A
    dashed or plain UUID is sent as its 32 lowercase hex characters —
    reversible so a venue echo joins back to the stored record after a
    restart. Free text is rejected rather than truncated, because
    truncation would break the round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "Derive client_order_id must be a UUID; Derive ``label`` accepts at "
        "most 32 alphanumeric characters and the adapter never truncates an "
        "identifier"
    )


def from_derive_client_order_id(candidate: str) -> str:
    """Return the unified form of a Derive ``label``.

    A 32 character hex value is rewritten as the dashed UUID core issued, so a
    venue echo joins back to the stored record. Anything else — including the
    adapter's own ``ute<hash>`` protection ids — is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_deribit_client_order_id(client_order_id: str) -> str:
    """Return a Deribit accepted ``label`` for a unified client order ID.

    Deribit echoes ``label`` verbatim on orders and accepts up to 64
    characters, but the venue charset is safest kept alphanumeric: a dashed
    or plain UUID is sent as its 32 lowercase hex characters — reversible so
    a venue echo joins back to the stored record after a restart. Free text
    is rejected rather than truncated, because truncation would break the
    round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "Deribit client_order_id must be a UUID; Deribit ``label`` accepts at "
        "most 64 characters and the adapter never truncates an identifier"
    )


def from_deribit_client_order_id(candidate: str) -> str:
    """Return the unified form of a Deribit ``label``.

    A 32 character hex value is rewritten as the dashed UUID core issued, so a
    venue echo joins back to the stored record. Anything else — including the
    adapter's own ``ute<hash>`` protection ids — is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_blofin_client_order_id(client_order_id: str) -> str:
    """Return a BloFin accepted ``clientOrderId`` for a unified client order ID.

    BloFin echoes ``clientOrderId`` verbatim on orders, algo orders, and
    streams, but caps it at 32 alphanumeric characters. A dashed or plain
    UUID is sent as its 32 lowercase hex characters — reversible so a venue
    echo joins back to the stored record after a restart. Free text is
    rejected rather than truncated, because truncation would break the round
    trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "BloFin client_order_id must be a UUID; BloFin accepts at most 32 "
        "alphanumeric characters and the adapter never truncates an identifier"
    )


def from_blofin_client_order_id(candidate: str) -> str:
    """Return the unified form of a BloFin ``clientOrderId``.

    A 32 character hex value is rewritten as the dashed UUID core issued, so a
    venue echo joins back to the stored record. Anything else — including the
    adapter's own ``ute<hash>`` protection ids — is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


def to_woofipro_client_order_id(client_order_id: str) -> str:
    """Return a WOOFi Pro (Orderly) accepted ``client_order_id``.

    Orderly echoes ``client_order_id`` verbatim on regular orders, algo
    orders, and stream pushes. A dashed or plain UUID is sent as its 32
    lowercase hex characters — reversible so a venue echo joins back to the
    stored record after a restart. Free text is rejected rather than
    truncated, because truncation would break the round trip on restart.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        return client_order_id.replace("-", "").lower()
    raise InvalidOrderError(
        "WOOFi Pro client_order_id must be a UUID; Orderly ``client_order_id`` "
        "accepts alphanumeric text and the adapter never truncates an identifier"
    )


def from_woofipro_client_order_id(candidate: str) -> str:
    """Return the unified form of an Orderly ``client_order_id``.

    A 32 character hex value is rewritten as the dashed UUID core issued, so a
    venue echo joins back to the stored record. Anything else — including the
    adapter's own ``ute<hash>`` protection ids — is left verbatim.
    """
    if _OKX_HEX.fullmatch(candidate):
        text = candidate.lower()
        return f"{text[0:8]}-{text[8:12]}-{text[12:16]}-{text[16:20]}-{text[20:32]}"
    return candidate


_GRVT_CID_MAX = 2**64 - 1
# Order ids stay below ``2**63`` so position protection legs can own the
# upper half of the uint64 space and be recognized by magnitude alone —
# the venue rejects ``close_position`` orders from API clients (error 2117),
# so protection is expressed as sized reduce only trigger legs whose
# deterministic ids carry the high bit.
_GRVT_ORDER_CID_MASK = 2**63 - 1


def to_grvt_client_order_id(client_order_id: str) -> str:
    """Return a GRVT accepted ``client_order_id`` for a unified client order ID.

    GRVT accepts numeric client order ids only and normalizes them into the
    uint64 range: values above ``2**64 - 1`` collide into the same bucket as
    the maximum (verified on testnet — ``--cid-probe``), so a UUID cannot be
    carried reversibly. A dashed or plain UUID is therefore sent as the
    decimal form of the first 63 bits of its SHA-256 — deterministic and
    collision safe, but one way, and always below ``2**63`` so it can never
    be mistaken for a protection leg id. The venue behavior keeps the
    reverse map for reads inside the session; after a restart an order
    re-keys to its numeric venue id, which stays self consistent. A numeric
    id already in range passes through so re-keyed records keep working.
    """
    if _UUID_DASHED.fullmatch(client_order_id) or _UUID_PLAIN.fullmatch(client_order_id):
        digest = hashlib.sha256(client_order_id.replace("-", "").lower().encode("ascii")).digest()
        return str(int.from_bytes(digest[:8], "big") & _GRVT_ORDER_CID_MASK)
    if client_order_id.isdigit() and int(client_order_id) <= _GRVT_CID_MAX:
        return str(int(client_order_id))
    raise InvalidOrderError(
        "GRVT client_order_id must be a UUID or a uint64 decimal; GRVT accepts "
        "numeric text in the uint64 range only and the adapter never truncates "
        "an identifier"
    )


def from_grvt_client_order_id(candidate: str) -> str:
    """Return the unified form of a GRVT ``client_order_id``.

    The venue id is a uint64 decimal and cannot encode the 128 bit unified
    UUID, so the venue value is kept verbatim — it is itself a valid client
    order id. The venue behavior substitutes the UUID for ids it placed
    during the session.
    """
    return candidate


def to_bitfinex_client_order_id(client_order_id: str) -> str:
    """Return a Bitfinex accepted ``cid`` for a unified client order ID.

    Bitfinex ``cid`` is a JSON integer the venue accepts up to ``2**45``
    inclusive (verified by the ``--cid`` probe; ``2**45 + 1`` is rejected).
    A UUID cannot be carried reversibly, so it is sent as the decimal form
    of 44 bits of its SHA-256 — deterministic, one way, and always below
    the protection flag bit. Owned protection legs carry the ``ute`` prefix
    and get the ``2**44`` flag so venue echoes are recognized by magnitude
    alone. A numeric id already below the flag bit passes through so
    re-keyed records keep working; the ``[2**44, 2**45]`` band is reserved
    for protection legs.
    """
    if client_order_id.isdigit():
        value = int(client_order_id)
        if value <= _BITFINEX_CID_MAX:
            return str(value)
        raise InvalidOrderError(
            "Bitfinex cid must be an integer below 2**44 for regular orders; "
            "the adapter never truncates an identifier"
        )
    protection = client_order_id.startswith("ute")
    if not (
        _UUID_DASHED.fullmatch(client_order_id)
        or _UUID_PLAIN.fullmatch(client_order_id)
        or protection
    ):
        raise InvalidOrderError(
            "Bitfinex client_order_id must be a UUID, an ute protection id, "
            "or a decimal cid in range; Bitfinex accepts integer cids only "
            "and the adapter never truncates an identifier"
        )
    digest = hashlib.sha256(client_order_id.replace("-", "").lower().encode("ascii")).digest()
    payload = int.from_bytes(digest[:8], "big") & _BITFINEX_CID_PAYLOAD_MASK
    if protection:
        payload |= _BITFINEX_PROTECTION_FLAG
    elif payload == 0:
        # ``cid=0`` is indistinguishable from an absent client id; nudge the
        # one colliding hash onto the first real value.
        payload = 1
    return str(payload)


def from_bitfinex_client_order_id(candidate: str) -> str:
    """Return the unified form of a Bitfinex ``cid``.

    The venue id is at most ``2**45`` and cannot encode the 128 bit
    unified UUID, so the venue value is kept verbatim — it is itself a valid
    client order id. The venue behavior substitutes the UUID for ids it
    placed during the session.
    """
    return candidate


# Every Nado request id must stay below 2**53: the venue echoes ``id``
# through a float64 path, so larger integers come back rounded (verified on
# testnet — 299344161298028769 echoed as 299344161298028800) and can never
# be matched back to the UUID that produced them.
_NADO_CID_MAX = (1 << 53) - 1
_NADO_ID_PAYLOAD_MASK = (1 << 52) - 1
_NADO_PROTECTION_FLAG = 1 << 52


def to_nado_client_order_id(client_order_id: str) -> str:
    """Return a Nado accepted ``id`` request id for a unified client order ID.

    Nado orders carry no client id field; the only client supplied value the
    venue echoes is the integer ``id`` on the place order request (verified
    on testnet — it round trips on open order rows as ``info.id`` and on
    trigger rows as ``info.order.id``). A UUID cannot be carried reversibly,
    so it is sent as the decimal form of 52 bits of its SHA-256 —
    deterministic and collision safe, and capped below ``2**53`` so the
    venue's float64 echo returns the exact value. Owned protection legs
    carry the ``ute`` prefix and get the ``2**52`` flag, which regular ids
    never reach, so venue echoes are recognized by magnitude alone. A
    numeric id already in range passes through so re-keyed records keep
    working.
    """
    if client_order_id.isdigit():
        value = int(client_order_id)
        if value <= _NADO_CID_MAX:
            return str(value)
        raise InvalidOrderError(
            "Nado client_order_id must be a UUID, an ute protection id, "
            "or a decimal id below 2**53; Nado accepts integer request ids "
            "only and the adapter never truncates an identifier"
        )
    protection = client_order_id.startswith("ute")
    if not (
        _UUID_DASHED.fullmatch(client_order_id)
        or _UUID_PLAIN.fullmatch(client_order_id)
        or protection
    ):
        raise InvalidOrderError(
            "Nado client_order_id must be a UUID, an ute protection id, "
            "or a decimal id below 2**53; Nado accepts integer request ids "
            "only and the adapter never truncates an identifier"
        )
    digest = hashlib.sha256(client_order_id.replace("-", "").lower().encode("ascii")).digest()
    payload = int.from_bytes(digest[:8], "big") & _NADO_ID_PAYLOAD_MASK
    if payload == 0:
        # ``id=0`` reads as an absent request id; nudge the one colliding
        # hash onto the first real value.
        payload = 1
    if protection:
        payload |= _NADO_PROTECTION_FLAG
    return str(payload)


def from_nado_client_order_id(candidate: str) -> str:
    """Return the unified form of a Nado ``id`` request id.

    The venue id is at most ``2**53`` and cannot encode the 128 bit unified
    UUID, so the venue value is kept verbatim — it is itself a valid client
    order id. The venue behavior substitutes the UUID for ids it placed
    during the session.
    """
    return candidate


def to_venue_client_order_id(exchange_id: str, client_order_id: str) -> str:
    """Return the client order ID shape the profile's venue accepts."""
    if exchange_id == "kraken":
        return to_kraken_client_order_id(client_order_id)
    if exchange_id == "okx":
        return to_okx_client_order_id(client_order_id)
    if exchange_id == "bitget":
        return to_bitget_client_order_id(client_order_id)
    if exchange_id == "gate":
        return to_gate_client_order_id(client_order_id)
    if exchange_id == "bingx":
        return to_bingx_client_order_id(client_order_id)
    if exchange_id == "derive":
        return to_derive_client_order_id(client_order_id)
    if exchange_id == "deribit":
        return to_deribit_client_order_id(client_order_id)
    if exchange_id == "blofin":
        return to_blofin_client_order_id(client_order_id)
    if exchange_id == "woofipro":
        return to_woofipro_client_order_id(client_order_id)
    if exchange_id == "grvt":
        return to_grvt_client_order_id(client_order_id)
    if exchange_id == "bitfinex":
        return to_bitfinex_client_order_id(client_order_id)
    if exchange_id == "nado":
        return to_nado_client_order_id(client_order_id)
    raise UnsupportedProfileError(
        f"CCXT client order ID mapping is not certified for {exchange_id!r}"
    )


def entry_client_order_id(
    entry: Mapping[str, object],
    *,
    exchange_id: str | None = None,
) -> object:
    """Return the client order ID of a CCXT order in unified form.

    OKX trigger orders carry ``algoClOrdId`` in the raw payload and CCXT only
    copies ``clOrdId`` into the unified field, so the raw field is read first.
    Every OKX identifier is normalized back to the dashed UUID core issued.
    """
    info = entry.get("info")
    candidate = entry.get("clientOrderId")
    if exchange_id == "bitget":
        if isinstance(candidate, str) and candidate.strip():
            return from_bitget_client_order_id(candidate)
        if isinstance(info, Mapping):
            raw_id = info.get("clientOid")
            if isinstance(raw_id, str) and raw_id.strip():
                return from_bitget_client_order_id(raw_id)
        return None

    if exchange_id == "okx":
        if isinstance(info, Mapping):
            algo_id = info.get("algoClOrdId")
            if isinstance(algo_id, str) and algo_id.strip():
                return from_okx_client_order_id(algo_id)
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_okx_client_order_id(candidate)
        if isinstance(info, Mapping):
            ordered_id = info.get("clOrdId")
            if isinstance(ordered_id, str) and ordered_id.strip():
                return from_okx_client_order_id(ordered_id)
        return None

    if exchange_id == "gate":
        # Gate ``text`` values without the ``t-`` prefix are venue generated
        # (``api``, ``web``), not client ids, so they resolve to no id and the
        # caller falls back to a namespaced venue key.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip().startswith("t-"):
            return from_gate_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            initial = info.get("initial")
            if isinstance(initial, Mapping):
                initial_text = initial.get("text")
                if isinstance(initial_text, str) and initial_text.strip().startswith("t-"):
                    return from_gate_client_order_id(initial_text.strip())
            raw_text = info.get("text")
            if isinstance(raw_text, str) and raw_text.strip().startswith("t-"):
                return from_gate_client_order_id(raw_text.strip())
        return None

    if exchange_id == "derive":
        # Derive echoes the id as ``label`` on order rows and ``info.label``
        # on trade rows; the unified ``clientOrderId`` field is populated on
        # orders but never on trades, so the raw label is the fallback.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_derive_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            for key in ("label", "clientOrderId", "client_order_id"):
                raw_id = info.get(key)
                if isinstance(raw_id, str) and raw_id.strip():
                    return from_derive_client_order_id(raw_id.strip())
        return None

    if exchange_id == "deribit":
        # Deribit echoes the id as ``label`` on order rows; the unified
        # ``clientOrderId`` field is always ``None`` and trade rows carry no
        # label at all, so the raw label is the only source and an empty
        # label resolves to no id.
        info = entry.get("info")
        if isinstance(info, Mapping):
            raw_id = info.get("label")
            if isinstance(raw_id, str) and raw_id.strip():
                return from_deribit_client_order_id(raw_id.strip())
        return None

    if exchange_id == "bingx":
        # BingX echoes the id as ``clientOrderID``/``clientOrderId``/``c``
        # across REST rows, fill rows, and stream pushes; every shape carries
        # the 32 hex venue form, normalized back to the dashed UUID.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_bingx_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            for key in ("clientOrderID", "clientOrderId", "origClientOrderId", "c"):
                raw_id = info.get(key)
                if isinstance(raw_id, str) and raw_id.strip():
                    return from_bingx_client_order_id(raw_id.strip())
        return None

    if exchange_id == "blofin":
        # BloFin echoes ``clientOrderId`` on regular, algo, and TPSL rows and
        # stream pushes alike; an empty string means the venue assigned none.
        # The amend reply and the TPSL cancel reply omit it, so those reads
        # fall through to the listings instead.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_blofin_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            raw_id = info.get("clientOrderId")
            if isinstance(raw_id, str) and raw_id.strip():
                return from_blofin_client_order_id(raw_id.strip())
        return None

    if exchange_id == "woofipro":
        # Orderly echoes ``clientOrderId`` (camelCase) on regular order rows
        # and ``client_order_id`` (snake_case) inside algo order rows; an
        # empty string means the venue assigned none.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_woofipro_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            for key in ("clientOrderId", "client_order_id"):
                raw_id = info.get(key)
                if isinstance(raw_id, str) and raw_id.strip():
                    return from_woofipro_client_order_id(raw_id.strip())
        return None

    if exchange_id == "bitfinex":
        # Bitfinex order rows carry ``cid`` at index 2 and trade rows at
        # index 11, both as JSON integers; ccxt copies the order cid into the
        # unified ``clientOrderId`` on REST reads but stream order pushes put
        # the group id there instead, so the raw row is authoritative. Row
        # shapes are told apart by layout: an order row has the market id
        # string at index 3, a trade row has the order id integer there.
        if isinstance(info, list):
            if len(info) >= 20 and isinstance(info[3], str):
                raw_cid = info[2]
            elif len(info) >= 12 and isinstance(info[1], str) and isinstance(info[3], int):
                raw_cid = info[11]
            else:
                raw_cid = None
            if isinstance(raw_cid, int) and not isinstance(raw_cid, bool):
                return str(raw_cid)
            if isinstance(raw_cid, str) and raw_cid.strip().isdigit():
                return raw_cid.strip()
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip().isdigit():
            return candidate.strip()
        return None

    if exchange_id == "grvt":
        # GRVT echoes the id as ``metadata.client_order_id`` on order rows
        # (unified ``clientOrderId`` is populated from it) and as
        # ``client_order_id`` on fill rows; every shape is a uint64 decimal
        # kept verbatim — the venue cannot carry the 128 bit unified id.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return from_grvt_client_order_id(candidate.strip())
        info = entry.get("info")
        if isinstance(info, Mapping):
            for key in ("client_order_id", "clientOrderId"):
                raw_id = info.get(key)
                if isinstance(raw_id, str) and raw_id.strip():
                    return from_grvt_client_order_id(raw_id.strip())
            metadata = info.get("metadata")
            if isinstance(metadata, Mapping):
                raw_id = metadata.get("client_order_id")
                if isinstance(raw_id, str) and raw_id.strip():
                    return from_grvt_client_order_id(raw_id.strip())
        return None

    if exchange_id == "nado":
        # Nado rows never populate the unified ``clientOrderId``: the venue
        # request id echoes only on open order rows (``info.id`` regular,
        # ``info.order.id`` trigger) and is absent from archive rows, so it
        # cannot serve as a stable identity across the order lifecycle. The
        # venue behavior keys records by the order digest instead; a
        # ``clientOrderId`` present on an entry is one this behavior
        # synthesized for a stream update and is returned verbatim.
        candidate = entry.get("clientOrderId")
        if isinstance(candidate, str) and candidate.strip():
            return candidate
        return None

    if isinstance(candidate, str) and candidate.strip():
        return candidate
    if isinstance(info, Mapping):
        return info.get("cl_ord_id")
    return None


def is_same_client_order_id(
    candidate: object,
    expected: str,
    *,
    exchange_id: str | None = None,
) -> bool:
    """Whether a venue client order ID is the one this adapter submitted.

    UUIDs are compared case insensitively because the adapter sends them in a
    normalized shape but a venue may echo them differently. Free text stays
    exact. OKX drops the dashes on the wire, so both shapes are canonicalized.
    """
    if not isinstance(candidate, str):
        return False
    if exchange_id == "grvt":
        # The venue id is the uint64 encoding of the unified id; compare in
        # venue space so a numeric echo matches the UUID that produced it.
        try:
            return candidate.strip() == to_grvt_client_order_id(expected)
        except InvalidOrderError:
            return candidate == expected
    if exchange_id == "bitfinex":
        # Same shape as GRVT: the venue id is the sub ``2**45`` integer
        # encoding of the unified id, so compare in venue space.
        try:
            return candidate.strip() == to_bitfinex_client_order_id(expected)
        except InvalidOrderError:
            return candidate == expected
    if exchange_id in ("okx", "bitget", "bingx", "derive", "deribit", "blofin", "woofipro"):
        return _okx_id_key(candidate) == _okx_id_key(expected)
    if exchange_id == "nado":
        # The venue id is the int64 request id encoding of the unified id;
        # compare in venue space so a numeric echo matches its UUID.
        try:
            return candidate.strip() == to_nado_client_order_id(expected)
        except InvalidOrderError:
            return candidate == expected
    if exchange_id == "gate":
        return _gate_id_key(candidate) == _gate_id_key(expected)
    if candidate == expected:
        return True
    if _UUID_DASHED.fullmatch(candidate) or _UUID_PLAIN.fullmatch(candidate):
        return candidate.lower() == expected.lower()
    return False


def _okx_id_key(value: str) -> str:
    if _UUID_DASHED.fullmatch(value) or _UUID_PLAIN.fullmatch(value):
        return value.replace("-", "").lower()
    return value


def build_order_request(
    order: UnifiedOrder,
    *,
    exchange_id: str,
    market_type: CcxtMarketType,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
    subtype: str | None = None,
) -> CcxtOrderRequest:
    """Translate a validated unified order for its certified profile.

    The caller formats *amount*, *price*, and *stop_price* with the connected
    client's precision helpers. Attached take profit or stop loss, hedge legs,
    and unsupported time in force values are rejected rather than approximated.
    """
    _require_supported_profile(exchange_id, market_type, subtype)
    if exchange_id == "okx":
        return _build_okx_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "bitget":
        return _build_bitget_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "gate":
        return _build_gate_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "bingx":
        return _build_bingx_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "derive":
        return _build_derive_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "deribit":
        return _build_deribit_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "blofin":
        return _build_blofin_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "grvt":
        return _build_grvt_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    if exchange_id == "bitfinex":
        return _build_bitfinex_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
    return _build_kraken_request(
        order,
        symbol=symbol,
        amount=amount,
        price=price,
        stop_price=stop_price,
    )


def _build_kraken_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.reduce_only:
        raise UnsupportedOrderTypeError("Kraken spot does not support reduce_only orders")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError("Kraken spot order placement cannot target a position_id")
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Kraken spot order level take_profit/stop_loss attachments are not certified"
        )

    supported = _KRAKEN_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Kraken spot {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    params: dict[str, object] = {
        "clientOrderId": to_kraken_client_order_id(client_order_id),
    }
    if order.time_in_force is TimeInForce.IOC:
        params["timeInForce"] = TimeInForce.IOC.value
    if order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        params["stopLossPrice"] = stop_price

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_okx_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "OKX linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "OKX order level take_profit/stop_loss attachments are not certified"
        )

    supported = _OKX_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"OKX linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    venue_id = to_okx_client_order_id(client_order_id)
    trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    params: dict[str, object] = {}
    if trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT only forwards ``clientOrderId`` as ``clOrdId``; the algo endpoint
        # requires ``algoClOrdId``, which survives the parameter omit list.
        params["algoClOrdId"] = venue_id
        params["triggerPrice"] = stop_price
    else:
        params["clientOrderId"] = venue_id
        if order.time_in_force is not TimeInForce.GTC:
            params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_bitget_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "Bitget linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Bitget order level take_profit/stop_loss attachments are not certified"
        )

    supported = _BITGET_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Bitget linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    venue_id = to_bitget_client_order_id(client_order_id)
    trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    params: dict[str, object] = {"clientOrderId": venue_id}
    if trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT routes any triggerPrice to the mix place-plan-order endpoint as
        # a normal_plan; the unified clientOrderId is forwarded as clientOid.
        params["triggerPrice"] = stop_price
        params["triggerType"] = "mark_price"
    elif order.time_in_force is not TimeInForce.GTC:
        params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_gate_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "Gate linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Gate order level take_profit/stop_loss attachments are not certified"
        )

    supported = _GATE_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Gate linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    venue_id = to_gate_client_order_id(client_order_id)
    trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    params: dict[str, object] = {"clientOrderId": venue_id}
    if trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT routes triggerPrice to the futures price_orders endpoint and
        # derives the trigger rule from the side; ``trigger=True`` is a bool the
        # venue rejects, so it is never sent.
        params["triggerPrice"] = stop_price
    elif order.time_in_force is not TimeInForce.GTC:
        params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_bingx_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "BingX linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "BingX order level take_profit/stop_loss attachments are not certified"
        )

    supported = _BINGX_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"BingX linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    venue_id = to_bingx_client_order_id(client_order_id)
    trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    params: dict[str, object] = {"clientOrderId": venue_id}
    if trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT forwards ``triggerPrice`` as the venue ``stopPrice`` and derives
        # TRIGGER_MARKET or TRIGGER_LIMIT from the order type; the venue has a
        # single order space, so no namespace flag is sent.
        params["triggerPrice"] = stop_price
    elif order.time_in_force is not TimeInForce.GTC:
        params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_derive_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "Derive linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Derive order level take_profit/stop_loss attachments are not certified"
        )
    if order.order_type not in _DERIVE_TIME_IN_FORCE:
        raise UnsupportedOrderTypeError(
            f"Derive linear swap does not support {order.order_type.value} orders; "
            "the venue has no market on trigger order type"
        )
    supported = _DERIVE_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Derive linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    venue_id = to_derive_client_order_id(client_order_id)
    params: dict[str, object] = {"clientOrderId": venue_id}
    if order.order_type is OrderType.STOP_LIMIT:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT maps triggerPrice to trigger_type='stoploss' at mark; the venue
        # has no attached TP/SL, so protection is owned legs instead.
        params["triggerPrice"] = stop_price
        params["trigger_price_type"] = "mark"
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type is OrderType.MARKET:
        # Derive signs ``limit_price`` into every order as the worst acceptable
        # price; the venue behavior substitutes the live bound before the call.
        return CcxtOrderRequest(
            symbol=symbol,
            order_type="market",
            side="buy" if order.side is OrderSide.BUY else "sell",
            amount=amount,
            price=None,
            params=params,
        )
    if price is None:
        raise InvalidOrderError("price is required for limit orders")
    return CcxtOrderRequest(
        symbol=symbol,
        order_type="limit",
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=price,
        params=params,
    )


def _build_deribit_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "Deribit linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Deribit order level take_profit/stop_loss attachments are not certified"
        )

    supported = _DERIBIT_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Deribit linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    params: dict[str, object] = {"label": to_deribit_client_order_id(client_order_id)}
    if order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT maps ``stopLossPrice`` to the venue ``stop_market``/``stop_limit``
        # types with ``trigger_price``; the venue defaults the trigger basis to
        # ``last_price`` and the adapter does not override it for user stops.
        params["stopLossPrice"] = stop_price
    elif order.time_in_force is not TimeInForce.GTC:
        params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_blofin_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "BloFin linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "BloFin order level take_profit/stop_loss attachments are not certified"
        )

    supported = _BLOFIN_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"BloFin linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    params: dict[str, object] = {"clientOrderId": to_blofin_client_order_id(client_order_id)}
    trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    if trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        # CCXT routes ``triggerPrice`` to the ``orders-algo`` endpoint as
        # ``orderType=trigger``; a market stop sends ``orderPrice=-1`` and a
        # stop limit carries the resting price in ``orderPrice``.
        params["triggerPrice"] = stop_price
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    elif order.order_type is OrderType.STOP_LIMIT:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price
    elif order.time_in_force is TimeInForce.IOC:
        # CCXT only maps IOC onto market orders; a limit IOC is expressed as
        # the venue ``ioc`` order type so it cannot silently rest as GTC.
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "ioc"
        ccxt_price = price
    elif order.time_in_force is TimeInForce.FOK:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "fok"
        ccxt_price = price
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_grvt_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "GRVT linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "GRVT order level take_profit/stop_loss attachments are not certified"
        )

    supported = _GRVT_TIME_IN_FORCE[order.order_type]
    if order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"GRVT linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    params: dict[str, object] = {"clientOrderId": to_grvt_client_order_id(client_order_id)}
    is_trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
    if is_trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        params["triggerPrice"] = stop_price
        # GRVT trigger types are position relative: ``ascending`` on a buy
        # and ``descending`` on a sell both select ``STOP_LOSS``, which is
        # the venue's name for "trigger on the adverse side". A buy stop
        # fires when price rises, a sell stop when it falls.
        params["triggerDirection"] = "ascending" if order.side is OrderSide.BUY else "descending"
    elif order.time_in_force is not TimeInForce.GTC:
        params["timeInForce"] = order.time_in_force.value
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def _build_bitfinex_request(
    order: UnifiedOrder,
    *,
    symbol: str,
    amount: str,
    price: str | None,
    stop_price: str | None,
) -> CcxtOrderRequest:
    client_order_id = order.client_order_id
    if client_order_id is None:
        raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
    if order.position_id is not None:
        raise UnsupportedOrderTypeError(
            "Bitfinex linear swap order placement cannot target a position_id; "
            "the profile is certified for net position mode"
        )
    if order.take_profit is not None or order.stop_loss is not None:
        raise UnsupportedOrderTypeError(
            "Bitfinex order level take_profit/stop_loss attachments are not certified"
        )
    if order.order_type is OrderType.STOP_LIMIT:
        raise UnsupportedOrderTypeError(
            "Bitfinex rejects STOP LIMIT orders on every tested variant; "
            "only market on trigger STOP orders are supported"
        )

    supported = _BITFINEX_TIME_IN_FORCE.get(order.order_type)
    if supported is None or order.time_in_force not in supported:
        raise UnsupportedOrderTypeError(
            f"Bitfinex linear swap {order.order_type.value} orders do not support "
            f"time_in_force={order.time_in_force.value}"
        )

    params: dict[str, object] = {"clientOrderId": to_bitfinex_client_order_id(client_order_id)}
    is_trigger = order.order_type is OrderType.STOP
    if is_trigger:
        if stop_price is None:
            raise InvalidOrderError("stop_price is required for stop orders")
        params["triggerPrice"] = stop_price
    elif order.time_in_force is TimeInForce.IOC:
        params["timeInForce"] = "IOC"
    elif order.time_in_force is TimeInForce.FOK:
        params["timeInForce"] = "FOK"
    if order.reduce_only:
        params["reduceOnly"] = True

    if order.order_type in (OrderType.MARKET, OrderType.STOP):
        ccxt_type = "market"
        ccxt_price = None
    else:
        if price is None:
            raise InvalidOrderError("price is required for limit orders")
        ccxt_type = "limit"
        ccxt_price = price

    return CcxtOrderRequest(
        symbol=symbol,
        order_type=ccxt_type,
        side="buy" if order.side is OrderSide.BUY else "sell",
        amount=amount,
        price=ccxt_price,
        params=params,
    )


def parse_order_result(
    entry: Mapping[str, object],
    *,
    client_order_id: str,
    fallback_time: datetime,
    exchange_id: str | None = None,
) -> OrderResult:
    """Build an :class:`OrderResult` from a CCXT unified order structure.

    A create response may omit status, quantities, and timestamps; the result
    then reports ``PENDING`` with no fill and the time the request was sent.
    OKX reports a rejected order as a status with an empty id, so its ``sCode``
    is inspected first to raise with the venue message.
    """
    if fallback_time.tzinfo is None:
        raise ValueError("fallback_time must be timezone-aware (UTC)")

    if exchange_id == "okx":
        info = entry.get("info")
        if isinstance(info, Mapping):
            s_code = info.get("sCode")
            if isinstance(s_code, str) and s_code and s_code != "0":
                detail = info.get("sMsg")
                raise InvalidOrderError(f"OKX rejected the order ({s_code}): {detail}")

    platform_order_id = entry.get("id")
    if not isinstance(platform_order_id, str) or not platform_order_id.strip():
        raise PlatformError("CCXT order response is missing an id")

    filled_quantity = _non_negative_decimal(entry.get("filled"), field="filled", default=Decimal(0))
    average_fill_price = _optional_positive_decimal(entry.get("average"), field="average")
    if average_fill_price is None and exchange_id == "bitget":
        average_fill_price = _bitget_average_price(entry)
    if average_fill_price is None and filled_quantity > 0:
        cost = _optional_positive_decimal(entry.get("cost"), field="cost")
        if cost is not None:
            average_fill_price = cost / filled_quantity
    if filled_quantity > 0 and average_fill_price is None:
        raise PlatformError("CCXT filled order response is missing an average fill price")

    created_at = _timestamp(entry.get("timestamp")) or fallback_time
    updated_at = _timestamp(entry.get("lastUpdateTimestamp")) or created_at

    return OrderResult(
        client_order_id=client_order_id,
        platform_order_id=platform_order_id,
        status=map_order_status(entry, exchange_id=exchange_id),
        filled_quantity=filled_quantity,
        average_fill_price=average_fill_price,
        created_at=created_at,
        updated_at=updated_at,
    )


def map_order_status(
    entry: Mapping[str, object],
    *,
    exchange_id: str | None = None,
) -> OrderStatus:
    """Map a CCXT order status, preferring the venue's own raw status.

    OKX reports the raw state in ``info.state`` and CCXT collapses
    ``partially_filled`` into ``open``, so the venue field is read first.
    """
    info = entry.get("info")
    if exchange_id == "bitfinex":
        # Bitfinex order rows are positional lists; the lifecycle text lives
        # at index 13 (``ACTIVE``, ``EXECUTED @ px(amt)``,
        # ``IOC CANCELED``, ``RSN_*`` reason codes). The trailing
        # ``@ price(amount)`` annotation and fill price suffix are stripped
        # before the table lookup.
        if isinstance(info, list) and len(info) > 13:
            status_text = str(info[13] or "").strip().lower()
            if status_text.startswith("executed"):
                status_text = "executed"
            elif status_text.startswith("partially"):
                status_text = "partially filled"
            elif status_text.startswith("rsn_pos"):
                status_text = "rsn_pos_notfound"
            mapped = _BITFINEX_STATUS.get(status_text)
            if mapped is not None:
                return mapped
            if status_text.startswith("rsn_"):
                return OrderStatus.REJECTED
            raise PlatformError(f"Unknown Bitfinex order status {info[13]!r}")
        return _map_status_text(
            str(entry.get("status") or "").lower(), _BITFINEX_STATUS, source="Bitfinex"
        )
    if isinstance(info, Mapping):
        if exchange_id == "okx":
            raw_state = info.get("state")
            if raw_state is not None and raw_state != "":
                return _map_status_text(raw_state, _OKX_STATUS, source="OKX")
        elif exchange_id == "bitget":
            for key in ("status", "state", "orderStatus", "planStatus"):
                raw_status = info.get(key)
                if raw_status is not None and raw_status != "":
                    return _map_status_text(raw_status, _BITGET_STATUS, source="Bitget")
        elif exchange_id == "gate":
            finish_as = info.get("finish_as")
            if isinstance(finish_as, str) and finish_as.strip():
                status = _GATE_FINISH_AS.get(finish_as.strip().lower())
                if status is not None:
                    return status
            return _gate_order_status(entry)
        elif exchange_id == "bingx":
            raw_status = info.get("X") or info.get("status") or info.get("orderStatus")
            if isinstance(raw_status, str) and raw_status.strip():
                return _map_status_text(raw_status, _BINGX_STATUS, source="BingX")
        elif exchange_id == "derive":
            raw_status = info.get("order_status")
            if isinstance(raw_status, str) and raw_status.strip():
                return _map_status_text(raw_status, _DERIVE_STATUS, source="Derive")
        elif exchange_id == "deribit":
            raw_status = info.get("order_state")
            if isinstance(raw_status, str) and raw_status.strip():
                return _map_status_text(raw_status, _DERIBIT_STATUS, source="Deribit")
        elif exchange_id == "blofin":
            raw_status = info.get("state")
            if isinstance(raw_status, str) and raw_status.strip():
                return _map_status_text(raw_status, _BLOFIN_STATUS, source="BloFin")
        elif exchange_id == "woofipro":
            raw_status = (
                info.get("algo_status")
                or info.get("algoStatus")
                or info.get("root_algo_status")
                or info.get("status")
            )
            if raw_status is not None and raw_status != "":
                return _map_status_text(raw_status, _WOOFI_STATUS, source="WOOFi Pro")
        elif exchange_id == "grvt":
            raw_state = info.get("state")
            if isinstance(raw_state, Mapping):
                raw_status = raw_state.get("status")
                if isinstance(raw_status, str) and raw_status.strip():
                    return _map_status_text(raw_status, _GRVT_STATUS, source="GRVT")
        else:
            raw_status = info.get("status")
            if raw_status is not None:
                return _map_status_text(raw_status, _KRANKEN_STATUS, source="venue")
    return _map_status_text(entry.get("status"), _UNIFIED_STATUS, source="CCXT")


def _gate_order_status(entry: Mapping[str, object]) -> OrderStatus:
    """Map a Gate order through its unified status, deriving partial fills.

    ``info.status`` only says ``open``/``finished`` and ``finish_as`` is absent
    on some payloads, so the unified field is authoritative here. A resting
    order with a partial fill reports ``open`` on Gate; the fill quantities
    upgrade it to ``PARTIALLY_FILLED``.
    """
    raw_status = entry.get("status")
    if not isinstance(raw_status, str) or not raw_status.strip():
        return OrderStatus.PENDING
    status = _UNIFIED_STATUS.get(raw_status.strip().lower())
    if status is None:
        raise PlatformError(f"Unknown Gate order status {raw_status!r}")
    if status is OrderStatus.OPEN:
        filled = _non_negative_decimal(entry.get("filled"), field="filled", default=Decimal(0))
        amount = _non_negative_decimal(entry.get("amount"), field="amount", default=Decimal(0))
        if amount > 0 and 0 < filled < amount:
            return OrderStatus.PARTIALLY_FILLED
    return status


def _map_status_text(
    value: object,
    table: Mapping[str, OrderStatus],
    *,
    source: str,
) -> OrderStatus:
    if value is None or value == "":
        return OrderStatus.PENDING
    if not isinstance(value, str):
        raise PlatformError(f"{source} order status is not a string: {value!r}")
    status = table.get(value.strip().lower())
    if status is None:
        raise PlatformError(f"Unknown {source} order status {value!r}")
    return status


def _require_supported_profile(
    exchange_id: str,
    market_type: CcxtMarketType,
    subtype: str | None,
) -> None:
    if exchange_id == "kraken" and market_type is CcxtMarketType.SPOT and subtype is None:
        return
    if exchange_id == "okx" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "bitget" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "gate" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "bingx" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "derive" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "deribit" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "blofin" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "grvt" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    if exchange_id == "bitfinex" and market_type is CcxtMarketType.SWAP and subtype == "linear":
        return
    raise UnsupportedProfileError(
        "CCXT order mapping is certified only for Kraken spot, OKX linear swaps, "
        f"Bitget linear swaps, Gate linear swaps, BingX linear swaps, Derive "
        f"linear swaps, Deribit linear swaps, BloFin linear swaps, GRVT "
        f"linear swaps, and Bitfinex linear swaps; refusing {exchange_id!r} "
        f"{market_type.value} subtype {subtype!r}"
    )


def _non_negative_decimal(value: object, *, field: str, default: Decimal) -> Decimal:
    if value is None or value == "":
        return default
    try:
        parsed = as_decimal(value, field=field)
    except ValueError as exc:
        raise PlatformError(f"CCXT order response has invalid {field}") from exc
    if parsed < 0:
        raise PlatformError(f"CCXT order response has negative {field}: {parsed}")
    return parsed


def _optional_positive_decimal(value: object, *, field: str) -> Decimal | None:
    parsed = _non_negative_decimal(value, field=field, default=Decimal(0))
    return parsed if parsed > 0 else None


def _bitget_average_price(entry: Mapping[str, object]) -> Decimal | None:
    """Return the average fill price from Bitget's raw order fields.

    ccxt reads ``priceAvg``, but mix order payloads carry ``avgPrice`` and the
    executed notional split across ``cumExecValue``/``cumExecQty``; plan order
    payloads use the same fields. ``avgPrice`` is ``"0"`` until fills land, so
    non positive values fall through to the notional ratio.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    for key in ("avgPrice", "priceAvg", "dealAvgPrice"):
        price = _optional_positive_decimal(info.get(key), field=key)
        if price is not None:
            return price
    value = _optional_positive_decimal(info.get("cumExecValue"), field="cumExecValue")
    quantity = _non_negative_decimal(info.get("cumExecQty"), field="cumExecQty", default=Decimal(0))
    if value is not None and quantity > 0:
        return value / quantity
    return None


def _timestamp(value: object) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise PlatformError(f"CCXT order response has invalid timestamp: {value!r}")
    try:
        milliseconds = int(value)
    except (TypeError, ValueError) as exc:
        raise PlatformError(f"CCXT order response has invalid timestamp: {value!r}") from exc
    if milliseconds <= 0:
        return None
    try:
        return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise PlatformError(f"CCXT order response has invalid timestamp: {value!r}") from exc
