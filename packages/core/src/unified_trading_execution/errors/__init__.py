"""Common exception hierarchy — defined once in core, translated into by every adapter.

Core logic (retry rules, risk decisions) is written once against these types
and works correctly for every current and future adapter.
"""

from __future__ import annotations


class UteError(Exception):
    """Base exception for all Unified Trading Execution errors."""


# ---- Order / dispatch errors ----


class InsufficientBalanceError(UteError):
    """Account has insufficient balance to place this order."""


class InvalidSymbolError(UteError):
    """The symbol/instrument is not recognised or tradable on this platform."""


class MarketClosedError(InvalidSymbolError):
    """The instrument's market is closed for trading right now.

    Subclasses :class:`InvalidSymbolError` so existing ``except
    InvalidSymbolError`` handlers keep working, while letting callers
    distinguish "market is simply closed" (retry later) from "symbol does not
    exist / is delisted" (permanent).
    """


class RateLimitError(UteError):
    """Request rate-limit exceeded — either platform-reported or self-throttled."""


class OrderNotFoundError(UteError):
    """The requested order (by client_order_id) was not found on the platform."""


class UnsupportedOrderTypeError(UteError):
    """The requested order type is not supported by this adapter."""


class UnsupportedProfileError(UteError):
    """The requested exchange profile is not reviewed or certified for use."""


class InvalidOrderError(UteError):
    """The platform rejected an order as invalid.

    Validation failures (tick size, min notional, bad trigger price,
    margin-tier breach, open-interest cap, ...) — the order never rested.
    Distinct from ``UnsupportedOrderTypeError`` (the adapter cannot express
    the request at all) and from ``InsufficientBalanceError`` (funding).
    """


class DuplicateOrderIdError(UteError):
    """A user-supplied client_order_id collides with an existing order (active or terminal)."""


class OrderSubmissionUnresolvedError(UteError):
    """An order submission's venue outcome could not be determined.

    Raised after an ambiguous submission (typically a timeout) when the
    recovery lookup can neither find the order nor certify its absence. The
    affected instrument is halted until the intent resolves; retrying the order
    blindly is never safe.
    """


# ---- Connection errors ----


class PlatformConnectionError(UteError):
    """Connection to the platform failed or was lost."""


class AccountChangedError(PlatformConnectionError):
    """The platform account changed underneath this engine.

    Raised when the connected platform reports a different account (or
    broker/server) than the one the engine was configured for — e.g. the
    terminal was switched to another account mid-session.  Subclasses
    :class:`PlatformConnectionError` so existing connection-error handlers
    keep working, while signalling that the engine must be reconnected to the
    configured account before any further order activity.
    """


ConnectionError = PlatformConnectionError  # canonical name per Section 9.3


# ---- Halt errors (Section 6.4) ----


class InstrumentHaltedError(UteError):
    """An instrument is halted — new exposure-increasing orders are blocked."""


class AccountHaltedError(UteError):
    """The account is halted — new orders are blocked account-wide."""


# ---- Engine lifecycle ----


class EngineShutdownError(UteError):
    """Called a method on an engine that has been shut down."""


class StateStoreOwnershipError(UteError):
    """A state store is being reused by a different platform account."""


# ---- Reconciliation ----


class ReconciliationError(UteError):
    """A reconciliation pass aborted because a supported dataset fetch failed.

    Raised instead of silently treating the failed dataset as empty, so a
    transient platform error can never be mistaken for "no drift" and no
    partial correction is applied against incomplete data.
    """


# ---- Trailing ----


class TrailingNotSupportedError(UteError):
    """The platform, instrument, mode, or parameter combination cannot trail.

    Raised at routing time when neither native nor synthetic execution can
    express the request, and at ATR warmup failure.
    """


class TrailingStateError(UteError):
    """Invalid trailing lifecycle, duplicate active attach, or resolution.

    Covers transitions that are not allowed from the current phase, a second
    active state for the same leg, ambiguous position resolution, and a
    restart identity mismatch.
    """


# ---- Catch-all ----


class PlatformError(UteError):
    """A platform-native error that does not map to a more specific exception.

    The raw platform error is carried as context so nothing is silently swallowed.
    """

    def __init__(self, message: str, platform_error: object | None = None) -> None:
        super().__init__(message)
        self.platform_error = platform_error
