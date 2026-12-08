"""Translate CCXT exceptions into the core exception hierarchy.

CCXT is imported lazily so this module can be imported without the optional
``ccxt`` extra. Translation is subclass first: ``OrderNotFound`` and
``DuplicateOrderId`` are ``InvalidOrder`` subclasses, and ``RateLimitExceeded``
is a ``NetworkError`` subclass, so the specific classes are matched before
their parents.

Unknown vendor exceptions become :class:`PlatformError` with a small sanitized
context dictionary. The raw exception object is never retained because it can
carry request state; only the class name and a truncated message cross the
boundary.
"""

from __future__ import annotations

from importlib import import_module
from types import ModuleType

from unified_trading_execution.errors import (
    DuplicateOrderIdError,
    InsufficientBalanceError,
    InvalidOrderError,
    InvalidSymbolError,
    MarketClosedError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    RateLimitError,
    UnsupportedOrderTypeError,
    UteError,
)

_MESSAGE_LIMIT = 300
_ORDER_MUTATION_OPERATIONS = frozenset(
    {"place_order", "modify_order", "cancel_order", "cancel_order_with_context"}
)


def map_ccxt_error(error: BaseException, *, operation: str) -> UteError:
    """Convert a CCXT or transport exception to a core error."""
    if isinstance(error, UteError):
        return error
    if isinstance(error, TimeoutError):
        return PlatformConnectionError("CCXT request timed out")

    errors = _ccxt_errors()
    message = _error_message(error)

    if isinstance(error, errors.OrderNotFound):
        return OrderNotFoundError(message or "CCXT order was not found")
    if isinstance(error, errors.DuplicateOrderId):
        return DuplicateOrderIdError(message or "CCXT duplicate order id")
    if isinstance(error, errors.InsufficientFunds):
        return InsufficientBalanceError(message or "CCXT insufficient funds")
    if isinstance(error, errors.BadSymbol):
        return InvalidSymbolError(message or "CCXT unknown symbol")
    if isinstance(error, errors.MarketClosed):
        return MarketClosedError(message or "CCXT market is closed")
    if isinstance(error, errors.InvalidOrder):
        return InvalidOrderError(message or "CCXT rejected the order")
    if isinstance(error, errors.RateLimitExceeded):
        return RateLimitError(message or "CCXT rate limit exceeded")
    if isinstance(error, errors.DDoSProtection):
        return RateLimitError(message or "CCXT request throttled")
    if isinstance(error, errors.InvalidNonce):
        return PlatformError(message, platform_error=_context(error, operation, message))
    if isinstance(error, errors.NetworkError):
        return PlatformConnectionError(message or f"CCXT network failure ({type(error).__name__})")
    if isinstance(error, errors.AuthenticationError):
        return PlatformError(message, platform_error=_context(error, operation, message))
    if isinstance(error, errors.NotSupported):
        if operation in _ORDER_MUTATION_OPERATIONS:
            return UnsupportedOrderTypeError(
                message or f"CCXT does not support this order operation ({operation})"
            )
        return PlatformError(message, platform_error=_context(error, operation, message))
    if isinstance(error, errors.BaseError):
        return PlatformError(
            message or f"CCXT error ({type(error).__name__})",
            platform_error=_context(error, operation, message),
        )

    return PlatformError(
        f"Unexpected CCXT failure ({type(error).__name__})",
        platform_error={"exception": type(error).__name__, "operation": operation},
    )


def _ccxt_errors() -> ModuleType:
    return import_module("ccxt.base.errors")


def _error_message(error: BaseException) -> str:
    try:
        message = str(error).strip()
    except Exception:  # pragma: no cover - defensive against a broken __str__
        return ""
    return message[:_MESSAGE_LIMIT]


def _context(error: BaseException, operation: str, message: str) -> dict[str, str]:
    context = {"exception": type(error).__name__, "operation": operation}
    if message:
        context["message"] = message
    return context
