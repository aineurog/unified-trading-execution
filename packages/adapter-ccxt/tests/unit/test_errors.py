"""CCXT exception translation tests."""

from __future__ import annotations

import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.errors import map_ccxt_error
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


@pytest.mark.parametrize(
    ("vendor_error", "expected"),
    [
        (ccxt_errors.OrderNotFound("missing"), OrderNotFoundError),
        (ccxt_errors.DuplicateOrderId("duplicate"), DuplicateOrderIdError),
        (ccxt_errors.InsufficientFunds("funds"), InsufficientBalanceError),
        (ccxt_errors.InvalidOrder("invalid"), InvalidOrderError),
        (ccxt_errors.OrderImmediatelyFillable("fillable"), InvalidOrderError),
        (ccxt_errors.BadSymbol("symbol"), InvalidSymbolError),
        (ccxt_errors.MarketClosed("closed"), MarketClosedError),
        (ccxt_errors.RateLimitExceeded("slow down"), RateLimitError),
        (ccxt_errors.DDoSProtection("blocked"), RateLimitError),
        (ccxt_errors.RequestTimeout("timeout"), PlatformConnectionError),
        (ccxt_errors.ExchangeNotAvailable("down"), PlatformConnectionError),
        (ccxt_errors.OnMaintenance("maintenance"), PlatformConnectionError),
        (ccxt_errors.InvalidNonce("nonce"), PlatformError),
        (ccxt_errors.AuthenticationError("auth"), PlatformError),
        (ccxt_errors.PermissionDenied("denied"), PlatformError),
        (ccxt_errors.ExchangeError("exchange"), PlatformError),
        (ccxt_errors.BadResponse("response"), PlatformError),
        (TimeoutError("timeout"), PlatformConnectionError),
    ],
)
def test_vendor_exceptions_map_to_core_errors(
    vendor_error: BaseException, expected: type[UteError]
) -> None:
    mapped = map_ccxt_error(vendor_error, operation="fetch_order")

    assert type(mapped) is expected


def test_order_not_found_is_matched_before_invalid_order() -> None:
    assert isinstance(
        map_ccxt_error(ccxt_errors.OrderNotFound("missing"), operation="cancel_order"),
        OrderNotFoundError,
    )


def test_rate_limit_is_matched_before_network_error() -> None:
    assert isinstance(
        map_ccxt_error(ccxt_errors.RateLimitExceeded("slow"), operation="place_order"),
        RateLimitError,
    )


def test_not_supported_is_order_type_error_for_mutations() -> None:
    mapped = map_ccxt_error(ccxt_errors.NotSupported("no"), operation="place_order")
    assert isinstance(mapped, UnsupportedOrderTypeError)


def test_not_supported_is_platform_error_for_reads() -> None:
    mapped = map_ccxt_error(ccxt_errors.NotSupported("no"), operation="fetch_order")
    assert type(mapped) is PlatformError


def test_core_errors_pass_through_unchanged() -> None:
    original = InvalidOrderError("already mapped")

    assert map_ccxt_error(original, operation="place_order") is original


def test_unexpected_exception_is_sanitized() -> None:
    mapped = map_ccxt_error(ValueError("raw secret detail"), operation="fetch_order")

    assert type(mapped) is PlatformError
    assert "raw secret detail" not in str(mapped)
    assert isinstance(mapped.platform_error, dict)
    assert mapped.platform_error["exception"] == "ValueError"
    assert mapped.platform_error["operation"] == "fetch_order"


def test_platform_context_does_not_retain_the_exception() -> None:
    vendor_error = ccxt_errors.ExchangeError("venue detail")

    mapped = map_ccxt_error(vendor_error, operation="fetch_order")

    assert type(mapped) is PlatformError
    assert isinstance(mapped.platform_error, dict)
    assert mapped.platform_error is not vendor_error
    assert mapped.platform_error["message"] == "venue detail"
    assert mapped.platform_error["operation"] == "fetch_order"


def test_long_messages_are_truncated() -> None:
    mapped = map_ccxt_error(ccxt_errors.OrderNotFound("x" * 1000), operation="fetch_order")

    assert len(str(mapped)) == 300
