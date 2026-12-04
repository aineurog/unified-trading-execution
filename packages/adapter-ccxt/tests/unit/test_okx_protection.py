"""OKX position protection against a scripted demo venue.

Protection is expressed as owned ``conditional`` and ``oco`` algo orders with
``closeFraction="1"``. The fake stores those algo orders, pages them by
``ordType``, and cancels them by ``algoClOrdId`` so the adapter's merge, cancel,
and re-place behavior is exercised end to end without a live venue.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

import unified_trading_execution.ccxt.adapter as ccxt_adapter_module
from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import (
    okx_protection_client_order_id,
    okx_protection_prefix,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import TpSlAttachment

POSITION_ID = "339552508062380036"
SYMBOL = "BTC/USD:USD"

BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol=SYMBOL,
)

OKX_MARKET: dict[str, Any] = {
    "id": "BTC-USD-SWAP",
    "symbol": SYMBOL,
    "base": "BTC",
    "quote": "USD",
    "settle": "USD",
    "type": "swap",
    "spot": False,
    "swap": True,
    "future": False,
    "active": True,
    "contract": True,
    "contractSize": 1,
    "linear": True,
    "inverse": False,
    "expiry": None,
    "precision": {"amount": 0.001, "price": 0.5},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}

PROFILE_KEY = ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)


def _now_ms() -> int:
    return int(datetime.now(UTC).timestamp() * 1000)


class FakeOkxProtectionExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {SYMBOL: dict(OKX_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.positions: list[dict[str, Any]] = [self.position_entry()]
        self.protection: list[dict[str, Any]] = []
        self.open_error: BaseException | None = None
        self.cancel_error: BaseException | None = None
        self._algo_seq = 0
        self.create_error: BaseException | None = None
        # A cancelled order can linger in the venue listing for a few polls.
        self.cancel_lag_polls = 0
        self.lagging: list[list[Any]] = []

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.calls.append(("sandbox", enabled))

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        pass

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return amount

    def price_to_precision(self, symbol: str, price: str) -> str:
        return price

    def position_entry(
        self,
        *,
        contracts: str = "2",
        side: str = "long",
        margin: str = "cross",
    ) -> dict[str, Any]:
        return {
            "id": POSITION_ID,
            "symbol": SYMBOL,
            "contracts": contracts,
            "side": side,
            "marginMode": margin,
            "info": {"posId": POSITION_ID, "mgnMode": margin},
        }

    def protection_entry(
        self,
        *,
        client_id: str,
        ord_type: str,
        side: str = "sell",
        amount: str = "2",
        take_profit: str = "",
        stop_loss: str = "",
        take_profit_type: str = "",
        stop_loss_type: str = "",
    ) -> dict[str, Any]:
        self._algo_seq += 1
        return {
            "id": f"ALGO-{self._algo_seq}",
            "symbol": SYMBOL,
            "side": side,
            "amount": amount,
            "filled": "0",
            "timestamp": _now_ms(),
            "info": {
                "algoClOrdId": client_id,
                "ordType": ord_type,
                "state": "live",
                "tpTriggerPx": take_profit,
                "tpOrdPx": "-1" if take_profit else "",
                "tpTriggerPxType": take_profit_type,
                "slTriggerPx": stop_loss,
                "slOrdPx": "-1" if stop_loss else "",
                "slTriggerPxType": stop_loss_type,
            },
        }

    async def create_order(
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: Any,
        price: Any = None,
        params: Any = None,
    ) -> Any:
        params = dict(params or {})
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        if self.create_error is not None:
            raise self.create_error
        entry = self.protection_entry(
            client_id=params.get("algoClOrdId", ""),
            ord_type=order_type,
            side=side,
            amount=str(amount),
            take_profit=params.get("takeProfitPrice", ""),
            stop_loss=params.get("stopLossPrice", ""),
            take_profit_type=params.get("tpTriggerPxType", ""),
            stop_loss_type=params.get("slTriggerPxType", ""),
        )
        self.protection.append(entry)
        return {"id": entry["id"], "info": {"sCode": "0"}}

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        return [dict(entry) for entry in self.positions]

    async def fetch_ticker(self, symbol: Any = None) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return {
            "symbol": symbol,
            "last": "50000",
            "bid": "50000",
            "ask": "50000",
            "markPrice": "50000",
        }

    async def fetch_open_orders(
        self,
        symbol: Any = None,
        since: Any = None,
        limit: Any = None,
        params: Any = None,
    ) -> Any:
        params = dict(params or {})
        self.calls.append(("fetch_open_orders", params))
        if self.open_error is not None:
            raise self.open_error
        ord_type = params.get("ordType")
        if ord_type in ("conditional", "oco"):
            visible = [
                dict(entry) for entry in self.protection if entry["info"]["ordType"] == ord_type
            ]
            for item in self.lagging:
                entry, remaining = item
                if remaining > 0 and entry["info"]["ordType"] == ord_type:
                    visible.append(dict(entry))
                    item[1] = remaining - 1
            self.lagging = [item for item in self.lagging if item[1] > 0]
            return visible
        if params.get("trigger"):
            return [dict(entry) for entry in self.protection]
        return []

    async def cancel_order(self, order_id: str, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("cancel_order", (order_id, symbol, dict(params or {}))))
        if self.cancel_error is not None:
            raise self.cancel_error
        for index, entry in enumerate(self.protection):
            if entry["info"].get("algoClOrdId") == order_id or entry["id"] == order_id:
                del self.protection[index]
                if self.cancel_lag_polls > 0:
                    self.lagging.append([entry, self.cancel_lag_polls])
                return {"id": order_id}
        raise ccxt_errors.OrderNotFound(order_id)

    def creates(self) -> list[tuple[Any, ...]]:
        return [arguments for name, arguments in self.calls if name == "create_order"]

    def count(self, name: str) -> int:
        return sum(1 for called, _ in self.calls if called == name)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeOkxProtectionExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeOkxProtectionExchange:
        instance = FakeOkxProtectionExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: ProfileCapability) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=PROFILE_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
                account_modes=frozenset({"net"}),
            ),
        )
    )


TEST_REGISTRY = registry()


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "okx", recording)
    return recording


async def connected(
    factory: RecordingFactory,
    profile_registry: CcxtProfileRegistry = TEST_REGISTRY,
) -> tuple[CcxtAdapter, FakeOkxProtectionExchange]:
    config = CcxtConfig(
        "okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=profile_registry)
    await adapter.connect()
    return adapter, factory.instances[0]


def stop(price: str = "49000") -> TpSlAttachment:
    return TpSlAttachment(trigger_price=Decimal(price))


def take_profit(price: str = "51000") -> TpSlAttachment:
    return TpSlAttachment(trigger_price=Decimal(price))


def owned_id(**prices: str | None) -> str:
    return okx_protection_client_order_id(
        POSITION_ID,
        take_profit_price=prices.get("take_profit_price"),
        stop_loss_price=prices.get("stop_loss_price"),
    )


# ---------------------------------------------------------------------------
# Capability
# ---------------------------------------------------------------------------


async def test_net_linear_swap_reports_protection_supported(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    capability = adapter.position_protection_capability(BTC_USD_SWAP)

    assert capability.supported is True
    assert capability.can_set_stop is True
    assert capability.can_set_take_profit is True
    assert capability.can_clear_stop is True
    assert capability.can_clear_take_profit is True
    assert capability.preserves_unmentioned_side is True
    assert capability.trigger_bases == frozenset({TrailingBasis.LAST, TrailingBasis.MARK})


async def test_matrix_enables_protection_only_with_recorded_evidence(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory, registry(ProfileCapability.PROTECTION))
    certified = adapter.capability_matrix(BTC_USD_SWAP)

    denied_adapter = CcxtAdapter(
        CcxtConfig(
            "okx",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.DEMO,
            account_mode="net",
        ),
        profile_registry=TEST_REGISTRY,
    )
    await denied_adapter.connect()
    denied = denied_adapter.capability_matrix(BTC_USD_SWAP)

    assert certified.certifies(ProfileCapability.PROTECTION) is True
    assert certified.supports(ProfileCapability.PROTECTION) is True
    assert denied.certifies(ProfileCapability.PROTECTION) is False
    assert denied.supports(ProfileCapability.PROTECTION) is False


async def test_protection_is_unavailable_in_a_non_net_account(
    factory: RecordingFactory,
) -> None:
    hedge_registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=PROFILE_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset({ProfileCapability.PROTECTION}),
                account_modes=frozenset({"long_short"}),
            ),
        )
    )
    config = CcxtConfig(
        "okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="long_short",
    )
    adapter = CcxtAdapter(config, profile_registry=hedge_registry)
    await adapter.connect()

    assert adapter.position_protection_capability(BTC_USD_SWAP).supported is False
    with pytest.raises(NotImplementedError):
        await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)


# ---------------------------------------------------------------------------
# Set and read
# ---------------------------------------------------------------------------


async def test_set_stop_loss_places_a_market_conditional(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, stop_loss=stop(), trigger_basis=TrailingBasis.MARK
    )

    (symbol, order_type, side, _amount, price, params) = exchange.creates()[-1]
    assert (symbol, order_type, side, price) == (SYMBOL, "conditional", "sell", None)
    assert params["closeFraction"] == "1"
    assert params["reduceOnly"] is True
    assert params["marginMode"] == "cross"
    assert params["stopLossPrice"] == "49000"
    assert params["slTriggerPxType"] == "mark"
    assert "takeProfitPrice" not in params
    assert params["algoClOrdId"].startswith(okx_protection_prefix(POSITION_ID))

    read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None
    assert read[1].trigger_price == Decimal("49000")


async def test_set_both_sides_places_one_oco(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, take_profit=take_profit(), stop_loss=stop()
    )

    (_, order_type, _, _, _, params) = exchange.creates()[-1]
    assert order_type == "oco"
    assert params["takeProfitPrice"] == "51000"
    assert params["stopLossPrice"] == "49000"


async def test_modify_preserves_the_unmentioned_side(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop())

    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, take_profit=take_profit())

    (_, order_type, _, _, _, params) = exchange.creates()[-1]
    assert order_type == "oco"
    assert params["takeProfitPrice"] == "51000"
    assert params["stopLossPrice"] == "49000"

    read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("51000")
    assert read[1] is not None and read[1].trigger_price == Decimal("49000")


async def test_get_returns_none_for_a_flat_position(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [exchange.position_entry(contracts="0")]
    exchange.protection.append(
        exchange.protection_entry(
            client_id=owned_id(stop_loss_price="49000"),
            ord_type="conditional",
            stop_loss="49000",
        )
    )

    assert await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID) is None
    assert exchange.count("fetch_open_orders") == 0


async def test_get_reports_a_duplicate_side(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.protection.extend(
        [
            exchange.protection_entry(
                client_id=owned_id(stop_loss_price="49000"),
                ord_type="conditional",
                stop_loss="49000",
            ),
            exchange.protection_entry(
                client_id=owned_id(stop_loss_price="48000"),
                ord_type="conditional",
                stop_loss="48000",
            ),
        ]
    )

    with pytest.raises(PlatformError, match="more than one owned stop loss"):
        await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)


# ---------------------------------------------------------------------------
# Clear
# ---------------------------------------------------------------------------


async def test_clear_stop_replaces_the_kept_take_profit(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, take_profit=take_profit(), stop_loss=stop()
    )

    await adapter.clear_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=True)

    (_, order_type, _, _, _, params) = exchange.creates()[-1]
    assert order_type == "conditional"
    assert params["takeProfitPrice"] == "51000"
    assert "stopLossPrice" not in params

    read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None
    assert read[1] is None


async def test_clear_on_a_flat_position_cancels_and_does_not_replace(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, take_profit=take_profit(), stop_loss=stop()
    )
    exchange.positions = [exchange.position_entry(contracts="0")]
    creates_before = len(exchange.creates())

    await adapter.clear_position_tpsl(BTC_USD_SWAP, POSITION_ID, take_profit=True, stop_loss=True)

    assert exchange.protection == []
    assert len(exchange.creates()) == creates_before


async def test_clear_without_owned_orders_is_a_noop(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.clear_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=True)

    assert exchange.count("cancel_order") == 0
    assert exchange.creates() == []


async def test_clear_requires_a_named_side(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(ValueError, match="at least one"):
        await adapter.clear_position_tpsl(BTC_USD_SWAP, POSITION_ID)


# ---------------------------------------------------------------------------
# Failure handling
# ---------------------------------------------------------------------------


async def test_modify_missing_position_cancels_owned_and_raises(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.protection.append(
        exchange.protection_entry(
            client_id=owned_id(stop_loss_price="49000"),
            ord_type="conditional",
            stop_loss="49000",
        )
    )
    exchange.positions = []

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop("49500"))

    assert exchange.protection == []
    assert exchange.creates() == []


async def test_modify_rejects_a_limit_trigger_before_any_venue_call(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    with pytest.raises(ValueError, match="market execution"):
        await adapter.modify_position_tpsl(
            BTC_USD_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("49000"), limit_price=Decimal("48990")),
        )

    assert exchange.count("fetch_positions") == 0
    assert exchange.creates() == []


async def test_modify_tolerates_a_lagging_cancelled_order(
    factory: RecordingFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ccxt_adapter_module, "_PROTECTION_CANCEL_INTERVAL_SECONDS", 0.0)
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, take_profit=take_profit(), stop_loss=stop()
    )
    creates_before = len(exchange.creates())
    exchange.cancel_lag_polls = 3

    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop("49500"))

    assert len(exchange.creates()) == creates_before + 1
    (_, order_type, _, _, _, params) = exchange.creates()[-1]
    assert order_type == "oco"
    assert params["takeProfitPrice"] == "51000"
    assert params["stopLossPrice"] == "49500"
    read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("51000")
    assert read[1] is not None and read[1].trigger_price == Decimal("49500")


async def test_modify_refuses_to_replace_when_a_cancel_never_clears(
    factory: RecordingFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ccxt_adapter_module, "_PROTECTION_CANCEL_ATTEMPTS", 3)
    monkeypatch.setattr(ccxt_adapter_module, "_PROTECTION_CANCEL_INTERVAL_SECONDS", 0.0)
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop())
    creates_before = len(exchange.creates())
    exchange.cancel_lag_polls = 100

    with pytest.raises(PlatformError, match="did not cancel"):
        await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop("49500"))

    assert len(exchange.creates()) == creates_before


async def test_modify_rejects_a_stop_above_the_market_before_cancelling(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop())
    protected = [dict(entry) for entry in exchange.protection]
    creates_before = len(exchange.creates())

    with pytest.raises(InvalidOrderError, match="below the market"):
        await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop("50500"))

    assert exchange.count("cancel_order") == 0
    assert len(exchange.creates()) == creates_before
    assert exchange.protection == protected


async def test_modify_rejects_a_take_profit_below_the_market_before_cancelling(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.modify_position_tpsl(BTC_USD_SWAP, POSITION_ID, stop_loss=stop())
    protected = [dict(entry) for entry in exchange.protection]

    with pytest.raises(InvalidOrderError, match="above the market"):
        await adapter.modify_position_tpsl(
            BTC_USD_SWAP, POSITION_ID, take_profit=take_profit("49500")
        )

    assert exchange.count("cancel_order") == 0
    assert exchange.protection == protected


async def test_listing_failure_maps_to_a_connection_error(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.open_error = ccxt_errors.NetworkError("connection reset")

    with pytest.raises(PlatformConnectionError):
        await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)


async def test_protective_orders_never_enter_the_order_mirror(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, POSITION_ID, take_profit=take_profit(), stop_loss=stop()
    )

    assert await adapter.fetch_open_orders() == {}
