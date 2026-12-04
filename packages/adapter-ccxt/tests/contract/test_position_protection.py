"""Contract tests for CCXT position protection.

OKX linear swaps in a net account implement the core TP/SL contract as owned
protective algo orders. Every other reviewed profile has no proven venue set,
get, and clear behavior: its capability stays unsupported even when a profile
records protection evidence, calls never report a false absence, and position
targeting stays unavailable on spot. The OKX cases pin side preservation, the
flat read, and exact leg targeting.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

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
from unified_trading_execution.ccxt.protection import okx_protection_client_order_id
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import TpSlAttachment

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)
BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol="BTC/USD:USD",
)

SPOT_MARKET: dict[str, Any] = {
    "id": "XXBTZUSD",
    "symbol": "BTC/USD",
    "base": "BTC",
    "quote": "USD",
    "settle": None,
    "type": "spot",
    "spot": True,
    "swap": False,
    "future": False,
    "active": True,
    "contract": False,
    "contractSize": None,
    "linear": None,
    "inverse": None,
    "expiry": None,
    "precision": {"amount": 1e-08, "price": 0.1},
    "limits": {"amount": {"min": 6e-05, "max": None}, "price": {"min": None, "max": None}},
}

SWAP_MARKET: dict[str, Any] = {
    "id": "PF_XBTUSD",
    "symbol": "BTC/USD:USD",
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

ALL_CAPABILITIES = frozenset(ProfileCapability)


class FakeExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: dict[str, Any], market: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {market["symbol"]: dict(market)}
        self.precisionMode = 4
        self.timeframes: dict[str, object] | None = {"1m": "1m"}
        self.calls: list[tuple[Any, ...]] = []

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def fetch_positions(self) -> Any:
        self.calls.append(("fetch_positions",))
        return []


def install(monkeypatch: pytest.MonkeyPatch, market: dict[str, Any]) -> list[FakeExchange]:
    instances: list[FakeExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeExchange:
        instance = FakeExchange(parameters, market)
        instances.append(instance)
        return instance

    # These tests certify every capability, including STREAMS, so the adapter
    # builds from ``ccxt.pro``; the fake exposes no watch methods, which keeps
    # the stream capability unavailable without touching the vendor classes.
    import ccxt.pro as ccxt_pro

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    return instances


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    market: dict[str, Any],
    *,
    market_type: CcxtMarketType,
    subtype: str | None = None,
) -> tuple[CcxtAdapter, FakeExchange]:
    instances = install(monkeypatch, market)
    key = ExchangeProfileKey("kraken", market_type, subtype)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=key,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=ALL_CAPABILITIES,
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=market_type, subtype=subtype),
        profile_registry=registry,
    )
    await adapter.connect()
    return adapter, instances[0]


@pytest.mark.parametrize(
    ("market", "market_type", "subtype", "instrument"),
    [
        (SPOT_MARKET, CcxtMarketType.SPOT, None, BTC_USD_SPOT),
        (SWAP_MARKET, CcxtMarketType.SWAP, "linear", BTC_USD_SWAP),
    ],
)
async def test_protection_is_unsupported_even_with_recorded_evidence(
    monkeypatch: pytest.MonkeyPatch,
    market: dict[str, Any],
    market_type: CcxtMarketType,
    subtype: str | None,
    instrument: Instrument,
) -> None:
    adapter, _ = await connected(monkeypatch, market, market_type=market_type, subtype=subtype)

    capability = adapter.position_protection_capability(instrument)
    matrix = adapter.capability_matrix(instrument)

    assert capability.supported is False
    assert capability.can_set_stop is False
    assert capability.can_set_take_profit is False
    assert capability.can_clear_stop is False
    assert capability.can_clear_take_profit is False
    assert capability.preserves_unmentioned_side is False
    assert matrix.certifies(ProfileCapability.PROTECTION) is True
    assert matrix.supports(ProfileCapability.PROTECTION) is False
    assert matrix.synthetic_trailing is False


async def test_protection_calls_never_report_a_false_absence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )

    with pytest.raises(NotImplementedError, match="reading TP/SL"):
        await adapter.get_position_tpsl(BTC_USD_SWAP, "L1")

    with pytest.raises(NotImplementedError, match="modifying TP/SL"):
        await adapter.modify_position_tpsl(
            BTC_USD_SWAP,
            "L1",
            stop_loss=TpSlAttachment(trigger_price=Decimal("49000")),
        )


async def test_clear_requires_a_named_side_before_any_venue_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )

    with pytest.raises(ValueError, match="at least one"):
        await adapter.clear_position_tpsl(BTC_USD_SWAP, "L1")

    with pytest.raises(NotImplementedError, match="clearing TP/SL"):
        await adapter.clear_position_tpsl(BTC_USD_SWAP, "L1", take_profit=True)

    assert exchange.calls == []


async def test_spot_position_targeting_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(monkeypatch, SPOT_MARKET, market_type=CcxtMarketType.SPOT)

    assert await adapter.fetch_positions() == []

    assert exchange.calls == []


# ---------------------------------------------------------------------------
# OKX linear swaps in a net account implement the contract
# ---------------------------------------------------------------------------

OKX_POSITION_ID = "POS-1"

OKX_SWAP_MARKET: dict[str, Any] = {
    "id": "BTC-USD-SWAP",
    "symbol": "BTC/USD:USD",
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


def okx_protection(
    position_id: str,
    *,
    order_type: str,
    take_profit: str = "",
    stop_loss: str = "",
) -> dict[str, Any]:
    return {
        "id": f"ALGO-{order_type}-{position_id}",
        "symbol": "BTC/USD:USD",
        "info": {
            "algoClOrdId": okx_protection_client_order_id(
                position_id,
                take_profit_price=take_profit or None,
                stop_loss_price=stop_loss or None,
            ),
            "ordType": order_type,
            "state": "live",
            "tpTriggerPx": take_profit,
            "tpOrdPx": "-1" if take_profit else "",
            "slTriggerPx": stop_loss,
            "slOrdPx": "-1" if stop_loss else "",
        },
    }


class OkxFake:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {"BTC/USD:USD": dict(OKX_SWAP_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.positions: list[dict[str, Any]] = [self.position(OKX_POSITION_ID)]
        self.protection: list[dict[str, Any]] = []

    @staticmethod
    def position(position_id: str, *, contracts: str = "2") -> dict[str, Any]:
        return {
            "id": position_id,
            "symbol": "BTC/USD:USD",
            "contracts": contracts,
            "side": "long",
            "marginMode": "cross",
            "info": {"posId": position_id, "mgnMode": "cross"},
        }

    def set_sandbox_mode(self, enabled: bool) -> None:
        pass

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return amount

    def price_to_precision(self, symbol: str, price: str) -> str:
        return price

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        return [dict(entry) for entry in self.positions]

    async def fetch_ticker(self, symbol: Any = None) -> Any:
        return {
            "symbol": symbol,
            "last": "50000",
            "bid": "50000",
            "ask": "50000",
            "markPrice": "50000",
        }

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        ord_type = (params or {}).get("ordType")
        return [dict(entry) for entry in self.protection if entry["info"]["ordType"] == ord_type]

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
        entry = {
            "id": f"ALGO-{len(self.protection) + 1}",
            "symbol": symbol,
            "info": {
                "algoClOrdId": params.get("algoClOrdId", ""),
                "ordType": order_type,
                "state": "live",
                "tpTriggerPx": params.get("takeProfitPrice", ""),
                "tpOrdPx": "-1" if params.get("takeProfitPrice") else "",
                "slTriggerPx": params.get("stopLossPrice", ""),
                "slOrdPx": "-1" if params.get("stopLossPrice") else "",
            },
        }
        self.protection.append(entry)
        return {"id": entry["id"], "info": {"sCode": "0"}}

    async def cancel_order(self, order_id: str, symbol: Any = None, params: Any = None) -> Any:
        for index, entry in enumerate(self.protection):
            if entry["info"]["algoClOrdId"] == order_id:
                del self.protection[index]
                return {"id": order_id}
        raise ccxt_errors.OrderNotFound(order_id)


async def connected_okx(
    monkeypatch: pytest.MonkeyPatch,
    *,
    capabilities: frozenset[ProfileCapability] = frozenset(),
) -> tuple[CcxtAdapter, OkxFake]:
    instances: list[OkxFake] = []

    def factory(parameters: dict[str, Any]) -> OkxFake:
        instance = OkxFake(parameters)
        instances.append(instance)
        return instance

    monkeypatch.setattr(ccxt_async, "okx", factory)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
                status=CertificationStatus.MOCK_TESTED,
                capabilities=capabilities,
                account_modes=frozenset({"net"}),
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig(
            "okx",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.DEMO,
            account_mode="net",
        ),
        profile_registry=registry,
    )
    await adapter.connect()
    return adapter, instances[0]


async def test_okx_net_swap_reports_and_enables_protection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected_okx(
        monkeypatch, capabilities=frozenset({ProfileCapability.PROTECTION})
    )

    capability = adapter.position_protection_capability(BTC_USD_SWAP)
    matrix = adapter.capability_matrix(BTC_USD_SWAP)

    assert capability.supported is True
    assert capability.preserves_unmentioned_side is True
    assert matrix.supports(ProfileCapability.PROTECTION) is True


async def test_okx_set_then_get_round_trips_and_preserves_an_unmentioned_side(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected_okx(monkeypatch)

    await adapter.modify_position_tpsl(
        BTC_USD_SWAP, OKX_POSITION_ID, stop_loss=TpSlAttachment(trigger_price=Decimal("49000"))
    )
    await adapter.modify_position_tpsl(
        BTC_USD_SWAP,
        OKX_POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("51000")),
    )

    read = await adapter.get_position_tpsl(BTC_USD_SWAP, OKX_POSITION_ID)

    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("51000")
    assert read[1] is not None and read[1].trigger_price == Decimal("49000")


async def test_okx_get_returns_none_on_a_flat_position(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected_okx(monkeypatch)
    exchange.positions = [OkxFake.position(OKX_POSITION_ID, contracts="0")]

    assert await adapter.get_position_tpsl(BTC_USD_SWAP, OKX_POSITION_ID) is None


async def test_okx_clear_preserves_the_other_position_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected_okx(monkeypatch)
    exchange.positions.append(OkxFake.position("POS-2"))
    exchange.protection.extend(
        [
            okx_protection(
                OKX_POSITION_ID, order_type="oco", take_profit="51000", stop_loss="49000"
            ),
            okx_protection("POS-2", order_type="conditional", stop_loss="48000"),
        ]
    )

    await adapter.clear_position_tpsl(BTC_USD_SWAP, OKX_POSITION_ID, stop_loss=True)

    remaining = [entry["info"]["algoClOrdId"] for entry in exchange.protection]
    assert okx_protection_client_order_id("POS-2", stop_loss_price="48000") in remaining
    assert okx_protection_client_order_id(OKX_POSITION_ID, take_profit_price="51000") in remaining
    assert len(remaining) == 2
    read = await adapter.get_position_tpsl(BTC_USD_SWAP, OKX_POSITION_ID)
    assert read is not None
    assert read[0] is not None
    assert read[1] is None


async def test_okx_flat_clear_cancels_without_a_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected_okx(monkeypatch)
    exchange.positions = [OkxFake.position(OKX_POSITION_ID, contracts="0")]
    exchange.protection.append(
        okx_protection(OKX_POSITION_ID, order_type="oco", take_profit="51000", stop_loss="49000")
    )

    await adapter.clear_position_tpsl(
        BTC_USD_SWAP, OKX_POSITION_ID, take_profit=True, stop_loss=True
    )

    assert exchange.protection == []
