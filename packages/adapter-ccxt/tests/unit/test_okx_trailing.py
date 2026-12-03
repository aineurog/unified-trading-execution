"""Synthetic trailing on OKX linear swaps through the real core manager.

OKX proves no native position scoped trail, so a trailing request routes to
core synthetic mode, which writes the stop through the owned protective orders.
These tests drive the real ``TrailingManager`` against a scripted OKX demo
venue: routing, attach with a static take profit, a ratchet reprice, cancel with
clear, restart rehydration, and the capability matrix gate.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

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
from unified_trading_execution.errors import TrailingNotSupportedError, TrailingStateError
from unified_trading_execution.events import EventBus
from unified_trading_execution.state.halt import HaltStateMachine
from unified_trading_execution.state.store import SQLiteStateStore
from unified_trading_execution.trailing.manager import TrailingManager, resolve_routing
from unified_trading_execution.trailing.types import (
    ProtectionLevel,
    ProtectionLevelType,
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingPhase,
    TrailingRequest,
    TrailingSpec,
)
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.market_data import Ticker
from unified_trading_execution.types.order import TpSlAttachment
from unified_trading_execution.types.position import Position

POSITION_ID = "339552508062380036"
SYMBOL = "BTC/USD:USD"
NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)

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
TRAILING_CAPABILITIES = frozenset(
    {
        ProfileCapability.ORDER_TYPES,
        ProfileCapability.CLIENT_ORDER_ID,
        ProfileCapability.POSITION_IDENTITY,
        ProfileCapability.RECONCILIATION,
        ProfileCapability.MARKET_DATA,
        ProfileCapability.PROTECTION,
        ProfileCapability.TRAILING,
    }
)


def okx_position(
    *,
    quantity: str = "2",
    position_id: str = POSITION_ID,
    entry: str = "50000",
) -> Position:
    return Position(
        instrument=BTC_USD_SWAP,
        quantity=Decimal(quantity),
        average_entry_price=Decimal(entry),
        updated_at=NOW,
        position_id=position_id,
        opened_at=NOW,
    )


class FakeOkxTrailingExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {SYMBOL: dict(OKX_MARKET)}
        self.timeframes: dict[str, object] | None = {"1m": "1m"}
        self.positions: list[dict[str, Any]] = [self.position_entry()]
        self.protection: list[dict[str, Any]] = []
        self.last = "50000"
        self.calls: list[tuple[str, Any]] = []
        self._algo_seq = 0

    @staticmethod
    def position_entry(*, contracts: str = "2") -> dict[str, Any]:
        return {
            "id": POSITION_ID,
            "symbol": SYMBOL,
            "contracts": contracts,
            "side": "long",
            "marginMode": "cross",
            "info": {"posId": POSITION_ID, "mgnMode": "cross"},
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
        self.calls.append(("fetch_positions", params))
        return [dict(entry) for entry in self.positions]

    async def fetch_ticker(self, symbol: str) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return {
            "symbol": symbol,
            "last": self.last,
            "bid": self.last,
            "ask": self.last,
            "markPrice": self.last,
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
        self._algo_seq += 1
        entry = {
            "id": f"ALGO-{self._algo_seq}",
            "symbol": symbol,
            "side": side,
            "amount": str(amount),
            "info": {
                "algoClOrdId": params.get("algoClOrdId", ""),
                "ordType": order_type,
                "state": "live",
                "tpTriggerPx": params.get("takeProfitPrice", ""),
                "tpOrdPx": "-1" if params.get("takeProfitPrice") else "",
                "tpTriggerPxType": params.get("tpTriggerPxType", ""),
                "slTriggerPx": params.get("stopLossPrice", ""),
                "slOrdPx": "-1" if params.get("stopLossPrice") else "",
                "slTriggerPxType": params.get("slTriggerPxType", ""),
            },
        }
        self.protection.append(entry)
        return {"id": entry["id"], "info": {"sCode": "0"}}

    async def fetch_open_orders(
        self,
        symbol: Any = None,
        since: Any = None,
        limit: Any = None,
        params: Any = None,
    ) -> Any:
        params = dict(params or {})
        ord_type = params.get("ordType")
        if ord_type in ("conditional", "oco"):
            return [
                dict(entry) for entry in self.protection if entry["info"]["ordType"] == ord_type
            ]
        return []

    async def cancel_order(self, order_id: str, symbol: Any = None, params: Any = None) -> Any:
        for index, entry in enumerate(self.protection):
            if entry["info"]["algoClOrdId"] == order_id:
                del self.protection[index]
                return {"id": order_id}
        raise ccxt_errors.OrderNotFound(order_id)

    def creates(self) -> list[tuple[Any, ...]]:
        return [arguments for name, arguments in self.calls if name == "create_order"]


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    *,
    capabilities: frozenset[ProfileCapability] = TRAILING_CAPABILITIES,
) -> tuple[CcxtAdapter, FakeOkxTrailingExchange]:
    instances: list[FakeOkxTrailingExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeOkxTrailingExchange:
        instance = FakeOkxTrailingExchange(parameters)
        instances.append(instance)
        return instance

    monkeypatch.setattr(ccxt_async, "okx", factory)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=PROFILE_KEY,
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


def spec(*, take_profit: bool = False) -> TrailingSpec:
    return TrailingSpec(
        offset_type=TrailingOffsetType.PERCENT,
        offset=Decimal("2"),
        take_profit=(
            ProtectionLevel(type=ProtectionLevelType.PERCENT, value=Decimal("5"))
            if take_profit
            else None
        ),
    )


async def make_manager(
    adapter: CcxtAdapter,
    store: SQLiteStateStore,
) -> TrailingManager:
    async def reserve_rate_limit() -> bool:
        return True

    return TrailingManager(
        adapter,
        store,
        halt_machine=HaltStateMachine(),
        reserve_rate_limit=reserve_rate_limit,
        event_bus=EventBus(),
    )


async def manager_with_position(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[CcxtAdapter, FakeOkxTrailingExchange, SQLiteStateStore, TrailingManager]:
    adapter, exchange = await connected(monkeypatch)
    store = SQLiteStateStore(":memory:")
    await store.initialize()
    await store.upsert_position(okx_position())
    return adapter, exchange, store, await make_manager(adapter, store)


async def test_auto_routes_okx_net_swap_to_synthetic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(monkeypatch)

    mode, reason = resolve_routing(
        TrailingRequest(BTC_USD_SWAP, spec(), position_id=POSITION_ID),
        protection=adapter.position_protection_capability(BTC_USD_SWAP),
        native=adapter.trailing_capability(BTC_USD_SWAP),
        market_data=adapter.market_data_capability(BTC_USD_SWAP),
    )

    assert mode is TrailingMode.SYNTHETIC
    assert reason == "native_unsupported"


async def test_named_native_mode_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(monkeypatch)

    with pytest.raises(TrailingNotSupportedError, match="native trailing"):
        resolve_routing(
            TrailingRequest(
                BTC_USD_SWAP, spec(), position_id=POSITION_ID, mode=TrailingMode.NATIVE
            ),
            protection=adapter.position_protection_capability(BTC_USD_SWAP),
            native=adapter.trailing_capability(BTC_USD_SWAP),
            market_data=adapter.market_data_capability(BTC_USD_SWAP),
        )


async def test_attach_writes_a_stop_and_a_static_take_profit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange, store, manager = await manager_with_position(monkeypatch)
    try:
        state = await manager.attach(
            TrailingRequest(BTC_USD_SWAP, spec(take_profit=True), position_id=POSITION_ID)
        )

        assert state.mode is TrailingMode.SYNTHETIC
        assert state.phase is TrailingPhase.ARMED
        assert state.resolved_basis is TrailingBasis.LAST
        assert state.current_stop == Decimal("49000")
        assert state.current_take_profit == Decimal("52500")
        assert state.stop_owned is True and state.take_profit_owned is True

        (_, order_type, side, _amount, _price, params) = exchange.creates()[-1]
        assert (order_type, side) == ("oco", "sell")
        assert Decimal(params["stopLossPrice"]) == Decimal("49000")
        assert Decimal(params["takeProfitPrice"]) == Decimal("52500")
        assert params["slTriggerPxType"] == "last"
        assert params["tpTriggerPxType"] == "last"
        assert params["closeFraction"] == "1"

        read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
        assert read is not None
        assert read[0] is not None and read[0].trigger_price == Decimal("52500")
        assert read[1] is not None and read[1].trigger_price == Decimal("49000")
    finally:
        await store.close()


async def test_ticker_ratchets_the_stop_and_preserves_the_take_profit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange, store, manager = await manager_with_position(monkeypatch)
    try:
        state = await manager.attach(
            TrailingRequest(BTC_USD_SWAP, spec(take_profit=True), position_id=POSITION_ID)
        )

        updated = await manager.on_ticker(
            state.trailing_id, Ticker(last=Decimal("51000"), bid=Decimal("51000"))
        )

        assert updated is not None
        assert updated.reprice_count == 1
        assert updated.current_stop == Decimal("49980")

        (_, order_type, _, _, _, params) = exchange.creates()[-1]
        assert order_type == "oco"
        assert Decimal(params["stopLossPrice"]) == Decimal("49980")
        assert Decimal(params["takeProfitPrice"]) == Decimal("52500")

        read = await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID)
        assert read is not None
        assert read[0] is not None and read[0].trigger_price == Decimal("52500")
        assert read[1] is not None and read[1].trigger_price == Decimal("49980")
    finally:
        await store.close()


async def test_cancel_with_clear_removes_the_owned_protection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange, store, manager = await manager_with_position(monkeypatch)
    try:
        state = await manager.attach(
            TrailingRequest(BTC_USD_SWAP, spec(take_profit=True), position_id=POSITION_ID)
        )

        cancelled = await manager.cancel(state.trailing_id, clear_protection=True)

        assert cancelled.phase is TrailingPhase.CANCELLED
        assert exchange.protection == []
        assert await adapter.get_position_tpsl(BTC_USD_SWAP, POSITION_ID) == (None, None)
    finally:
        await store.close()


async def test_restart_rehydrates_an_armed_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _exchange, store, manager = await manager_with_position(monkeypatch)
    try:
        state = await manager.attach(
            TrailingRequest(BTC_USD_SWAP, spec(take_profit=True), position_id=POSITION_ID)
        )

        restarted = await make_manager(adapter, store)
        await restarted.rehydrate([okx_position()])

        restored = await restarted.get(state.trailing_id)
        assert restored is not None
        assert restored.phase is TrailingPhase.ARMED
        assert restored.current_stop == state.current_stop
        assert restored.current_take_profit == state.current_take_profit
    finally:
        await store.close()


async def test_attach_refuses_an_existing_stop_without_takeover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange, store, manager = await manager_with_position(monkeypatch)
    try:
        await adapter.modify_position_tpsl(
            BTC_USD_SWAP, POSITION_ID, stop_loss=_stop(Decimal("48000"))
        )

        with pytest.raises(TrailingStateError, match="already has a stop"):
            await manager.attach(TrailingRequest(BTC_USD_SWAP, spec(), position_id=POSITION_ID))

        creates = len(exchange.creates())
        assert creates == 1
    finally:
        await store.close()


async def test_matrix_enables_trailing_with_protection_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(monkeypatch)

    matrix = adapter.capability_matrix(BTC_USD_SWAP)

    assert matrix.supports(ProfileCapability.PROTECTION) is True
    assert matrix.synthetic_trailing is True
    assert matrix.supports(ProfileCapability.TRAILING) is True
    assert matrix.native_trailing.supported is False


async def test_matrix_denies_trailing_without_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(
        monkeypatch,
        capabilities=frozenset(
            {
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.RECONCILIATION,
            }
        ),
    )

    matrix = adapter.capability_matrix(BTC_USD_SWAP)

    assert matrix.position_protection.supported is True
    assert matrix.synthetic_trailing is False
    assert matrix.supports(ProfileCapability.PROTECTION) is False
    assert matrix.supports(ProfileCapability.TRAILING) is False


def _stop(price: Decimal) -> TpSlAttachment:
    return TpSlAttachment(trigger_price=price)
