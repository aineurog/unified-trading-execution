"""Private stream translation and dedup tests.

Stream updates reuse the REST translators, so these fixtures pin that a live
order, fill, position, or balance cannot disagree with a snapshot about a field.
They also pin the dedup contract: an older update is stale, an identical update
at the same timestamp is a duplicate, and a changed snapshot at an equal
timestamp is accepted because venues report millisecond collisions.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from unified_trading_execution.ccxt.streams import (
    StreamDeduplicator,
    balances_from_stream,
    fill_from_stream,
    mapping_entries,
    order_from_stream,
    position_from_stream,
    utc_now,
)
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument

FALLBACK = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
BASE_MS = 1_700_000_000_000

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


def order_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "OID-1",
        "symbol": "BTC/USD",
        "type": "limit",
        "side": "buy",
        "amount": "0.5",
        "price": "100",
        "filled": "0",
        "average": None,
        "status": "open",
        "timeInForce": "GTC",
        "timestamp": BASE_MS,
        "lastUpdateTimestamp": BASE_MS,
        "clientOrderId": "cid-1",
        "stopLossPrice": None,
        "takeProfitPrice": None,
        "reduceOnly": False,
    }
    entry.update(overrides)
    return entry


def trade_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "T-1",
        "symbol": "BTC/USD",
        "order": "OID-1",
        "amount": "0.25",
        "price": "25000.5",
        "timestamp": BASE_MS,
        "fee": {"currency": "USD", "cost": "1.25"},
    }
    entry.update(overrides)
    return entry


def position_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "POS-1",
        "symbol": "BTC/USD:USD",
        "contracts": "2",
        "side": "short",
        "entryPrice": "25000.5",
        "contractSize": 1,
        "timestamp": BASE_MS,
        "lastUpdateTimestamp": BASE_MS + 1_000,
    }
    entry.update(overrides)
    return entry


def balance_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "free": {"BTC": "1.5", "USD": "0"},
        "used": {"BTC": "0.5"},
        "total": {"BTC": "2", "USD": "0"},
    }
    entry.update(overrides)
    return entry


class TestOrderStream:
    def test_translation_matches_the_rest_shape(self) -> None:
        order = order_from_stream(order_entry(), instrument=BTC_USD_SPOT, fallback_time=FALLBACK)

        assert order is not None
        assert order.client_order_id == "cid-1"
        assert order.platform_order_id == "OID-1"
        assert order.status is OrderStatus.OPEN
        assert order.side is OrderSide.BUY
        assert order.order_type is OrderType.LIMIT
        assert order.time_in_force is TimeInForce.GTC
        assert order.quantity == Decimal("0.5")
        assert order.price == Decimal("100")
        assert order.updated_at == datetime.fromtimestamp(BASE_MS / 1000, tz=UTC)

    def test_okx_stream_id_is_rewritten_to_the_dashed_uuid(self) -> None:
        venue_id = "0123abcd0123abcd0123abcd0123abcd"
        entry = order_entry(
            clientOrderId=venue_id,
            status=None,
            info={"clOrdId": venue_id, "state": "live", "ordType": "limit"},
        )

        order = order_from_stream(
            entry,
            instrument=BTC_USD_SWAP,
            fallback_time=FALLBACK,
            exchange_id="okx",
        )

        assert order is not None
        assert order.client_order_id == "0123abcd-0123-abcd-0123-abcd0123abcd"
        assert order.status is OrderStatus.OPEN

    def test_okx_trigger_stream_is_a_stop_order(self) -> None:
        venue_id = "0123abcd0123abcd0123abcd0123abcd"
        entry = order_entry(
            type="market",
            price=None,
            status=None,
            info={
                "algoClOrdId": venue_id,
                "state": "live",
                "ordType": "trigger",
                "triggerPx": "90",
            },
        )

        order = order_from_stream(
            entry,
            instrument=BTC_USD_SWAP,
            fallback_time=FALLBACK,
            exchange_id="okx",
        )

        assert order is not None
        assert order.client_order_id == "0123abcd-0123-abcd-0123-abcd0123abcd"
        assert order.order_type is OrderType.STOP
        assert order.stop_price == Decimal("90")

    def test_protection_order_is_not_a_user_order(self) -> None:
        entry = order_entry(takeProfitPrice="110")

        assert order_from_stream(entry, instrument=BTC_USD_SPOT, fallback_time=FALLBACK) is None

    def test_missing_timestamp_falls_back_to_the_update_time(self) -> None:
        entry = order_entry(timestamp=None, lastUpdateTimestamp=None)

        order = order_from_stream(entry, instrument=BTC_USD_SPOT, fallback_time=FALLBACK)

        assert order is not None
        assert order.updated_at == FALLBACK

    def test_malformed_timestamp_is_rejected(self) -> None:
        entry = order_entry(timestamp="not-a-time", lastUpdateTimestamp=None)

        with pytest.raises(PlatformError):
            order_from_stream(entry, instrument=BTC_USD_SPOT, fallback_time=FALLBACK)


class TestFillStream:
    def test_translation_carries_the_venue_execution_id(self) -> None:
        fill = fill_from_stream(trade_entry(), instrument=BTC_USD_SPOT, client_order_id="cid-1")

        assert fill.platform_fill_id == "T-1"
        assert fill.client_order_id == "cid-1"
        assert fill.fill_quantity == Decimal("0.25")
        assert fill.fill_price == Decimal("25000.5")
        assert fill.fee_currency == "USD"
        assert fill.fee_amount == Decimal("1.25")
        assert fill.fill_timestamp == datetime.fromtimestamp(BASE_MS / 1000, tz=UTC)

    def test_missing_fill_timestamp_is_rejected(self) -> None:
        with pytest.raises(PlatformError):
            fill_from_stream(
                trade_entry(timestamp=None),
                instrument=BTC_USD_SPOT,
                client_order_id="cid-1",
            )


class TestPositionStream:
    def test_translation_keeps_the_signed_leg(self) -> None:
        position = position_from_stream(
            position_entry(), instrument=BTC_USD_SWAP, fallback_time=FALLBACK
        )

        assert position.position_id == "POS-1"
        assert position.quantity == Decimal("-2")
        assert position.average_entry_price == Decimal("25000.5")
        assert position.updated_at == datetime.fromtimestamp((BASE_MS + 1_000) / 1000, tz=UTC)

    def test_entry_without_a_venue_position_id_is_rejected(self) -> None:
        with pytest.raises(PlatformError):
            position_from_stream(
                position_entry(id=None), instrument=BTC_USD_SWAP, fallback_time=FALLBACK
            )

    def test_bitget_uta_entry_gets_a_derived_leg_id(self) -> None:
        entry = position_entry(
            id=None,
            symbol="BTC/USDT:USDT",
            side="long",
            timestamp=BASE_MS,
            lastUpdateTimestamp=BASE_MS + 1_000,
            info={"posSide": "long", "createdTime": str(BASE_MS)},
        )

        position = position_from_stream(
            entry,
            instrument=BTC_USD_SWAP,
            fallback_time=FALLBACK,
            exchange_id="bitget",
        )

        assert position.position_id == f"BTC/USDT:USDT:long:{BASE_MS}"
        assert position.opened_at == datetime.fromtimestamp(BASE_MS / 1000, tz=UTC)

    def test_bitget_uta_entry_without_created_time_is_still_rejected(self) -> None:
        with pytest.raises(PlatformError):
            position_from_stream(
                position_entry(id=None, info={}),
                instrument=BTC_USD_SWAP,
                fallback_time=FALLBACK,
                exchange_id="bitget",
            )


class TestBalanceStream:
    def test_only_named_non_zero_currencies_are_reported(self) -> None:
        balances = balances_from_stream(balance_entry(), updated_at=FALLBACK)

        assert [balance.currency for balance in balances] == ["BTC"]
        assert balances[0].free == Decimal("1.5")
        assert balances[0].used == Decimal("0.5")
        assert balances[0].total == Decimal("2")

    def test_incomplete_snapshot_does_not_report_absent_currencies(self) -> None:
        first = balances_from_stream(
            {
                "free": {"BTC": "1", "ETH": "2"},
                "used": {"BTC": "0", "ETH": "0"},
                "total": {"BTC": "1", "ETH": "2"},
            },
            updated_at=FALLBACK,
        )
        assert {balance.currency for balance in first} == {"BTC", "ETH"}

        second = balances_from_stream({"free": {"BTC": "1"}}, updated_at=FALLBACK)

        assert [balance.currency for balance in second] == ["BTC"]

    def test_inconsistent_total_is_rejected(self) -> None:
        with pytest.raises(PlatformError):
            balances_from_stream({"free": {"BTC": "1"}, "total": {"BTC": "2"}}, updated_at=FALLBACK)


class TestStreamDeduplicator:
    def test_repeated_order_is_a_duplicate(self) -> None:
        dedup = StreamDeduplicator()
        order = order_from_stream(order_entry(), instrument=BTC_USD_SPOT, fallback_time=FALLBACK)
        assert order is not None

        assert dedup.accept_order(order) is True
        assert dedup.accept_order(order) is False

    def test_older_order_update_is_dropped(self) -> None:
        dedup = StreamDeduplicator()
        latest = order_from_stream(order_entry(), instrument=BTC_USD_SPOT, fallback_time=FALLBACK)
        stale = order_from_stream(
            order_entry(lastUpdateTimestamp=BASE_MS - 1_000),
            instrument=BTC_USD_SPOT,
            fallback_time=FALLBACK,
        )
        assert latest is not None and stale is not None
        assert dedup.accept_order(latest) is True

        assert dedup.accept_order(stale) is False

    def test_changed_order_at_the_same_timestamp_is_accepted(self) -> None:
        dedup = StreamDeduplicator()
        first = order_from_stream(order_entry(), instrument=BTC_USD_SPOT, fallback_time=FALLBACK)
        changed = order_from_stream(
            order_entry(filled="0.1", average="100"),
            instrument=BTC_USD_SPOT,
            fallback_time=FALLBACK,
        )
        assert first is not None and changed is not None
        assert dedup.accept_order(first) is True

        assert dedup.accept_order(changed) is True
        assert dedup.accept_order(changed) is False

    def test_fill_dedup_is_by_execution_id(self) -> None:
        dedup = StreamDeduplicator()
        fill = fill_from_stream(trade_entry(), instrument=BTC_USD_SPOT, client_order_id="cid-1")

        assert dedup.accept_fill(fill) is True
        assert dedup.accept_fill(fill) is False

    def test_position_dedup_is_by_leg_identity(self) -> None:
        dedup = StreamDeduplicator()
        position = position_from_stream(
            position_entry(), instrument=BTC_USD_SWAP, fallback_time=FALLBACK
        )

        assert dedup.accept_position(position) is True
        assert dedup.accept_position(position) is False

    def test_position_without_identity_is_never_accepted(self) -> None:
        dedup = StreamDeduplicator()
        bare = position_from_stream(
            position_entry(), instrument=BTC_USD_SWAP, fallback_time=FALLBACK
        )

        assert dedup.accept_position(replace(bare, position_id=None)) is False

    def test_newer_balance_update_is_accepted(self) -> None:
        dedup = StreamDeduplicator()
        older = balances_from_stream(balance_entry(), updated_at=FALLBACK)[0]
        newer = balances_from_stream(balance_entry(), updated_at=FALLBACK.replace(minute=1))[0]

        assert dedup.accept_balance(older) is True
        assert dedup.accept_balance(older) is False
        assert dedup.accept_balance(newer) is True


class TestPayloadHelpers:
    def test_mapping_payload_is_one_entry(self) -> None:
        payload = {"free": {"BTC": "1"}}

        assert mapping_entries(payload) == (payload,)

    def test_sequence_payload_skips_non_mappings(self) -> None:
        first = {"id": "1"}
        second = {"id": "2"}

        assert mapping_entries([first, "junk", second]) == (first, second)

    def test_unknown_payload_shape_is_empty(self) -> None:
        assert mapping_entries("junk") == ()

    def test_utc_now_is_timezone_aware(self) -> None:
        assert utc_now().tzinfo is UTC
