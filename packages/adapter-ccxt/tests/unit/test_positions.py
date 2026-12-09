"""Balance and position translation tests for the CCXT adapter."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from unified_trading_execution.ccxt.positions import (
    apply_bitget_position_identity,
    bitget_position_leg_id,
    parse_balances,
    parse_position,
)
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)
BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)


# ---------------------------------------------------------------------------
# Balances
# ---------------------------------------------------------------------------


def test_balances_map_free_used_and_total() -> None:
    response = {
        "free": {"BTC": "0.5", "USD": "1000.25"},
        "used": {"BTC": "0.1", "USD": "0"},
        "total": {"BTC": "0.6", "USD": "1000.25"},
    }

    balances = parse_balances(response, updated_at=NOW)

    assert set(balances) == {"BTC", "USD"}
    assert balances["BTC"] == _balance("BTC", "0.5", "0.1", "0.6")
    assert balances["USD"] == _balance("USD", "1000.25", "0", "1000.25")


def test_missing_total_is_derived_from_free_and_used() -> None:
    balances = parse_balances(
        {"free": {"ETH": "2"}, "used": {"ETH": "0.5"}},
        updated_at=NOW,
    )

    assert balances["ETH"] == _balance("ETH", "2", "0.5", "2.5")


def test_zero_balances_are_dropped() -> None:
    balances = parse_balances(
        {"free": {"ETH": "0"}, "used": {"ETH": "0"}, "total": {"ETH": "0"}},
        updated_at=NOW,
    )

    assert balances == {}


def test_balance_mismatch_is_rejected() -> None:
    response = {"free": {"BTC": "1"}, "used": {"BTC": "1"}, "total": {"BTC": "3"}}

    with pytest.raises(PlatformError, match="free \\+ used == total"):
        parse_balances(response, updated_at=NOW)


def test_balance_map_that_is_not_a_mapping_is_rejected() -> None:
    with pytest.raises(PlatformError, match="free is not a mapping"):
        parse_balances({"free": [1, 2]}, updated_at=NOW)


def test_non_numeric_balance_is_rejected() -> None:
    with pytest.raises(PlatformError, match=r"invalid free\.BTC"):
        parse_balances({"free": {"BTC": "lots"}}, updated_at=NOW)


def test_naive_updated_at_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_balances({"free": {}}, updated_at=datetime(2026, 12, 2, 12, 0))


def _balance(currency: str, free: str, used: str, total: str):
    from unified_trading_execution.types.position import Balance

    return Balance(
        currency=currency,
        free=Decimal(free),
        used=Decimal(used),
        total=Decimal(total),
        updated_at=NOW,
    )


# ---------------------------------------------------------------------------
# Positions
# ---------------------------------------------------------------------------


def position_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": "pos-1",
        "symbol": "BTC/USDT:USDT",
        "contracts": "2",
        "contractSize": "1",
        "side": "long",
        "entryPrice": "30000.5",
        "timestamp": int(NOW.timestamp() * 1000),
        "lastUpdateTimestamp": int((NOW + timedelta(minutes=1)).timestamp() * 1000),
    }
    entry.update(overrides)
    return entry


def test_long_position_is_positive() -> None:
    position = parse_position(
        position_entry(side="long"), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )

    assert position.quantity == Decimal("2")
    assert position.average_entry_price == Decimal("30000.5")
    assert position.position_id == "pos-1"
    assert position.opened_at == NOW
    assert position.updated_at == NOW + timedelta(minutes=1)


def test_short_position_is_negative() -> None:
    position = parse_position(
        position_entry(side="short"), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )

    assert position.quantity == Decimal("-2")


def test_signed_contracts_are_used_when_side_is_absent() -> None:
    position = parse_position(
        position_entry(side=None, contracts="-1.5"),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert position.quantity == Decimal("-1.5")


def test_unknown_side_is_rejected() -> None:
    with pytest.raises(PlatformError, match="unknown side"):
        parse_position(position_entry(side="both"), instrument=BTC_USDT_SWAP, fallback_time=NOW)


def test_missing_contracts_is_rejected() -> None:
    with pytest.raises(PlatformError, match="contracts"):
        parse_position(position_entry(contracts=None), instrument=BTC_USDT_SWAP, fallback_time=NOW)


def test_negative_contracts_are_rejected() -> None:
    with pytest.raises(PlatformError, match="negative contracts"):
        parse_position(position_entry(contracts="-1"), instrument=BTC_USDT_SWAP, fallback_time=NOW)


def test_missing_position_id_stays_none() -> None:
    position = parse_position(position_entry(id=""), instrument=BTC_USDT_SWAP, fallback_time=NOW)

    assert position.position_id is None


def test_missing_open_time_stays_none() -> None:
    position = parse_position(
        position_entry(timestamp=None),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert position.opened_at is None
    assert position.updated_at == NOW + timedelta(minutes=1)


def test_updated_at_falls_back_to_fallback_time() -> None:
    position = parse_position(
        position_entry(timestamp=None, lastUpdateTimestamp=None),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert position.updated_at == NOW


def test_missing_entry_price_is_zero() -> None:
    position = parse_position(
        position_entry(entryPrice=None), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )

    assert position.average_entry_price == Decimal("0")


def test_negative_entry_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="negative entry price"):
        parse_position(position_entry(entryPrice="-1"), instrument=BTC_USDT_SWAP, fallback_time=NOW)


def test_contract_size_mismatch_is_rejected() -> None:
    with pytest.raises(PlatformError, match="contract size"):
        parse_position(
            position_entry(contractSize="100"), instrument=BTC_USDT_SWAP, fallback_time=NOW
        )


def test_fractional_contract_size_matches_exactly() -> None:
    instrument = Instrument(
        symbol="BTC",
        quote_currency="USDT",
        asset_class=AssetClass.FUTURES,
        currency="USDT",
        multiplier=Decimal("0.0001"),
        platform_symbol="BTC/USDT:USDT",
    )

    position = parse_position(
        position_entry(contractSize=0.0001), instrument=instrument, fallback_time=NOW
    )

    assert position.quantity == Decimal("2")


def test_contract_size_is_ignored_for_spot() -> None:
    position = parse_position(
        position_entry(contracts="1", contractSize="100", side="long"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert position.quantity == Decimal("1")


def test_two_hedge_legs_map_to_two_positions() -> None:
    long_leg = parse_position(
        position_entry(id="leg-long", side="long", contracts="1"),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )
    short_leg = parse_position(
        position_entry(id="leg-short", side="short", contracts="1"),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert long_leg.position_id != short_leg.position_id
    assert long_leg.quantity == Decimal("1")
    assert short_leg.quantity == Decimal("-1")


def test_naive_fallback_time_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_position(
            position_entry(),
            instrument=BTC_USDT_SWAP,
            fallback_time=datetime(2026, 12, 2, 12, 0),
        )


# ---------------------------------------------------------------------------
# Bitget UTA derived leg identity
# ---------------------------------------------------------------------------

CREATED_MS = 1_796_386_476_789


def uta_position_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": None,
        "symbol": "BTC/USDT:USDT",
        "contracts": "0.01",
        "contractSize": "1",
        "side": "long",
        "entryPrice": "51298.2",
        "timestamp": int((NOW + timedelta(hours=1)).timestamp() * 1000),
        "lastUpdateTimestamp": int((NOW + timedelta(hours=2)).timestamp() * 1000),
        "info": {
            "posSide": "long",
            "holdMode": "hedge_mode",
            "createdTime": str(CREATED_MS),
            "updatedTime": str(int((NOW + timedelta(hours=2)).timestamp() * 1000)),
        },
    }
    entry.update(overrides)
    return entry


def test_bitget_leg_id_is_symbol_side_and_created_time() -> None:
    assert bitget_position_leg_id(uta_position_entry()) == f"BTC/USDT:USDT:long:{CREATED_MS}"


def test_bitget_leg_id_changes_when_the_leg_reopens() -> None:
    reopened = uta_position_entry(info={"createdTime": str(CREATED_MS + 60_000)})

    assert bitget_position_leg_id(uta_position_entry()) != bitget_position_leg_id(reopened)


def test_bitget_leg_id_requires_created_time() -> None:
    assert bitget_position_leg_id(uta_position_entry(info={})) is None
    assert bitget_position_leg_id(uta_position_entry(info={"createdTime": "0"})) is None


def test_bitget_leg_id_requires_a_known_side() -> None:
    assert bitget_position_leg_id(uta_position_entry(side=None)) is None


def test_apply_bitget_identity_fills_id_and_opened_at() -> None:
    position = parse_position(uta_position_entry(), instrument=BTC_USDT_SWAP, fallback_time=NOW)
    assert position.position_id is None
    # ccxt maps the UTA timestamp to updatedTime, which is not the open time.
    assert position.opened_at == NOW + timedelta(hours=1)

    resolved = apply_bitget_position_identity(position, uta_position_entry())

    assert resolved.position_id == f"BTC/USDT:USDT:long:{CREATED_MS}"
    assert resolved.opened_at == datetime.fromtimestamp(CREATED_MS / 1000, tz=UTC)
    assert resolved.quantity == position.quantity
    assert resolved.updated_at == position.updated_at


def test_apply_bitget_identity_keeps_a_venue_id() -> None:
    entry = uta_position_entry(id="venue-pos-1")
    position = parse_position(entry, instrument=BTC_USDT_SWAP, fallback_time=NOW)

    resolved = apply_bitget_position_identity(position, entry)

    assert resolved.position_id == "venue-pos-1"
    assert resolved.opened_at == datetime.fromtimestamp(CREATED_MS / 1000, tz=UTC)


def test_apply_bitget_identity_without_created_time_leaves_position_untouched() -> None:
    entry = uta_position_entry(info={})
    position = parse_position(entry, instrument=BTC_USDT_SWAP, fallback_time=NOW)

    assert apply_bitget_position_identity(position, entry) is position
