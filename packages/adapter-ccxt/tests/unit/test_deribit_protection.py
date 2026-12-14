"""Pure tests for the owned Deribit protective trigger helpers.

These helpers decide ownership ids, trigger basis text, and the read back
mapping without touching a venue. The tests pin the deterministic labels,
the last and mark basis mapping, and the market on trigger parser.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from unified_trading_execution.ccxt.protection import (
    deribit_is_protection_id,
    deribit_protection_client_order_ids,
    deribit_protection_prefix,
    deribit_trigger_basis,
    is_deribit_protection_entry,
    parse_deribit_protection_entry,
)
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.trailing.types import TrailingBasis

POSITION_ID = "BTC/USDC:USDC:long"
SYMBOL = "BTC/USDC:USDC"


def make_ids(**overrides: object) -> tuple[str | None, str | None]:
    kwargs: dict[str, object] = {
        "position_id": POSITION_ID,
        "take_profit_price": "51000",
        "stop_loss_price": "49000",
    }
    kwargs.update(overrides)
    return deribit_protection_client_order_ids(**kwargs)  # type: ignore[arg-type]


def entry(client_order_id: str, **info_overrides: object) -> dict[str, object]:
    info: dict[str, object] = {
        "label": client_order_id,
        "order_type": "stop_market",
        "trigger_price": "49000",
        "trigger": "last_price",
    }
    info.update(info_overrides)
    return {"id": "USDC-SLTB-1", "symbol": SYMBOL, "info": info}


class TestClientOrderIds:
    def test_prefix_is_deterministic_and_distinct(self) -> None:
        prefix = deribit_protection_prefix(POSITION_ID)

        assert prefix == deribit_protection_prefix(POSITION_ID)
        assert prefix.startswith("ute")
        assert len(prefix) == 19
        assert deribit_protection_prefix("BTC/USDC:USDC:short") != prefix

    def test_prefix_rejects_a_blank_position_id(self) -> None:
        with pytest.raises(ValueError, match="non empty"):
            deribit_protection_prefix("  ")

    def test_ids_are_deterministic_and_carry_side_masks(self) -> None:
        take_profit, stop_loss = make_ids()
        again_take_profit, again_stop_loss = make_ids()

        assert (again_take_profit, again_stop_loss) == (take_profit, stop_loss)
        assert take_profit is not None and stop_loss is not None
        prefix = deribit_protection_prefix(POSITION_ID)
        assert take_profit[len(prefix)] == "t"
        assert stop_loss[len(prefix)] == "s"
        assert len(take_profit) == 28
        assert len(stop_loss) == 28
        assert take_profit.isalnum() and stop_loss.isalnum()

    def test_single_side_returns_none_for_the_other(self) -> None:
        take_profit, stop_loss = make_ids(stop_loss_price=None)
        assert take_profit is not None and stop_loss is None
        take_profit, stop_loss = make_ids(take_profit_price=None)
        assert take_profit is None and stop_loss is not None

    def test_reprice_and_basis_change_the_id(self) -> None:
        take_profit, _ = make_ids()
        repriced, _ = make_ids(take_profit_price="52000")
        typed, _ = make_ids(take_profit_type="mark_price")

        assert take_profit is not None and repriced is not None and typed is not None
        assert take_profit != repriced
        assert take_profit != typed

    def test_requires_a_side(self) -> None:
        with pytest.raises(ValueError, match="at least one"):
            make_ids(take_profit_price=None, stop_loss_price=None)


def test_trigger_basis_maps_last_and_mark_and_rejects_others() -> None:
    assert deribit_trigger_basis(TrailingBasis.LAST) == "last_price"
    assert deribit_trigger_basis(TrailingBasis.MARK) == "mark_price"
    assert deribit_trigger_basis(None) is None
    with pytest.raises(PlatformError, match="not supported"):
        deribit_trigger_basis(TrailingBasis.MID)


def test_ownership_id_matches_only_the_generated_shape() -> None:
    take_profit, stop_loss = make_ids()

    assert deribit_is_protection_id(take_profit) is True
    assert deribit_is_protection_id(stop_loss) is True
    assert deribit_is_protection_id("0123456789abcdef0123456789abcdef") is False
    assert deribit_is_protection_id("ute0123456789abcdef0x01234567") is False
    assert deribit_is_protection_id(None) is False


def test_ownership_entry_matches_the_position_prefix() -> None:
    take_profit, _ = make_ids()
    assert take_profit is not None

    owned = entry(take_profit)
    assert is_deribit_protection_entry(owned, position_id=POSITION_ID) is True
    assert is_deribit_protection_entry(owned, position_id="BTC/USDC:USDC:short") is False
    assert (
        is_deribit_protection_entry(
            entry("0123456789abcdef0123456789abcdef"), position_id=POSITION_ID
        )
        is False
    )


class TestParseEntry:
    def test_parses_a_stop_loss_leg(self) -> None:
        _, stop_loss = make_ids()
        assert stop_loss is not None

        parsed = parse_deribit_protection_entry(
            entry(stop_loss, trigger_price="49000.5", trigger="mark_price")
        )

        assert parsed.take_profit is None
        assert parsed.stop_loss is not None
        assert parsed.stop_loss.trigger_price == Decimal("49000.5")
        assert parsed.stop_loss_basis is TrailingBasis.MARK
        assert parsed.take_profit_basis is None

    def test_parses_a_take_profit_leg(self) -> None:
        take_profit, _ = make_ids()
        assert take_profit is not None

        parsed = parse_deribit_protection_entry(
            entry(take_profit, order_type="take_market", trigger_price="51000")
        )

        assert parsed.take_profit is not None
        assert parsed.take_profit.trigger_price == Decimal("51000")
        assert parsed.take_profit_basis is TrailingBasis.LAST
        assert parsed.stop_loss is None

    def test_unknown_basis_is_ignored(self) -> None:
        _, stop_loss = make_ids()
        assert stop_loss is not None

        parsed = parse_deribit_protection_entry(entry(stop_loss, trigger="index_price"))

        assert parsed.stop_loss is not None
        assert parsed.stop_loss_basis is None

    def test_rejects_a_limit_order_type(self) -> None:
        _, stop_loss = make_ids()
        assert stop_loss is not None

        with pytest.raises(PlatformError, match="unsupported order type"):
            parse_deribit_protection_entry(entry(stop_loss, order_type="stop_limit"))

    def test_rejects_a_side_mask_mismatch(self) -> None:
        take_profit, _ = make_ids()
        assert take_profit is not None

        with pytest.raises(PlatformError, match="disagrees"):
            parse_deribit_protection_entry(entry(take_profit, order_type="stop_market"))

    def test_rejects_an_unreadable_client_id(self) -> None:
        with pytest.raises(PlatformError, match="unreadable client id"):
            parse_deribit_protection_entry(entry("not-a-protection-id"))

    def test_rejects_a_missing_trigger_price(self) -> None:
        _, stop_loss = make_ids()
        assert stop_loss is not None

        with pytest.raises(PlatformError, match="missing its trigger price"):
            parse_deribit_protection_entry(entry(stop_loss, trigger_price=""))

    def test_rejects_a_non_positive_trigger_price(self) -> None:
        _, stop_loss = make_ids()
        assert stop_loss is not None

        with pytest.raises(PlatformError, match="non positive"):
            parse_deribit_protection_entry(entry(stop_loss, trigger_price="0"))

    def test_requires_the_raw_payload(self) -> None:
        with pytest.raises(PlatformError, match="raw payload"):
            parse_deribit_protection_entry({"id": "USDC-SLTB-1"})
