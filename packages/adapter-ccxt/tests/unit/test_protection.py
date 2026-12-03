"""Pure tests for the owned OKX protective order helpers.

The helpers decide the identifier, the order shape, and the read back mapping
without touching a venue. These tests pin the ownership id, the conditional
versus oco selection, the market on trigger params, and the limit rejection.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from unified_trading_execution.ccxt.protection import (
    basis_type,
    build_okx_protection_order,
    is_okx_protection_entry,
    okx_protection_client_order_id,
    okx_protection_prefix,
    parse_okx_protection_entry,
)
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.trailing.types import TrailingBasis

POSITION_ID = "339552508062380036"
SYMBOL = "BTC/USD:USD"


def build(
    *,
    take_profit_price: str | None = "51000",
    stop_loss_price: str | None = "49000",
    quantity: Decimal = Decimal("2"),
    take_profit_basis: TrailingBasis | None = None,
    stop_loss_basis: TrailingBasis | None = None,
    margin_mode: str | None = None,
):
    return build_okx_protection_order(
        position_id=POSITION_ID,
        symbol=SYMBOL,
        quantity=quantity,
        amount="2",
        take_profit_price=take_profit_price,
        stop_loss_price=stop_loss_price,
        take_profit_basis=take_profit_basis,
        stop_loss_basis=stop_loss_basis,
        margin_mode=margin_mode,
    )


def test_prefix_is_deterministic_and_bounded() -> None:
    prefix = okx_protection_prefix(POSITION_ID)

    assert prefix == okx_protection_prefix(POSITION_ID)
    assert prefix.startswith("ute")
    assert len(prefix) == 19
    assert okx_protection_prefix("another") != prefix


def test_prefix_rejects_a_blank_position_id() -> None:
    with pytest.raises(ValueError, match="non empty"):
        okx_protection_prefix("  ")


def test_client_order_id_is_alphanumeric_and_under_the_cap() -> None:
    order_id = okx_protection_client_order_id(
        POSITION_ID, take_profit_price="51000", stop_loss_price="49000"
    )

    assert order_id.isalnum()
    assert len(order_id) <= 32
    assert order_id == okx_protection_client_order_id(
        POSITION_ID, take_profit_price="51000", stop_loss_price="49000"
    )


def test_client_order_id_encodes_the_sides() -> None:
    both = okx_protection_client_order_id(
        POSITION_ID, take_profit_price="51000", stop_loss_price="49000"
    )
    take_profit = okx_protection_client_order_id(POSITION_ID, take_profit_price="51000")
    stop_loss = okx_protection_client_order_id(POSITION_ID, stop_loss_price="49000")

    prefix = okx_protection_prefix(POSITION_ID)
    assert both[len(prefix)] == "o"
    assert take_profit[len(prefix)] == "t"
    assert stop_loss[len(prefix)] == "s"


def test_client_order_id_changes_with_the_trigger_content() -> None:
    first = okx_protection_client_order_id(POSITION_ID, stop_loss_price="49000")
    second = okx_protection_client_order_id(POSITION_ID, stop_loss_price="48000")
    typed = okx_protection_client_order_id(
        POSITION_ID, stop_loss_price="49000", stop_loss_type="mark"
    )

    assert first != second
    assert first != typed


def test_client_order_id_requires_a_side() -> None:
    with pytest.raises(ValueError, match="at least one"):
        okx_protection_client_order_id(POSITION_ID, take_profit_price=None, stop_loss_price=None)


def test_both_sides_build_an_oco_sell_for_a_long() -> None:
    request = build()

    assert request.order_type == "oco"
    assert request.side == "sell"
    assert request.amount == "2"


def test_one_side_builds_a_conditional_and_flips_the_side_for_a_short() -> None:
    request = build(take_profit_price=None, quantity=Decimal("-2"))

    assert request.order_type == "conditional"
    assert request.side == "buy"
    assert request.params["stopLossPrice"] == "49000"
    assert "takeProfitPrice" not in request.params


def test_params_carry_close_fraction_reduce_only_and_margin_mode() -> None:
    request = build(margin_mode="isolated")

    params = request.params
    assert params["closeFraction"] == "1"
    assert params["reduceOnly"] is True
    assert params["marginMode"] == "isolated"
    assert params["takeProfitPrice"] == "51000"
    assert params["stopLossPrice"] == "49000"
    assert "tpOrdPx" not in params
    assert "slOrdPx" not in params


def test_trigger_basis_maps_only_last_and_mark() -> None:
    last = build(take_profit_basis=TrailingBasis.LAST, stop_loss_basis=TrailingBasis.MARK)
    unsupported = build(take_profit_basis=TrailingBasis.MID, stop_loss_basis=TrailingBasis.BID)

    assert last.params["tpTriggerPxType"] == "last"
    assert last.params["slTriggerPxType"] == "mark"
    assert "tpTriggerPxType" not in unsupported.params
    assert "slTriggerPxType" not in unsupported.params


def test_basis_type_maps_known_bases_and_omits_the_rest() -> None:
    assert basis_type(TrailingBasis.LAST) == "last"
    assert basis_type(TrailingBasis.MARK) == "mark"
    assert basis_type(TrailingBasis.MID) is None
    assert basis_type(None) is None


def test_build_requires_a_side_and_a_quantity() -> None:
    with pytest.raises(ValueError, match="at least one"):
        build(take_profit_price=None, stop_loss_price=None)
    with pytest.raises(ValueError, match="non zero"):
        build(quantity=Decimal("0"))


def test_parse_reads_both_sides_and_their_bases() -> None:
    entry = {
        "id": "ALGO",
        "symbol": SYMBOL,
        "info": {
            "algoClOrdId": "ute0000000000000000o00000000",
            "tpTriggerPx": "51000",
            "tpOrdPx": "-1",
            "tpTriggerPxType": "mark",
            "slTriggerPx": "49000.5",
            "slOrdPx": "",
            "slTriggerPxType": "last",
        },
    }

    parsed = parse_okx_protection_entry(entry)

    assert parsed.take_profit is not None
    assert parsed.take_profit.trigger_price == Decimal("51000")
    assert parsed.stop_loss is not None
    assert parsed.stop_loss.trigger_price == Decimal("49000.5")
    assert parsed.take_profit_basis is TrailingBasis.MARK
    assert parsed.stop_loss_basis is TrailingBasis.LAST


def test_parse_reports_absent_sides() -> None:
    entry = {"info": {"tpTriggerPx": "", "slTriggerPx": ""}}

    parsed = parse_okx_protection_entry(entry)

    assert parsed.take_profit is None
    assert parsed.stop_loss is None
    assert parsed.take_profit_basis is None
    assert parsed.stop_loss_basis is None


def test_parse_rejects_a_limit_execution_price() -> None:
    entry = {"info": {"tpTriggerPx": "51000", "tpOrdPx": "51001"}}

    with pytest.raises(PlatformError, match="limit execution price"):
        parse_okx_protection_entry(entry)


def test_parse_rejects_a_non_positive_trigger() -> None:
    with pytest.raises(PlatformError, match="non positive"):
        parse_okx_protection_entry({"info": {"slTriggerPx": "0"}})


def test_parse_requires_the_raw_payload() -> None:
    with pytest.raises(PlatformError, match="raw payload"):
        parse_okx_protection_entry({"id": "ALGO"})


def test_ownership_matches_the_position_prefix() -> None:
    prefix = okx_protection_prefix(POSITION_ID)
    owned = {"info": {"algoClOrdId": f"{prefix}tdeadbeef"}}
    other = {"info": {"algoClOrdId": "0123456789abcdef0123456789abcdef"}}

    assert is_okx_protection_entry(owned, position_id=POSITION_ID) is True
    assert is_okx_protection_entry(other, position_id=POSITION_ID) is False
    assert is_okx_protection_entry({"id": "ALGO"}, position_id=POSITION_ID) is False
