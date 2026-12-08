"""Pure tests for the owned Bitget position TPSL helpers."""

from __future__ import annotations

from decimal import Decimal

import pytest

from unified_trading_execution.ccxt.protection import (
    bitget_protection_client_order_ids,
    bitget_protection_plan_type,
    bitget_uta_protection_client_order_id,
    build_bitget_position_tpsl_request,
    build_bitget_uta_position_tpsl_request,
    is_bitget_protection_entry,
    parse_bitget_protection_entry,
)
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.order import TpSlAttachment

POSITION_ID = "pos-abc-123"
TP_ID, SL_ID = bitget_protection_client_order_ids(
    POSITION_ID, take_profit_price="35000", stop_loss_price="28000"
)


def make_request(**overrides: object) -> dict[str, object]:
    kwargs: dict[str, object] = {
        "position_id": POSITION_ID,
        "venue_symbol": "BTCUSDT",
        "product_type": "USDT-FUTURES",
        "margin_coin": "USDT",
        "quantity": Decimal("0.5"),
        "hedged": False,
        "take_profit_price": "35000",
        "stop_loss_price": "28000",
    }
    kwargs.update(overrides)
    return build_bitget_position_tpsl_request(**kwargs)  # type: ignore[arg-type]


def tpsl_entry(plan_type: str, client_oid: str, **info_extra: object) -> dict[str, object]:
    info: dict[str, object] = {
        "planType": plan_type,
        "planStatus": "not_trigger",
        "triggerPrice": "35000",
        "clientOid": client_oid,
    }
    info.update(info_extra)
    return {
        "id": "TPSL-1",
        "clientOrderId": client_oid,
        "symbol": "BTC/USDT:USDT",
        "status": "open",
        "info": info,
    }


class TestClientOrderIds:
    def test_ids_are_deterministic_and_distinct(self) -> None:
        assert TP_ID is not None and SL_ID is not None
        again_tp, again_sl = bitget_protection_client_order_ids(
            POSITION_ID, take_profit_price="35000", stop_loss_price="28000"
        )
        assert (again_tp, again_sl) == (TP_ID, SL_ID)
        assert TP_ID != SL_ID

    def test_ids_stay_within_the_client_oid_cap(self) -> None:
        assert TP_ID is not None and len(TP_ID) <= 32
        assert SL_ID is not None and len(SL_ID) <= 32

    def test_reprice_gets_fresh_ids(self) -> None:
        tp, _ = bitget_protection_client_order_ids(
            POSITION_ID, take_profit_price="36000", stop_loss_price="28000"
        )
        assert tp is not None and tp != TP_ID

    def test_single_side_returns_none_for_the_other(self) -> None:
        tp, sl = bitget_protection_client_order_ids(POSITION_ID, take_profit_price="35000")
        assert tp is not None and sl is None

    def test_no_side_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="at least one"):
            bitget_protection_client_order_ids(POSITION_ID)

    def test_ids_differ_per_position(self) -> None:
        other_tp, _ = bitget_protection_client_order_ids(
            "pos-other", take_profit_price="35000", stop_loss_price="28000"
        )
        assert other_tp is not None and other_tp != TP_ID


class TestBuildRequest:
    def test_both_sides_carry_trigger_price_client_oid_and_hold_side(self) -> None:
        request = make_request()
        assert request["marginCoin"] == "USDT"
        assert request["productType"] == "USDT-FUTURES"
        assert request["symbol"] == "BTCUSDT"
        assert request["holdSide"] == "buy"
        assert request["stopSurplusTriggerPrice"] == "35000"
        assert request["stopSurplusClientOid"] == TP_ID
        assert request["stopLossTriggerPrice"] == "28000"
        assert request["stopLossClientOid"] == SL_ID
        # Whole position, market on trigger: no size or execute price.
        assert "stopSurplusSize" not in request
        assert "stopLossSize" not in request
        assert "stopSurplusExecutePrice" not in request
        assert "stopLossExecutePrice" not in request

    def test_short_position_uses_sell_hold_side(self) -> None:
        request = make_request(quantity=Decimal("-0.5"))
        assert request["holdSide"] == "sell"

    def test_hedged_position_uses_long_short_hold_side(self) -> None:
        assert make_request(hedged=True)["holdSide"] == "long"
        assert make_request(quantity=Decimal("-0.5"), hedged=True)["holdSide"] == "short"

    def test_basis_maps_to_trigger_type(self) -> None:
        request = make_request(
            take_profit_basis=TrailingBasis.MARK, stop_loss_basis=TrailingBasis.LAST
        )
        assert request["stopSurplusTriggerType"] == "mark_price"
        assert request["stopLossTriggerType"] == "fill_price"

    def test_single_side_omits_the_other(self) -> None:
        request = make_request(stop_loss_price=None, stop_loss_basis=None)
        assert "stopSurplusTriggerPrice" in request
        assert "stopLossTriggerPrice" not in request
        assert "stopLossClientOid" not in request

    def test_no_side_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="at least one"):
            make_request(take_profit_price=None, stop_loss_price=None)

    def test_zero_quantity_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="non zero"):
            make_request(quantity=Decimal("0"))


class TestBuildUtaRequest:
    def test_builds_full_position_strategy_tpsl(self) -> None:
        request = build_bitget_uta_position_tpsl_request(
            position_id=POSITION_ID,
            venue_symbol="BTCUSDT",
            product_type="USDT-FUTURES",
            quantity=Decimal("0.5"),
            hedged=False,
            take_profit_price="35000",
            stop_loss_price="28000",
            take_profit_basis=TrailingBasis.LAST,
            stop_loss_basis=TrailingBasis.MARK,
        )

        assert request["category"] == "USDT-FUTURES"
        assert request["symbol"] == "BTCUSDT"
        assert request["type"] == "tpsl"
        assert request["tpslMode"] == "full"
        assert request["side"] == "sell"
        assert request["posSide"] == "long"
        assert request["reduceOnly"] == "yes"
        assert request["takeProfit"] == "35000"
        assert request["tpTriggerBy"] == "market"
        assert request["tpOrderType"] == "market"
        assert request["stopLoss"] == "28000"
        assert request["slTriggerBy"] == "mark"
        assert request["slOrderType"] == "market"
        assert "qty" not in request
        assert len(str(request["clientOid"])) <= 32

    def test_hedged_short_protection_closes_short_leg(self) -> None:
        request = build_bitget_uta_position_tpsl_request(
            position_id=POSITION_ID,
            venue_symbol="BTCUSDT",
            product_type="USDT-FUTURES",
            quantity=Decimal("-0.5"),
            hedged=True,
            take_profit_price=None,
            stop_loss_price="32000",
        )

        assert request["side"] == "buy"
        assert request["posSide"] == "short"
        assert "reduceOnly" not in request
        assert request["stopLoss"] == "32000"

    def test_uta_id_is_deterministic_for_protection_content(self) -> None:
        kwargs = {"position_id": POSITION_ID, "stop_loss_price": "28000"}
        first = bitget_uta_protection_client_order_id(**kwargs)
        assert first == bitget_uta_protection_client_order_id(**kwargs)
        assert first.startswith("ute")
        assert len(first) <= 32


class TestParseEntry:
    def test_pos_profit_reads_take_profit(self) -> None:
        parsed = parse_bitget_protection_entry(tpsl_entry("pos_profit", TP_ID or ""))
        assert parsed.take_profit == TpSlAttachment(trigger_price=Decimal("35000"))
        assert parsed.stop_loss is None

    def test_pos_loss_reads_stop_loss(self) -> None:
        parsed = parse_bitget_protection_entry(tpsl_entry("pos_loss", SL_ID or ""))
        assert parsed.stop_loss == TpSlAttachment(trigger_price=Decimal("35000"))
        assert parsed.take_profit is None

    def test_trigger_type_maps_back_to_basis(self) -> None:
        parsed = parse_bitget_protection_entry(
            tpsl_entry("pos_loss", SL_ID or "", triggerType="mark_price")
        )
        assert parsed.stop_loss_basis is TrailingBasis.MARK

    def test_limit_execute_price_is_rejected(self) -> None:
        with pytest.raises(PlatformError, match="market on trigger"):
            parse_bitget_protection_entry(tpsl_entry("pos_loss", SL_ID or "", executePrice="34000"))

    def test_market_execute_price_markers_are_accepted(self) -> None:
        for marker in ("", "0", "-1"):
            parsed = parse_bitget_protection_entry(
                tpsl_entry("pos_loss", SL_ID or "", executePrice=marker)
            )
            assert parsed.stop_loss is not None

    def test_non_position_plan_types_are_rejected(self) -> None:
        for plan_type in ("normal_plan", "profit_plan", "loss_plan", "moving_plan", "track_plan"):
            with pytest.raises(PlatformError, match="unsupported plan type"):
                parse_bitget_protection_entry(tpsl_entry(plan_type, "whatever"))

    def test_uta_strategy_tpsl_reads_both_sides_and_bases(self) -> None:
        entry = {
            "id": "UTA-TPSL-1",
            "clientOrderId": bitget_uta_protection_client_order_id(
                POSITION_ID, take_profit_price="35000", stop_loss_price="28000"
            ),
            "symbol": "BTC/USDT:USDT",
            "status": "open",
            "info": {
                "type": "tpsl",
                "takeProfit": "35000",
                "tpTriggerBy": "market",
                "tpOrderType": "market",
                "stopLoss": "28000",
                "slTriggerBy": "mark",
                "slOrderType": "market",
            },
        }

        parsed = parse_bitget_protection_entry(entry)

        assert parsed.take_profit == TpSlAttachment(trigger_price=Decimal("35000"))
        assert parsed.stop_loss == TpSlAttachment(trigger_price=Decimal("28000"))
        assert parsed.take_profit_basis is TrailingBasis.LAST
        assert parsed.stop_loss_basis is TrailingBasis.MARK

    def test_uta_limit_protection_is_rejected(self) -> None:
        entry = {
            "info": {
                "type": "tpsl",
                "stopLoss": "28000",
                "slTriggerBy": "mark",
                "slOrderType": "limit",
                "slLimitPrice": "27900",
            }
        }
        with pytest.raises(PlatformError, match="limit execution"):
            parse_bitget_protection_entry(entry)


class TestOwnership:
    def test_owned_entry_matches_the_position_prefix(self) -> None:
        assert is_bitget_protection_entry(
            tpsl_entry("pos_loss", SL_ID or ""), position_id=POSITION_ID
        )

    def test_foreign_entry_does_not_match(self) -> None:
        entry = tpsl_entry("pos_loss", "deadbeef" * 4)
        assert not is_bitget_protection_entry(entry, position_id=POSITION_ID)
        assert not is_bitget_protection_entry(
            tpsl_entry("pos_loss", SL_ID or ""), position_id="pos-other"
        )

    def test_plan_type_reads_back_for_cancel(self) -> None:
        assert bitget_protection_plan_type(tpsl_entry("pos_profit", TP_ID or "")) == "pos_profit"
        assert bitget_protection_plan_type(tpsl_entry("pos_loss", SL_ID or "")) == "pos_loss"
        with pytest.raises(PlatformError, match="unsupported plan type"):
            bitget_protection_plan_type(tpsl_entry("normal_plan", "x"))
