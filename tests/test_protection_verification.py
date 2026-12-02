from dataclasses import replace

import pytest
from requests.exceptions import Timeout

from binance_bot.models import ProtectionSubmissionState

from .test_entry_ownership import api_error, assert_no_cleanup, signal
from .test_protection_ownership import ExchangeScenario


@pytest.mark.parametrize("dual", [False, True])
@pytest.mark.parametrize("side", ["long", "short"])
@pytest.mark.parametrize("stop_kind", ["close-all", "quantity"])
def test_protection_covers_long_and_short_in_each_mode(dual, side, stop_kind):
    scenario = ExchangeScenario(dual)
    if stop_kind == "quantity":
        def reject_close_all(args):
            if args.get("closePosition"):
                raise api_error(-4136)
        scenario.on_protection = reject_close_all

    context = scenario.service.execute(signal(side))
    tp, sl = scenario.ordinary["BTCUSDT"][0], scenario.algo["BTCUSDT"][0]
    expected_side = "SELL" if side == "long" else "BUY"
    assert tp["side"] == sl["side"] == expected_side
    assert tp["positionSide"] == sl["positionSide"] == (side.upper() if dual else "BOTH")
    assert tp["reduceOnly"] is not dual
    assert sl["reduceOnly"] is (stop_kind == "quantity" and not dual)
    assert set(context.protection_identities) == {("ordinary", 81), ("algo", sl["algoId"])}
    assert scenario.service.ensure_protection(context)
    scenario.service.monitor_once()
    assert len(scenario.writes) == (2 if stop_kind == "close-all" else 3)
    assert all(s.state is not ProtectionSubmissionState.UNRESOLVED for s in context.protection_submissions.values())


@pytest.mark.parametrize("remaining,expected", [("5", False), ("1", True), ("0.5", False)])
def test_partially_filled_tp_compares_remaining_to_current_exposure(remaining, expected):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    assert scenario.service.ensure_protection(context)
    scenario.ordinary["BTCUSDT"][0].update(status="PARTIALLY_FILLED", executedQty="4")
    scenario.expose(remaining)

    assert scenario.service.ensure_protection(context) is expected
    assert len(scenario.writes) == 2
    if not expected:
        assert "(take-profit=inadequate, stop-loss=verified)" in scenario.alerts[-1]
    assert context.observed_quantity == 5
    assert_no_cleanup(scenario.client)


def test_remaining_tp_quantity_does_not_round_up_to_exposure():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    scenario.ordinary["BTCUSDT"][0].update(status="PARTIALLY_FILLED", executedQty="0." + "0" * 29 + "1")
    assert not scenario.service.ensure_protection(context)
    assert "(take-profit=inadequate, stop-loss=verified)" in scenario.alerts[-1]


@pytest.mark.parametrize("dual", [False, True])
@pytest.mark.parametrize("quantity", ["4", "6"])
def test_quantity_stop_rejects_undercoverage_and_excess(dual, quantity):
    scenario = ExchangeScenario(dual)
    context = scenario.service.execute(signal())
    scenario.algo["BTCUSDT"][0].update(closePosition=False, quantity=quantity, reduceOnly=not dual)

    assert not scenario.service.ensure_protection(context)
    assert "(take-profit=verified, stop-loss=inadequate)" in scenario.alerts[-1]
    assert len(scenario.writes) == 2


def test_close_position_stop_can_omit_fixed_quantity():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    del scenario.algo["BTCUSDT"][0]["quantity"]
    assert scenario.service.ensure_protection(context)
    assert len(scenario.writes) == 2


@pytest.mark.parametrize("family,updates", [
    ("ordinary", {"price": "101.009"}),
    ("ordinary", {"price": "101.01"}),
    ("ordinary", {"timeInForce": "GTX"}),
    ("ordinary", {"reduceOnly": False}),
    ("algo", {"triggerPrice": "99.009"}),
    ("algo", {"workingType": "CONTRACT_PRICE"}),
    ("algo", {"priceProtect": True}),
    ("algo", {"closePosition": False, "quantity": "5", "reduceOnly": False}),
])
def test_well_formed_incompatible_orders_are_inadequate(family, updates):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    getattr(scenario, family)["BTCUSDT"][0].update(updates)

    assert not scenario.service.ensure_protection(context)
    leg = "take-profit" if family == "ordinary" else "stop-loss"
    assert f"{leg}=inadequate" in scenario.alerts[-1]
    assert len(scenario.writes) == 2
    assert_no_cleanup(scenario.client)


def test_stop_checks_the_configured_working_type():
    scenario = ExchangeScenario()
    config = replace(scenario.service.config, working_type="CONTRACT_PRICE")
    scenario.service.config = scenario.service.exchange.config = config
    context = scenario.service.execute(signal())
    assert scenario.writes[-1]["workingType"] == "CONTRACT_PRICE"
    assert scenario.service.ensure_protection(context)
    scenario.algo["BTCUSDT"][0]["workingType"] = "MARK_PRICE"
    assert not scenario.service.ensure_protection(context)


@pytest.mark.parametrize("family", ["ordinary", "algo"])
def test_hedge_quantity_close_uses_position_side_and_rejects_reduce_only(family):
    scenario = ExchangeScenario(dual=True)
    context = scenario.service.execute(signal("short"))
    row = getattr(scenario, family)["BTCUSDT"][0]
    if family == "algo":
        row.update(closePosition=False, quantity="5")
    assert scenario.service.ensure_protection(context)
    row["reduceOnly"] = True
    assert not scenario.service.ensure_protection(context)
    assert len(scenario.writes) == 2


@pytest.mark.parametrize("updates", [
    {"status": "CANCELED"}, {"status": "FILLED", "executedQty": "5"},
    {"status": "PARTIALLY_FILLED", "executedQty": "0"}, {"executedQty": "6"},
    {"executedQty": "1"}, {"origQty": "0"}, {"origQty": "Infinity"}, {"origQty": []},
    {"executedQty": "NaN"}, {"executedQty": None}, {"executedQty": 1.0},
    {"reduceOnly": "true"}, {"closePosition": True}, {"origType": "STOP"},
    {"status": "TRIGGERED"}, {"timeInForce": []}, {"goodTillDate": 1},
])
def test_untrustworthy_tp_blocks_missing_stop(updates):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    scenario.ordinary["BTCUSDT"][0].update(updates)
    scenario.algo["BTCUSDT"].clear()
    scenario.service.monitor_once()

    assert "(take-profit=unknown, stop-loss=unknown)" in scenario.alerts[-1]
    assert len(scenario.writes) == 2
    assert scenario.service._active["BTCUSDT"] is context


@pytest.mark.parametrize("updates", [
    {"algoStatus": "TRIGGERING"}, {"algoStatus": "TRIGGERED"}, {"algoStatus": "FINISHED"},
    {"algoStatus": "CANCELED"}, {"algoStatus": "EXPIRED"}, {"algoStatus": "REJECTED"},
    {"algoStatus": "PARTIALLY_FILLED"}, {"actualOrderId": "81"}, {"triggerTime": 1},
    {"triggerPrice": "NaN"}, {"triggerPrice": "0"}, {"workingType": "LAST_PRICE"},
    {"priceProtect": 0}, {"closePosition": "true"}, {"quantity": "1"}, {"reduceOnly": True},
    {"closePosition": False, "quantity": "0"}, {"quantity": None}, {"algoType": "OTHER"},
])
def test_untrustworthy_stop_blocks_missing_tp_and_stays_unknown_if_it_disappears(updates):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    scenario.ordinary["BTCUSDT"].clear()
    scenario.algo["BTCUSDT"][0].update(updates)
    scenario.service.monitor_once()

    assert "(take-profit=unknown, stop-loss=unknown)" in scenario.alerts[-1]
    assert len(scenario.writes) == 2
    scenario.algo["BTCUSDT"].clear()
    scenario.service.monitor_once()
    assert "(take-profit=unknown, stop-loss=unknown)" in scenario.alerts[-1]
    assert len(scenario.writes) == 2
    assert scenario.service._active["BTCUSDT"] is context


@pytest.mark.parametrize("family,field", [
    ("ordinary", "origQty"), ("ordinary", "executedQty"), ("ordinary", "status"),
    ("ordinary", "timeInForce"), ("ordinary", "reduceOnly"), ("ordinary", "closePosition"),
    ("algo", "triggerPrice"), ("algo", "algoStatus"), ("algo", "algoType"), ("algo", "workingType"),
    ("algo", "priceProtect"), ("algo", "closePosition"), ("algo", "reduceOnly"), ("algo", "quantity"),
])
def test_missing_required_protection_field_cannot_authorize_mutation(family, field):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    row = getattr(scenario, family)["BTCUSDT"][0]
    if field == "quantity":
        row.update(closePosition=False, reduceOnly=True)
    del row[field]
    if field == "triggerPrice":
        row["stopPrice"] = "99"
    other = scenario.algo if family == "ordinary" else scenario.ordinary
    other["BTCUSDT"].clear()

    assert not scenario.service.ensure_protection(context)
    assert "unknown" in scenario.alerts[-1]
    assert len(scenario.writes) == 2


@pytest.mark.parametrize("updates", [{"side": "BUY"}, {"positionSide": "SHORT"}, {"type": "MARKET"}])
def test_acknowledged_but_contradictory_tp_preserves_ownership_conflict(updates):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    scenario.ordinary["BTCUSDT"][0].update(updates)
    scenario.algo["BTCUSDT"].clear()

    assert not scenario.service.ensure_protection(context)
    assert context.ownership_conflict == "ordinary order 81 contradicts protection intent"
    assert len(scenario.writes) == 2


def test_algo_snapshot_cannot_substitute_ordinary_status_or_identity():
    scenario = ExchangeScenario()
    scenario.service.execute(signal())
    row = scenario.algo["BTCUSDT"][0]
    row.update(orderId=row["algoId"], clientOrderId=row["clientAlgoId"], status=row["algoStatus"])
    scenario.ordinary["BTCUSDT"].clear()
    scenario.service.monitor_once()
    assert "Monitor state unknown" in scenario.alerts[-1]
    assert len(scenario.writes) == 2


def test_present_inadequate_tp_does_not_get_replaced_when_genuinely_missing_stop_is_placed():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    scenario.ordinary["BTCUSDT"][0]["origQty"] = "4"
    scenario.retire("algo")

    assert not scenario.service.ensure_protection(context)
    assert not scenario.service.ensure_protection(context, reconcile=True)
    assert [write["type"] for write in scenario.writes] == ["LIMIT", "STOP_MARKET", "STOP_MARKET"]
    assert "(take-profit=inadequate, stop-loss=verified)" in scenario.alerts[-1]
    assert_no_cleanup(scenario.client)


@pytest.mark.parametrize("visible", [False, True])
def test_post_mutation_stop_acknowledgement_does_not_confirm_coverage(visible):
    scenario = ExchangeScenario()

    def create(**args):
        acknowledgement = scenario.create(**args)
        if args["type"] == "STOP_MARKET":
            scenario.algo["BTCUSDT"][:] = [dict(acknowledgement, triggerPrice="98")] if visible else []
        return acknowledgement

    scenario.client.futures_create_order.side_effect = create
    context = scenario.service.execute(signal())
    assert ("algo", 81) in context.protection_identities
    assert not scenario.service.ensure_protection(context)
    assert f"(take-profit=verified, stop-loss={'inadequate' if visible else 'unknown'})" in scenario.alerts[-1]
    assert len(scenario.writes) == 2


def test_post_mutation_rechecks_exposure_and_accepts_a_later_consistent_snapshot():
    scenario = ExchangeScenario()

    def create(**args):
        acknowledgement = scenario.create(**args)
        if args["type"] == "STOP_MARKET":
            scenario.expose("3")
        return acknowledgement

    scenario.client.futures_create_order.side_effect = create
    context = scenario.service.execute(signal())
    assert context.remaining_exposure == 3
    assert any("(take-profit=inadequate, stop-loss=verified)" in alert for alert in scenario.alerts)
    scenario.ordinary["BTCUSDT"][0].update(status="PARTIALLY_FILLED", executedQty="2")
    assert scenario.service.ensure_protection(context)
    assert len(scenario.writes) == 2


@pytest.mark.parametrize("at_fallback", [False, True])
def test_stop_and_fallback_recheck_verification_before_writing(at_fallback):
    scenario = ExchangeScenario()

    def create(**args):
        if at_fallback and args.get("closePosition"):
            scenario.writes.append(args)
            del scenario.ordinary["BTCUSDT"][0]["executedQty"]
            raise api_error(-4136)
        acknowledgement = scenario.create(**args)
        if not at_fallback and args["type"] == "LIMIT":
            scenario.ordinary["BTCUSDT"][:] = [dict(acknowledgement, status="FILLED")]
        return acknowledgement

    scenario.client.futures_create_order.side_effect = create
    context = scenario.service.execute(signal())
    assert not scenario.service.ensure_protection(context)
    assert len(scenario.writes) == (2 if at_fallback else 1)
    assert all("quantity" not in write for write in scenario.writes if write["type"] == "STOP_MARKET")


@pytest.mark.parametrize("leg", ["LIMIT", "STOP_MARKET"])
def test_empty_snapshot_cannot_resolve_ambiguous_protection_submission(leg):
    scenario = ExchangeScenario()

    def lose_ack(args):
        if args["type"] == leg:
            raise Timeout()

    scenario.on_protection = lose_ack
    context = scenario.service.execute(signal())
    pending = [s for s in context.protection_submissions.values() if s.observation is None]
    assert [s.intent.family for s in pending] == ["ordinary" if leg == "LIMIT" else "algo"]
    assert any("Protection submission outcome unknown" in alert for alert in scenario.alerts)
    scenario.service.monitor_once()
    assert len(scenario.writes) == (1 if leg == "LIMIT" else 2)

    scenario.expose()
    scenario.ordinary["BTCUSDT"].clear()
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert scenario.service._active["BTCUSDT"] is context
    assert_no_cleanup(scenario.client)
