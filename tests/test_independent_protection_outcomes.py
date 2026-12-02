import logging

import pytest
from requests.exceptions import Timeout

from binance_bot.models import ProtectionSubmissionState
from .test_entry_ownership import api_error, signal
from .test_protection_ownership import ExchangeScenario
from .test_protection_submission_reconciliation import submit_with_lost_ack


def reject_take_profit(args):
    if args["type"] == "LIMIT":
        raise api_error(-2022)


@pytest.mark.parametrize("dual,side", [(False, "long"), (True, "short")])
def test_definitive_tp_rejection_does_not_suppress_safe_stop(caplog, dual, side):
    caplog.set_level(logging.INFO, logger="binance_bot.trading")
    scenario = ExchangeScenario(dual)
    scenario.on_protection = reject_take_profit

    context = scenario.service.execute(signal(side))

    tp, sl = context.protection_submissions.values()
    assert tp.state is ProtectionSubmissionState.REJECTED and tp.observation is None
    assert sl.state is ProtectionSubmissionState.PRESENT
    assert sl.observation.identity.client_id == sl.intent.client_id
    assert [write["type"] for write in scenario.writes] == ["LIMIT", "STOP_MARKET"]
    stop = scenario.writes[-1]
    assert stop["closePosition"] is True and "reduceOnly" not in stop and "quantity" not in stop
    assert (stop["side"], stop.get("positionSide", "BOTH")) == (("BUY", "SHORT") if dual else ("SELL", "BOTH"))
    assert "Protection placement (take-profit=rejected, stop-loss=acknowledged)" in caplog.text
    assert any("(take-profit=absent, stop-loss=verified)" in alert for alert in scenario.alerts)


@pytest.mark.parametrize("stop_state", ["verified", "inadequate", "unresolved"])
def test_repeated_tp_repair_does_not_duplicate_an_existing_stop(stop_state):
    scenario = ExchangeScenario()
    scenario.on_protection = reject_take_profit
    context = scenario.service.execute(signal())
    stop = scenario.algo["BTCUSDT"][0]
    if stop_state == "inadequate":
        stop["triggerPrice"] = "98"
    elif stop_state == "unresolved":
        scenario.algo["BTCUSDT"].clear()
        del scenario.protection_history[stop["clientAlgoId"]]

    for _ in range(2):
        scenario.now[0] += 5
        scenario.service.monitor_once()

    assert [write["type"] for write in scenario.writes] == (
        ["LIMIT", "STOP_MARKET"] if stop_state == "unresolved" else ["LIMIT", "STOP_MARKET", "LIMIT", "LIMIT"]
    )
    assert context.protection_identities[("algo", stop["algoId"])].client_id == stop["clientAlgoId"]
    coverage = "unknown" if stop_state == "unresolved" else stop_state
    assert any(f"(take-profit=absent, stop-loss={coverage})" in alert for alert in scenario.alerts)


def test_tp_quantity_fails_before_registration_and_close_position_stop_can_proceed(caplog):
    caplog.set_level(logging.INFO, logger="binance_bot.trading")
    scenario = ExchangeScenario()
    scenario.after_entry["BTCUSDT"] = ("0.0001", "0")

    context = scenario.service.execute(signal())

    assert [write["type"] for write in scenario.writes] == ["STOP_MARKET"]
    assert [s.intent.family for s in context.protection_submissions.values()] == ["algo"]
    assert "Protection placement (take-profit=pre-submission failure, stop-loss=acknowledged)" in caplog.text
    assert any("(take-profit=absent, stop-loss=verified)" in alert for alert in scenario.alerts)


@pytest.mark.parametrize("updates", [None, {"clientOrderId": "wrong-acknowledgement-id"}], ids=["timeout", "malformed"])
def test_ambiguous_tp_reports_partial_state_and_reconciles_before_stop(caplog, updates):
    caplog.set_level(logging.INFO, logger="binance_bot.trading")
    scenario = ExchangeScenario()
    context, tp, _ = submit_with_lost_ack(scenario, "ordinary", updates=updates)
    assert tp.state is ProtectionSubmissionState.UNRESOLVED and tp.observation is None
    assert [write["type"] for write in scenario.writes] == ["LIMIT"]
    assert "Protection placement (take-profit=ambiguous, stop-loss=not attempted)" in caplog.text
    assert any("(take-profit=unknown, stop-loss=absent)" in alert for alert in scenario.alerts)

    scenario.service.monitor_once()

    scenario.client.futures_get_order.assert_called_with(symbol="BTCUSDT", origClientOrderId=tp.intent.client_id)
    assert tp.state is ProtectionSubmissionState.PRESENT
    assert [write["type"] for write in scenario.writes] == ["LIMIT", "STOP_MARKET"]
    assert scenario.service.ensure_protection(context)


@pytest.mark.parametrize("ambiguous", [False, True], ids=["rejected", "ambiguous"])
def test_stop_failure_preserves_and_verifies_prior_tp(caplog, ambiguous):
    caplog.set_level(logging.INFO, logger="binance_bot.trading")
    scenario = ExchangeScenario()

    def fail_stop(args):
        if args["type"] == "STOP_MARKET":
            raise Timeout() if ambiguous else api_error(-2021)

    scenario.on_protection = fail_stop
    context = scenario.service.execute(signal())

    tp, sl = context.protection_submissions.values()
    assert tp.state is ProtectionSubmissionState.PRESENT
    assert tp.observation.identity == context.protection_identities[("ordinary", 81)]
    assert sl.state is (ProtectionSubmissionState.UNRESOLVED if ambiguous else ProtectionSubmissionState.REJECTED)
    assert sl.observation is None
    assert [write["type"] for write in scenario.writes] == ["LIMIT", "STOP_MARKET"]
    outcome, coverage = ("ambiguous", "unknown") if ambiguous else ("rejected", "absent")
    assert f"Protection placement (take-profit=acknowledged, stop-loss={outcome})" in caplog.text
    assert any(f"(take-profit=verified, stop-loss={coverage})" in alert for alert in scenario.alerts)


@pytest.mark.parametrize("amount,conflict", [("0", None), ("6", "exposure exceeds verified entry fill")])
def test_fresh_flat_or_conflicting_exposure_blocks_stop_after_tp_rejection(amount, conflict):
    scenario = ExchangeScenario()

    def move_position(args):
        if args["type"] == "LIMIT":
            scenario.expose(amount)
            reject_take_profit(args)

    scenario.on_protection = move_position
    context = scenario.service.execute(signal())

    assert [write["type"] for write in scenario.writes] == ["LIMIT"]
    assert context.ownership_conflict == conflict
    assert context.remaining_exposure == (5 if conflict else 0)


@pytest.mark.parametrize("unavailable", [False, True], ids=["malformed", "unavailable"])
def test_untrustworthy_stop_recheck_blocks_write_even_if_post_placement_read_recovers(unavailable):
    scenario = ExchangeScenario()
    read_orders = scenario.client.futures_get_open_algo_orders
    read_current = read_orders.side_effect

    def reject_with_bad_recheck(args):
        def bad_once(symbol):
            read_orders.side_effect = read_current
            if unavailable:
                raise api_error(-2015)
            return None

        read_orders.side_effect = bad_once
        reject_take_profit(args)

    scenario.on_protection = reject_with_bad_recheck
    context = scenario.service.execute(signal())

    assert [write["type"] for write in scenario.writes] == ["LIMIT"]
    assert context.ownership_conflict is None and context.remaining_exposure == 5
    assert any("Stop-loss eligibility recheck unavailable" in alert for alert in scenario.alerts)
    assert any("(take-profit=absent, stop-loss=absent)" in alert for alert in scenario.alerts)


def test_tp_rejection_and_close_position_rejection_each_recheck_before_quantity_fallback():
    scenario = ExchangeScenario()

    def reduce_exposure(args):
        if args["type"] == "LIMIT":
            scenario.expose("2")
            reject_take_profit(args)
        if args.get("closePosition"):
            context = scenario.service._active["BTCUSDT"]
            assert context.remaining_exposure == 2
            scenario.expose("1")
            raise api_error(-4136)

    scenario.on_protection = reduce_exposure
    context = scenario.service.execute(signal())

    tp, close_stop, quantity_stop = context.protection_submissions.values()
    assert tp.state is close_stop.state is ProtectionSubmissionState.REJECTED
    assert close_stop.intent.client_id != quantity_stop.intent.client_id
    assert quantity_stop.state is ProtectionSubmissionState.PRESENT
    assert context.remaining_exposure == 1 and context.observed_quantity == 5
    fallback = scenario.writes[-1]
    assert fallback["quantity"] == "1.000" and fallback["reduceOnly"] is True
    assert "closePosition" not in fallback


@pytest.mark.parametrize("family,order_type", [("ordinary", "LIMIT"), ("algo", "STOP_MARKET")])
def test_unexpected_failure_after_registration_propagates_and_keeps_evidence(family, order_type):
    scenario = ExchangeScenario()

    def lose_ack_with_programming_error(**args):
        row = scenario.create(**args)
        if args["type"] == order_type:
            raise TypeError("synthetic programming error")
        return row

    scenario.client.futures_create_order.side_effect = lose_ack_with_programming_error
    with pytest.raises(TypeError, match="synthetic programming error"):
        scenario.service.execute(signal())

    context = scenario.service._active["BTCUSDT"]
    ambiguous = next(s for s in context.protection_submissions.values() if s.intent.family == family)
    assert ambiguous.state is ProtectionSubmissionState.UNRESOLVED
    assert ambiguous.needs_query and ambiguous.observation is None
    assert ambiguous.intent.client_id in scenario.protection_history
    if family == "ordinary":
        assert [write["type"] for write in scenario.writes] == ["LIMIT"]
    else:
        assert context.protection_identities[("ordinary", 81)].client_id == scenario.writes[0]["newClientOrderId"]
