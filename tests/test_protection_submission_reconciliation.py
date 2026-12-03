from dataclasses import FrozenInstanceError, replace
from unittest.mock import Mock

import pytest
from requests.exceptions import Timeout

from binance_bot.models import ProtectionSubmissionState
from .test_entry_ownership import api_error, assert_no_cleanup, signal
from .test_exchange import submit_protection
from .test_protection_ownership import ExchangeScenario


def submit_with_lost_ack(scenario, family, *, symbol="BTCUSDT", visible=True, error=Timeout(), updates=None):
    field = "newClientOrderId" if family == "ordinary" else "clientAlgoId"
    captured = []

    def create(**args):
        if args["type"] == "MARKET" or field not in args:
            return scenario.create(**args)
        client_id = args[field]
        context = scenario.service._active[args["symbol"]]
        submission = context.protection_submissions[client_id]
        intent = submission.intent
        assert intent.entry is context.intent and intent.side == args["side"]
        assert intent.family == family and intent.order_type == args["type"]
        assert intent.price == args.get("price", args.get("triggerPrice"))
        assert intent.quantity == args.get("quantity")
        assert intent.close_position == args.get("closePosition", False)
        assert intent.reduce_only == args.get("reduceOnly", False)
        assert intent.working_type == args.get("workingType")
        assert submission.observation is None
        with pytest.raises(FrozenInstanceError):
            intent.client_id = "changed"
        row = scenario.create(**args)
        captured.append((submission, row.copy()))
        if not visible:
            getattr(scenario, family)[args["symbol"]].remove(row)
        if updates is not None:
            return dict(row, **updates)
        raise error

    scenario.client.futures_create_order.side_effect = create
    context = scenario.service.execute(signal(symbol=symbol))
    scenario.client.futures_create_order.side_effect = scenario.create
    assert len(captured) == 1
    return context, *captured[0]


@pytest.mark.parametrize("family", ["ordinary", "algo"])
def test_lost_ack_recovers_by_original_client_identity_then_checks_coverage(family):
    scenario = ExchangeScenario()
    context, submission, row = submit_with_lost_ack(scenario, family)
    assert submission.observation is None and context.ownership_conflict is None
    if family == "algo":
        earlier_tp = context.protection_identities[("ordinary", 81)]
    scenario.service.monitor_once()

    client_id = submission.intent.client_id
    if family == "ordinary":
        scenario.client.futures_get_order.assert_called_with(symbol="BTCUSDT", origClientOrderId=client_id)
        scenario.client.futures_get_algo_order.assert_not_called()
    else:
        scenario.client.futures_get_algo_order.assert_called_once_with(clientAlgoId=client_id)
        assert context.protection_identities[("ordinary", 81)] == earlier_tp
    assert submission.observation.identity.order_id == row.get("orderId", row.get("algoId"))
    assert submission.state is ProtectionSubmissionState.PRESENT
    assert scenario.service.ensure_protection(context)
    assert [order["type"] for order in scenario.writes] == ["LIMIT", "STOP_MARKET"]


@pytest.mark.parametrize("family", ["ordinary", "algo"])
@pytest.mark.parametrize("lost_ack", [False, True])
def test_delayed_open_visibility_does_not_authorize_more_writes(family, lost_ack):
    scenario = ExchangeScenario()
    if lost_ack:
        context, submission, row = submit_with_lost_ack(scenario, family, visible=False)
    else:
        def hide(**args):
            row = scenario.create(**args)
            if ("algoId" if family == "algo" else "orderId") in row and args["type"] != "MARKET":
                getattr(scenario, family)["BTCUSDT"].remove(row)
            return row

        scenario.client.futures_create_order.side_effect = hide
        context = scenario.service.execute(signal())
        scenario.client.futures_create_order.side_effect = scenario.create
        submission = next(s for s in context.protection_submissions.values() if s.intent.family == family)
        row = scenario.protection_history[submission.intent.client_id].copy()
        assert submission.observation is not None

    count = len(scenario.writes)
    scenario.service.monitor_once()
    assert submission.observation is not None
    assert submission.state is ProtectionSubmissionState.UNRESOLVED and submission.attempts == 1
    assert len(scenario.writes) == count
    getattr(scenario, family)["BTCUSDT"].append(row)
    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert scenario.service.ensure_protection(context) and len(scenario.writes) == 2


@pytest.mark.parametrize("updates", [{"clientOrderId": "other"}, {"symbol": "ETHUSDT"}, {"origQty": "4"},
                                    {"orderId": 0}, {"price": "98"}, {"executedQty": None}])
def test_malformed_or_mismatched_acknowledgement_requires_lookup(updates):
    scenario = ExchangeScenario()
    context, submission, _ = submit_with_lost_ack(scenario, "ordinary", updates=updates)
    assert submission.observation is None and len(scenario.writes) == 1
    scenario.service.monitor_once()
    assert scenario.service.ensure_protection(context) and len(scenario.writes) == 2


@pytest.mark.parametrize("family,updates", [
    ("ordinary", {"symbol": "ETHUSDT"}), ("ordinary", {"clientOrderId": "manual"}),
    ("ordinary", {"algoId": 81}), ("ordinary", {"origQty": "3"}), ("ordinary", {"timeInForce": "IOC"}),
    ("ordinary", {"reduceOnly": False}), ("ordinary", {"status": "FILLED", "executedQty": "3"}),
    ("algo", {"orderId": 81}), ("algo", {"algoType": "OTHER"}), ("algo", {"triggerPrice": "98"}),
    ("algo", {"closePosition": False}), ("algo", {"workingType": "CONTRACT_PRICE"}),
    ("algo", {"priceProtect": True}), ("algo", {"positionSide": "SHORT"}), ("algo", {"quantity": "1"}),
])
def test_query_must_match_family_identity_and_original_submission(family, updates):
    scenario = ExchangeScenario()
    context, submission, _ = submit_with_lost_ack(scenario, family)
    scenario.protection_history[submission.intent.client_id].update(updates)
    before = len(scenario.writes)
    scenario.service.monitor_once()
    assert submission.observation is None
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    assert context.ownership_conflict is None and len(scenario.writes) == before


@pytest.mark.parametrize("error", [api_error(-4116), api_error(-2010), api_error(-1106, status=503), Timeout()])
def test_ambiguous_errors_never_authorize_stop_fallback(error):
    scenario = ExchangeScenario()
    context, submission, _ = submit_with_lost_ack(scenario, "algo", error=error)
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    assert len(scenario.writes) == 2
    assert context.protection_identities[("ordinary", 81)]
    scenario.service.monitor_once()
    assert scenario.service.ensure_protection(context) and len(scenario.writes) == 2


@pytest.mark.parametrize("code,falls_back", [(-4136, True), (-1106, True), (-2021, False)])
def test_only_explicit_compatible_rejection_enables_fallback_with_new_identity(code, falls_back):
    scenario = ExchangeScenario()

    def reject_close_position(args):
        if args.get("closePosition"):
            raise api_error(code)

    scenario.on_protection = reject_close_position
    # Inspect the immediate outcome before another repair pass can submit.
    scenario.service.config = replace(scenario.service.config, order_lifetime_sec=1)
    context = scenario.service.execute(signal())
    stops = [s for s in context.protection_submissions.values() if s.intent.family == "algo"]
    assert stops[0].state is ProtectionSubmissionState.REJECTED
    assert len(stops) == (2 if falls_back else 1)
    if falls_back:
        assert stops[1].state is ProtectionSubmissionState.PRESENT
        assert stops[0].intent.quantity is None and stops[1].intent.quantity == "5.000"
        assert stops[0].intent.client_id != stops[1].intent.client_id
    assert ("ordinary", 81) in context.protection_identities


def test_partial_take_profit_recovery_keeps_execution_evidence_and_remaining_coverage():
    scenario = ExchangeScenario()
    context, submission, _ = submit_with_lost_ack(scenario, "ordinary")
    key = submission.intent.client_id
    partial = dict(scenario.protection_history[key], status="PARTIALLY_FILLED", executedQty="2")
    scenario.protection_history[key] = partial.copy()
    scenario.ordinary["BTCUSDT"][0] = partial.copy()
    scenario.expose("3")
    scenario.service.monitor_once()
    assert submission.executed == 2 and scenario.service.ensure_protection(context)

    scenario.retire("ordinary", executedQty="1")  # Contradicts the recorded fill.
    scenario.service.monitor_once()
    assert submission.executed == 2 and submission.state is ProtectionSubmissionState.UNRESOLVED
    assert len(scenario.writes) == 2


def test_terminal_take_profit_requires_fresh_consistent_exposure_before_replacement():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    old_tp = scenario.retire("ordinary", executedQty="2")
    prior = context.protection_submissions[old_tp["clientOrderId"]]
    scenario.service.monitor_once()
    assert prior.state is ProtectionSubmissionState.UNRESOLVED and len(scenario.writes) == 2

    scenario.expose("3")
    scenario.now[0] = prior.next_attempt_at
    scenario.service.monitor_once()
    assert prior.state is ProtectionSubmissionState.TERMINAL
    assert len(scenario.writes) == 3
    assert scenario.writes[-1]["quantity"] == "3.000"
    assert scenario.writes[-1]["newClientOrderId"] != old_tp["clientOrderId"]


def test_acknowledged_stop_disappearance_cannot_bind_a_different_exchange_id():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    old_stop = scenario.retire("algo", algoId=999)
    submission = context.protection_submissions[old_stop["clientAlgoId"]]
    scenario.service.monitor_once()
    assert submission.observation.identity.order_id == old_stop["algoId"]
    assert submission.state is ProtectionSubmissionState.UNRESOLVED and len(scenario.writes) == 2

    scenario.protection_history[old_stop["clientAlgoId"]]["algoId"] = old_stop["algoId"]
    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert submission.state is ProtectionSubmissionState.TERMINAL and len(scenario.writes) == 3
    assert scenario.writes[-1]["clientAlgoId"] != old_stop["clientAlgoId"]


@pytest.mark.parametrize("updates", [{"algoStatus": "TRIGGERING"}, {"algoStatus": "TRIGGERED", "actualOrderId": "900"},
                                    {"algoStatus": "FINISHED"}, {"algoStatus": "EXPIRED", "triggerTime": 12},
                                    {"algoStatus": "CANCELED", "actualQty": "1"}])
def test_triggered_or_transitional_algo_remains_unresolved_even_if_later_terminal(updates):
    scenario = ExchangeScenario()
    context, submission, row = submit_with_lost_ack(scenario, "algo", visible=False)
    scenario.protection_history[submission.intent.client_id].update(updates)
    scenario.service.monitor_once()
    assert submission.trigger_observed
    scenario.protection_history[submission.intent.client_id] = dict(row, algoStatus="CANCELED")
    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert submission.state is ProtectionSubmissionState.UNRESOLVED and len(scenario.writes) == 2
    assert all(identity.order_id != 900 for identity in context.protection_identities.values())


def test_flat_after_repair_window_reconciles_with_cooldown_and_exhausts_only_once():
    scenario = ExchangeScenario()
    context, submission, row = submit_with_lost_ack(scenario, "ordinary", visible=False)
    lookup_times = []

    def missing(symbol, **identity):
        assert symbol == "BTCUSDT" and identity == {"origClientOrderId": submission.intent.client_id}
        lookup_times.append(scenario.now[0])
        scenario.now[0] += 2
        raise api_error(-2013)

    scenario.client.futures_get_order.side_effect = missing
    scenario.expose()
    initial = context.protection_until + 1
    for elapsed in (0, 2, 6, 7, 8, 13, 14, 25, 100):
        scenario.now[0] = initial + elapsed
        scenario.service.on_user_update({"e": "ALGO_UPDATE"})
        scenario.service.monitor_once()
    assert lookup_times == [initial, initial + 7, initial + 14]
    scenario.ordinary["BTCUSDT"].append(row)
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert context.ownership_conflict is None and scenario.service._active["BTCUSDT"] is context
    assert submission.attempts == 3 and submission.observation is None and len(scenario.writes) == 1
    alerts = [m for m in scenario.alerts if "automatic protection reconciliation exhausted" in m]
    assert len(alerts) == 1 and submission.intent.client_id in alerts[0]
    assert_no_cleanup(scenario.client)


def test_reconciliation_after_repair_window_can_release_flat_symbol_but_cannot_repair():
    scenario = ExchangeScenario()
    context, submission, row = submit_with_lost_ack(scenario, "ordinary", visible=False)
    scenario.protection_history[submission.intent.client_id] = dict(row, status="CANCELED")
    scenario.now[0] = context.protection_until + 1
    scenario.service.monitor_once()
    assert submission.state is ProtectionSubmissionState.TERMINAL
    assert len(scenario.writes) == 1
    assert scenario.service._active["BTCUSDT"] is context
    scenario.expose()
    assert scenario.service.cleanup_if_flat("BTCUSDT")


def test_protection_preparation_failure_does_not_register_an_ambiguous_submission():
    scenario = ExchangeScenario()
    adapter = scenario.service.exchange
    calls = Mock()
    with pytest.raises(TypeError, match="not callable"):
        scenario.client.futures_create_order = None
        submit_protection(adapter, register=calls)
    calls.assert_not_called()


def test_terminal_query_cannot_override_conflicting_open_row():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    row = scenario.algo["BTCUSDT"].pop()
    submission = context.protection_submissions[row["clientAlgoId"]]
    scenario.service.ensure_protection(context)
    scenario.protection_history[row["clientAlgoId"]]["algoStatus"] = "CANCELED"
    scenario.algo["BTCUSDT"].append(row)
    scenario.service.monitor_once()
    assert submission.observation.terminal
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    assert len(scenario.writes) == 2


@pytest.mark.parametrize("remaining", ["3", "0"], ids=["blocks-replacement", "blocks-flat-release"])
@pytest.mark.parametrize("open_status", ["PARTIALLY_FILLED", "CANCELED"])
def test_conflicting_open_take_profit_preserves_execution_across_reconciliation_cycles(remaining, open_status):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    row = scenario.retire("ordinary")
    client_id = row["clientOrderId"]
    submission = context.protection_submissions[client_id]
    assert submission.intent.quantity == "5.000"
    assert not scenario.service.ensure_protection(context)

    # The targeted query still returns CANCELED with no execution.
    scenario.expose("3")
    scenario.ordinary["BTCUSDT"].append(dict(row, status=open_status, executedQty="2"))
    lookup = scenario.client.futures_get_order
    lookup.reset_mock()
    scenario.service.monitor_once()
    lookup.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=client_id)
    assert submission.observation.terminal and submission.observation.executed == 0
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    observed_execution = submission.executed

    # The conflicting row disappears. Flat cleanup can resolve the stop independently.
    scenario.ordinary["BTCUSDT"].clear()
    scenario.expose(remaining)
    if remaining == "0":
        scenario.retire("algo")
        assert not scenario.service.cleanup_if_flat("BTCUSDT")

    for attempt in (2, 3):
        due = submission.next_attempt_at
        scenario.now[0] = due - 1
        scenario.service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
        scenario.service.monitor_once()
        assert lookup.call_count == attempt - 1
        scenario.now[0] = due
        scenario.service.monitor_once()
        assert len(scenario.writes) == 2
        assert scenario.service._active.get("BTCUSDT") is context
        assert submission.state is ProtectionSubmissionState.UNRESOLVED
        assert submission.executed == observed_execution == 2
        assert submission.attempts == lookup.call_count == attempt

    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert lookup.call_count == 3
    assert sum("automatic protection reconciliation exhausted" in alert for alert in scenario.alerts) == 1
    assert_no_cleanup(scenario.client)


@pytest.mark.parametrize("remaining", ["3", "0"], ids=["blocks-replacement", "blocks-flat-release"])
def test_conflicting_terminal_take_profit_queries_keep_highest_execution(remaining):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    row = scenario.retire("ordinary")
    client_id = row["clientOrderId"]
    submission = context.protection_submissions[client_id]
    assert submission.intent.quantity == "5.000"
    assert not scenario.service.ensure_protection(context)

    lookup = scenario.client.futures_get_order
    lookup.reset_mock()
    # An open row prevents the first CANCELED/0 query from resolving the submission.
    scenario.ordinary["BTCUSDT"].append(row)
    scenario.service.monitor_once()
    lookup.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=client_id)
    first_terminal = submission.observation
    assert first_terminal.status == "CANCELED" and first_terminal.executed == 0
    assert submission.state is ProtectionSubmissionState.UNRESOLVED

    scenario.ordinary["BTCUSDT"].clear()
    scenario.protection_history[client_id]["executedQty"] = "2"
    scenario.expose("3")
    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert submission.attempts == lookup.call_count == 2
    assert submission.observation == first_terminal
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    observed_execution = submission.executed

    scenario.protection_history[client_id]["executedQty"] = "0"
    scenario.expose(remaining)
    if remaining == "0":
        scenario.retire("algo")
        assert not scenario.service.cleanup_if_flat("BTCUSDT")

    due = submission.next_attempt_at
    scenario.now[0] = due - 1
    scenario.service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
    scenario.service.monitor_once()
    assert lookup.call_count == 2
    scenario.now[0] = due
    scenario.service.monitor_once()
    assert len(scenario.writes) == 2
    assert scenario.service._active.get("BTCUSDT") is context
    assert submission.state is ProtectionSubmissionState.UNRESOLVED
    assert submission.executed == observed_execution == 2
    assert submission.attempts == lookup.call_count == 3

    scenario.now[0] = submission.next_attempt_at
    scenario.service.monitor_once()
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert lookup.call_count == 3
    assert sum("automatic protection reconciliation exhausted" in alert for alert in scenario.alerts) == 1
    assert_no_cleanup(scenario.client)


@pytest.mark.parametrize("source", ["query", "open-orders"])
@pytest.mark.parametrize("mismatch", [{"orderId": 999}, {"clientOrderId": "foreign-tp"}, {"origQty": "4"}])
def test_mismatched_protection_observations_cannot_raise_execution_evidence(source, mismatch):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    row = scenario.ordinary["BTCUSDT"][0]
    submission = context.protection_submissions[row["clientOrderId"]]
    original = submission.observation
    scenario.expose("3")

    if source == "query":
        scenario.retire("ordinary", executedQty="2", **mismatch)
        assert not scenario.service.ensure_protection(context)
        scenario.service.monitor_once()
        assert submission.state is ProtectionSubmissionState.UNRESOLVED
    else:
        row.update(status="PARTIALLY_FILLED", executedQty="2", **mismatch)
        assert not scenario.service.ensure_protection(context)

    assert submission.executed == 0
    assert submission.observation == original
    assert len(scenario.writes) == 2
    assert scenario.service._active["BTCUSDT"] is context


def test_unresolved_symbols_keep_independent_reconciliation_budgets():
    scenario = ExchangeScenario()
    first, missing, _ = submit_with_lost_ack(scenario, "ordinary", visible=False)
    del scenario.protection_history[missing.intent.client_id]
    second, recovered, _ = submit_with_lost_ack(scenario, "algo", symbol="ETHUSDT")
    first_cycle = scenario.now[0]
    for elapsed in (0, 5, 10):
        scenario.now[0] = first_cycle + elapsed
        scenario.service.monitor_once()
    assert missing.attempts == 3 and missing.state is ProtectionSubmissionState.UNRESOLVED
    assert recovered.state is ProtectionSubmissionState.PRESENT and scenario.service.ensure_protection(second)
    assert scenario.service._active["BTCUSDT"] is first
    assert [w["type"] for w in scenario.writes if w["symbol"] == "BTCUSDT"] == ["LIMIT"]
    assert [w["type"] for w in scenario.writes if w["symbol"] == "ETHUSDT"] == ["LIMIT", "STOP_MARKET"]


def test_transport_read_retries_stay_inside_one_reconciliation_cycle(monkeypatch):
    scenario = ExchangeScenario()
    context, submission, row = submit_with_lost_ack(scenario, "algo")
    sleeps = []
    monkeypatch.setattr("binance_bot.exchange.time.sleep", sleeps.append)
    scenario.client.futures_get_algo_order.side_effect = [Timeout(), Timeout(), row]
    scenario.service.monitor_once()
    assert scenario.client.futures_get_algo_order.call_count == 3
    assert sleeps == [0.6, 1.2]
    assert submission.state is ProtectionSubmissionState.PRESENT and scenario.service.ensure_protection(context)
    assert len(scenario.writes) == 2


def test_dry_run_does_not_submit_or_reconcile_protection():
    scenario = ExchangeScenario()
    context, pending, _ = submit_with_lost_ack(scenario, "algo")
    scenario.service.config = scenario.service.exchange.config = replace(scenario.service.config, dry_run=True)
    scenario.client.reset_mock()
    scenario.service.monitor_once()
    assert not scenario.service.ensure_protection(context) and not scenario.service.cleanup_if_flat("BTCUSDT")
    assert pending.attempts == 0
    assert scenario.client.mock_calls == []


def test_confirmed_take_profit_fill_requires_flatness_and_resolved_stop_before_release():
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    old_tp = scenario.retire("ordinary", status="FILLED", executedQty="5")
    scenario.expose()
    scenario.client.futures_cancel_algo_order.side_effect = Timeout()
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    tp = context.protection_submissions[old_tp["clientOrderId"]]
    assert tp.state is ProtectionSubmissionState.TERMINAL
    scenario.retire("algo")
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    scenario.now[0] = 5
    assert scenario.service.cleanup_if_flat("BTCUSDT")
    assert len(scenario.writes) == 2
    scenario.client.futures_cancel_order.assert_not_called()
    scenario.client.futures_cancel_algo_order.assert_called_once()
