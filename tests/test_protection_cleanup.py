import asyncio
from dataclasses import replace
from decimal import Decimal
import json
from unittest.mock import Mock, call
from urllib.parse import parse_qs, urlsplit

from binance.client import Client
import pytest
from requests import Response
from requests.exceptions import Timeout

from binance_bot.config import Config
from binance_bot.exchange import BinanceExchange, ExchangeError
from binance_bot.models import ProtectionCancellationState as Cancellation, ProtectionMonitoringState as Monitoring
from .test_entry_ownership import api_error, assert_no_cleanup, position_rows, signal
from .test_protection_ownership import ExchangeScenario


SYMBOL = "BTCUSDT"


class CleanupScenario(ExchangeScenario):
    def __init__(self, dual=False):
        super().__init__(dual)
        self.client.futures_cancel_order.side_effect = self.cancel_ordinary
        self.client.futures_cancel_algo_order.side_effect = self.cancel_algo
        self.context = self.service.execute(signal())
        self.tp, self.sl = self.context.protection_submissions.values()
        self.expose()
        self.client.reset_mock()

    def cancel_ordinary(self, symbol, orderId):
        row, = self.ordinary[symbol]
        assert row["orderId"] == orderId
        self.retire("ordinary", symbol)
        return self.protection_history[row["clientOrderId"]].copy()

    def cancel_algo(self, clientAlgoId):
        symbol, = (symbol for symbol, orders in self.algo.items()
                   if any(row["clientAlgoId"] == clientAlgoId for row in orders))
        row = self.retire("algo", symbol)
        return dict(algoId=row["algoId"], clientAlgoId=clientAlgoId, code="200", msg="success")

    def cleanup(self):
        return self.service.cleanup_if_flat(SYMBOL)


def test_sequential_cleanup_uses_fresh_reads_and_distinct_identities():
    s = CleanupScenario()
    assert s.context.protection_identities.keys() == {("ordinary", 81), ("algo", 81)}
    assert s.cleanup()
    safety_reads = [
        call.futures_get_position_mode(),
        call.futures_position_information(symbol=SYMBOL, version=2),
        call.futures_get_open_orders(symbol=SYMBOL),
        call.futures_get_open_algo_orders(symbol=SYMBOL),
    ]
    assert s.client.mock_calls == [
        *safety_reads,
        call.futures_cancel_order(symbol=SYMBOL, orderId=81),
        call.futures_get_order(symbol=SYMBOL, origClientOrderId=s.tp.intent.client_id),
        *safety_reads,
        call.futures_cancel_algo_order(clientAlgoId=s.sl.intent.client_id),
        call.futures_get_algo_order(clientAlgoId=s.sl.intent.client_id),
        *safety_reads,
    ]
    for submission in (s.tp, s.sl):
        assert submission.cancellation.acknowledged
        assert submission.cancellation.lookup_attempts == 1
        assert submission.cancellation.state is Cancellation.RESOLVED
        assert submission.observation.terminal
    assert SYMBOL not in s.service._active
    s.expose("1")
    assert s.service.execute(signal()) is None


@pytest.mark.parametrize("family", ["ordinary", "algo"])
def test_cancels_single_owned_order_after_other_leg_is_resolved(family):
    s = CleanupScenario()
    s.retire("algo" if family == "ordinary" else "ordinary")
    assert not s.cleanup()
    assert_no_cleanup(s.client)
    assert s.cleanup()
    assert (s.client.futures_cancel_order.call_count, s.client.futures_cancel_algo_order.call_count) == (
        int(family == "ordinary"), int(family == "algo")
    )


@pytest.mark.parametrize("family,id_key,client_key", [
    ("ordinary", "orderId", "clientOrderId"), ("algo", "algoId", "clientAlgoId"),
])
@pytest.mark.parametrize("identity", ["manual", "bfts-compatible", "wrong-exchange-id"])
def test_compatible_looking_or_conflicting_order_blocks_cleanup(family, id_key, client_key, identity):
    s = CleanupScenario()
    row = getattr(s, family)[SYMBOL][0]
    if identity == "wrong-exchange-id":
        row[id_key] += 1
    else:
        row[client_key] = identity
    assert not s.cleanup()
    assert s.context.ownership_conflict
    s.ordinary[SYMBOL].clear()
    s.algo[SYMBOL].clear()
    assert not s.cleanup()
    assert_no_cleanup(s.client)


@pytest.mark.parametrize("family,update", [
    ("ordinary", {"symbol": "ETHUSDT"}), ("algo", {"symbol": "ETHUSDT"}),
    ("ordinary", {"price": "99.00"}), ("algo", {"triggerPrice": "1.00"}),
])
def test_conflicting_symbol_or_protection_intent_prevents_cancel(family, update):
    s = CleanupScenario()
    getattr(s, family)[SYMBOL][0].update(update)
    if "symbol" in update:
        with pytest.raises(ExchangeError):
            s.cleanup()
    else:
        assert not s.cleanup()
        assert s.context.ownership_conflict
    assert_no_cleanup(s.client)


def test_algo_reference_does_not_confer_ownership_of_an_ordinary_order():
    s = CleanupScenario()
    s.ordinary[SYMBOL].append(dict(s.ordinary[SYMBOL][0], orderId=99, clientOrderId="other"))
    s.algo[SYMBOL][0].update(algoStatus="TRIGGERED", actualOrderId="99", triggerTime=1)
    assert not s.cleanup()
    assert s.context.ownership_conflict == "unattributed ordinary order 99"
    assert_no_cleanup(s.client)


@pytest.mark.parametrize("rows", [
    None, [], [{"symbol": SYMBOL, "positionSide": "BOTH", "positionAmt": "NaN"}],
    position_rows() * 2, position_rows() + position_rows(long="1"),
    position_rows(dual=True), position_rows("ETHUSDT"),
])
def test_unknown_or_contradictory_positions_prevent_cancel(rows):
    s = CleanupScenario()
    s.position[SYMBOL] = rows
    with pytest.raises(ExchangeError):
        s.cleanup()
    assert_no_cleanup(s.client)
    assert SYMBOL in s.service._active


@pytest.mark.parametrize("defect", ["mode", "position", "ordinary", "algo"])
def test_unknown_safety_reads_prevent_cancel(defect):
    s = CleanupScenario()
    endpoint = {
        "mode": s.client.futures_get_position_mode,
        "position": s.client.futures_position_information,
        "ordinary": s.client.futures_get_open_orders,
        "algo": s.client.futures_get_open_algo_orders,
    }[defect]
    endpoint.side_effect = api_error(-2013)
    with pytest.raises(ExchangeError):
        s.cleanup()
    assert_no_cleanup(s.client)


@pytest.mark.parametrize("dual,amounts", [(False, ("1", "0")), (True, ("0", "-1"))])
def test_open_position_on_either_leg_prevents_cancel(dual, amounts):
    s = CleanupScenario(dual)
    s.expose(*amounts)
    assert not s.cleanup()
    assert_no_cleanup(s.client)


@pytest.mark.parametrize("change", ["nonflat", "foreign", "mode", "unknown"])
def test_change_between_cancellations_blocks_second_mutation(change):
    s = CleanupScenario()

    def cancel(**args):
        ack = s.cancel_ordinary(**args)
        if change == "nonflat":
            s.expose("1")
        elif change == "foreign":
            s.algo[SYMBOL].append(dict(s.algo[SYMBOL][0], algoId=42, clientAlgoId="foreign"))
        elif change == "mode":
            s.client.futures_get_position_mode.return_value = {"dualSidePosition": True}
        else:
            s.position[SYMBOL] = []
        return ack

    s.client.futures_cancel_order.side_effect = cancel
    assert not s.cleanup()
    assert s.tp.cancellation.acknowledged
    assert s.tp.observation.terminal
    assert s.sl.cancellation is None
    assert bool(s.context.ownership_conflict) == (change != "unknown")
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_not_called()
    assert SYMBOL in s.service._active


@pytest.mark.parametrize("family,updates", [
    ("ordinary", {"symbol": "ETHUSDT"}), ("ordinary", {"clientOrderId": "foreign"}),
    ("ordinary", {"orderId": 1}), ("ordinary", {"status": "NEW"}),
    ("ordinary", {"origQty": "4"}), ("ordinary", {"cumQty": "3"}),
    ("algo", {"algoId": 1}), ("algo", {"clientAlgoId": "foreign"}), ("algo", {"symbol": "ETHUSDT"}),
    ("algo", {"code": "-2011"}), ("algo", {"msg": "denied"}), ("algo", {"actualOrderId": "invalid"}),
    ("algo", {"triggerTime": "invalid"}),
])
def test_invalid_cancel_ack_requires_independent_terminal_read(family, updates):
    s = CleanupScenario()
    if family == "ordinary":
        endpoint, cancel, target = s.client.futures_cancel_order, s.cancel_ordinary, s.tp
    else:
        endpoint, cancel, target = s.client.futures_cancel_algo_order, s.cancel_algo, s.sl
    endpoint.side_effect = lambda **kwargs: dict(cancel(**kwargs), **updates)
    assert s.cleanup()
    endpoint.assert_called_once()
    assert not target.cancellation.acknowledged
    assert target.cancellation.state is Cancellation.RESOLVED
    assert target.cancellation.lookup_attempts == 1


@pytest.mark.parametrize("evidence", [
    {"actualOrderId": "701"}, {"algoStatus": "TRIGGERING"}, {"triggerTime": 1},
    {"actualType": "MARKET"}, {"actualQty": "2"}, {"actualPrice": "99"},
    {"actualOrderId": "701", "triggerTime": "invalid", "code": "invalid"},
])
def test_algo_cancel_response_retains_trigger_evidence_despite_untriggered_query(evidence):
    s = CleanupScenario()
    s.client.futures_cancel_algo_order.side_effect = lambda **args: dict(s.cancel_algo(**args), **evidence)
    assert not s.cleanup()
    assert s.tp.cancellation.state is Cancellation.RESOLVED
    assert not s.sl.cancellation.acknowledged
    assert s.sl.trigger_observed and s.sl.cancellation.state is Cancellation.UNRESOLVED
    s.client.futures_get_algo_order.assert_called_once_with(clientAlgoId=s.sl.intent.client_id)

    for now in (4, 5, 9, 10, 20):
        s.now[0] = now
        s.service.monitor_once()
    assert s.sl.cancellation.lookup_attempts == s.client.futures_get_algo_order.call_count == 3
    assert s.sl.cancellation.state is Cancellation.OPERATOR_REQUIRED
    assert s.sl.trigger_observed and s.service._active[SYMBOL] is s.context
    assert sum("automatic cancellation reconciliation exhausted" in alert for alert in s.alerts) == 1
    s.client.futures_cancel_algo_order.assert_called_once()
    s.client.futures_cancel_order.assert_called_once()


def test_ordinary_cancel_response_retains_execution_despite_decreasing_query():
    s = CleanupScenario()

    def cancel(**args):
        return dict(s.cancel_ordinary(**args), status="PARTIALLY_FILLED", executedQty="2", cumQty="2")

    s.client.futures_cancel_order.side_effect = cancel
    assert not s.cleanup()
    assert not s.tp.cancellation.acknowledged
    assert s.tp.executed == Decimal("2") and s.tp.cancellation.state is Cancellation.UNRESOLVED
    s.client.futures_get_order.assert_called_once_with(symbol=SYMBOL, origClientOrderId=s.tp.intent.client_id)
    s.client.futures_cancel_algo_order.assert_not_called()
    assert s.service._active[SYMBOL] is s.context

    s.protection_history[s.tp.intent.client_id]["executedQty"] = "2"
    s.now[0] = 4
    assert not s.cleanup()
    s.now[0] = 5
    assert s.cleanup()
    assert s.tp.executed == Decimal("2") and s.tp.cancellation.state is Cancellation.RESOLVED
    assert s.tp.cancellation.lookup_attempts == 2
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_called_once()


def test_ordinary_cancel_response_terminal_status_conflicts_with_different_terminal_query():
    s = CleanupScenario()

    def cancel(**args):
        result = s.cancel_ordinary(**args)
        s.protection_history[s.tp.intent.client_id]["executedQty"] = "2"
        return dict(result, status="EXPIRED", executedQty="2")

    s.client.futures_cancel_order.side_effect = cancel
    assert not s.cleanup()
    assert not s.tp.cancellation.acknowledged
    assert s.tp.observation.status == "EXPIRED" and s.tp.executed == Decimal("2")
    assert s.tp.cancellation.state is Cancellation.UNRESOLVED
    assert s.service._active[SYMBOL] is s.context
    s.client.futures_cancel_algo_order.assert_not_called()

    s.protection_history[s.tp.intent.client_id]["status"] = "EXPIRED"
    s.now[0] = 5
    assert s.cleanup()
    s.client.futures_cancel_order.assert_called_once()


@pytest.mark.parametrize("family, mismatch", [
    ("ordinary", {"orderId": 99}), ("ordinary", {"clientOrderId": "foreign"}),
    ("ordinary", {"origClientOrderId": "foreign"}), ("ordinary", {"symbol": "ETHUSDT"}),
    ("ordinary", {"price": "1"}), ("ordinary", {"cumQty": "1"}),
    ("algo", {"algoId": 99}), ("algo", {"clientAlgoId": "foreign"}),
    ("algo", {"symbol": "ETHUSDT"}), ("algo", {"triggerPrice": "1"}),
    ("algo", {"closePosition": False}), ("algo", {"orderId": 81}),
])
def test_cancel_response_discards_unattributable_or_contradictory_evidence(family, mismatch):
    s = CleanupScenario()
    if family == "ordinary":
        def cancel(**args):
            response = dict(s.cancel_ordinary(**args), status="PARTIALLY_FILLED", executedQty="2", cumQty="2")
            return dict(response, **mismatch)

        s.client.futures_cancel_order.side_effect = cancel
        submission = s.tp
    else:
        def cancel(**args):
            response = dict(s.cancel_algo(**args), actualOrderId="701")
            return dict(response, **mismatch)

        s.client.futures_cancel_algo_order.side_effect = cancel
        submission = s.sl
    assert s.cleanup()
    assert not submission.cancellation.acknowledged
    assert submission.executed == 0 and not submission.trigger_observed
    assert submission.cancellation.state is Cancellation.RESOLVED
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_called_once()


@pytest.mark.parametrize("failure", [Timeout(), api_error(-2011), None])
def test_partial_cleanup_survives_ambiguous_stop_cancel_and_monitor_passes(failure):
    s = CleanupScenario()
    endpoint = s.client.futures_cancel_algo_order
    endpoint.side_effect = failure
    endpoint.return_value = None
    assert not s.cleanup()
    assert s.tp.cancellation.state is Cancellation.RESOLVED
    assert s.sl.cancellation.state is Cancellation.UNRESOLVED
    assert not s.sl.cancellation.acknowledged
    assert len(s.writes) == 2
    s.client.futures_get_algo_order.assert_called_once_with(clientAlgoId=s.sl.intent.client_id)
    s.now[0] = 4
    s.service.monitor_once()
    s.retire("algo")
    assert not s.cleanup()
    s.now[0] = 5
    s.service.monitor_once()
    assert s.sl.cancellation.state is Cancellation.RESOLVED and s.sl.cancellation.lookup_attempts == 2
    assert s.tp.cancellation.lookup_attempts == 1
    endpoint.assert_called_once()
    s.client.futures_cancel_order.assert_called_once()
    assert not s.service._active


@pytest.mark.parametrize("acknowledge", [False, True])
def test_empty_listing_and_not_found_do_not_resolve_or_reset_budget(monkeypatch, acknowledge):
    s = CleanupScenario()
    sleeps = []
    monkeypatch.setattr("binance_bot.exchange.time.sleep", sleeps.append)

    def lose_order(**kwargs):
        ack = s.cancel_ordinary(**kwargs)
        del s.protection_history[s.tp.intent.client_id]
        if acknowledge:
            return ack
        raise Timeout()

    s.client.futures_cancel_order.side_effect = lose_order
    assert not s.cleanup()
    assert not sleeps
    for now, count in [(4, 1), (5, 2), (9, 2), (10, 3), (20, 3), (600, 3)]:
        s.now[0] = now
        s.service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
        assert s.service.wake.is_set()
        s.service.wake.clear()
        s.service.monitor_once()
        assert not s.cleanup()
        assert s.client.futures_get_order.call_count == count
    assert s.tp.cancellation.state is Cancellation.OPERATOR_REQUIRED
    assert s.tp.cancellation.acknowledged is acknowledge
    assert sum("automatic cancellation reconciliation exhausted" in alert for alert in s.alerts) == 1
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_not_called()
    assert SYMBOL in s.service._active and len(s.writes) == 2


def test_read_retries_stay_inside_a_cycle_and_cooldown_starts_at_completion(monkeypatch):
    s = CleanupScenario()
    s.client.futures_cancel_order.side_effect = Timeout()
    s.client.futures_get_order.side_effect = Timeout()
    sleeps = []

    def transport_delay(seconds):
        sleeps.append(seconds)
        s.now[0] += 1

    monkeypatch.setattr("binance_bot.exchange.time.sleep", transport_delay)
    assert not s.cleanup()
    cancellation = s.tp.cancellation
    assert cancellation.lookup_attempts == 1 and cancellation.next_lookup_at == 7
    assert s.client.futures_get_order.call_count == 3
    assert sleeps == [0.6, 1.2]
    s.now[0] = 6
    assert not s.cleanup()
    assert s.client.futures_get_order.call_count == 3


def test_cancel_ack_with_open_row_retains_reservation_and_validated_execution():
    s = CleanupScenario()
    row = s.ordinary[SYMBOL][0]

    def lingering(**kwargs):
        ack = s.cancel_ordinary(**kwargs)
        s.ordinary[SYMBOL].append(dict(row, status="PARTIALLY_FILLED", executedQty="2"))
        return ack

    s.client.futures_cancel_order.side_effect = lingering
    assert not s.cleanup()
    assert s.tp.cancellation.acknowledged and s.tp.cancellation.state is Cancellation.UNRESOLVED
    assert s.tp.executed == 2
    assert s.tp.observation.terminal and s.tp.observation.executed == 0
    s.ordinary[SYMBOL].clear()
    s.now[0] = 5
    assert not s.cleanup()
    assert s.tp.executed == 2 and s.tp.cancellation.state is Cancellation.UNRESOLVED
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_not_called()


def test_additional_execution_after_cancel_request_is_retained_and_reconciled():
    s = CleanupScenario()

    def cancel(**kwargs):
        ack = s.cancel_ordinary(**kwargs)
        s.protection_history[s.tp.intent.client_id]["executedQty"] = "2"
        return ack

    s.client.futures_cancel_order.side_effect = cancel
    assert s.cleanup()
    assert s.tp.cancellation.acknowledged
    assert s.tp.observation.executed == s.tp.executed == Decimal("2")


@pytest.mark.parametrize("query", [
    {"status": "FILLED", "executedQty": "5.000"}, {"executedQty": "1"},
])
def test_contradictory_terminal_status_or_decreasing_execution_cannot_resolve(query):
    s = CleanupScenario()

    def cancel(**kwargs):
        ack = dict(s.cancel_ordinary(**kwargs), executedQty="2")
        s.protection_history[s.tp.intent.client_id].update(query)
        return ack

    s.client.futures_cancel_order.side_effect = cancel
    assert not s.cleanup()
    assert s.tp.cancellation.acknowledged and s.tp.cancellation.state is Cancellation.UNRESOLVED
    assert s.tp.executed == max(Decimal(query["executedQty"]), Decimal(2))
    s.client.futures_cancel_algo_order.assert_not_called()


@pytest.mark.parametrize("status", ["TRIGGERING", "TRIGGERED", "FINISHED", "CANCELED"])
def test_algo_trigger_evidence_is_sticky_and_blocks_resolution(status):
    s = CleanupScenario()

    def cancel(**kwargs):
        ack = s.cancel_algo(**kwargs)
        s.protection_history[s.sl.intent.client_id].update(algoStatus=status, actualOrderId="81", triggerTime=1)
        return ack

    s.client.futures_cancel_algo_order.side_effect = cancel
    assert not s.cleanup()
    assert s.tp.cancellation.state is Cancellation.RESOLVED
    assert s.sl.trigger_observed and s.sl.cancellation.state is Cancellation.UNRESOLVED
    s.protection_history[s.sl.intent.client_id].update(algoStatus="CANCELED", actualOrderId="", triggerTime=0)
    s.now[0] = 5
    assert not s.cleanup()
    assert s.sl.trigger_observed and s.sl.cancellation.lookup_attempts == 2
    assert SYMBOL in s.service._active


@pytest.mark.parametrize("updates", [
    {"symbol": "ETHUSDT"}, {"clientOrderId": "foreign"}, {"orderId": 3}, {"price": "1.00"},
])
def test_targeted_terminal_query_must_match_original_identity_and_intent(updates):
    s = CleanupScenario()

    def cancel(**kwargs):
        ack = s.cancel_ordinary(**kwargs)
        s.protection_history[s.tp.intent.client_id].update(updates)
        return ack

    s.client.futures_cancel_order.side_effect = cancel
    assert not s.cleanup()
    assert s.tp.cancellation.acknowledged and s.tp.cancellation.state is Cancellation.UNRESOLVED
    assert not s.tp.observation.terminal
    s.client.futures_cancel_algo_order.assert_not_called()


@pytest.mark.parametrize("expiry", [None, Monitoring.EXPIRED_VERIFIED, Monitoring.OPERATOR_HANDOFF])
def test_cleanup_is_independent_of_repair_deadline_and_preserves_handoff(expiry):
    s = CleanupScenario()
    if expiry is not None:
        s.now[0] = s.context.protection_until
        if expiry is Monitoring.OPERATOR_HANDOFF:
            s.context.latest_protection_coverage = None
        assert not s.service.ensure_protection(s.context)
        assert s.context.protection_expiry is expiry
    s.service.monitor_once()
    assert s.context.protection_expiry is expiry
    assert s.context.protection_until == 600 and len(s.writes) == 2
    assert not s.service._active
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_called_once()


def test_unexpected_write_error_propagates_after_targeted_read_and_keeps_progress():
    s = CleanupScenario()

    def fail(**kwargs):
        assert s.tp.cancellation.state is Cancellation.RESOLVED
        assert s.sl.cancellation.state is Cancellation.ATTEMPTED
        s.cancel_algo(**kwargs)
        raise TypeError("synthetic programming error")

    s.client.futures_cancel_algo_order.side_effect = fail
    with pytest.raises(TypeError, match="synthetic programming error"):
        s.cleanup()
    assert s.sl.cancellation.state is Cancellation.RESOLVED and not s.sl.cancellation.acknowledged
    assert s.service._active[SYMBOL] is s.context
    assert s.cleanup()
    s.client.futures_get_algo_order.assert_called_once()
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_called_once()


def test_unexpected_targeted_read_error_preserves_attempt_and_cooldown():
    s = CleanupScenario()
    s.client.futures_get_order.side_effect = TypeError("synthetic query error")
    with pytest.raises(TypeError, match="synthetic query error"):
        s.cleanup()
    assert s.tp.cancellation.acknowledged
    assert s.tp.cancellation.state is Cancellation.UNRESOLVED
    assert s.tp.cancellation.lookup_attempts == 1 and s.tp.cancellation.next_lookup_at == 5
    assert not s.cleanup()
    s.client.futures_get_order.assert_called_once()
    s.client.futures_get_order.side_effect = s.query_order
    s.now[0] = 5
    assert s.cleanup()
    s.client.futures_cancel_order.assert_called_once()
    s.client.futures_cancel_algo_order.assert_called_once()


def test_independent_symbols_can_clean_up_equal_order_ids():
    s = CleanupScenario()
    other = s.service.execute(signal(symbol="ETHUSDT"))
    s.expose(symbol="ETHUSDT")
    s.client.futures_cancel_order.side_effect = (
        lambda **args: s.cancel_ordinary(**args) if args["symbol"] == "ETHUSDT" else None
    )
    s.service.monitor_once()
    assert s.service._active == {SYMBOL: s.context}
    assert all(sub.cancellation.state is Cancellation.RESOLVED for sub in other.protection_submissions.values())
    assert s.tp.cancellation.state is Cancellation.UNRESOLVED and s.sl.cancellation is None


def test_cleanup_and_cancel_adapter_both_respect_dry_run():
    s = CleanupScenario()
    s.service.config = replace(s.service.config, dry_run=True)
    s.service.exchange.config = s.service.config
    assert not s.cleanup()
    for submission in (s.tp, s.sl):
        with pytest.raises(ExchangeError, match="DRY_RUN"):
            s.service.exchange.cancel_protection(submission.intent, submission.observation.identity)
        assert submission.cancellation is None
    assert_no_cleanup(s.client)


def test_pinned_sdk_routes_cancellation_and_targeted_reads_without_network():
    s = CleanupScenario()
    tp, sl = s.tp, s.sl
    tp_response = dict(s.protection_history[tp.intent.client_id], status="CANCELED", cumQty="0")
    sl_response = dict(s.protection_history[sl.intent.client_id], algoStatus="CANCELED")
    sl_ack = dict(algoId=81, clientAlgoId=sl.intent.client_id, code="200", msg="success")

    def response(payload):
        result = Response()
        result.status_code = 200
        result._content = json.dumps(payload).encode("utf-8")
        return result

    async def intercept():
        client = Client("synthetic-api-key", "synthetic-secret", ping=False, testnet=True)
        try:
            delete = client.session.delete = Mock(side_effect=[response(tp_response), response(sl_ack)])
            get = client.session.get = Mock(side_effect=[response(tp_response), response(sl_response)])
            adapter = BinanceExchange(client, Config(dry_run=False))
            ordinary_response = adapter.cancel_protection(tp.intent, tp.observation.identity)
            assert ordinary_response.acknowledged and ordinary_response.ordinary_observation.terminal
            assert adapter.protection_order(tp.intent).terminal
            algo_response = adapter.cancel_protection(sl.intent, sl.observation.identity)
            assert algo_response.acknowledged and algo_response.ordinary_observation is None
            assert adapter.protection_order(sl.intent).terminal

            def routed(endpoint, *, query):
                seen = []
                for args, kwargs in endpoint.call_args_list:
                    params = ({key: values[0] for key, values in parse_qs(kwargs["params"]).items()}
                              if query else dict(kwargs["data"]))
                    assert params.pop("signature")
                    assert int(params.pop("timestamp")) > 0
                    params.pop("recvWindow", None)
                    seen.append((urlsplit(args[0]).path, params))
                return seen

            assert routed(delete, query=False) == [
                ("/fapi/v1/order", {"symbol": SYMBOL, "orderId": "81"}),
                ("/fapi/v1/algoOrder", {"clientAlgoId": sl.intent.client_id}),
            ]
            assert routed(get, query=True) == [
                ("/fapi/v1/order", {"symbol": SYMBOL, "origClientOrderId": tp.intent.client_id}),
                ("/fapi/v1/algoOrder", {"clientAlgoId": sl.intent.client_id}),
            ]
        finally:
            client.close_connection()

    asyncio.run(intercept())
