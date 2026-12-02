from decimal import Decimal

import pytest
from requests.exceptions import Timeout

from .test_entry_ownership import api_error, assert_no_cleanup, entry_setup, position_rows, signal, snapshot
from .fakes import protection_response


class ExchangeScenario:
    def __init__(self, dual=False):
        self.service, self.client, self.now, self.alerts = entry_setup(dual=dual)
        self.dual = dual
        self.position = {}
        self.ordinary = {}
        self.algo = {}
        self.entries = {}
        self.protection_history = {}
        self.writes = []
        self.after_entry = {}
        self.on_protection = None
        self.client.futures_position_information.side_effect = (
            lambda symbol, version: self.position.get(symbol, position_rows(symbol, dual=dual))
        )
        self.client.futures_get_open_orders.side_effect = lambda symbol: self.ordinary.setdefault(symbol, [])
        self.client.futures_get_open_algo_orders.side_effect = lambda symbol: self.algo.setdefault(symbol, [])
        self.client.futures_get_order.side_effect = self.query_order
        self.client.futures_get_algo_order.side_effect = self.query_protection
        self.client.futures_create_order.side_effect = self.create

    def expose(self, long="0", short="0", *, symbol="BTCUSDT"):
        self.position[symbol] = position_rows(symbol, dual=self.dual, long=long, short=short)

    def query_order(self, symbol, **identity):
        if "orderId" in identity:
            return self.entries[symbol]
        return self.query_protection(identity["origClientOrderId"])

    def query_protection(self, clientAlgoId):
        if clientAlgoId not in self.protection_history:
            raise api_error(-2013)
        return self.protection_history[clientAlgoId].copy()

    def retire(self, family, symbol="BTCUSDT", **updates):
        row = getattr(self, family)[symbol].pop(0)
        key, status = ("clientOrderId", "status") if family == "ordinary" else ("clientAlgoId", "algoStatus")
        self.protection_history[row[key]] = dict(row, **{status: "CANCELED"})
        self.protection_history[row[key]].update(updates)
        return row

    def create(self, **args):
        symbol = args["symbol"]
        if args["type"] == "MARKET":
            self.entries[symbol] = snapshot(args, status="FILLED")
            default = (args["quantity"], "0") if args["side"] == "BUY" else ("0", "-" + args["quantity"])
            self.expose(*self.after_entry.get(symbol, default), symbol=symbol)
            return self.entries[symbol]
        self.writes.append(args)
        if self.on_protection is not None:
            self.on_protection(args)
        # Equal numeric IDs are deliberate across families and symbols.
        family = "ordinary" if args["type"] == "LIMIT" else "algo"
        order_id = 80 + sum(write["symbol"] == symbol and write["type"] == args["type"] for write in self.writes)
        response = protection_response(args, order_id)
        self.protection_history[args.get("newClientOrderId") or args["clientAlgoId"]] = response.copy()
        orders = self.ordinary if family == "ordinary" else self.algo
        orders[symbol].append(response)
        return response


@pytest.mark.parametrize("dual,side", [(False, "long"), (True, "short")])
def test_initial_and_monitor_protection_use_remaining_exposure(dual, side):
    exchange = ExchangeScenario(dual)
    exchange.after_entry["BTCUSDT"] = ("4", "0") if side == "long" else ("0", "-4")
    context = exchange.service.execute(signal(side))
    assert context.observed_quantity == context.filled == 5
    assert context.remaining_exposure == 4
    assert exchange.writes[0]["quantity"] == "4.000"
    assert exchange.writes[1]["closePosition"] is True
    assert set(context.protection_identities) == {("ordinary", 81), ("algo", 81)}

    reduced = ("2", "0") if side == "long" else ("0", "-2")
    exchange.expose(*reduced)
    exchange.retire("ordinary")
    exchange.service.monitor_once()
    exchange.service.monitor_once()
    assert context.remaining_exposure == 2
    assert context.filled == context.observed_quantity == 5
    assert len(exchange.writes) == 3
    repair = exchange.writes[-1]
    assert repair["type"] == "LIMIT" and repair["quantity"] == "2.000"
    assert repair.get("positionSide", "BOTH") == context.intent.position_side
    assert not context.ownership_conflict

    exchange.expose()
    exchange.retire("algo")
    exchange.retire("ordinary")
    assert not exchange.service.cleanup_if_flat("BTCUSDT")
    assert exchange.service.cleanup_if_flat("BTCUSDT")
    assert not exchange.service._active
    assert_no_cleanup(exchange.client)


@pytest.mark.parametrize("dual,amounts,reason", [
    (False, ("7", "0"), "exposure exceeds verified entry fill"),
    (False, ("0", "-1"), "unexpected opposite-side exposure"),
    (True, ("5", "-1"), "unexpected opposite-side exposure"),
])
def test_initial_protection_blocks_conflicting_exposure(dual, amounts, reason):
    exchange = ExchangeScenario(dual)
    exchange.after_entry["BTCUSDT"] = amounts
    context = exchange.service.execute(signal())
    assert context.ownership_conflict == reason
    assert context.order_id == 42 and context.observed_quantity == 5
    assert not exchange.writes and not context.protection_identities
    assert_no_cleanup(exchange.client)


def test_monitor_stops_after_reduction_and_rebound_even_if_same_symbol_looks_clear():
    exchange = ExchangeScenario()
    context = exchange.service.execute(signal())
    exchange.expose("2")
    exchange.service.monitor_once()
    exchange.expose("3")
    exchange.algo["BTCUSDT"].clear()
    exchange.service.monitor_once()

    assert context.ownership_conflict == "exposure increased after an observed reduction"
    assert context.remaining_exposure == 2 and context.observed_quantity == 5
    assert len(exchange.writes) == 2
    exchange.expose()
    exchange.ordinary["BTCUSDT"].clear()
    assert not exchange.service.cleanup_if_flat("BTCUSDT")
    assert exchange.service.execute(signal()) is None
    assert exchange.service.execute(signal("short")) is None
    exchange.service.monitor_once()
    assert exchange.service._active == {"BTCUSDT": context}
    escalations = [alert for alert in exchange.alerts if "Ownership conflict" in alert]
    assert len(escalations) == 1 and "operator reconciliation required" in escalations[0]
    assert context.intent.client_order_id in escalations[0]
    assert_no_cleanup(exchange.client)


def test_position_mode_is_refreshed_between_tp_and_close_position_stop():
    exchange = ExchangeScenario()

    def change_mode(args):
        assert args["type"] == "LIMIT"
        exchange.client.futures_get_position_mode.return_value = {"dualSidePosition": True}

    exchange.on_protection = change_mode
    context = exchange.service.execute(signal())
    assert context.ownership_conflict == "position mode differs from entry intent"
    assert set(context.protection_identities) == {("ordinary", 81)}
    assert [write["type"] for write in exchange.writes] == ["LIMIT"]


@pytest.mark.parametrize("rows", [[], position_rows(dual=True), position_rows(long="NaN")])
def test_unknown_or_contradictory_position_cannot_authorize_repair(rows):
    exchange = ExchangeScenario()
    context = exchange.service.execute(signal())
    exchange.algo["BTCUSDT"].clear()
    exchange.position["BTCUSDT"] = rows
    exchange.service.monitor_once()
    assert len(exchange.writes) == 2
    assert context.remaining_exposure == 5 and context.ownership_conflict is None
    assert exchange.service._active == {"BTCUSDT": context}
    assert any("Monitor state unknown" in alert for alert in exchange.alerts)


def test_valid_position_reduction_survives_an_unavailable_order_snapshot():
    exchange = ExchangeScenario()
    context = exchange.service.execute(signal())
    exchange.expose("2")
    exchange.client.futures_get_open_orders.side_effect = lambda symbol: None
    exchange.service.monitor_once()
    assert context.remaining_exposure == 2 and context.ownership_conflict is None

    exchange.client.futures_get_open_orders.side_effect = exchange.ordinary.__getitem__
    exchange.expose("3")
    exchange.service.monitor_once()
    assert context.ownership_conflict == "exposure increased after an observed reduction"
    assert len(exchange.writes) == 2


@pytest.mark.parametrize("foreign_family", ["ordinary", "algo"])
def test_matching_order_with_unattributed_client_identity_blocks_repair(foreign_family):
    exchange = ExchangeScenario()
    context = exchange.service.execute(signal())
    original = context.protection_identities[(foreign_family, 81)]
    if foreign_family == "ordinary":
        exchange.ordinary["BTCUSDT"][0]["clientOrderId"] = "manual-tp"
        exchange.algo["BTCUSDT"].clear()
    else:
        # A numeric or actual-order link never substitutes for an algo client identity.
        exchange.algo["BTCUSDT"][0].update(clientAlgoId="manual-sl", actualOrderId="81")
        exchange.ordinary["BTCUSDT"].clear()
    exchange.service.monitor_once()
    assert context.ownership_conflict == f"unattributed {foreign_family} order 81"
    assert context.protection_identities[(foreign_family, 81)] == original
    assert len(exchange.writes) == 2
    assert_no_cleanup(exchange.client)


def test_acknowledged_tp_survives_ambiguous_stop_and_unattributed_stop_is_never_adopted():
    exchange = ExchangeScenario()

    def lose_stop_ack(args):
        if args["type"] == "STOP_MARKET":
            exchange.algo["BTCUSDT"].append(protection_response(args, 81, "unacknowledged-sl"))
            raise Timeout()

    exchange.on_protection = lose_stop_ack
    context = exchange.service.execute(signal())
    assert context.terminal_fill_ready and context.observed_quantity == 5
    assert set(context.protection_identities) == {("ordinary", 81)}
    assert context.ownership_conflict == "unattributed algo order 81"
    assert [write["type"] for write in exchange.writes] == ["LIMIT", "STOP_MARKET"]
    assert_no_cleanup(exchange.client)


def test_acknowledged_id_with_contradictory_position_side_blocks_repair():
    exchange = ExchangeScenario(dual=True)
    context = exchange.service.execute(signal())
    exchange.algo["BTCUSDT"].clear()
    exchange.ordinary["BTCUSDT"][0]["positionSide"] = "BOTH"
    exchange.service.monitor_once()
    assert context.ownership_conflict == "ordinary order 81 contradicts protection intent"
    assert len(exchange.writes) == 2


@pytest.mark.parametrize("amount", ["2", "6"])
def test_stop_quantity_fallback_rechecks_attribution_after_explicit_rejection(amount):
    exchange = ExchangeScenario()

    def reject_close_position(args):
        if args.get("closePosition"):
            exchange.expose(amount)
            raise api_error(-4136)

    exchange.on_protection = reject_close_position
    context = exchange.service.execute(signal())
    if amount == "2":
        assert not context.ownership_conflict and context.remaining_exposure == Decimal("2")
        assert len(exchange.writes) == 3 and exchange.writes[-1]["quantity"] == "2.000"
    else:
        assert len(exchange.writes) == 2
        assert context.ownership_conflict == "exposure exceeds verified entry fill"
        assert set(context.protection_identities) == {("ordinary", 81)}


def test_expired_protection_monitor_detects_release_conflict_and_repairs_other_symbol():
    exchange = ExchangeScenario()
    first = exchange.service.execute(signal())
    exchange.now[0] = 601
    second = exchange.service.execute(signal(symbol="ETHUSDT"))
    exchange.expose("6")
    exchange.retire("algo", "ETHUSDT")
    exchange.service.monitor_once()
    exchange.service.monitor_once()
    assert first.order_id == second.order_id == 42
    assert first.ownership_conflict == "exposure exceeds verified entry fill"
    assert second.ownership_conflict is None
    assert len(exchange.writes) == 5
    assert exchange.writes[-1]["symbol"] == "ETHUSDT" and exchange.writes[-1]["closePosition"] is True
    assert_no_cleanup(exchange.client)
