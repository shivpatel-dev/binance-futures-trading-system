from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import re
from threading import Event
from unittest.mock import Mock, call

from binance.exceptions import BinanceAPIException
import pytest
from requests.exceptions import Timeout

from binance_bot.exchange import ExchangeError
from binance_bot.models import EntryState
from binance_bot.signal_parser import parse_signal
from binance_bot.trading import TradingService
from .test_exchange import adapter


def entry_setup(*, dual=False):
    now, alerts = [0], []
    exchange, client = adapter(dual=dual, clock=lambda: now[0])
    metadata = client.futures_exchange_info.return_value["symbols"]
    metadata.append(dict(metadata[0], symbol="ETHUSDT"))
    client.futures_mark_price.side_effect = lambda symbol: dict(symbol=symbol, markPrice="100")
    client.futures_change_leverage.side_effect = lambda **args: args
    client.futures_position_information.side_effect = lambda symbol, version: position_rows(symbol, dual=dual)

    def wait(seconds):
        now[0] += seconds

    service = TradingService(replace(exchange.config, order_lifetime_sec=2), exchange, alerts.append,
                             clock=lambda: now[0], wait=wait)
    return service, client, now, alerts


def position_rows(symbol="BTCUSDT", *, dual=False, long="0", short="0"):
    if dual:
        return [dict(symbol=symbol, positionSide="LONG", positionAmt=long),
                dict(symbol=symbol, positionSide="SHORT", positionAmt=short)]
    return [dict(symbol=symbol, positionSide="BOTH", positionAmt=long if short == "0" else short)]


def signal(side="long", symbol="BTCUSDT"):
    return parse_signal(f"{side} {symbol} entry CMP")


def api_error(code, status=400):
    return BinanceAPIException(Mock(), status, json.dumps({"code": code, "msg": "synthetic-private-value"}))


def snapshot(args, *, status="NEW"):
    quantity = args["quantity"]
    filled = status == "FILLED"
    return dict(symbol=args["symbol"], orderId=42, clientOrderId=args["newClientOrderId"],
                side=args["side"], positionSide=args.get("positionSide", "BOTH"), type="MARKET", origType="MARKET",
                reduceOnly=False, closePosition=False, origQty=quantity, status=status,
                executedQty=quantity if filled else "0", avgPrice="100" if filled else "0", cumQuote="0")


def assert_no_cleanup(client):
    client.futures_cancel_order.assert_not_called()
    client.futures_cancel_algo_order.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()
    client.futures_cancel_all_algo_open_orders.assert_not_called()


def test_accepted_entry_with_lost_acknowledgement_reconciles_same_intent():
    service, client, _, alerts = entry_setup()
    submitted, release, next_signal = Event(), Event(), Event()
    accepted = {}
    symbol_lock = service._symbol_lock("BTCUSDT")

    def lose_ack(**args):
        context = service._active["BTCUSDT"]
        assert context.order_id is None and context.entry_state == EntryState.UNCERTAIN
        assert context.intent.signal == signal()
        assert context.intent.quantity == args["quantity"]
        assert context.intent.client_order_id == args["newClientOrderId"]
        assert re.fullmatch(r"bfts[0-9a-f]{32}", args["newClientOrderId"])
        accepted.update(snapshot(args, status="FILLED"))
        submitted.set()
        assert release.wait(5)
        raise Timeout()

    def overlap():
        acquired = symbol_lock.acquire(blocking=False)
        if acquired:
            symbol_lock.release()
        next_signal.set()
        assert not acquired
        return service.execute(signal("short"))

    client.futures_create_order.side_effect = lose_ack
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(service.execute, signal())
        try:
            assert submitted.wait(5)
            second = pool.submit(overlap)
            assert next_signal.wait(5)
        finally:
            release.set()
        context = first.result(timeout=5)
        assert second.result(timeout=5) is None
    assert not context.filled and context.order_id is None
    assert service.execute(signal()) is None
    assert service.wake.is_set()

    client.futures_get_order.return_value = accepted
    client.futures_position_information.side_effect = None
    client.futures_position_information.return_value = position_rows(long="5")
    client.futures_get_open_orders.return_value = [
        dict(symbol="BTCUSDT", orderId=7, clientOrderId="manual-tp", side="SELL", positionSide="BOTH",
             type="LIMIT", price="101")]
    client.futures_get_open_algo_orders.return_value = [
        dict(symbol="BTCUSDT", algoId=8, clientAlgoId="manual-sl", side="SELL", positionSide="BOTH",
             orderType="STOP_MARKET", triggerPrice="99")]
    service.monitor_once()
    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert context.order_id == 42 and context.entry_state == EntryState.CONFIRMED
    assert context.filled == 5 and context.average == 100
    assert context.ownership_conflict == "unattributed ordinary order 7"
    assert any("Filled qty=" in alert for alert in alerts)
    assert service.execute(signal("short")) is None
    client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=accepted["clientOrderId"])
    client.futures_create_order.assert_called_once()
    client.futures_change_leverage.assert_called_once()
    assert_no_cleanup(client)


@pytest.mark.parametrize("dual,side,position_side", [(False, "long", "BOTH"), (True, "short", "SHORT")])
def test_independent_symbols_keep_equal_exchange_ids_while_first_is_unresolved(dual, side, position_side):
    service, client, _, _ = entry_setup(dual=dual)
    accepted = {}

    def create(**args):
        assert args.get("positionSide", "BOTH") == position_side
        accepted[args["symbol"]] = snapshot(args)
        if args["symbol"] == "BTCUSDT":
            raise Timeout()
        return accepted[args["symbol"]]

    client.futures_create_order.side_effect = create
    client.futures_get_order.side_effect = lambda symbol, **identity: accepted[symbol]
    first = service.execute(signal(side))
    second = service.execute(signal(side, "ETHUSDT"))
    assert first.entry_state == EntryState.UNCERTAIN and second.entry_state == EntryState.CONFIRMED
    service.monitor_once()

    assert service._active == {"BTCUSDT": first, "ETHUSDT": second}
    assert first.order_id == second.order_id == 42
    assert first.intent.client_order_id != second.intent.client_order_id
    assert service.execute(signal("long" if side == "short" else "short")) is None
    assert client.futures_create_order.call_count == 2
    assert call(symbol="ETHUSDT", orderId=42) in client.futures_get_order.call_args_list
    assert call(symbol="BTCUSDT", origClientOrderId=first.intent.client_order_id) in client.futures_get_order.call_args_list
    assert_no_cleanup(client)


@pytest.mark.parametrize("changes", [{"clientOrderId": "foreign"}, {"orderId": 43}])
def test_bound_entry_rejects_id_mismatch_on_later_fill_lookup(changes):
    service, client, _, _ = entry_setup()
    client.futures_create_order.side_effect = lambda **args: snapshot(args)

    def wrong_order(**identity):
        request = client.futures_create_order.call_args.kwargs
        return dict(snapshot(request, status="FILLED"), **changes)

    client.futures_get_order.side_effect = wrong_order
    context = service.execute(signal())
    service.monitor_once()

    assert context.entry_state == EntryState.CONFIRMED and context.order_id == 42 and context.filled == 0
    assert service._active == {"BTCUSDT": context}
    assert client.futures_get_order.call_args_list == [call(symbol="BTCUSDT", orderId=42)] * 3
    client.futures_create_order.assert_called_once()
    assert_no_cleanup(client)


@pytest.mark.parametrize("changes", [None, {}, {"symbol": "ETHUSDT"}, {"orderId": True}, {"orderId": 0},
    {"clientOrderId": None}, {"clientOrderId": "foreign"}, {"origQty": "50"}, {"side": "SELL"},
    {"positionSide": "LONG"}, {"type": "LIMIT"}, {"origType": "STOP_MARKET"}, {"closePosition": True},
    {"reduceOnly": True}, {"status": "FILLED", "executedQty": "0"}, {"executedQty": "NaN"}])
def test_invalid_acknowledgement_and_client_lookup_retain_uncertainty(changes):
    service, client, _, _ = entry_setup()
    invalid = []

    def create(**args):
        response = dict(snapshot(args), **changes) if changes else changes
        invalid.append(response)
        return response

    client.futures_create_order.side_effect = create
    context = service.execute(signal())
    client.futures_get_order.return_value = invalid[0]
    service.monitor_once()

    assert context.entry_state == EntryState.UNCERTAIN and context.order_id is None
    assert service._active == {"BTCUSDT": context}
    assert not service.cleanup_if_flat("BTCUSDT")
    client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=context.intent.client_order_id)
    client.futures_create_order.assert_called_once()
    assert_no_cleanup(client)


def test_order_not_found_and_exhausted_reads_escalate_without_release(monkeypatch):
    service, client, now, alerts = entry_setup()
    delays = []
    monkeypatch.setattr("binance_bot.exchange.time.sleep", delays.append)
    client.futures_create_order.side_effect = Timeout()
    client.futures_get_order.side_effect = [api_error(-2013), Timeout(), Timeout(), Timeout(), None]
    context = service.execute(signal())
    for timestamp, expected_calls in [(0, 1), (4, 1), (5, 4), (9, 4), (10, 5), (900, 5)]:
        now[0] = timestamp
        service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
        service.monitor_once()
        assert client.futures_get_order.call_count == expected_calls
        assert service.execute(signal("short")) is None
    assert delays == [0.6, 1.2]
    assert client.futures_get_order.call_args_list == [
        call(symbol="BTCUSDT", origClientOrderId=context.intent.client_order_id)] * 5
    assert service._active == {"BTCUSDT": context}
    assert sum("operator reconciliation required" in alert and context.intent.client_order_id in alert
               for alert in alerts) == 1
    assert all("synthetic-private-value" not in alert for alert in alerts)
    client.futures_position_information.assert_called_once()
    client.futures_create_order.assert_called_once()
    assert_no_cleanup(client)


@pytest.mark.parametrize("code,http_status", [(-1000, 400), (-1007, 400), (-4116, 400), (-2019, 503)])
def test_generic_duplicate_or_server_error_is_uncertain(code, http_status):
    service, client, _, alerts = entry_setup()
    client.futures_create_order.side_effect = api_error(code, http_status)
    context = service.execute(signal())
    assert context.entry_state == EntryState.UNCERTAIN
    assert service._active == {"BTCUSDT": context}
    assert all("synthetic-private-value" not in alert for alert in alerts)
    client.futures_create_order.assert_called_once()


def test_definitive_rejection_releases_only_after_fresh_clear_snapshots():
    service, client, _, alerts = entry_setup()
    client.futures_create_order.side_effect = [api_error(-2019), Timeout()]
    client.futures_get_open_orders.side_effect = [[], None, []]

    assert service.execute(signal()) is None
    rejected = service._active["BTCUSDT"]
    assert rejected.entry_state == EntryState.NO_FILL and rejected.order_id is None
    assert any("rejected" in alert for alert in alerts)
    assert service.execute(signal("short")) is None
    service.monitor_once()
    assert not service._active
    client.futures_get_order.assert_not_called()
    assert_no_cleanup(client)

    client.futures_get_open_orders.side_effect = None
    next_order = service.execute(signal("short"))
    assert next_order.intent.client_order_id != rejected.intent.client_order_id
    assert next_order.entry_state == EntryState.UNCERTAIN


@pytest.mark.parametrize("failure,exception", [(Timeout(), ExchangeError), (TypeError("synthetic bug"), TypeError)])
def test_known_pre_submission_failure_releases_reservation(failure, exception):
    service, client, _, _ = entry_setup()
    leverage = client.futures_change_leverage.side_effect

    def fail_before_entry(**args):
        assert service._active["BTCUSDT"].entry_state == EntryState.RESERVED
        raise failure

    client.futures_change_leverage.side_effect = fail_before_entry
    with pytest.raises(exception):
        service.execute(signal())
    assert not service._active
    client.futures_create_order.assert_not_called()
    client.futures_get_order.assert_not_called()

    client.futures_change_leverage.side_effect = leverage
    client.futures_create_order.side_effect = Timeout()
    assert service.execute(signal()).entry_state == EntryState.UNCERTAIN


def test_programming_failure_at_submission_surfaces_and_preserves_intent():
    service, client, _, _ = entry_setup()
    client.futures_create_order.side_effect = TypeError("synthetic submission bug")
    with pytest.raises(TypeError, match="synthetic submission bug"):
        service.execute(signal())
    assert service._active["BTCUSDT"].entry_state == EntryState.UNCERTAIN
    assert service.wake.is_set() and service.execute(signal("short")) is None
    client.futures_get_order.side_effect = TypeError("synthetic lookup bug")
    with pytest.raises(TypeError, match="synthetic lookup bug"):
        service.monitor_once()
    assert service._active["BTCUSDT"].entry_state == EntryState.UNCERTAIN
    client.futures_create_order.assert_called_once()
    assert_no_cleanup(client)


@pytest.mark.parametrize("dual,endpoint,response", [
    (False, "futures_get_position_mode", {"dualSidePosition": "false"}),
    (False, "futures_position_information", []),
    (False, "futures_position_information", position_rows("ETHUSDT")),
    (False, "futures_position_information", position_rows(long="NaN")),
    (False, "futures_position_information", position_rows(short="-1")),
    (True, "futures_position_information", position_rows()),
    (True, "futures_position_information", position_rows(dual=True)[:1]),
    (True, "futures_position_information", position_rows(dual=True, short="-1")),
    (False, "futures_get_open_orders", [dict(symbol="BTCUSDT", orderId=7, side="SELL", positionSide="BOTH",
                                             clientOrderId="manual-tp", type="LIMIT", price="101")]),
    (True, "futures_get_open_algo_orders", [dict(symbol="BTCUSDT", algoId=8, side="SELL", positionSide="LONG",
                                                 clientAlgoId="manual-sl", orderType="STOP_MARKET", triggerPrice="99")]),
    (False, "futures_get_open_orders", None),
    (False, "futures_get_open_algo_orders", {"orders": []}),
])
def test_exposure_orders_or_unknown_snapshots_block_admission(dual, endpoint, response):
    service, client, _, _ = entry_setup(dual=dual)
    assert service.exchange.dual_side() == dual  # Admission must refresh even a populated cache.
    read = getattr(client, endpoint)
    read.side_effect = None
    read.return_value = response

    assert service.execute(signal()) is None
    assert not service._active
    client.futures_create_order.assert_not_called()
    client.futures_change_leverage.assert_not_called()
    assert_no_cleanup(client)


@pytest.mark.parametrize("lost_ack", [False, True])
def test_terminal_zero_fill_retains_conflict_after_foreign_orders_clear(lost_ack):
    service, client, _, _ = entry_setup()
    canceled = {}

    def create(**args):
        canceled.update(snapshot(args, status="CANCELED"))
        if lost_ack:
            raise Timeout()
        return snapshot(args)

    client.futures_create_order.side_effect = create
    client.futures_get_order.return_value = canceled
    client.futures_get_open_algo_orders.side_effect = [[], [
        dict(symbol="BTCUSDT", algoId=8, clientAlgoId="manual-sl", side="SELL", positionSide="BOTH",
             orderType="STOP_MARKET", triggerPrice="99")]]
    context = service.execute(signal())
    if lost_ack:
        service.monitor_once()
    assert context.entry_state == EntryState.NO_FILL and context.order_id == 42
    assert context.ownership_conflict == "unattributed algo order 8"
    assert service._active == {"BTCUSDT": context}
    assert service.execute(signal("short")) is None
    assert_no_cleanup(client)

    client.futures_get_open_algo_orders.side_effect = None
    client.futures_position_information.side_effect = None
    client.futures_position_information.return_value = position_rows()
    service.monitor_once()
    assert service._active == {"BTCUSDT": context}
    client.futures_get_order.assert_called_once()
    client.futures_create_order.assert_called_once()
    assert_no_cleanup(client)
