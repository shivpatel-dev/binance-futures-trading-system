from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal as D
from threading import Event, current_thread
from unittest.mock import Mock
import asyncio
import json
import pytest
from requests import Response
from requests.exceptions import Timeout
from binance.exceptions import BinanceAPIException
from binance.client import Client
from binance_bot.config import Config
from binance_bot.exchange import BinanceExchange, ExchangeError
from binance_bot.models import ActiveOrder, EntryIntent, ProtectionSubmission
from binance_bot.signal_parser import parse_signal
from binance_bot.trading import TradingService
from .fakes import protection_response


def adapter(dry_run=False, dual=False):
    client = Mock()
    client.futures_get_position_mode.return_value = {"dualSidePosition": dual}
    client.futures_position_information.return_value = [dict(symbol="BTCUSDT", positionSide="BOTH", positionAmt="0")]
    client.futures_get_open_orders.return_value = []
    client.futures_get_open_algo_orders.return_value = []
    client.futures_cancel_all_open_orders.return_value = {"code": 200, "msg": "Canceled"}
    client.futures_cancel_all_algo_open_orders.return_value = {"code": 200, "msg": "Canceled"}
    client.futures_exchange_info.return_value = {"symbols": [{"symbol": "BTCUSDT", "filters": [
        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
        {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
        {"filterType": "MIN_NOTIONAL", "notional": "5"}]}]}
    return BinanceExchange(client, replace(Config(), dry_run=dry_run)), client


def test_explicit_zero_position_and_negative_short():
    exchange, client = adapter()
    assert exchange.position("BTCUSDT").flat
    client.futures_position_information.assert_called_with(symbol="BTCUSDT", version=2)
    client.futures_position_information.return_value[0]["positionAmt"] = "-2"
    assert exchange.position("BTCUSDT").short == 2


@pytest.mark.parametrize("response", [[], {}, None])
def test_missing_position_is_unknown(response):
    exchange, client = adapter()
    client.futures_position_information.return_value = response
    with pytest.raises(ExchangeError):
        exchange.position("BTCUSDT")


def test_hedge_snapshot_requires_both_sides_and_normalizes_short():
    exchange, client = adapter(dual=True)
    client.futures_position_information.return_value = [dict(symbol="BTCUSDT", positionSide="LONG", positionAmt="0")]
    with pytest.raises(ExchangeError):
        exchange.position("BTCUSDT")
    client.futures_position_information.return_value.append(dict(symbol="BTCUSDT", positionSide="SHORT", positionAmt="-3"))
    assert exchange.position("BTCUSDT").short == 3


def tracked_order(exchange, *, filled="0", owned=False):
    alerts = []
    service = TradingService(exchange.config, exchange, alerts.append, clock=lambda: 0)
    signal = parse_signal("long BTCUSDT entry CMP")
    side = "LONG" if exchange.client.futures_get_position_mode.return_value["dualSidePosition"] else "BOTH"
    intent = EntryIntent(signal, "test-entry", "5", side) if owned or D(filled) else None
    context = ActiveOrder(signal, 1, filled=D(filled), average=D("100"), protection_until=600, intent=intent,
                          observed_quantity=D(filled), terminal_fill_ready=D(filled) > 0)
    service._active[signal.symbol] = context
    return service, context, alerts


def order_snapshot(status, executed_qty, **fields):
    snapshot = dict(symbol="BTCUSDT", orderId=1, origQty="5", avgPrice="0", cumQuote="0",
                    status=status, executedQty=executed_qty)
    snapshot.update(fields)
    return snapshot


def owned_order_snapshot(status, executed_qty, **fields):
    return order_snapshot(status, executed_qty, clientOrderId="test-entry", side="BUY", positionSide="BOTH",
                          type="MARKET", **fields)


def submit_protection(exchange, *, dual=False, acknowledge=lambda identity: None, register=ProtectionSubmission,
                      record_outcome=lambda family, outcome: None):
    intent = EntryIntent(parse_signal("long BTCUSDT entry CMP"), "test-entry", "1.000", "LONG" if dual else "BOTH")
    exchange.protect(intent, D(1), D(101), D(99), register=register,
                     acknowledge=lambda submission, result: acknowledge(result.identity), record_outcome=record_outcome,
                     recheck_stop=lambda: D(1))


@pytest.mark.parametrize("dual", [False, True], ids=["one-way", "hedge"])
def test_duplicate_position_rows_cannot_trigger_flat_cleanup(dual):
    exchange, client = adapter(dual=dual)
    service, context, alerts = tracked_order(exchange, filled="2")
    side = "LONG" if dual else "BOTH"
    rows = [dict(symbol="BTCUSDT", positionSide=side, positionAmt=amount) for amount in ("2", "0")]
    if dual:
        rows.append(dict(symbol="BTCUSDT", positionSide="SHORT", positionAmt="0"))
    client.futures_position_information.return_value = rows

    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert any("Monitor state unknown" in message and "Cleanup deferred" in message for message in alerts)
    client.futures_create_order.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()
    client.futures_cancel_all_algo_open_orders.assert_not_called()


def test_malformed_position_decimal_does_not_interrupt_monitor():
    exchange, client = adapter()
    service, context, alerts = tracked_order(exchange, filled="2")
    client.futures_position_information.return_value[0]["positionAmt"] = "synthetic-private-value"

    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert any("Monitor state unknown" in message and "Cleanup deferred" in message for message in alerts)
    assert all("synthetic-private-value" not in message for message in alerts)
    client.futures_create_order.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()


def test_zero_fill_filled_order_keeps_pending_context():
    exchange, client = adapter()
    service, context, alerts = tracked_order(exchange)
    client.futures_get_order.return_value = order_snapshot("FILLED", "0")

    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert any("Monitor state unknown" in message for message in alerts)
    client.futures_cancel_order.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()
    client.futures_create_order.assert_not_called()


@pytest.mark.parametrize("dual,rows", [
    (False, [("BOTH", "0"), ("LONG", "1")]),
    (False, [("LONG", "0"), ("SHORT", "0")]),
    (True, [("LONG", "0"), ("SHORT", "0"), ("BOTH", "1")]),
    (True, [("LONG", "-1"), ("SHORT", "0")]),
    (True, [("LONG", "0"), ("SHORT", "1")]),
    (False, [([], "0")]),
    (False, [("BOTH", None)]),
    (False, [("BOTH", "NaN")]),
    (False, [("BOTH", "-Infinity")]),
    (False, [("BOTH", True)]),
])
def test_invalid_position_rows(dual, rows):
    exchange, client = adapter(dual=dual)
    client.futures_position_information.return_value = [
        dict(symbol="BTCUSDT", positionSide=side, positionAmt=amount) for side, amount in rows
    ]
    with pytest.raises(ExchangeError, match="Position"):
        exchange.position("BTCUSDT")


@pytest.mark.parametrize("field", ["positionSide", "positionAmt"])
def test_missing_position_field_is_unknown(field):
    exchange, client = adapter()
    del client.futures_position_information.return_value[0][field]
    with pytest.raises(ExchangeError, match=field):
        exchange.position("BTCUSDT")


@pytest.mark.parametrize("short", ["0", "-3.500"])
def test_valid_hedge_snapshot(short):
    exchange, client = adapter(dual=True)
    client.futures_position_information.return_value = [
        dict(symbol="BTCUSDT", positionSide="SHORT", positionAmt=short),
        dict(symbol="BTCUSDT", positionSide="LONG", positionAmt="0"),
    ]
    snapshot = exchange.position("BTCUSDT")
    assert snapshot.long == 0 and snapshot.short == D(short).copy_abs()
    assert snapshot.flat == (D(short) == 0)


@pytest.mark.parametrize("response", [None, [], {}, {"dualSidePosition": "false"}])
def test_malformed_mode_is_unknown_and_not_cached(response):
    exchange, client = adapter()
    client.futures_get_position_mode.side_effect = [response, {"dualSidePosition": False}]
    with pytest.raises(ExchangeError, match="position mode"):
        exchange.position("BTCUSDT")
    assert exchange.position("BTCUSDT").flat


@pytest.mark.parametrize("response", [
    order_snapshot("UNKNOWN", "0"),
    order_snapshot([], "0"),
    order_snapshot("NEW", "1"),
    order_snapshot("REJECTED", "1"),
    order_snapshot("PARTIALLY_FILLED", "0"),
    order_snapshot("PARTIALLY_FILLED", "5"),
    order_snapshot("FILLED", "3"),
    order_snapshot("FILLED", "6"),
    order_snapshot("CANCELED", "5"),
    order_snapshot("EXPIRED", "-1"),
    order_snapshot("NEW", "0", origQty="0"),
    order_snapshot("CANCELED", "0", avgPrice="100"),
    order_snapshot("CANCELED", "0", cumQuote="100"),
    order_snapshot("FILLED", "5", avgPrice="-1"),
    order_snapshot("FILLED", "5", cumQuote="-1"),
    order_snapshot("FILLED", "5", avgPrice="NaN"),
    order_snapshot("FILLED", "5", cumQuote="Infinity"),
    order_snapshot("FILLED", "synthetic-private-value"),
    order_snapshot("FILLED", []),
])
def test_invalid_order_snapshot_is_sanitized_and_not_retried(response):
    exchange, client = adapter()
    client.futures_get_order.return_value = response
    with pytest.raises(ExchangeError, match="futures_get_order") as caught:
        exchange.order("BTCUSDT", 1)
    assert "synthetic-private-value" not in str(caught.value)
    client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", orderId=1)


@pytest.mark.parametrize("field", ["status", "origQty", "executedQty"])
def test_missing_order_field_is_unknown(field):
    exchange, client = adapter()
    response = order_snapshot("NEW", "0")
    del response[field]
    client.futures_get_order.return_value = response
    with pytest.raises(ExchangeError, match=field):
        exchange.order("BTCUSDT", 1)


@pytest.mark.parametrize("status", ["CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"])
def test_valid_zero_fill_terminal_order_retires_context(status):
    exchange, client = adapter()
    service, context, _ = tracked_order(exchange, owned=True)
    client.futures_get_order.return_value = owned_order_snapshot(status, "0")
    service.monitor_once()
    assert not service._active
    client.futures_cancel_order.assert_not_called()
    client.futures_create_order.assert_not_called()


@pytest.mark.parametrize("after_cancel", [
    owned_order_snapshot("FILLED", "0"),
    owned_order_snapshot("CANCELED", "0"),
    owned_order_snapshot("CANCELED", "1", avgPrice="100", cumQuote="100"),
    owned_order_snapshot("CANCELED", "NaN"),
])
def test_invalid_post_cancel_read_keeps_pending_context(after_cancel):
    exchange, client = adapter()
    service, context, alerts = tracked_order(exchange, owned=True)
    client.futures_get_order.side_effect = [owned_order_snapshot("PARTIALLY_FILLED", "2", avgPrice="100"), after_cancel]
    client.futures_cancel_order.return_value = owned_order_snapshot("CANCELED", "2", avgPrice="100")

    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert context.filled == 0
    assert any("Monitor state unknown" in message for message in alerts)
    client.futures_cancel_order.assert_called_once_with(symbol="BTCUSDT", orderId=1)
    assert client.futures_get_order.call_count == 2
    client.futures_cancel_all_open_orders.assert_not_called()
    client.futures_create_order.assert_not_called()


@pytest.mark.parametrize("partial", [False, True])
def test_valid_terminal_fill_reconciles_with_protection(partial):
    exchange, client = adapter()
    service, context, _ = tracked_order(exchange, owned=True)
    client.futures_position_information.return_value[0]["positionAmt"] = "3" if partial else "5"

    def create(**args):
        response = protection_response(args, 2)
        endpoint = client.futures_get_open_orders if args["type"] == "LIMIT" else client.futures_get_open_algo_orders
        endpoint.return_value.append(response)
        return response

    client.futures_create_order.side_effect = create
    if partial:
        canceled = owned_order_snapshot("CANCELED", "3", avgPrice="100")
        client.futures_get_order.side_effect = [owned_order_snapshot("PARTIALLY_FILLED", "2", avgPrice="100"), canceled]
        client.futures_cancel_order.return_value = canceled
    else:
        client.futures_get_order.return_value = owned_order_snapshot("FILLED", "5", cumQuote="500")

    assert service.reconcile(context)
    assert context.filled == (3 if partial else 5)
    assert context.average == 100
    assert client.futures_cancel_order.call_count == int(partial)
    assert client.futures_create_order.call_count == 2
    assert not context.ownership_conflict


@pytest.mark.parametrize("price", [None, "NaN", "sNaN", "-1", "0", "synthetic-private-value"])
def test_malformed_limit_price_does_not_authorize_protection(price):
    exchange, client = adapter()
    service, context, alerts = tracked_order(exchange, filled="2")
    client.futures_position_information.return_value[0]["positionAmt"] = "2"
    client.futures_get_open_orders.return_value = [
        dict(symbol="BTCUSDT", orderId=2, clientOrderId="tp", side="SELL", positionSide="BOTH",
             type="LIMIT", price=price),
    ]

    service.monitor_once()

    assert service._active == {"BTCUSDT": context}
    assert any("Monitor state unknown" in message for message in alerts)
    client.futures_create_order.assert_not_called()


def test_related_reads_classify_malformed_data():
    exchange, client = adapter()
    client.futures_mark_price.return_value = dict(symbol="BTCUSDT", markPrice="Infinity")
    with pytest.raises(ExchangeError, match="markPrice"):
        exchange.mark_price("BTCUSDT")
    client.futures_exchange_info.side_effect = [{"symbols": [[]]}, {"symbols": [
        dict(symbol="BTCUSDT", filters=[dict(filterType="PRICE_FILTER", tickSize="NaN")]),
    ]}]
    with pytest.raises(ExchangeError, match="metadata symbol"):
        exchange.metadata()
    with pytest.raises(ExchangeError, match="tickSize"):
        exchange.filters("BTCUSDT")


def test_order_lookup_programming_error_surfaces_from_monitor():
    exchange, client = adapter()
    service, context, _ = tracked_order(exchange)
    client.futures_get_order.side_effect = TypeError("synthetic programming failure")
    with pytest.raises(TypeError, match="synthetic programming failure"):
        service.monitor_once()
    assert service._active == {"BTCUSDT": context}
    client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", orderId=1)


def test_order_query_failure_cannot_be_empty(monkeypatch):
    exchange, client = adapter()
    monkeypatch.setattr("binance_bot.exchange.time.sleep", lambda _: None)
    client.futures_get_open_algo_orders.side_effect = TypeError("bug")
    with pytest.raises(TypeError):
        exchange.open_orders("BTCUSDT")
    assert client.futures_get_open_algo_orders.call_count == 1


def test_algo_order_normalization_and_cleanup():
    exchange, client = adapter()
    client.futures_get_open_algo_orders.return_value = [
        dict(symbol="BTCUSDT", algoId=2, clientAlgoId="sl", orderType="STOP_MARKET", triggerPrice="99",
             side="SELL", positionSide="BOTH")
    ]
    assert exchange.open_orders("BTCUSDT")[0]["type"] == "STOP_MARKET"
    exchange.cancel_all("BTCUSDT")
    client.futures_cancel_all_open_orders.assert_called_once()
    client.futures_cancel_all_algo_open_orders.assert_called_once()


def test_dry_run_adapter_blocks_all_writes():
    exchange, client = adapter(dry_run=True)
    signal = parse_signal("long BTCUSDT entry CMP")
    intent = EntryIntent(signal, "test-entry", "1.000", "BOTH")
    for operation in (lambda: exchange.entry(intent), lambda: exchange.leverage("BTCUSDT", 5),
                      lambda: exchange.cancel_all("BTCUSDT"), lambda: exchange.cancel_order("BTCUSDT", 1),
                      lambda: submit_protection(exchange)):
        with pytest.raises(ExchangeError):
            operation()
    client.futures_create_order.assert_not_called()
    client.futures_change_leverage.assert_not_called()
    client.futures_cancel_order.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()


@pytest.mark.parametrize("dual", [False, True])
def test_protection_parameters(dual):
    exchange, client = adapter(dual=dual)
    client.futures_create_order.side_effect = lambda **args: protection_response(args, 1)
    acknowledgements = []
    submit_protection(exchange, dual=dual, acknowledge=acknowledgements.append)
    tp, sl = [call.kwargs for call in client.futures_create_order.call_args_list]
    assert tp["type"] == "LIMIT" and sl["type"] == "STOP_MARKET"
    assert sl["closePosition"] is True and "reduceOnly" not in sl
    assert ("reduceOnly" in tp) is not dual
    assert (tp.get("positionSide") == "LONG") is dual
    assert [(identity.family, identity.order_id, identity.client_id) for identity in acknowledgements] == [
        ("ordinary", 1, tp["newClientOrderId"]), ("algo", 1, sl["clientAlgoId"])]
    assert tp["newClientOrderId"] != sl["clientAlgoId"]
    client.futures_get_position_mode.assert_not_called()


def test_ambiguous_write_is_never_replayed():
    exchange, client = adapter()
    client.futures_create_order.side_effect = Timeout()
    with pytest.raises(ExchangeError):
        exchange.entry(EntryIntent(parse_signal("long BTCUSDT entry CMP"), "test-entry", "1.000", "BOTH"))
    assert client.futures_create_order.call_count == 1


def test_nonretryable_auth_error_does_not_leak_message():
    exchange, client = adapter()
    client.futures_get_open_orders.side_effect = BinanceAPIException(Mock(), 401, '{"code": -2015, "msg": "private-detail"}')
    with pytest.raises(ExchangeError) as caught:
        exchange.open_orders("BTCUSDT")
    assert "private-detail" not in str(caught.value)
    assert client.futures_get_open_orders.call_count == 1


def test_transient_read_retries_then_succeeds(monkeypatch):
    exchange, client = adapter()
    sleeps = []
    monkeypatch.setattr("binance_bot.exchange.time.sleep", sleeps.append)
    client.futures_get_open_orders.side_effect = [Timeout(), Timeout(), []]
    assert exchange.open_orders("BTCUSDT") == []
    assert client.futures_get_open_orders.call_count == 3
    assert sleeps == [0.6, 1.2]


def test_transport_position_failure_is_explicit(monkeypatch):
    exchange, client = adapter()
    monkeypatch.setattr("binance_bot.exchange.time.sleep", lambda _: None)
    client.futures_position_information.side_effect = Timeout()
    with pytest.raises(ExchangeError):
        exchange.position("BTCUSDT")
    assert client.futures_position_information.call_count == 3


def test_explicit_stop_rejection_allows_quantity_fallback():
    exchange, client = adapter()
    rejection = BinanceAPIException(Mock(), 400, '{"code": -4136, "msg": "rejected"}')
    def create(**args):
        if args.get("closePosition"):
            raise rejection
        return protection_response(args, 1)

    client.futures_create_order.side_effect = create
    submit_protection(exchange)
    fallback = client.futures_create_order.call_args.kwargs
    assert fallback["quantity"] == "1.000" and fallback["reduceOnly"] is True
    assert "closePosition" not in fallback


def test_ambiguous_stop_failure_never_uses_fallback():
    exchange, client = adapter()
    def create(**args):
        if args["type"] == "STOP_MARKET":
            raise Timeout()
        return protection_response(args, 1)

    client.futures_create_order.side_effect = create
    with pytest.raises(ExchangeError):
        submit_protection(exchange)
    assert client.futures_create_order.call_count == 2


@pytest.mark.parametrize("operation,method,response", [
    ("mark_price", "futures_mark_price", {"symbol": "ETHUSDT", "markPrice": "100"}),
    ("mark_price", "futures_mark_price", {"markPrice": "100"}),
    ("position", "futures_position_information", [
        dict(symbol="BTCUSDT", positionSide="BOTH", positionAmt="0"),
        dict(symbol="ETHUSDT", positionSide="BOTH", positionAmt="2"),
    ]),
    ("open_orders", "futures_get_open_orders", [dict(symbol="ETHUSDT", orderId=1)]),
    ("open_orders", "futures_get_open_algo_orders", [dict(symbol="ETHUSDT", algoId=1)]),
])
def test_symbol_scoped_reads_reject_unattributed_payloads(operation, method, response):
    exchange, client = adapter()
    endpoint = getattr(client, method)
    endpoint.return_value = response
    with pytest.raises(ExchangeError, match="response symbol"):
        getattr(exchange, operation)("BTCUSDT")
    endpoint.assert_called_once()


@pytest.mark.parametrize("operation,method", [("order", "futures_get_order"), ("cancel_order", "futures_cancel_order")])
@pytest.mark.parametrize("symbol,order_id", [("ETHUSDT", 1), ("BTCUSDT", 2), ("BTCUSDT", True)])
def test_order_lookup_and_cancel_require_matching_symbol_and_id(operation, method, symbol, order_id):
    exchange, client = adapter()
    endpoint = getattr(client, method)
    endpoint.return_value = dict(symbol=symbol, orderId=order_id, status="CANCELED", executedQty="0")
    with pytest.raises(ExchangeError, match="response (symbol|orderId)") as caught:
        getattr(exchange, operation)("BTCUSDT", 1)
    assert type(caught.value) is ExchangeError
    endpoint.assert_called_once_with(symbol="BTCUSDT", orderId=1)

    endpoint.return_value = order_snapshot("CANCELED", "0")
    assert getattr(exchange, operation)("BTCUSDT", 1) == endpoint.return_value


@pytest.mark.parametrize("response", [
    {}, dict(symbol="ETHUSDT", orderId=1), dict(symbol="BTCUSDT"), dict(symbol="BTCUSDT", orderId=0),
])
def test_invalid_entry_acknowledgement_is_ambiguous_and_never_replayed(response):
    exchange, client = adapter()
    client.futures_create_order.return_value = response
    with pytest.raises(ExchangeError) as caught:
        exchange.entry(EntryIntent(parse_signal("long BTCUSDT entry CMP"), "test-entry", "1.000", "BOTH"))
    assert type(caught.value) is ExchangeError
    client.futures_create_order.assert_called_once()


@pytest.mark.parametrize("response", [
    dict(symbol="ETHUSDT", algoId=2), dict(symbol="BTCUSDT", orderId=2), {"code": -4136},
])
def test_invalid_stop_acknowledgement_is_ambiguous_and_never_uses_fallback(response):
    exchange, client = adapter()
    client.futures_create_order.side_effect = (
        lambda **args: protection_response(args, 1) if args["type"] == "LIMIT" else response
    )
    with pytest.raises(ExchangeError) as caught:
        submit_protection(exchange)
    assert type(caught.value) is ExchangeError
    assert client.futures_create_order.call_count == 2


@pytest.mark.parametrize("response", [dict(symbol="ETHUSDT", leverage=5), dict(symbol="BTCUSDT", leverage=10), {}])
def test_invalid_leverage_acknowledgement_is_ambiguous_and_never_replayed(response):
    exchange, client = adapter()
    client.futures_change_leverage.return_value = response
    with pytest.raises(ExchangeError) as caught:
        exchange.leverage("BTCUSDT", 5)
    assert type(caught.value) is ExchangeError
    client.futures_change_leverage.assert_called_once_with(symbol="BTCUSDT", leverage=5)


@pytest.mark.parametrize("method", ["futures_cancel_all_open_orders", "futures_cancel_all_algo_open_orders"])
def test_invalid_bulk_cancel_acknowledgement_is_ambiguous_and_never_replayed(method):
    exchange, client = adapter()
    endpoint = getattr(client, method)
    endpoint.return_value = {"code": -4136, "msg": "untrusted"}
    with pytest.raises(ExchangeError) as caught:
        exchange.cancel_all("BTCUSDT")
    assert type(caught.value) is ExchangeError
    endpoint.assert_called_once_with(symbol="BTCUSDT")
    client.futures_cancel_all_open_orders.assert_called_once_with(symbol="BTCUSDT")
    assert client.futures_cancel_all_algo_open_orders.call_count == int(method == "futures_cancel_all_algo_open_orders")


@pytest.mark.parametrize("through_adapter", [False, True], ids=["raw-sdk-race", "adapter-isolation"])
def test_sdk_response_attribution(through_adapter):
    first_at_response = Event()
    release_first = Event()
    second_at_lock = Event()
    first_thread = None

    class PausedClient(Client):
        def __getattribute__(self, name):
            # Stop just before the SDK reads back its stored HTTP response.
            if name == "response" and current_thread() is first_thread:
                first_at_response.set()
                assert release_first.wait(5)
            return super().__getattribute__(name)

    def http_response(order_id):
        response = Response()
        response.status_code = 200
        response._content = json.dumps(order_snapshot("NEW", "0", orderId=order_id)).encode("utf-8")
        return response

    async def scenario():
        client = PausedClient("fake", "fake", ping=False, testnet=True)
        exchange = BinanceExchange(client, Config())
        client.session.get = Mock(side_effect=[http_response(11), http_response(22)])
        if through_adapter:
            request_lock = exchange._request_lock

            class ObservedLock:
                def __enter__(self):
                    if first_at_response.is_set():
                        second_at_lock.set()
                    return request_lock.__enter__()

                def __exit__(self, *exc):
                    return request_lock.__exit__(*exc)

            exchange._request_lock = ObservedLock()

        def query(order_id):
            if through_adapter:
                return exchange.order("BTCUSDT", order_id)
            return client.futures_get_order(symbol="BTCUSDT", orderId=order_id)

        def first_query():
            nonlocal first_thread
            first_thread = current_thread()
            return query(11)

        try:
            with ThreadPoolExecutor(max_workers=2) as workers:
                first = workers.submit(first_query)
                try:
                    assert first_at_response.wait(5)
                    second = workers.submit(query, 22)
                    if through_adapter:
                        assert second_at_lock.wait(5)
                        assert client.session.get.call_count == 1
                    else:
                        # The second request overwrites the HTTP response before the first reads it.
                        assert second.result(timeout=5)["orderId"] == 22
                finally:
                    release_first.set()
                assert first.result(timeout=5)["orderId"] == (11 if through_adapter else 22)
                assert second.result(timeout=5)["orderId"] == 22
        finally:
            client.close_connection()

    asyncio.run(scenario())


def test_request_lock_is_released_during_backoff_after_sdk_exception(monkeypatch):
    exchange, client = adapter()
    backoff_started = Event()
    release_backoff = Event()
    client.futures_get_order.side_effect = [Timeout(), order_snapshot("NEW", "0")]
    client.futures_mark_price.return_value = dict(symbol="ETHUSDT", markPrice="200")

    def backoff(delay):
        assert delay == 0.6
        assert not exchange._request_lock.locked()
        backoff_started.set()
        assert release_backoff.wait(5)

    monkeypatch.setattr("binance_bot.exchange.time.sleep", backoff)
    with ThreadPoolExecutor(max_workers=2) as workers:
        order = workers.submit(exchange.order, "BTCUSDT", 1)
        try:
            assert backoff_started.wait(5)
            mark = workers.submit(exchange.mark_price, "ETHUSDT")
            assert mark.result(timeout=5) == D(200)
        finally:
            release_backoff.set()
        assert order.result(timeout=5)["orderId"] == 1
    assert client.futures_get_order.call_count == 2


def test_installed_sdk_routes_conditional_orders_and_v2_without_network():
    async def scenario():
        client = Client("fake", "fake", ping=False, testnet=True)
        try:
            client._request = Mock(return_value=[])
            client.futures_position_information(symbol="BTCUSDT", version=2)
            assert "/fapi/v2/positionRisk" in client._request.call_args.args[1]
            client.futures_create_order(symbol="BTCUSDT", type="MARKET", newClientOrderId="test-entry")
            args, kwargs = client._request.call_args
            assert args[1].endswith("/fapi/v1/order") and kwargs["data"]["newClientOrderId"] == "test-entry"
            client.futures_get_order(symbol="BTCUSDT", origClientOrderId="test-entry")
            args, kwargs = client._request.call_args
            assert args[1].endswith("/fapi/v1/order")
            assert kwargs["data"] == {"symbol": "BTCUSDT", "origClientOrderId": "test-entry"}

            exchange, _ = adapter()
            exchange.metadata()
            exchange.client = client
            registered, rows = {}, {}

            def register(intent):
                registered[intent.client_id] = ProtectionSubmission(intent)
                return registered[intent.client_id]

            def request(method, uri, signed, force_params, *, data, **kwargs):
                assert signed
                if method == "post":
                    if data["type"] == "LIMIT":
                        assert uri.endswith("/fapi/v1/order")
                        assert "clientAlgoId" not in data
                        client_id = data["newClientOrderId"]
                    else:
                        assert uri.endswith("/fapi/v1/algoOrder")
                        assert data["algoType"] == "CONDITIONAL" and data["triggerPrice"] == "99.00"
                        assert "newClientOrderId" not in data and "stopPrice" not in data
                        client_id = data["clientAlgoId"]
                    assert registered[client_id].intent.price == data.get("price", data.get("triggerPrice"))
                    rows[client_id] = protection_response(data, 4)
                    return rows[client_id]
                assert method == "get"
                if uri.endswith("/fapi/v1/order"):
                    client_id = data["origClientOrderId"]
                    assert data == {"symbol": "BTCUSDT", "origClientOrderId": client_id}
                else:
                    assert uri.endswith("/fapi/v1/algoOrder")
                    client_id = data["clientAlgoId"]
                    assert data == {"clientAlgoId": client_id}
                return rows[client_id]

            client._request = Mock(side_effect=request)
            submit_protection(exchange, register=register)
            assert len(registered) == 2
            for submission in registered.values():
                identity = exchange.protection_order(submission.intent).identity
                assert identity.client_id == submission.intent.client_id
                assert identity.family == submission.intent.family
            assert client._request.call_count == 4
        finally:
            client.close_connection()
    asyncio.run(scenario())
