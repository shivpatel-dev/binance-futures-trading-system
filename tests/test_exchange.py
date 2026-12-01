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
from binance_bot.signal_parser import parse_signal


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
        dict(symbol="BTCUSDT", algoId=2, orderType="STOP_MARKET", triggerPrice="99", side="SELL")
    ]
    assert exchange.open_orders("BTCUSDT")[0]["type"] == "STOP_MARKET"
    exchange.cancel_all("BTCUSDT")
    client.futures_cancel_all_open_orders.assert_called_once()
    client.futures_cancel_all_algo_open_orders.assert_called_once()


def test_dry_run_adapter_blocks_all_writes():
    exchange, client = adapter(dry_run=True)
    signal = parse_signal("long BTCUSDT entry CMP")
    for operation in (lambda: exchange.entry(signal, D(1)), lambda: exchange.leverage("BTCUSDT", 5),
                      lambda: exchange.cancel_all("BTCUSDT"), lambda: exchange.cancel_order("BTCUSDT", 1),
                      lambda: exchange.protect(signal, D(1), D(101), D(99))):
        with pytest.raises(ExchangeError):
            operation()
    client.futures_create_order.assert_not_called()
    client.futures_change_leverage.assert_not_called()
    client.futures_cancel_all_open_orders.assert_not_called()


@pytest.mark.parametrize("dual", [False, True])
def test_protection_parameters(dual):
    exchange, client = adapter(dual=dual)
    client.futures_create_order.side_effect = [dict(symbol="BTCUSDT", orderId=1), dict(symbol="BTCUSDT", algoId=2)]
    exchange.protect(parse_signal("long BTCUSDT entry CMP"), D(1), D(101), D(99))
    tp, sl = [call.kwargs for call in client.futures_create_order.call_args_list]
    assert tp["type"] == "LIMIT" and sl["type"] == "STOP_MARKET"
    assert sl["closePosition"] is True and "reduceOnly" not in sl
    assert ("reduceOnly" in tp) is not dual
    assert (tp.get("positionSide") == "LONG") is dual


def test_ambiguous_write_is_never_replayed():
    exchange, client = adapter()
    client.futures_create_order.side_effect = Timeout()
    with pytest.raises(ExchangeError):
        exchange.entry(parse_signal("long BTCUSDT entry CMP"), D(1))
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
    client.futures_create_order.side_effect = [dict(symbol="BTCUSDT", orderId=1), rejection,
                                               dict(symbol="BTCUSDT", algoId=2)]
    exchange.protect(parse_signal("long BTCUSDT entry CMP"), D(1), D(101), D(99))
    fallback = client.futures_create_order.call_args.kwargs
    assert fallback["quantity"] == "1.000" and fallback["reduceOnly"] is True
    assert "closePosition" not in fallback


def test_ambiguous_stop_failure_never_uses_fallback():
    exchange, client = adapter()
    client.futures_create_order.side_effect = [dict(symbol="BTCUSDT", orderId=1), Timeout()]
    with pytest.raises(ExchangeError):
        exchange.protect(parse_signal("long BTCUSDT entry CMP"), D(1), D(101), D(99))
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

    endpoint.return_value = dict(symbol="BTCUSDT", orderId=1, status="CANCELED", executedQty="0")
    assert getattr(exchange, operation)("BTCUSDT", 1) == endpoint.return_value


@pytest.mark.parametrize("response", [
    {}, dict(symbol="ETHUSDT", orderId=1), dict(symbol="BTCUSDT"), dict(symbol="BTCUSDT", orderId=0),
])
def test_invalid_entry_acknowledgement_is_ambiguous_and_never_replayed(response):
    exchange, client = adapter()
    client.futures_create_order.return_value = response
    with pytest.raises(ExchangeError) as caught:
        exchange.entry(parse_signal("long BTCUSDT entry CMP"), D(1))
    assert type(caught.value) is ExchangeError
    client.futures_create_order.assert_called_once()


@pytest.mark.parametrize("response", [
    dict(symbol="ETHUSDT", algoId=2), dict(symbol="BTCUSDT", orderId=2), {"code": -4136},
])
def test_invalid_stop_acknowledgement_is_ambiguous_and_never_uses_fallback(response):
    exchange, client = adapter()
    client.futures_create_order.side_effect = [dict(symbol="BTCUSDT", orderId=1), response]
    with pytest.raises(ExchangeError) as caught:
        exchange.protect(parse_signal("long BTCUSDT entry CMP"), D(1), D(101), D(99))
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
        response._content = json.dumps(dict(symbol="BTCUSDT", orderId=order_id, status="NEW",
                                            executedQty="0", avgPrice="0")).encode("utf-8")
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
    client.futures_get_order.side_effect = [Timeout(), dict(symbol="BTCUSDT", orderId=1)]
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
            client.futures_create_order(symbol="BTCUSDT", type="STOP_MARKET", stopPrice="99", closePosition=True)
            args, kwargs = client._request.call_args
            assert "/algoOrder" in args[1] and kwargs["data"]["triggerPrice"] == "99"
        finally:
            client.close_connection()
    asyncio.run(scenario())
