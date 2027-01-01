from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from unittest.mock import Mock, call

import pytest
from requests.exceptions import Timeout

from binance_bot.exchange import Filters
from binance_bot.models import EntryState
from binance_bot.signal_parser import parse_signal
from .test_entry_ownership import assert_no_cleanup, snapshot
from .test_protection_ownership import ExchangeScenario


@pytest.fixture(params=["100", "99-100"], ids=["single", "range"])
def priced_signal(request):
    return parse_signal(f"long BTCUSDT entry {request.param}")


def assert_expired(scenario, result, *, leverage_calls=0):
    scenario.client.futures_create_order.assert_not_called()
    assert scenario.client.futures_change_leverage.call_count == leverage_calls
    assert_no_cleanup(scenario.client)
    assert result is None and not scenario.service._active
    assert len(scenario.alerts) == 1 and "timed out" in scenario.alerts[0]
    assert "submission uncertain" not in scenario.alerts[0]


def queue_qualifying_second_quote(scenario):
    scenario.client.futures_mark_price.side_effect = [
        dict(symbol="BTCUSDT", markPrice=price) for price in ("101", "100")
    ]


def test_filters_precede_lifetime_and_qualifying_price_can_still_enter(priced_signal):
    scenario = ExchangeScenario()
    sdk = scenario.client

    def filters():
        scenario.now[0] = 10
        return sdk.futures_exchange_info.return_value

    sdk.futures_exchange_info.side_effect = filters
    queue_qualifying_second_quote(scenario)
    context = scenario.service.execute(priced_signal)
    assert scenario.now[0] == 11 and context.filled == 5
    sdk.futures_change_leverage.assert_called_once()
    assert [call.kwargs["type"] for call in sdk.futures_create_order.call_args_list] == [
        "MARKET", "LIMIT", "STOP_MARKET",
    ]


@pytest.mark.parametrize("elapsed", [2, 3])
def test_wait_reaches_deadline_before_next_qualifying_quote(priced_signal, elapsed):
    scenario = ExchangeScenario()
    queue_qualifying_second_quote(scenario)

    def wait(seconds):
        scenario.now[0] += elapsed

    scenario.service.wait = wait
    assert_expired(scenario, scenario.service.execute(priced_signal))
    scenario.client.futures_mark_price.assert_called_once_with(symbol="BTCUSDT")


@pytest.mark.parametrize("elapsed", [2, 3])
@pytest.mark.parametrize("dry_run", [False, True])
def test_first_qualifying_quote_returns_too_late(priced_signal, elapsed, dry_run):
    scenario = ExchangeScenario()
    service = scenario.service
    service.config = service.exchange.config = replace(service.config, dry_run=dry_run)

    def quote(symbol):
        scenario.now[0] = elapsed
        return dict(symbol=symbol, markPrice="100")

    scenario.client.futures_mark_price.side_effect = quote
    assert_expired(scenario, service.execute(priced_signal))
    scenario.client.futures_get_position_mode.assert_not_called()
    assert not any("DRY_RUN MARKET" in message for message in scenario.alerts)


def test_dry_run_expires_during_price_formatting(monkeypatch, priced_signal):
    scenario = ExchangeScenario()
    service = scenario.service
    service.config = service.exchange.config = replace(service.config, dry_run=True)
    price = Filters.price

    def format_price(filters, value):
        if value != 100:
            scenario.now[0] = 2
        return price(filters, value)

    monkeypatch.setattr(Filters, "price", format_price)
    assert_expired(scenario, service.execute(priced_signal))


@pytest.mark.parametrize("stage,next_stage", [
    ("size", "dual_side"),
    ("dual_side", "position"),
    ("position", "open_orders"),
    ("open_orders", "leverage"),
    ("quantity", "leverage"),
])
def test_preparation_consumes_original_deadline(monkeypatch, priced_signal, stage, next_stage):
    scenario = ExchangeScenario()
    queue_qualifying_second_quote(scenario)
    adapter = scenario.service.exchange
    owner = Filters if stage in {"size", "quantity"} else adapter
    operation = getattr(owner, stage)

    def delayed(*args, **kwargs):
        result = operation(*args, **kwargs)
        scenario.now[0] += 1
        return result

    monkeypatch.setattr(owner, stage, delayed)
    spy = Mock(wraps=getattr(adapter, next_stage))
    monkeypatch.setattr(adapter, next_stage, spy)
    assert_expired(scenario, scenario.service.execute(priced_signal))
    spy.assert_not_called()


def test_authorized_leverage_finishes_after_expiry(monkeypatch, priced_signal):
    scenario = ExchangeScenario()
    service = scenario.service

    def leverage(**args):
        assert not service._mutation_boundary.locked()
        assert service._active[priced_signal.symbol].entry_state is EntryState.RESERVED
        scenario.now[0] = 3
        return args

    scenario.client.futures_change_leverage.side_effect = leverage
    entry = Mock(wraps=service.exchange.entry)
    monkeypatch.setattr(service.exchange, "entry", entry)
    assert_expired(scenario, service.execute(priced_signal), leverage_calls=1)
    entry.assert_not_called()


@pytest.mark.parametrize("method", ["futures_change_leverage", "futures_create_order"])
@pytest.mark.parametrize("shutdown", [False, True])
def test_expiry_while_waiting_for_sdk_lock(monkeypatch, priced_signal, method, shutdown):
    scenario = ExchangeScenario()
    queue_qualifying_second_quote(scenario)
    service = scenario.service
    adapter = service.exchange
    request_lock, call = adapter._request_lock, adapter._call
    ready, resume, contending = Event(), Event(), Event()

    def pause_request(name, **kwargs):
        if name == method:
            ready.set()
            assert resume.wait(5)
        return call(name, **kwargs)

    class ObservedLock:
        def __enter__(self):
            if ready.is_set():
                contending.set()
            return request_lock.__enter__()

        def __exit__(self, *exc):
            return request_lock.__exit__(*exc)

    monkeypatch.setattr(adapter, "_call", pause_request)
    monkeypatch.setattr(adapter, "_request_lock", ObservedLock())
    with ThreadPoolExecutor(max_workers=1) as pool:
        trade = pool.submit(service.execute, priced_signal)
        assert ready.wait(5)
        with request_lock:
            resume.set()
            assert contending.wait(5)
            context = service._active[priced_signal.symbol]
            assert context.entry_state is EntryState.RESERVED
            scenario.now[0] = 2
            if shutdown:
                service.shutdown()
        result = trade.result(timeout=5)

    assert context.entry_state is EntryState.RESERVED
    leverage_calls = int(method == "futures_create_order")
    if shutdown:
        assert result is None and not service._active and not scenario.alerts
        scenario.client.futures_create_order.assert_not_called()
        assert scenario.client.futures_change_leverage.call_count == leverage_calls
    else:
        assert_expired(scenario, result, leverage_calls=leverage_calls)


@pytest.mark.parametrize("lost", [False, True])
def test_late_entry_response_preserves_identity_fill_and_protection(priced_signal, lost):
    scenario = ExchangeScenario()
    sdk = scenario.client

    def submit(**args):
        response = scenario.create(**args)
        if args["type"] == "MARKET":
            assert not scenario.service._mutation_boundary.locked()
            scenario.now[0] = 3
            if lost:
                raise Timeout("synthetic-private-transport")
            pending = snapshot(args)
            sdk.futures_get_order.side_effect = [pending, response]
            return pending
        return response

    sdk.futures_create_order.side_effect = submit
    context = scenario.service.execute(priced_signal)
    client_id = sdk.futures_create_order.call_args_list[0].kwargs["newClientOrderId"]
    assert context.intent.client_order_id == client_id
    assert scenario.service._active[priced_signal.symbol] is context
    if lost:
        assert context.entry_state is EntryState.UNCERTAIN and context.order_id is None
        assert sum("submission uncertain" in message for message in scenario.alerts) == 1
        sdk.futures_get_order.side_effect = None
        sdk.futures_get_order.return_value = scenario.entries[priced_signal.symbol]
        scenario.service.monitor_once()
        sdk.futures_get_order.assert_called_once_with(symbol=priced_signal.symbol, origClientOrderId=client_id)
    else:
        assert sdk.futures_get_order.call_args_list == [call(symbol=priced_signal.symbol, orderId=42)] * 2
        assert not any("submission uncertain" in message for message in scenario.alerts)
    assert context.entry_state is EntryState.CONFIRMED and context.order_id == 42
    assert context.filled == context.remaining_exposure == 5
    assert context.protection_until == (603 if lost else 604)
    assert [call.kwargs["type"] for call in sdk.futures_create_order.call_args_list] == [
        "MARKET", "LIMIT", "STOP_MARKET",
    ]
    assert not any("timed out" in message or "synthetic-private" in message for message in scenario.alerts)


def test_cmp_has_no_price_authorization_deadline():
    scenario = ExchangeScenario()

    def slow_quote(symbol):
        scenario.now[0] = 3
        return dict(symbol=symbol, markPrice="100")

    scenario.client.futures_mark_price.side_effect = slow_quote
    context = scenario.service.execute(parse_signal("long BTCUSDT entry CMP"))
    assert context.filled == 5 and context.protection_until == 603
