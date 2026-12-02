from dataclasses import replace
from decimal import Decimal
from unittest.mock import Mock, call

import pytest
from requests.exceptions import Timeout

from binance_bot.exchange import ExchangeError
from binance_bot.models import EntryState
from .test_entry_ownership import api_error, entry_setup, signal, snapshot


@pytest.fixture
def entry():
    service, client, now, alerts = entry_setup()
    service.config = replace(service.config, order_lifetime_sec=1)
    service.ensure_protection = Mock(return_value=True)

    def report(status, **fields):
        args = client.futures_create_order.call_args.kwargs
        return dict(snapshot(args, status=status), **fields)

    client.futures_create_order.side_effect = lambda **args: snapshot(args)
    return service, client, now, alerts, report


@pytest.mark.parametrize("cancel_error", [api_error(-2011), Timeout()], ids=["rejected", "lost-ack"])
def test_cancel_exception_immediately_finds_racing_full_fill(entry, cancel_error):
    service, client, now, _, report = entry
    queries = iter(["PARTIALLY_FILLED", "FILLED"])

    def query(**identity):
        assert now[0] == 0
        assert identity == {"symbol": "BTCUSDT", "orderId": 42}
        if next(queries) == "PARTIALLY_FILLED":
            return report("PARTIALLY_FILLED", executedQty="2", avgPrice="98")
        return report("FILLED", avgPrice="0", cumQuote="515")

    def cancel(**identity):
        assert identity == {"symbol": "BTCUSDT", "orderId": 42}
        raise cancel_error

    client.futures_get_order.side_effect = query
    client.futures_cancel_order.side_effect = cancel
    context = service.execute(signal())

    assert [request[0] for request in client.mock_calls if request[0] in {
        "futures_get_order", "futures_cancel_order"
    }] == ["futures_get_order", "futures_cancel_order", "futures_get_order"]
    assert context.observed_status == "FILLED"
    assert context.observed_quantity == context.filled == 5
    assert context.average == 103
    service.ensure_protection.assert_called_once_with(context, filled_quantity=Decimal(5))
    client.futures_create_order.assert_called_once()


@pytest.mark.parametrize("interim", [
    dict(status="PARTIALLY_FILLED", executedQty="3", avgPrice="101"),
    dict(status="EXPIRED", executedQty="3", avgPrice="101"),
    dict(status="FILLED", executedQty="5", avgPrice="101"),
    dict(status="CANCELED", executedQty="2", avgPrice="100"),
    dict(status="CANCELED", executedQty="4", avgPrice="101"),
    None,
], ids=["nonterminal", "different-terminal", "filled-conflict", "decreasing-fill", "terminal-growth", "not-found"])
def test_cancel_ack_records_extra_fill_but_requires_consistent_terminal_query(entry, interim):
    service, client, now, alerts, report = entry

    def read_after_cancel(**identity):
        if interim is None:
            raise api_error(-2013)
        return report(**interim)

    def cancel(**identity):
        context = service._active["BTCUSDT"]
        assert context.observed_quantity == 2 and context.filled == 0
        return report("CANCELED", executedQty="3", avgPrice="102")

    client.futures_get_order.side_effect = lambda **_: (
        read_after_cancel() if client.futures_cancel_order.called
        else report("PARTIALLY_FILLED", executedQty="2", avgPrice="100")
    )
    client.futures_cancel_order.side_effect = cancel
    context = service.execute(signal())

    assert context.observed_status == "CANCELED" and context.observed_quantity == 3
    assert context.filled == 0 and not context.terminal_fill_ready
    assert not service.cleanup_if_flat("BTCUSDT")
    assert service.execute(signal("short")) is None
    service.ensure_protection.assert_not_called()
    assert client.futures_get_order.call_count == 2

    now[0] = 10
    service.monitor_once()
    assert context.filled == 0 and context.observed_quantity == 3
    assert any("Monitor state unknown" in message for message in alerts)
    client.futures_cancel_order.assert_called_once_with(symbol="BTCUSDT", orderId=42)
    client.futures_get_order.side_effect = lambda **_: report("CANCELED", executedQty="3")
    now[0] = 15
    service.monitor_once()

    assert context.filled == 3 and context.average == 102
    service.ensure_protection.assert_called_once_with(context, filled_quantity=Decimal(3))
    client.futures_create_order.assert_called_once()


@pytest.mark.parametrize("changes", [
    None, {"executedQty": "NaN"}, {"origQty": "7"}, {"clientOrderId": "foreign"},
    {"orderId": 43}, {"symbol": "ETHUSDT"}, {"positionSide": "LONG"},
])
def test_cancel_response_with_invalid_evidence_cannot_complete_entry(entry, changes):
    service, client, now, _, report = entry
    client.futures_get_order.side_effect = lambda **_: report("PARTIALLY_FILLED", executedQty="2")
    client.futures_cancel_order.side_effect = lambda **_: (
        None if changes is None else dict(report("CANCELED", executedQty="3"), **changes)
    )
    context = service.execute(signal())

    assert context.observed_quantity == 2 and context.observed_status == "PARTIALLY_FILLED"
    assert context.filled == 0
    assert client.futures_get_order.call_count == 2
    service.ensure_protection.assert_not_called()

    client.futures_get_order.side_effect = lambda **_: report("CANCELED", executedQty="3", avgPrice="101")
    now[0] = 5
    service.monitor_once()
    assert context.filled == 3
    service.ensure_protection.assert_called_once_with(context, filled_quantity=Decimal(3))
    client.futures_cancel_order.assert_called_once()


def test_partial_ack_and_reads_retain_cumulative_quantity_across_handoff(entry):
    service, client, now, _, report = entry
    client.futures_create_order.side_effect = lambda **_: report("PARTIALLY_FILLED", executedQty="2", avgPrice="98")
    client.futures_get_order.side_effect = api_error(-2013)
    context = service.execute(signal())
    assert context.observed_quantity == 2 and context.observed_average == 98
    assert not context.filled

    client.futures_get_order.side_effect = lambda **_: report("CANCELED", executedQty="1", avgPrice="97")
    service.monitor_once()
    assert context.observed_quantity == 2 and context.observed_average == 98
    assert context.observed_status == "PARTIALLY_FILLED" and not context.terminal_fill_ready
    client.futures_cancel_order.assert_not_called()
    service.ensure_protection.assert_not_called()

    client.futures_get_order.side_effect = lambda **_: report("CANCELED", executedQty="3")
    now[0] += 5
    service.monitor_once()
    assert context.observed_quantity == 3 and context.observed_status == "CANCELED"
    assert context.observed_average == 0
    service.ensure_protection.assert_not_called()

    client.futures_get_order.side_effect = lambda **_: report("CANCELED", executedQty="3", cumQuote="303")
    now[0] += 5
    service.monitor_once()
    assert context.filled == 3 and context.average == 101
    service.ensure_protection.assert_called_once_with(context, filled_quantity=Decimal(3))


def test_second_cancellation_requires_fresh_partial_query_and_is_last_attempt(entry):
    service, client, now, alerts, report = entry
    client.futures_cancel_order.side_effect = Timeout()

    def query(**identity):
        if client.futures_get_order.call_count == 1:
            return report("PARTIALLY_FILLED", executedQty="2", avgPrice="100")
        raise api_error(-2013)

    client.futures_get_order.side_effect = query
    context = service.execute(signal())
    assert context.observed_quantity == 2
    client.futures_cancel_order.assert_called_once()
    assert client.futures_get_order.call_count == 2

    service.monitor_once()  # No trustworthy read after the first cancellation.
    now[0] = 6
    client.futures_get_order.side_effect = lambda **_: report("PARTIALLY_FILLED", executedQty="1")
    service.monitor_once()  # The cooldown expired, but the cumulative quantity conflicts.
    client.futures_cancel_order.assert_called_once()

    client.futures_get_order.side_effect = lambda **_: report("PARTIALLY_FILLED", executedQty="3")
    for timestamp in (11, 11, 12, 16, 21, 26, 31, 1000):
        now[0] = timestamp
        service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
        service.monitor_once()

    assert client.futures_cancel_order.call_args_list == [call(symbol="BTCUSDT", orderId=42)] * 2
    assert client.futures_get_order.call_args_list == [call(symbol="BTCUSDT", orderId=42)] * 9
    assert context.observed_quantity == 3 and context.entry_state == EntryState.CONFIRMED
    assert context.filled == 0 and service._active == {"BTCUSDT": context}
    assert not service.cleanup_if_flat("BTCUSDT")
    assert service.execute(signal()) is None and service.execute(signal("short")) is None
    assert sum("operator reconciliation required" in message and context.intent.client_order_id in message
               and "executed qty=3" in message for message in alerts) == 1
    client.futures_create_order.assert_called_once()
    service.ensure_protection.assert_not_called()


def test_cancel_cooldown_applies_to_fresh_partial_query_in_worker(entry):
    service, client, now, _, report = entry
    service.config = replace(service.config, order_lifetime_sec=7)
    client.futures_get_order.side_effect = lambda **_: report("PARTIALLY_FILLED", executedQty="2")
    canceled_at = []

    def lose_ack(**identity):
        canceled_at.append(now[0])
        raise Timeout()

    client.futures_cancel_order.side_effect = lose_ack
    context = service.execute(signal())

    assert canceled_at == [0, 5]
    assert context.observed_quantity == 2 and not context.filled
    assert client.futures_get_order.call_count == 9


def test_zero_fill_nonterminal_uses_bounded_monitor_without_canceling_or_releasing(entry):
    service, client, now, alerts, report = entry
    client.futures_get_order.side_effect = lambda **_: report("NEW")
    context = service.execute(signal())

    for timestamp in (1, 1, 5, 6, 11, 16, 21, 26, 1000):
        now[0] = timestamp
        service.monitor_once()

    assert context.entry_state == EntryState.CONFIRMED and context.observed_status == "NEW"
    assert context.observed_quantity == 0 and not service.cleanup_if_flat("BTCUSDT")
    assert service.execute(signal("short")) is None
    assert sum("operator reconciliation required" in message and "last status=NEW" in message
               for message in alerts) == 1
    assert client.futures_get_order.call_count == 7
    client.futures_position_information.assert_called_once()  # Only admission checks flatness.
    client.futures_cancel_order.assert_not_called()
    client.futures_create_order.assert_called_once()


def test_protection_failure_preserves_final_fill_for_monitor(entry):
    service, client, _, _, report = entry
    client.futures_get_order.side_effect = lambda **_: (
        report("CANCELED", executedQty="3", avgPrice="104") if client.futures_cancel_order.called
        else report("PARTIALLY_FILLED", executedQty="2", avgPrice="100")
    )
    client.futures_cancel_order.side_effect = lambda **_: report("CANCELED", executedQty="3")
    service.ensure_protection.side_effect = [ExchangeError("synthetic protection failure"), True]
    context = service.execute(signal())
    assert context.filled == 0 and context.terminal_fill_ready
    assert context.observed_quantity == 3 and context.observed_status == "CANCELED"
    assert not service.cleanup_if_flat("BTCUSDT")

    service.monitor_once()

    assert context.filled == 3 and context.average == 104
    assert service.ensure_protection.call_args_list == [call(context, filled_quantity=Decimal(3))] * 2
    assert client.futures_get_order.call_count == 2
    client.futures_cancel_order.assert_called_once()
    client.futures_create_order.assert_called_once()


def test_cancellation_programming_error_surfaces_even_if_follow_up_query_fails(entry):
    service, client, _, _, report = entry

    def query(**identity):
        if client.futures_cancel_order.called:
            raise api_error(-2013)
        return report("PARTIALLY_FILLED", executedQty="2")

    client.futures_get_order.side_effect = query
    client.futures_cancel_order.side_effect = TypeError("synthetic cancellation bug")

    with pytest.raises(TypeError, match="synthetic cancellation bug"):
        service.execute(signal())

    assert client.futures_get_order.call_count == 2
    assert service._active["BTCUSDT"].observed_quantity == 2
    assert service.execute(signal("short")) is None
    service.ensure_protection.assert_not_called()
