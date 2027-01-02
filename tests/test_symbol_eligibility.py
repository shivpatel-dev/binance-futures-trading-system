from copy import deepcopy
from dataclasses import replace
from unittest.mock import Mock

import pytest
from requests.exceptions import Timeout

from binance_bot.admission import Admission
from binance_bot.exchange import ExchangeError
from binance_bot.models import EntryState
from binance_bot.telegram import MessagePipeline
from .test_entry_ownership import api_error, assert_no_cleanup, signal
from .test_protection_cleanup import CleanupScenario
from .test_protection_ownership import ExchangeScenario


def control(side):
    return dict(filterType="POSITION_RISK_CONTROL", positionControlSide=side)


def pipeline(scenario):
    service = scenario.service
    admission = Mock(ready=True)
    admission.submit.return_value = Admission.ACCEPTED
    return MessagePipeline(replace(service.config, telegram_channel_id=-123), service.exchange.entry_eligible,
                           admission, scenario.alerts.append, clock=lambda: 1000)


def assert_blocked(scenario, side="LONG"):
    service, sdk = scenario.service, scenario.client
    for dry_run in (False, True):
        service.config = service.exchange.config = replace(service.config, dry_run=dry_run)
        assert service.execute(signal(side)) is None
        assert not service._active
    assert not any("DRY_RUN MARKET" in message for message in scenario.alerts)
    sdk.futures_mark_price.assert_not_called()
    sdk.futures_change_leverage.assert_not_called()
    sdk.futures_create_order.assert_not_called()
    assert_no_cleanup(sdk)


@pytest.mark.parametrize("dual", [False, True])
@pytest.mark.parametrize("side", ["LONG", "SHORT"])
@pytest.mark.parametrize("restriction,allowed", [
    (None, {"LONG", "SHORT"}), ("NONE", {"LONG", "SHORT"}),
    ("LONG", {"SHORT"}), ("SHORT", {"LONG"}), ("BOTH", set()),
])
def test_directional_admission_and_direct_execution(dual, side, restriction, allowed):
    scenario = ExchangeScenario(dual)
    sdk = scenario.client
    row = sdk.futures_exchange_info.return_value["symbols"][0]
    if restriction is not None:
        row["filters"] = [*row["filters"], control(restriction)]
    processor = pipeline(scenario)
    args = (-123, 1, f"{side} BTCUSDT entry CMP", 900)
    if side in allowed:
        assert processor.process(*args)
        processor.admission.submit.assert_called_once_with(signal(side))
        context = scenario.service.execute(signal(side))
        assert context.filled == 5
        sdk.futures_change_leverage.assert_called_once()
        market = sdk.futures_create_order.call_args_list[0].kwargs
        assert market["type"] == "MARKET"
        assert market["side"] == ("BUY" if side == "LONG" else "SELL")
        assert market.get("positionSide", "BOTH") == (side if dual else "BOTH")
    else:
        assert not processor.process(*args)
        assert not processor.process(*args)
        processor.admission.submit.assert_not_called()
        assert processor._seen and not processor._dispatched
        assert_blocked(scenario, side)
        if allowed:
            other, = allowed
            assert processor.process(-123, 1, f"{other} BTCUSDT entry CMP", 900, edited=True)
            processor.admission.submit.assert_called_once_with(signal(other))
    sdk.futures_exchange_info.assert_called_once_with()


@pytest.mark.parametrize("fields", [
    dict(symbol="ETHONLYUSDT"), dict(status="PENDING_TRADING"), dict(status="TRADING_HALT"),
    dict(status="TRADING_CANCEL_ONLY"), dict(status="SETTLING"), dict(orderTypes=["LIMIT", "STOP_MARKET"]),
])
def test_unavailable_symbol_never_enters_or_occupies_admission(fields):
    scenario = ExchangeScenario()
    scenario.client.futures_exchange_info.return_value["symbols"][0].update(fields)
    processor = pipeline(scenario)
    assert not processor.process(-123, 1, "LONG BTCUSDT entry CMP", 900)
    processor.admission.submit.assert_not_called()
    assert processor._seen and not processor._dispatched
    assert_blocked(scenario)


@pytest.mark.parametrize("fields", [
    {"status": None}, {"status": ["TRADING"]}, {"status": "synthetic-private"}, {"status": "trading"},
    {"contractStatus": "TRADING_HALT"}, {"orderTypes": None}, {"orderTypes": "MARKET"},
    {"orderTypes": {"MARKET": True}}, {"orderTypes": []}, {"orderTypes": ["MARKET", "MARKET"]},
    {"orderTypes": ["MARKET", []]}, {"orderTypes": ["MARKET", ""]}, {"orderTypes": ["market"]},
    {"filters": None}, {"filters": {}}, {"filters": [None]}, {"filters": [{}]},
    {"filters": [{"filterType": "POSITION_RISK_CONTROL"}]},
    {"filters": [control(None)]}, {"filters": [control("synthetic-private")]},
    {"filters": [control(["LONG"])]}, {"filters": [control("long")]},
    {"filters": [dict(control("BOTH"), filterType="OTHER")]},
    {"filters": [control("LONG"), control("NONE")]}, {"filters": [control("NONE"), control("NONE")]},
    {"filters": [dict(filterType="LOT_SIZE", stepSize="1")]},
    "missing status", "missing orderTypes", "missing filters", "duplicate", "conflicting", "transport",
])
def test_bad_metadata_blocks_direct_execution_and_allows_redelivery(fields, caplog):
    scenario = ExchangeScenario()
    sdk = scenario.client
    valid = sdk.futures_exchange_info.return_value
    invalid = deepcopy(valid)
    row = invalid["symbols"][0]
    if fields == "transport":
        invalid = api_error(-1121)
    elif fields in ("duplicate", "conflicting"):
        invalid["symbols"].append(row.copy())
        if fields == "conflicting":
            row["status"] = "TRADING_HALT"
    elif isinstance(fields, str):
        del row[fields.removeprefix("missing ")]
    elif isinstance(fields.get("filters"), list):
        row["filters"].extend(fields["filters"])
    else:
        row.update(fields)
    sdk.futures_exchange_info.side_effect = [invalid, invalid, invalid, valid]
    assert_blocked(scenario)
    processor = pipeline(scenario)
    args = (-123, 1, "LONG BTCUSDT entry CMP", 900)
    with pytest.raises(ExchangeError) as error:
        processor.process(*args)
    assert not processor._seen and not processor._dispatched
    processor.admission.submit.assert_not_called()
    assert "synthetic-private" not in str(error.value) + caplog.text + str(scenario.alerts)
    assert processor.process(*args)
    assert not processor.process(*args)
    processor.admission.submit.assert_called_once_with(signal())


@pytest.mark.parametrize("canonical", [False, True], ids=["absent", "none"])
def test_misplaced_symbol_position_control_blocks_entry_until_corrected(canonical):
    scenario = ExchangeScenario()
    lookup = scenario.client.futures_exchange_info
    row = lookup.return_value["symbols"][0]
    row["contractType"] = "PERPETUAL"
    if canonical:
        row["filters"] = [*row["filters"], control("NONE")]
    valid = deepcopy(lookup.return_value)
    row["positionControlSide"] = "BOTH"

    processor = pipeline(scenario)
    args = (-123, 1, "LONG BTCUSDT entry CMP", 900)
    with pytest.raises(ExchangeError):
        processor.process(*args)
    processor.admission.submit.assert_not_called()
    assert not processor._seen and not processor._dispatched
    assert_blocked(scenario)

    lookup.return_value = valid
    assert processor.process(*args)
    processor.admission.submit.assert_called_once_with(signal())


def test_restriction_preserves_uncertain_entry_and_protection_of_reconciled_fill():
    scenario = ExchangeScenario()
    service, sdk = scenario.service, scenario.client

    def lose_ack(**args):
        scenario.create(**args)
        raise Timeout()

    sdk.futures_create_order.side_effect = lose_ack
    context = service.execute(signal())
    assert context.entry_state == EntryState.UNCERTAIN
    row = sdk.futures_exchange_info.return_value["symbols"][0]
    row["filters"] = [*row["filters"], control("BOTH")]
    scenario.now[0] += 60
    assert not service.exchange.entry_eligible(signal())
    assert not service.cleanup_if_flat("BTCUSDT")
    assert service._active["BTCUSDT"] is context
    sdk.futures_get_order.side_effect = [scenario.entries["BTCUSDT"]]
    sdk.futures_create_order.side_effect = scenario.create
    service.monitor_once()
    sdk.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=context.intent.client_order_id)
    assert context.filled == context.remaining_exposure == 5
    assert [write["type"] for write in scenario.writes] == ["LIMIT", "STOP_MARKET"]
    assert service._active["BTCUSDT"] is context
    assert_no_cleanup(sdk)


def test_cancel_only_still_allows_owned_cleanup_after_observed_flatness():
    scenario = CleanupScenario(dual=True)
    exchange = scenario.service.exchange
    scenario.client.futures_exchange_info.return_value["symbols"][0]["status"] = "TRADING_CANCEL_ONLY"
    scenario.now[0] += 60
    assert not exchange.entry_eligible(signal())
    scenario.expose(long="5")
    assert not scenario.cleanup()
    assert_no_cleanup(scenario.client)
    scenario.expose()
    assert scenario.cleanup()
    scenario.client.futures_cancel_order.assert_called_once_with(symbol="BTCUSDT", orderId=81)
    scenario.client.futures_cancel_algo_order.assert_called_once_with(clientAlgoId=scenario.sl.intent.client_id)
    assert not scenario.service._active
