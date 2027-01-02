"""Offline metadata lifetime, coordinated reads and authorization races."""
from concurrent.futures import Future, ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from threading import Barrier, Event
from unittest.mock import Mock

import pytest
from requests.exceptions import Timeout

from binance_bot.exchange import ExchangeError, Filters
from binance_bot.models import EntryState, ProtectionMonitoringState, ProtectionState, ProtectionSubmissionState
from binance_bot.signal_parser import parse_signal
from .test_entry_ownership import api_error, assert_no_cleanup, signal
from .test_protection_cleanup import CleanupScenario
from .test_protection_ownership import ExchangeScenario
from .test_symbol_eligibility import control, pipeline


def configure(scenario, **changes):
    service = scenario.service
    service.config = service.exchange.config = replace(service.config, **changes)


def test_cache_lifetime_is_monotonic_and_starts_at_successful_attempt(monkeypatch):
    s = ExchangeScenario()
    exchange, lookup = s.service.exchange, s.client.futures_exchange_info
    monkeypatch.setattr("binance_bot.exchange.time.sleep", lambda _: None)

    def retrieve():
        if lookup.call_count == 1:
            s.now[0] = 40
            raise Timeout()
        s.now[0] += 10
        return lookup.return_value

    lookup.side_effect = retrieve
    assert exchange.entry_eligible(signal()) and s.now[0] == 50
    lookup.return_value["symbols"][0]["status"] = "TRADING_HALT"
    exchange.metadata()["BTCUSDT"]["filters"].clear()
    for now, wall in [(75, 10**10), (99.999, 1)]:
        s.now[0] = now
        monkeypatch.setattr("binance_bot.exchange.time.time", lambda: wall)
        assert exchange.entry_eligible(signal())
        assert not exchange.entry_eligible(signal(symbol="UNKNOWNUSDT"))
    assert lookup.call_count == 2
    s.now[0] = 100
    assert not exchange.entry_eligible(signal())
    assert lookup.call_count == 3


@pytest.mark.parametrize("result", ["success", "timeout", "malformed", "expired"])
def test_eight_readers_share_one_refresh_and_can_recover(monkeypatch, result):
    s = ExchangeScenario()
    exchange, lookup = s.service.exchange, s.client.futures_exchange_info
    joined = Barrier(8, timeout=5)

    class ObservedRefresh(Future):
        def result(self, timeout=None):
            if not self.done():
                joined.wait()
            return super().result(timeout=5)

    def retrieve():
        if lookup.call_count == 1:
            joined.wait()  # Seven followers have captured this in-flight read.
        if result == "timeout":
            raise Timeout("synthetic-private")
        if result == "malformed":
            return {"symbols": [*lookup.return_value["symbols"], {}]}
        if result == "expired":
            s.now[0] += 60
        return lookup.return_value

    monkeypatch.setattr("binance_bot.exchange.Future", ObservedRefresh)
    backoff = Mock()
    monkeypatch.setattr("binance_bot.exchange.time.sleep", backoff)
    lookup.side_effect = retrieve
    with ThreadPoolExecutor(8) as pool:
        reads = [pool.submit(exchange.entry_eligible, signal()) for _ in range(8)]
        for read in reads:
            if result == "success":
                assert read.result(timeout=5)
            else:
                with pytest.raises(ExchangeError) as error:
                    read.result(timeout=5)
                assert "synthetic-private" not in str(error.value)
    attempts = 3 if result == "timeout" else 1
    assert lookup.call_count == attempts and backoff.call_count == attempts - 1
    lookup.side_effect = None
    assert exchange.entry_eligible(signal())
    assert lookup.call_count == attempts + (result != "success")


@pytest.mark.parametrize("prime", ["probe", "other"])
@pytest.mark.parametrize("defect", ["status", "tick", "duplicate", "minimum"])
def test_bad_cached_record_isolated_and_redeliverable(prime, defect):
    s = ExchangeScenario()
    exchange, lookup = s.service.exchange, s.client.futures_exchange_info
    valid = lookup.return_value
    bad = deepcopy(valid["symbols"][0])
    if defect == "status":
        bad["status"] = "synthetic-private"
    elif defect == "tick":
        bad["filters"][0]["tickSize"] = "NaN"
    elif defect == "duplicate":
        bad["filters"].append(dict(filterType="PRICE_FILTER", tickSize="2"))
    else:
        bad["filters"][-1]["minNotional"] = "10"
    lookup.return_value = {"symbols": [bad, valid["symbols"][1]]}
    other = signal(symbol="ETHUSDT")
    if prime == "probe":
        assert "BTCUSDT" in exchange.symbols()
    else:
        assert exchange.entry_eligible(other)
    processor = pipeline(s)
    message = (-123, 1, "LONG BTCUSDT entry CMP", 900)
    with pytest.raises(ExchangeError):
        processor.process(*message)
    assert not processor._seen and not processor._dispatched
    processor.admission.submit.assert_not_called()
    assert exchange.entry_eligible(other) and lookup.call_count == 1
    lookup.return_value = valid
    assert processor.process(*message)
    s.now[0] = 60
    lookup.side_effect = api_error(-1121)
    assert s.service.execute(signal()) is None
    assert not processor.process(*message)
    processor.admission.submit.assert_called_once_with(signal())
    assert lookup.call_count == 3
    s.client.futures_change_leverage.assert_not_called()
    s.client.futures_create_order.assert_not_called()


@pytest.mark.parametrize("change", ["removed", "halted", "restricted"])
def test_expiry_blocks_admission_and_direct_entry(change):
    s = ExchangeScenario()
    lookup = s.client.futures_exchange_info
    assert s.service.exchange.entry_eligible(signal())
    row = lookup.return_value["symbols"][0]
    if change == "removed":
        lookup.return_value["symbols"].pop(0)
    elif change == "halted":
        row["status"] = "TRADING_HALT"
    else:
        row["filters"].append(control("LONG"))
    s.now[0] = 60
    processor = pipeline(s)
    assert not processor.process(-123, 1, "LONG BTCUSDT entry CMP", 900)
    assert processor._seen and not processor._dispatched
    processor.admission.submit.assert_not_called()
    assert s.service.execute(signal()) is None
    assert lookup.call_count == 2
    s.client.futures_mark_price.assert_not_called()
    s.client.futures_change_leverage.assert_not_called()
    s.client.futures_create_order.assert_not_called()


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("change", ["resized", "halted", "failed", "malformed", "late", "expired"])
def test_refresh_after_price_wait_uses_original_deadline(dry_run, change):
    s = ExchangeScenario()
    configure(s, dry_run=dry_run, order_lifetime_sec=70 if change != "expired" else 180)
    lookup = s.client.futures_exchange_info
    s.client.futures_mark_price.side_effect = [
        dict(symbol="BTCUSDT", markPrice=price) for price in ("101", "100")
    ]

    def refresh():
        row = lookup.return_value["symbols"][0]
        if change == "halted":
            row["status"] = "TRADING_HALT"
        elif change == "failed":
            raise api_error(-1121)
        elif change == "malformed":
            row["filters"][1]["stepSize"] = "0"
        elif change == "late":
            s.now[0] = 70
        elif change == "expired":
            s.now[0] += 60
        else:
            row["filters"][1]["stepSize"] = "2"
        return lookup.return_value

    def wait(_):
        s.now[0] = 65
        lookup.side_effect = refresh

    s.service.wait = wait
    result = s.service.execute(parse_signal("long BTCUSDT entry 100"))
    assert lookup.call_count == 2
    reports = [alert for alert in s.alerts if "DRY_RUN MARKET" in alert]
    if change == "resized" and not dry_run:
        s.client.futures_change_leverage.assert_called_once_with(symbol="BTCUSDT", leverage=5)
        market = s.client.futures_create_order.call_args_list[0].kwargs
        assert market["type"] == "MARKET" and market["quantity"] == "4"
        assert result.filled == 4
    else:
        s.client.futures_change_leverage.assert_not_called()
        s.client.futures_create_order.assert_not_called()
        if change == "resized":
            assert result and "qty=4 " in reports[0]
        else:
            assert result is None and not reports
            if change == "late":
                assert any("timed out" in alert for alert in s.alerts)


def test_dry_run_expiry_during_sizing_prevents_success(monkeypatch):
    s = ExchangeScenario()
    configure(s, dry_run=True)
    size = Filters.size

    def delayed(*args):
        s.now[0] = 60
        return size(*args)

    monkeypatch.setattr(Filters, "size", delayed)
    assert s.service.execute(signal()) is None
    assert not any("DRY_RUN MARKET" in alert for alert in s.alerts)
    s.client.futures_change_leverage.assert_not_called()
    s.client.futures_create_order.assert_not_called()


def run_with_metadata_contention(monkeypatch, s, operation, at_target, release):
    """Hold the real metadata lock across the target's last validation."""
    adapter = s.service.exchange
    lock = adapter._metadata_lock
    ready, held, contending = Event(), Event(), Event()

    class ObservedLock:
        def __enter__(self):
            if not ready.is_set() and at_target():
                ready.set()
                assert held.wait(5)
                assert not lock.acquire(blocking=False)
                contending.set()
            return lock.__enter__()

        def __exit__(self, *exc):
            return lock.__exit__(*exc)

    snapshot = adapter._metadata
    monkeypatch.setattr(adapter, "_metadata_lock", ObservedLock())
    with ThreadPoolExecutor(1) as pool:
        task = pool.submit(operation)
        assert ready.wait(5)
        with lock:
            held.set()
            assert contending.wait(5)
            context = s.service._active.get("BTCUSDT")
            s.now[0] = release
        result = task.result(timeout=5)
    assert adapter.metadata_current(snapshot.generation)
    return result, context


@pytest.mark.parametrize("price", ["100", "99-100"], ids=["single", "range"])
@pytest.mark.parametrize("stage", ["dry_run", "leverage", "MARKET"])
@pytest.mark.parametrize("release", [1.999, 2, 2.001])
def test_entry_deadline_includes_metadata_lock_wait(monkeypatch, price, stage, release):
    s = ExchangeScenario()
    service, sdk = s.service, s.client
    configure(s, dry_run=stage == "dry_run")
    assert service.exchange.entry_eligible(signal())
    priced = parse_signal(f"long BTCUSDT entry {price}")
    size = Filters.size

    def finish_sizing(*args):
        s.now[0] = 1.999
        return size(*args)

    def at_target():
        if stage == "dry_run":
            return s.now[0] == 1.999
        return service._mutation_boundary.locked() and sdk.futures_change_leverage.call_count == int(stage == "MARKET")

    monkeypatch.setattr(Filters, "size", finish_sizing)
    result, reserved = run_with_metadata_contention(
        monkeypatch, s, lambda: service.execute(priced), at_target, release)
    allowed = release < 2
    reports = [alert for alert in s.alerts if "DRY_RUN MARKET" in alert]
    assert bool(reports) == (stage == "dry_run" and allowed)
    assert_no_cleanup(sdk)
    if stage == "MARKET" or (stage == "leverage" and allowed):
        sdk.futures_change_leverage.assert_called_once_with(symbol="BTCUSDT", leverage=5)
    else:
        sdk.futures_change_leverage.assert_not_called()
    if not allowed:
        sdk.futures_create_order.assert_not_called()
        assert result is None and not service._active
        assert any("timed out" in alert for alert in s.alerts)
        assert not any("uncertain" in alert for alert in s.alerts)
        if stage != "dry_run":
            assert reserved.entry_state is EntryState.RESERVED
    elif stage == "dry_run":
        sdk.futures_create_order.assert_not_called()
        assert result is not None and not service._active
    else:
        assert result is reserved is service._active["BTCUSDT"]
        assert result.entry_state is EntryState.CONFIRMED and result.filled == 5
        writes = [call.kwargs for call in sdk.futures_create_order.call_args_list]
        assert [w["type"] for w in writes] == ["MARKET", "LIMIT", "STOP_MARKET"]
        assert writes[0]["newClientOrderId"] == result.intent.client_order_id


@pytest.mark.parametrize("stage", ["LIMIT", "STOP_MARKET", "fallback"])
@pytest.mark.parametrize("release", [599.999, 600, 600.001])
def test_repair_deadline_includes_metadata_lock_wait(monkeypatch, stage, release):
    s = ExchangeScenario()
    service, sdk = s.service, s.client
    context = service.execute(signal())
    tp, sl = context.protection_submissions.values()
    retired, remaining = (tp, sl) if stage == "LIMIT" else (sl, tp)
    s.retire(retired.intent.family)
    assert not service.ensure_protection(context)  # Detect disappearance before targeted reconciliation.
    assert retired.state is ProtectionSubmissionState.UNRESOLVED
    s.now[0] = 590
    service.exchange.symbols()  # Keep this generation fresh across the repair deadline.
    s.now[0] = 599.999
    sdk.reset_mock()
    fallback = stage == "fallback"

    def reject_close(args):
        if fallback and args.get("closePosition"):
            raise api_error(-4136)

    def at_target():
        return service.exchange._request_lock.locked() and sdk.futures_create_order.call_count == int(fallback)

    s.on_protection = reject_close
    register = Mock(wraps=service._register_protection)
    monkeypatch.setattr(service, "_register_protection", register)
    run_with_metadata_contention(monkeypatch, s, service.monitor_once, at_target, release)
    allowed = release < 600
    writes = [call.kwargs for call in sdk.futures_create_order.call_args_list]
    assert len(writes) == register.call_count == int(fallback) + int(allowed)
    assert context is service._active["BTCUSDT"]
    assert context.protection_until == 600 and context.remaining_exposure == 5
    assert retired.state is ProtectionSubmissionState.TERMINAL
    assert remaining.state is ProtectionSubmissionState.PRESENT
    assert len(context.protection_submissions) == 2 + len(writes)
    if fallback:
        assert writes[0]["closePosition"] and "quantity" not in writes[0]
        assert context.protection_submissions[writes[0]["clientAlgoId"]].state is ProtectionSubmissionState.REJECTED
    if allowed:
        write = writes[-1]
        assert write["type"] == ("STOP_MARKET" if fallback else stage)
        if stage == "STOP_MARKET":
            assert write["closePosition"] and "quantity" not in write
        else:
            assert write["quantity"] == "5.000" and "closePosition" not in write
        assert context.latest_protection_coverage == (ProtectionState.VERIFIED, ProtectionState.VERIFIED)
    else:
        assert context.protection_monitoring is ProtectionMonitoringState.OPERATOR_HANDOFF
        assert context.latest_protection_coverage == (
            (ProtectionState.ABSENT, ProtectionState.VERIFIED) if stage == "LIMIT"
            else (ProtectionState.VERIFIED, ProtectionState.ABSENT))
        service.monitor_once()
        assert sdk.futures_create_order.call_count == register.call_count == int(fallback)
    assert_no_cleanup(sdk)


@pytest.mark.parametrize("stage", ["leverage", "MARKET", "LIMIT", "STOP_MARKET", "fallback"])
@pytest.mark.parametrize("change", ["expiry", "replacement"])
def test_write_requires_original_generation_at_sdk_boundary(monkeypatch, stage, change):
    s = ExchangeScenario()
    adapter, sdk = s.service.exchange, s.client
    lookup = sdk.futures_exchange_info
    other = lookup.return_value["symbols"][1]
    other["status"] = "invalid"
    if stage == "fallback":
        def reject_close(args):
            if args.get("closePosition"):
                raise api_error(-4136)
        s.on_protection = reject_close

    request_lock, call = adapter._request_lock, adapter._call
    ready, resume, contending = Event(), Event(), Event()

    class ObservedLock:
        def __enter__(self):
            if resume.is_set():
                contending.set()
            return request_lock.__enter__()

        def __exit__(self, *exc):
            return request_lock.__exit__(*exc)

    def pause(method, **kwargs):
        target = kwargs.get("type")
        if method == "futures_change_leverage":
            target = "leverage"
        if target == "STOP_MARKET" and "quantity" in kwargs:
            target = "fallback"
        if target == stage:
            ready.set()
            assert resume.wait(5)
        return call(method, **kwargs)

    monkeypatch.setattr(adapter, "_request_lock", ObservedLock())
    monkeypatch.setattr(adapter, "_call", pause)
    with ThreadPoolExecutor(1) as pool:
        task = pool.submit(s.service.execute, signal())
        try:
            assert ready.wait(5)
            if change == "replacement":
                # A bad sibling can force replacement before the TTL elapses.
                with pytest.raises(ExchangeError):
                    adapter.entry_eligible(signal(symbol="ETHUSDT"))
                other["status"] = "TRADING"
                lookup.return_value["symbols"][0]["filters"][0]["tickSize"] = "2"
                assert adapter.entry_eligible(signal(symbol="ETHUSDT"))
            with request_lock:
                resume.set()
                assert contending.wait(5)
                if change == "expiry":
                    s.now[0] = 60
        finally:
            resume.set()
        context = task.result(timeout=5)

    assert sdk.futures_change_leverage.call_count == int(stage != "leverage")
    types = [call.kwargs["type"] for call in sdk.futures_create_order.call_args_list]
    if stage in ("leverage", "MARKET"):
        assert not types and context is None and not s.service._active
        assert not any("uncertain" in alert for alert in s.alerts)
        assert any("metadata no longer current" in alert for alert in s.alerts)
    else:
        assert context.filled == 5
        assert types == {
            "LIMIT": ["MARKET", "STOP_MARKET"],
            "STOP_MARKET": ["MARKET", "LIMIT"],
            "fallback": ["MARKET", "LIMIT", "STOP_MARKET"],
        }[stage]
        assert len(context.protection_submissions) == len(types) - 1
        if stage == "LIMIT":
            assert s.writes[0]["triggerPrice"] == ("98" if change == "replacement" else "99.00")
        assert any("Protection not confirmed" in alert for alert in s.alerts)
    assert_no_cleanup(sdk)


@pytest.mark.parametrize("failure", ["transport", "duplicate", "missing"])
def test_late_authorized_fill_keeps_ownership_until_repair_recovers(failure, caplog):
    s = ExchangeScenario()
    sdk = s.client
    lookup = sdk.futures_exchange_info
    valid = lookup.return_value

    def submit(**args):
        response = s.create(**args)
        if args["type"] == "MARKET":
            s.now[0] = 60
            if failure == "transport":
                lookup.side_effect = api_error(-1121)
            elif failure == "missing":
                lookup.return_value = {"symbols": valid["symbols"][1:]}
            else:
                lookup.return_value = deepcopy(valid)
                lookup.return_value["symbols"][0]["filters"].append(dict(filterType="PRICE_FILTER", tickSize="3"))
            raise Timeout("synthetic-private")
        return response

    sdk.futures_create_order.side_effect = submit
    context = s.service.execute(signal())
    assert context.entry_state is EntryState.UNCERTAIN
    sdk.futures_get_order.side_effect = [s.entries["BTCUSDT"]]
    s.service.monitor_once()
    sdk.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=context.intent.client_order_id)
    assert context.filled == context.remaining_exposure == 5
    assert context.protection_until == 660 and not context.protection_submissions
    assert sdk.futures_create_order.call_count == 1
    assert context.latest_protection_coverage == (ProtectionState.ABSENT, ProtectionState.ABSENT)
    assert any("Protection not confirmed (take-profit=absent, stop-loss=absent)" in alert for alert in s.alerts)
    assert "synthetic-private" not in str(s.alerts) + caplog.text
    assert s.service._active["BTCUSDT"] is context
    assert_no_cleanup(sdk)

    lookup.side_effect = None
    lookup.return_value = valid
    valid["symbols"][0]["status"] = "TRADING_HALT"
    valid["symbols"][0]["filters"][0]["tickSize"] = "2"
    s.now[0] = 120
    s.service.monitor_once()
    tp, sl = s.writes
    assert tp["price"] == "100" and sl["triggerPrice"] == "98"
    assert context.protection_until == 660 and context.filled == 5
    assert context.latest_protection_coverage == (ProtectionState.VERIFIED, ProtectionState.VERIFIED)


@pytest.mark.parametrize("fallback", [False, True])
def test_failed_stop_refresh_preserves_acknowledged_take_profit_and_reports_coverage(fallback, caplog):
    s = ExchangeScenario()
    lookup = s.client.futures_exchange_info

    def expire(args):
        if args["type"] == ("STOP_MARKET" if fallback else "LIMIT"):
            s.now[0] = 60
            lookup.side_effect = api_error(-1121)
            if fallback:
                raise api_error(-4136)

    s.on_protection = expire
    context = s.service.execute(signal())
    tp, *stops = context.protection_submissions.values()
    assert tp.state is ProtectionSubmissionState.PRESENT
    assert tp.intent.client_id == s.writes[0]["newClientOrderId"]
    assert len(stops) == int(fallback)
    if fallback:
        assert stops[0].state is ProtectionSubmissionState.REJECTED
        assert stops[0].intent.client_id == s.writes[1]["clientAlgoId"]
    assert lookup.call_count == 2
    assert s.client.futures_create_order.call_count == 2 + int(fallback)
    assert context.latest_protection_coverage == (ProtectionState.VERIFIED, ProtectionState.ABSENT)
    assert any("Protection not confirmed (take-profit=verified, stop-loss=absent)" in alert for alert in s.alerts)
    assert "synthetic-private" not in caplog.text + str(s.alerts)

    s.on_protection = None
    lookup.side_effect = None
    s.service.monitor_once()
    assert lookup.call_count == 3 and s.writes[-1]["closePosition"]
    assert s.client.futures_create_order.call_count == 3 + int(fallback)
    assert context.latest_protection_coverage == (ProtectionState.VERIFIED, ProtectionState.VERIFIED)


def test_repair_and_quantity_fallback_each_refresh_from_original_prices():
    s = ExchangeScenario()
    lookup = s.client.futures_exchange_info
    row = lookup.return_value["symbols"][0]
    context = s.service.execute(signal())
    s.retire("algo")
    s.now[0] = 60
    row["filters"][0]["tickSize"] = "4"

    def reject_after_expiry(args):
        if args.get("closePosition"):
            s.now[0] = 120
            row["filters"][0]["tickSize"] = "2"
            row["filters"][1]["stepSize"] = "0.1"
            raise api_error(-4136)

    s.on_protection = reject_after_expiry
    s.service.monitor_once()
    s.service.monitor_once()
    assert lookup.call_count == 3
    original, repair, fallback = [w for w in s.writes if w["type"] == "STOP_MARKET"]
    assert [w["triggerPrice"] for w in (original, repair, fallback)] == ["99.00", "96", "98"]
    assert repair["closePosition"] and "quantity" not in repair
    assert fallback["quantity"] == "5.0" and fallback["reduceOnly"] and "closePosition" not in fallback
    assert context.protection_submissions[repair["clientAlgoId"]].state is ProtectionSubmissionState.REJECTED
    assert context.protection_submissions[fallback["clientAlgoId"]].state is ProtectionSubmissionState.PRESENT
    assert context.protection_until == 600


def test_verified_protection_observation_and_cleanup_do_not_require_metadata():
    s = CleanupScenario()
    s.now[0] = 60
    s.client.futures_exchange_info.side_effect = api_error(-1121)
    s.expose("5")
    assert s.service.ensure_protection(s.context)
    s.expose()
    assert s.cleanup()
    s.client.futures_cancel_order.assert_called_once_with(symbol="BTCUSDT", orderId=81)
    s.client.futures_cancel_algo_order.assert_called_once_with(clientAlgoId=s.sl.intent.client_id)
    s.client.futures_exchange_info.assert_not_called()
