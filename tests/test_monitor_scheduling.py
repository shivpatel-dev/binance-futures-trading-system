from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
from threading import Event
from unittest.mock import Mock

import pytest
from requests.exceptions import Timeout

from binance_bot.exchange import ExchangeError
from binance_bot.models import ProtectionMonitoringState as Monitoring, ProtectionSubmissionState
from .test_entry_ownership import api_error, entry_setup, signal, snapshot
from .test_independent_protection_outcomes import reject_take_profit
from .test_protection_cleanup import CleanupScenario
from .test_protection_ownership import ExchangeScenario
from .test_protection_submission_reconciliation import submit_with_lost_ack


def lock_available(lock):
    if not lock.acquire(blocking=False):
        return False
    lock.release()
    return True


@pytest.mark.parametrize("busy", [("BTCUSDT",), ("BTCUSDT", "SOLUSDT")])
def test_entry_fill_waits_do_not_block_another_symbols_protection(busy):
    scenario = ExchangeScenario()
    service = scenario.service
    symbols = scenario.client.futures_exchange_info.return_value["symbols"]
    symbols.append(dict(symbols[0], symbol="SOLUSDT"))
    waiting, release = Event(), Event()

    def create(**args):
        if args["type"] == "MARKET" and args["symbol"] in busy:
            scenario.entries[args["symbol"]] = snapshot(args)
            return scenario.entries[args["symbol"]]
        return scenario.create(**args)

    def wait_for_fill(seconds):
        # The worker still owns its symbol lock but has released the SDK lock.
        waiting.set()
        assert release.wait(15)

    scenario.client.futures_create_order.side_effect = create
    service.wait = wait_for_fill
    with ThreadPoolExecutor(max_workers=len(busy) + 1) as pool:
        workers = []
        try:
            for symbol in busy:
                waiting.clear()
                workers.append(pool.submit(service.execute, signal(symbol=symbol)))
                assert waiting.wait(5)
                assert service._active[symbol].observed_status == "NEW"
                assert not lock_available(service._symbol_lock(symbol))

            scenario.on_protection = reject_take_profit
            eth = service.execute(signal(symbol="ETHUSDT"))
            assert eth.protection_monitoring is Monitoring.UNRESOLVED
            scenario.on_protection = None
            assert list(service._active) == [*busy, "ETHUSDT"]
            pool.submit(service.monitor_once).result(timeout=5)
            assert eth.protection_monitoring is Monitoring.VERIFIED
            assert all(not worker.done() for worker in workers)
        finally:
            scenario.now[0] = service.config.order_lifetime_sec
            release.set()
        pending = [worker.result(timeout=5) for worker in workers]

    for context in pending:
        assert context.reconcile_attempts == 0 and context.filled == 0
        symbol = context.signal.symbol
        scenario.entries[symbol].update(status="FILLED", executedQty="5", avgPrice="100")
        scenario.expose(long="5", symbol=symbol)
    service.monitor_once()
    for context in pending:
        assert context.reconcile_attempts == 1
        assert context.protection_monitoring is Monitoring.VERIFIED


def assert_busy_passes_leave_lifecycles_untouched(scenario, times):
    service = scenario.service
    before = deepcopy(service._active)
    scenario.client.reset_mock()
    with ThreadPoolExecutor(max_workers=1) as monitor, ExitStack() as locks:
        for symbol in before:
            locks.enter_context(service._symbol_lock(symbol))
        for now in times:
            scenario.now[0] = now
            monitor.submit(service.monitor_once).result(timeout=5)
            assert service._active == before
            assert not scenario.client.mock_calls


def test_all_busy_passes_preserve_cancellation_and_uncertain_entry_budgets():
    scenario = CleanupScenario()
    scenario.client.futures_cancel_algo_order.side_effect = Timeout()
    assert not scenario.cleanup()
    cancellation = scenario.sl.cancellation
    assert cancellation.lookup_attempts == 1 and cancellation.next_lookup_at == 5

    scenario.client.futures_create_order.side_effect = Timeout()
    eth = scenario.service.execute(signal(symbol="ETHUSDT"))
    scenario.client.futures_get_order.side_effect = api_error(-2013)
    scenario.service.monitor_once()
    assert eth.lookup_attempts == 1 and eth.next_lookup_at == 5

    scenario.retire("algo")
    assert_busy_passes_leave_lifecycles_untouched(scenario, [4, 5, 10, 15])
    scenario.service.monitor_once()
    assert cancellation.lookup_attempts == 2 and "BTCUSDT" not in scenario.service._active
    assert eth.lookup_attempts == 2 and eth.next_lookup_at == 20


def test_deferral_past_deadline_allows_lookup_but_no_repair():
    scenario = ExchangeScenario()
    context, tp, _ = submit_with_lost_ack(scenario, "ordinary")
    assert context.protection_until == 600 and context.protection_monitoring is Monitoring.UNRESOLVED
    assert_busy_passes_leave_lifecycles_untouched(scenario, [1, 599, 600, 605])

    scenario.service.monitor_once()
    scenario.service.monitor_once()
    assert context.protection_until == 600 and context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert tp.state is ProtectionSubmissionState.PRESENT
    scenario.client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=tp.intent.client_id)
    scenario.client.futures_create_order.assert_not_called()
    assert sum("Unresolved protection monitoring expired" in alert for alert in scenario.alerts) == 1


@pytest.mark.parametrize("replace_context", [False, True])
def test_monitor_revalidates_snapshot_after_acquiring_symbol_lock(monkeypatch, replace_context):
    service, client, _, _ = entry_setup()
    client.futures_create_order.side_effect = Timeout()
    previous = service.execute(signal())
    client.reset_mock()
    lock = service._symbol_lock("BTCUSDT")

    def acquire(*args, **kwargs):
        # Model a lifecycle change between the monitor snapshot and lock acquisition.
        with lock, service._lock:
            del service._active["BTCUSDT"]
            if replace_context:
                service._active["BTCUSDT"] = deepcopy(previous)  # Equal value, different owner.
        return lock.acquire(*args, **kwargs)

    observed = Mock(wraps=lock)
    observed.acquire.side_effect = acquire
    monkeypatch.setitem(service._symbol_locks, "BTCUSDT", observed)
    with ThreadPoolExecutor(max_workers=1) as monitor:
        monitor.submit(service.monitor_once).result(timeout=5)
        observed.acquire.assert_called_once_with(blocking=False)
        assert lock_available(lock)
    assert not client.mock_calls and previous.lookup_attempts == 0


@pytest.mark.parametrize("failure", [None, ExchangeError, TypeError])
def test_monitor_holds_only_symbol_lock_during_position_read_and_releases_on_exit(failure):
    scenario = ExchangeScenario()
    service = scenario.service
    service.execute(signal())
    reading, resume = Event(), Event()
    position = service.exchange.position

    def read(*args, **kwargs):
        reading.set()
        assert resume.wait(10)
        if failure:
            raise failure("synthetic failure")
        return position(*args, **kwargs)

    service.exchange.position = read
    lock = service._symbol_lock("BTCUSDT")
    with ThreadPoolExecutor(max_workers=1) as monitor:
        result = monitor.submit(service.monitor_once)
        try:
            assert reading.wait(5)
            assert not lock_available(lock)
            assert lock_available(service._lock)
        finally:
            resume.set()
        if failure is TypeError:
            with pytest.raises(TypeError, match="synthetic failure"):
                result.result(timeout=5)
        else:
            result.result(timeout=5)
        assert lock_available(lock)
    if failure is ExchangeError:
        assert any("Monitor state unknown" in alert for alert in scenario.alerts)


def test_busy_monitor_returns_to_poll_wait_and_stops_before_final_reconciliation(monkeypatch):
    service, client, _, _ = entry_setup()
    client.futures_create_order.side_effect = Timeout()
    client.futures_get_order.side_effect = api_error(-2013)
    context = service.execute(signal())
    service.wake.clear()
    ready, polling = Event(), Event()
    wait = service.wake.wait

    def poll(timeout):
        polling.set()
        return wait(timeout)

    monkeypatch.setattr(service.wake, "wait", poll)
    lock = service._symbol_lock("BTCUSDT")
    observed = Mock(wraps=lock)
    with ThreadPoolExecutor(max_workers=1) as pool, lock:
        with monkeypatch.context() as patch:
            patch.setitem(service._symbol_locks, "BTCUSDT", observed)
            monitor = pool.submit(service.monitor, ready.set)
            try:
                assert ready.wait(5) and polling.wait(5)
                polling.clear()
                service.on_user_update({"e": "ACCOUNT_UPDATE"})
                assert polling.wait(5)
            finally:
                service.shutdown()
            monitor.result(timeout=5)
            assert observed.acquire.call_count == 2
            client.futures_get_order.assert_not_called()

    service.reconcile_shutdown()
    assert context.lookup_attempts == 1
    client.futures_get_order.assert_called_once_with(symbol="BTCUSDT", origClientOrderId=context.intent.client_order_id)
