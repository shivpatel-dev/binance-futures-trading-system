from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import pytest

from binance_bot.exchange import ExchangeError
from binance_bot.models import ProtectionMonitoringState as Monitoring
from binance_bot.models import ProtectionState as Coverage
from binance_bot.models import ProtectionSubmissionState
from .test_entry_ownership import api_error, assert_no_cleanup, signal
from .test_independent_protection_outcomes import reject_take_profit
from .test_protection_ownership import ExchangeScenario
from .test_protection_submission_reconciliation import submit_with_lost_ack


def expiry_alerts(scenario):
    return [alert for alert in scenario.alerts if "Unresolved protection monitoring expired" in alert]


def reject_protection(_):
    raise api_error(-2022)


def test_fill_and_deadline_are_established_before_successful_initial_protection():
    scenario = ExchangeScenario()
    scenario.now[0] = 37
    position = scenario.client.futures_position_information.side_effect

    def check_first_position(symbol, version):
        if symbol in scenario.entries and not scenario.writes:
            context = scenario.service._active[symbol]
            assert context.filled == 5 and context.protection_monitoring is Monitoring.NOT_YET_VERIFIED
        return position(symbol, version)

    def delay_first_write(args):
        if args["type"] == "LIMIT":
            context = scenario.service._active["BTCUSDT"]
            assert context.filled == 5 and context.average == 100 and context.protection_until == 637
            assert context.protection_monitoring is Monitoring.UNRESOLVED
            assert context.latest_protection_coverage == (Coverage.ABSENT, Coverage.ABSENT)
            scenario.now[0] = 40

    scenario.client.futures_position_information.side_effect = check_first_position
    scenario.on_protection = delay_first_write
    context = scenario.service.execute(signal())
    assert context.protection_until == 637 and context.protection_monitoring is Monitoring.VERIFIED
    assert context.latest_protection_coverage == (Coverage.VERIFIED, Coverage.VERIFIED)

    scenario.now[0] = 636
    scenario.service.monitor_once()
    reads = scenario.client.futures_get_open_orders.call_count
    for now in (637, 642, 800):
        scenario.now[0] = now
        scenario.service.on_user_update({"e": "ALGO_UPDATE"})
        assert scenario.service.wake.is_set()
        scenario.service.monitor_once()
    assert scenario.client.futures_get_open_orders.call_count == reads
    assert context.protection_monitoring is Monitoring.EXPIRED_VERIFIED
    assert context.latest_protection_coverage == (Coverage.VERIFIED, Coverage.VERIFIED)
    assert not expiry_alerts(scenario) and len(scenario.writes) == 2
    assert scenario.service._active["BTCUSDT"] is context


@pytest.mark.parametrize("initial_failure", ["absent", "partial", "unavailable"])
def test_unresolved_initial_coverage_escalates_once_at_expiry(initial_failure):
    scenario = ExchangeScenario()
    if initial_failure == "unavailable":
        position = scenario.client.futures_position_information.side_effect

        def fail_after_admission(symbol, version):
            if symbol in scenario.entries:
                raise api_error(-2013)
            return position(symbol, version)

        scenario.client.futures_position_information.side_effect = fail_after_admission
        expected = (Coverage.UNKNOWN, Coverage.UNKNOWN)
    elif initial_failure == "partial":
        scenario.on_protection = reject_take_profit
        expected = (Coverage.ABSENT, Coverage.VERIFIED)
    else:
        scenario.on_protection = reject_protection
        expected = (Coverage.ABSENT, Coverage.ABSENT)

    context = scenario.service.execute(signal())
    assert context.filled == context.observed_quantity == 5 and context.average == 100
    assert context.protection_until == 600 and context.protection_monitoring is Monitoring.UNRESOLVED
    assert context.latest_protection_coverage == expected
    assert scenario.service.reconcile(context)
    scenario.now[0] = 595
    scenario.service.monitor_once()
    assert not expiry_alerts(scenario)
    writes = len(scenario.writes)

    for now in (600, 600, 601, 800):
        scenario.now[0] = now
        scenario.service.on_user_update({"e": "ORDER_TRADE_UPDATE"})
        scenario.service.monitor_once()
        assert not scenario.service.ensure_protection(context)
        if initial_failure == "unavailable":
            with pytest.raises(ExchangeError, match="futures_position_information"):
                scenario.service.cleanup_if_flat("BTCUSDT")
        else:
            assert not scenario.service.cleanup_if_flat("BTCUSDT")

    alert, = expiry_alerts(scenario)
    assert "[BTCUSDT]" in alert and context.intent.client_order_id in alert
    assert "orderId=42, confirmed qty=5.000" in alert
    exposure = "unknown" if initial_failure == "unavailable" else "5.000"
    assert f"last known attributable exposure={exposure}" in alert
    assert f"take-profit={expected[0].value}, stop-loss={expected[1].value}" in alert
    assert "600-second automatic repair window ended, operator reconciliation required" in alert
    assert "synthetic-private-value" not in alert
    assert scenario.client.futures_get_order.call_count == 1
    assert context.reconcile_attempts == 0 and context.protection_until == 600
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert scenario.service._active["BTCUSDT"] is context and len(scenario.writes) == writes
    assert_no_cleanup(scenario.client)


@pytest.mark.parametrize("observation", ["inadequate", "unknown", "conflict", "flat"])
def test_new_observation_invalidates_previously_verified_coverage(observation):
    scenario = ExchangeScenario()
    context = scenario.service.execute(signal())
    assert context.protection_monitoring is Monitoring.VERIFIED
    if observation == "inadequate":
        scenario.algo["BTCUSDT"][0]["triggerPrice"] = "98"
        expected = (Coverage.VERIFIED, Coverage.INADEQUATE)
    elif observation == "unknown":
        scenario.position["BTCUSDT"] = []
        expected = (Coverage.UNKNOWN, Coverage.UNKNOWN)
    elif observation == "flat":
        scenario.expose()
        scenario.client.futures_cancel_order.side_effect = api_error(-2011)
        expected = (Coverage.UNKNOWN, Coverage.UNKNOWN)
    else:
        scenario.expose(long="6")
        expected = (Coverage.UNKNOWN, Coverage.UNKNOWN)

    scenario.now[0] = 599
    scenario.service.monitor_once()
    assert context.latest_protection_coverage == expected
    assert context.protection_monitoring is Monitoring.UNRESOLVED
    scenario.now[0] = 600
    scenario.service.monitor_once()
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert len(expiry_alerts(scenario)) == 1 and len(scenario.writes) == 2
    if observation == "conflict":
        assert context.ownership_conflict == "exposure exceeds verified entry fill"
        scenario.expose()
        assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert scenario.service._active["BTCUSDT"] is context


@pytest.mark.parametrize("now", [599.999, 600, 601])
def test_repair_recovers_only_before_original_deadline(now):
    scenario = ExchangeScenario()
    scenario.on_protection = reject_take_profit
    context = scenario.service.execute(signal())
    scenario.now[0] = 150
    scenario.service.monitor_once()
    assert len(scenario.writes) == 3 and context.protection_until == 600

    scenario.on_protection = None
    scenario.now[0] = now
    scenario.service.monitor_once()
    if now < 600:
        assert len(scenario.writes) == 4 and context.protection_monitoring is Monitoring.VERIFIED
    else:
        assert len(scenario.writes) == 3 and context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    scenario.now[0] = 605
    scenario.service.monitor_once()
    assert context.protection_until == 600
    assert len(expiry_alerts(scenario)) == (0 if now < 600 else 1)


def test_initial_coverage_read_reaches_deadline_before_any_write():
    scenario = ExchangeScenario()
    read = scenario.client.futures_get_open_algo_orders.side_effect

    def delayed_read(symbol):
        if symbol in scenario.entries:
            scenario.now[0] = 600
        return read(symbol)

    scenario.client.futures_get_open_algo_orders.side_effect = delayed_read
    context = scenario.service.execute(signal())
    assert context.filled == 5 and context.protection_until == 600
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert not scenario.writes and not context.protection_submissions


@pytest.mark.parametrize("expires_during", ["take-profit", "close-position stop", "quantity fallback recheck"])
def test_inflight_write_retains_evidence_without_authorizing_next_write(expires_during):
    scenario = ExchangeScenario()
    read = scenario.client.futures_get_open_algo_orders.side_effect

    def finish_recheck(symbol):
        if expires_during == "quantity fallback recheck" and scenario.now[0] == 599:
            scenario.now[0] = 600
        return read(symbol)

    def finish_at_deadline(args):
        if expires_during == "take-profit" and args["type"] == "LIMIT":
            scenario.now[0] = 600
        if args["type"] == "STOP_MARKET":
            scenario.now[0] = 599 if expires_during == "quantity fallback recheck" else 600
            raise api_error(-4136)

    scenario.client.futures_get_open_algo_orders.side_effect = finish_recheck
    scenario.on_protection = finish_at_deadline
    context = scenario.service.execute(signal())
    tp, *stops = context.protection_submissions.values()
    assert tp.observation is not None and tp.state is ProtectionSubmissionState.PRESENT
    assert context.latest_protection_coverage == (Coverage.VERIFIED, Coverage.ABSENT)
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    if expires_during == "take-profit":
        assert not stops and len(scenario.writes) == 1
    else:
        stop, = stops
        assert stop.state is ProtectionSubmissionState.REJECTED and len(scenario.writes) == 2
        assert scenario.writes[-1]["closePosition"] is True
    assert len(expiry_alerts(scenario)) == 1


def test_deadline_is_checked_after_waiting_for_shared_sdk_lock(monkeypatch):
    scenario = ExchangeScenario()
    adapter = scenario.service.exchange
    about_to_request, resume, entering_lock = Event(), Event(), Event()
    call = adapter._call
    request_lock = adapter._request_lock

    class ObservedLock:
        def __enter__(self):
            if about_to_request.is_set():
                entering_lock.set()
            return request_lock.__enter__()

        def __exit__(self, *exc):
            return request_lock.__exit__(*exc)

    def pause_before_protection_request(method, **kwargs):
        if kwargs.get("protection_submission"):
            about_to_request.set()
            assert resume.wait(5)
        return call(method, **kwargs)

    monkeypatch.setattr(adapter, "_call", pause_before_protection_request)
    monkeypatch.setattr(adapter, "_request_lock", ObservedLock())
    with ThreadPoolExecutor(max_workers=1) as worker:
        future = worker.submit(scenario.service.execute, signal())
        assert about_to_request.wait(5)
        with request_lock:
            resume.set()
            assert entering_lock.wait(5)
            scenario.now[0] = 600
        context = future.result(timeout=5)

    assert not scenario.writes and not context.protection_submissions
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF


def test_late_reconciliation_updates_evidence_without_clearing_handoff():
    scenario = ExchangeScenario()
    context, stop, _ = submit_with_lost_ack(scenario, "algo")
    assert context.filled == 5 and context.protection_until == 600
    assert context.latest_protection_coverage == (Coverage.VERIFIED, Coverage.UNKNOWN)
    assert stop.observation is None and stop.attempts == 0

    scenario.now[0] = 600
    scenario.service.monitor_once()
    alert, = expiry_alerts(scenario)
    assert f"algo {stop.intent.client_id} exchange ID=unknown" in alert
    scenario.client.futures_get_algo_order.assert_called_once_with(clientAlgoId=stop.intent.client_id)
    assert stop.state is ProtectionSubmissionState.PRESENT and stop.observation is not None
    assert context.latest_protection_coverage == (Coverage.VERIFIED, Coverage.VERIFIED)
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert not scenario.service.ensure_protection(context) and len(scenario.writes) == 2

    scenario.expose()
    scenario.retire("ordinary")
    scenario.retire("algo")
    assert not scenario.service.cleanup_if_flat("BTCUSDT")
    assert scenario.service.cleanup_if_flat("BTCUSDT")
    assert "BTCUSDT" not in scenario.service._active
    assert len(expiry_alerts(scenario)) == 1
    assert_no_cleanup(scenario.client)


def test_targeted_exhaustion_and_lifecycle_expiry_are_independent():
    scenario = ExchangeScenario()
    context, submission, _ = submit_with_lost_ack(scenario, "algo", visible=False)
    del scenario.protection_history[submission.intent.client_id]
    for now in (1, 2, 6, 10, 11, 70):
        scenario.now[0] = now
        scenario.service.on_user_update({"e": "ALGO_UPDATE"})
        scenario.service.monitor_once()
    assert submission.attempts == 3 and submission.next_attempt_at == 16
    assert scenario.client.futures_get_algo_order.call_count == 3
    assert not expiry_alerts(scenario)

    scenario.expose()
    scenario.retire("ordinary")
    for now in (600, 605, 625):
        scenario.now[0] = now
        scenario.service.monitor_once()
    assert scenario.client.futures_get_algo_order.call_count == 3
    assert sum("automatic protection reconciliation exhausted" in alert for alert in scenario.alerts) == 1
    assert len(expiry_alerts(scenario)) == 1 and context.protection_monitoring is Monitoring.OPERATOR_HANDOFF
    assert context.remaining_exposure == 0 and Coverage.VERIFIED not in context.latest_protection_coverage
    assert scenario.service._active["BTCUSDT"] is context and not scenario.service.cleanup_if_flat("BTCUSDT")


def test_unexpected_initial_protection_error_preserves_fill_and_submission():
    scenario = ExchangeScenario()

    def fail(_):
        raise TypeError("synthetic programming error")

    scenario.on_protection = fail
    with pytest.raises(TypeError, match="synthetic programming error"):
        scenario.service.execute(signal())
    context = scenario.service._active["BTCUSDT"]
    assert context.filled == 5 and context.average == 100 and context.protection_until == 600
    submission, = context.protection_submissions.values()
    assert submission.state is ProtectionSubmissionState.UNRESOLVED and submission.needs_query
    scenario.now[0] = 600
    scenario.service.monitor_once()
    assert context.protection_monitoring is Monitoring.OPERATOR_HANDOFF and len(scenario.writes) == 1


def test_expired_symbol_does_not_consume_another_symbols_window():
    scenario = ExchangeScenario()
    scenario.on_protection = reject_protection
    btc = scenario.service.execute(signal())
    scenario.now[0] = 500
    eth = scenario.service.execute(signal(symbol="ETHUSDT"))
    scenario.on_protection = None
    scenario.now[0] = 600
    scenario.service.monitor_once()
    assert btc.protection_monitoring is Monitoring.OPERATOR_HANDOFF and btc.protection_until == 600
    assert eth.protection_monitoring is Monitoring.VERIFIED and eth.protection_until == 1100
    assert scenario.service._active == {"BTCUSDT": btc, "ETHUSDT": eth}


def test_dry_run_never_starts_protection_monitoring():
    scenario = ExchangeScenario()
    scenario.service.config = replace(scenario.service.config, dry_run=True)
    scenario.service.execute(signal())
    scenario.now[0] = 600
    scenario.service.on_user_update({"e": "ACCOUNT_UPDATE"})
    scenario.service.monitor_once()
    assert not scenario.service._active and not expiry_alerts(scenario)
    scenario.client.futures_create_order.assert_not_called()
    scenario.client.futures_change_leverage.assert_not_called()
    assert_no_cleanup(scenario.client)
