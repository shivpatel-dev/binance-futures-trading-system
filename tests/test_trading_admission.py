from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier, Event, Thread
from unittest.mock import Mock, patch

import pytest

from binance_bot.admission import Admission, TradingAdmission, TradingWorkers
from binance_bot.config import Config
from binance_bot.signal_parser import parse_signal
from binance_bot.telegram import MessagePipeline
from binance_bot.trading import TradingService
from .fakes import FakeExchange


@contextmanager
def running_workers():
    workers = TradingWorkers()
    try:
        workers.start()
        yield workers
    finally:
        workers.shutdown()


def test_delayed_handoff_starts_full_retention_and_entry_timeout_does_not_reset_it():
    now = 0
    config = Config(telegram_channel_id=-123, order_lifetime_sec=2)
    exchange, alerts = FakeExchange(), []
    start, finished = Event(), Event()

    def wait(seconds):
        nonlocal now
        now += seconds

    service = TradingService(config, exchange, alerts.append, clock=lambda: now, wait=wait)
    with running_workers() as workers:
        handoff = workers.handoff
        job = None

        def delayed_handoff(run):
            nonlocal now, job

            def gated_run():
                assert start.wait(5)
                return run()

            job = handoff(gated_run)
            now += 10
            return job

        admission = TradingAdmission(workers, service.execute, alerts.append, initially_ready=True)
        pipeline = MessagePipeline(config, exchange.entry_eligible, admission, clock=lambda: 1000, monotonic=lambda: now)
        args = (-123, 1, "long BTCUSDT entry 80-90", 900)
        try:
            with patch.object(workers, "handoff", delayed_handoff):
                assert pipeline.process(*args)
            accepted = now
            # Registered after admission's callback, so the symbol is free on wakeup.
            job.add_done_callback(lambda _: finished.set())
            now += 20
        finally:
            start.set()
        assert finished.wait(5)
        assert alerts == ["[BTCUSDT] Entry range timed out"]
        assert not admission._outstanding
        now = accepted + 3599
        assert not pipeline.process(*args)
        now = accepted + 3600
        assert pipeline.process(-123, 1, "short BTCUSDT entry CMP", 900, edited=True, revision=950)
    assert not exchange.created


def test_same_symbol_burst_does_not_starve_unrelated_range_wait(caplog):
    config = Config(telegram_channel_id=-123, verbose_alerts=True)
    btc_waiting, eth_waiting, release = Event(), Event(), Event()
    exchange = FakeExchange()
    alerts = []

    def notify(message):
        alerts.append(message)
        if message == "[BTCUSDT] Waiting for entry range":
            btc_waiting.set()
        if message == "[ETHUSDT] Waiting for entry range":
            eth_waiting.set()

    def wait(_):
        assert release.wait(5)

    service = TradingService(config, exchange, notify, wait=wait, clock=lambda: 0)
    with running_workers() as workers:
        admission = TradingAdmission(workers, service.execute, alerts.append, initially_ready=True)
        pipeline = MessagePipeline(config, exchange.entry_eligible, admission, clock=lambda: 1000)
        try:
            assert pipeline.process(-123, 1, "long BTCUSDT entry 80-90", 900)
            assert btc_waiting.wait(5)
            for i, side in enumerate(("long", "short", "long"), 2):
                assert not pipeline.process(-123, i, f"{side} BTC/USD entry CMP", 900)
            results = [pipeline.process(-123, i, "long ETHUSDT entry 80-90", 900) for i in range(5, 45)]
            assert results == [True] + [False] * 39
            assert eth_waiting.wait(5)
            assert set(pipeline._dispatched) == {(-123, 1), (-123, 5)}
            assert caplog.text.count("symbol busy") == 42
        finally:
            pipeline.close_admission()
            service.shutdown()
            release.set()
    assert len(alerts) == 2 and not exchange.created
    assert not admission._outstanding


def test_concurrent_burst_reserves_four_unique_symbols_without_queueing():
    symbols = ["BTC", "ETH", "SOL", "XRP", "ADA", "DOT", "LTC", "BNB"]
    signals = [parse_signal(f"{side} {base}USDT entry CMP") for side in ("long", "short") for base in symbols]
    start = Barrier(len(signals))
    running = Barrier(5)
    release = Event()

    def execute(signal):
        running.wait(5)
        assert release.wait(5)

    def submit(signal):
        start.wait(5)
        return admission.submit(signal)

    with running_workers() as workers, ThreadPoolExecutor(max_workers=len(signals)) as callers:
        admission = TradingAdmission(workers, execute, pytest.fail, initially_ready=True)
        try:
            outcomes = list(callers.map(submit, signals, timeout=5))
            running.wait(5)
            accepted = [s.symbol for s, result in zip(signals, outcomes) if result is Admission.ACCEPTED]
            assert len(accepted) == len(set(accepted)) == 4
            assert outcomes.count(Admission.BUSY) == 4
            assert outcomes.count(Admission.FULL) == 8
        finally:
            release.set()
    assert not admission._outstanding


@pytest.mark.parametrize("finish", ["success", "failure", "cancel"])
def test_capacity_and_revision_eligibility_after_completion(caplog, finish):
    now = 0
    workers, notify = Mock(), Mock()
    futures = [Future() for _ in range(7)]
    workers.handoff.side_effect = futures
    admission = TradingAdmission(workers, pytest.fail, notify, initially_ready=True)
    symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT"]
    pipeline = MessagePipeline(Config(telegram_channel_id=-123), lambda signal: signal.symbol in symbols, admission,
                               clock=lambda: 1000, monotonic=lambda: now)
    for i, symbol in enumerate(symbols[:4]):
        assert pipeline.process(-123, i, f"long {symbol} entry CMP", 900)

    busy = (-123, 4, "short BTCUSDT entry CMP", 900)
    full = (-123, 5, "long ADAUSDT entry CMP", 900)
    assert not pipeline.process(*busy, edited=True, revision=950)
    assert not pipeline.process(*full)
    assert "symbol busy" in caplog.text and "capacity exhausted" in caplog.text
    assert workers.handoff.call_count == 4

    now = 30
    if finish == "success":
        futures[0].set_result(None)
    elif finish == "failure":
        futures[0].set_exception(ValueError("synthetic-private-error"))
        assert "Trading worker failed (ValueError)" in caplog.text
        assert "synthetic-private" not in caplog.text
        notify.assert_called_once()
    else:
        assert futures[0].cancel()
        assert "[BTCUSDT] Trading task canceled before execution" in caplog.text
        notify.assert_not_called()

    # Even cancellation retains the accepted identity, including across edits.
    for now in (30, 3599):
        assert not pipeline.process(-123, 0, "long BTCUSDT entry CMP", 900)
        assert not pipeline.process(-123, 0, "long ADAUSDT entry CMP", 900, edited=True, revision=960)
    assert workers.handoff.call_count == 4
    assert pipeline.process(*busy, edited=True, revision=950)
    assert not pipeline.process(*full)
    futures[1].set_result(None)
    assert pipeline.process(*full)
    assert workers.handoff.call_count == 6
    for future in futures[2:6]:
        future.set_result(None)
    assert not admission._outstanding

    now = 3600
    assert pipeline.process(-123, 0, "long BTCUSDT entry CMP", 900)
    futures[6].set_result(None)
    assert not admission._outstanding


def test_failed_submit_cannot_execute_or_consume_identity_even_if_already_enqueued():
    picked_up = Event()
    execute = Mock()
    with running_workers() as workers:
        handoff = workers.handoff
        admission = TradingAdmission(workers, execute, pytest.fail, initially_ready=True)
        pipeline = MessagePipeline(Config(telegram_channel_id=-123), lambda signal: signal.symbol == "BTCUSDT", admission,
                                   clock=lambda: 1000)
        args = (-123, 1, "long BTCUSDT entry CMP", 900)
        orphan = None

        def fail_after_pickup(run):
            nonlocal orphan

            def picked_up_call():
                picked_up.set()
                return run()

            orphan = handoff(picked_up_call)
            assert picked_up.wait(5)
            raise RuntimeError("synthetic failure after pickup")

        with patch.object(workers, "handoff", fail_after_pickup):
            with pytest.raises(RuntimeError, match="failure after pickup"):
                pipeline.process(*args)
        assert orphan.result(timeout=5) is None
        execute.assert_not_called()
        assert not pipeline._seen and not pipeline._dispatched and not admission._outstanding
        assert pipeline.process(*args)
    execute.assert_called_once()
    assert not admission._outstanding


@pytest.mark.parametrize("occupied, attempts", [(False, 100), (True, 40)])
@pytest.mark.parametrize("phase", ["before enqueue", "after enqueue"])
def test_transient_submission_failures_leave_all_slots_reusable(occupied, attempts, phase):
    started, release = Event(), Event()
    running = Barrier(5, timeout=5)
    executed = []

    def execute(signal):
        executed.append(signal.symbol)
        started.set()
        running.wait()
        assert release.wait(5)

    with running_workers() as workers:
        admission = TradingAdmission(workers, execute, pytest.fail, initially_ready=True)
        symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"]
        pipeline = MessagePipeline(Config(telegram_channel_id=-123), lambda signal: signal.symbol in symbols,
                                   admission, clock=lambda: 1000)
        args = (-123, 1, "long ETHUSDT entry CMP", 900)
        notify = workers._work.notify

        def fail(*_):
            if phase == "after enqueue":
                assert len(workers._pending) == 1
                notify()
            raise RuntimeError("synthetic handoff failure")

        target = (workers, "handoff") if phase == "before enqueue" else (workers._work, "notify")
        try:
            if occupied:
                assert admission.submit(parse_signal("long BTCUSDT entry CMP")) is Admission.ACCEPTED
                assert started.wait(5)
            with patch.object(Thread, "start", side_effect=RuntimeError("unexpected lazy startup")) as start:
                with patch.object(*target, fail):
                    for _ in range(attempts):
                        with pytest.raises(RuntimeError, match="synthetic handoff failure"):
                            pipeline.process(*args)
                        assert not workers._pending
                assert admission._outstanding == ({"BTCUSDT"} if occupied else set())
                assert not pipeline._seen and not pipeline._dispatched
                assert executed == (["BTCUSDT"] if occupied else [])

                # Only a new delivery can dispatch the failed revision.
                assert pipeline.process(*args)
                assert not pipeline.process(*args)
                for i, symbol in enumerate(symbols, 2):
                    if symbol not in admission._outstanding:
                        assert pipeline.process(-123, i, f"long {symbol} entry CMP", 900)
                running.wait()
                assert admission._outstanding == set(symbols)
                assert sorted(executed) == sorted(symbols)
                start.assert_not_called()
        finally:
            release.set()
    assert not admission._outstanding


def test_repeated_worker_start_failures_abort_initialization_without_accumulation():
    for _ in range(4):
        workers = TradingWorkers()
        try:
            with patch.object(Thread, "start", side_effect=RuntimeError("synthetic startup failure")) as start:
                with pytest.raises(RuntimeError, match="Trading worker initialization failed"):
                    workers.start()
                with pytest.raises(RuntimeError, match="cannot be restarted"):
                    workers.start()
                start.assert_called_once()
            with pytest.raises(RuntimeError, match="unavailable"):
                workers.handoff(pytest.fail)
            assert not workers._pending
        finally:
            workers.shutdown(wait=True, cancel_futures=True)


def test_execution_failure_keeps_all_four_worker_loops_available(caplog):
    failed = Event()
    running = Barrier(5, timeout=5)

    def execute(signal):
        if signal.side.value == "SHORT":
            raise ValueError("synthetic-private-error")
        running.wait()

    with running_workers() as workers:
        admission = TradingAdmission(workers, execute, lambda _: failed.set(), initially_ready=True)
        assert admission.submit(parse_signal("short BTCUSDT entry CMP")) is Admission.ACCEPTED
        assert failed.wait(5)
        for base in ("BTC", "ETH", "SOL", "XRP"):
            assert admission.submit(parse_signal(f"long {base}USDT entry CMP")) is Admission.ACCEPTED
        running.wait()
    assert not admission._outstanding
    assert "Trading worker failed (ValueError)" in caplog.text
    assert "synthetic-private" not in caplog.text


@pytest.mark.parametrize("outcome", ["executor closed", "canceled", "dequeued"])
def test_shutdown_wins_during_submit_before_callback_registration(outcome, caplog):
    enqueued, release = Event(), Event()
    workers, execute = Mock(), Mock()
    future = Future()

    def submit(run):
        enqueued.set()
        assert release.wait(5)
        if outcome == "executor closed":
            raise RuntimeError("cannot schedule new futures after shutdown")
        return future

    workers.handoff.side_effect = submit
    admission = TradingAdmission(workers, execute, pytest.fail, initially_ready=True)
    pipeline = MessagePipeline(Config(telegram_channel_id=-123), lambda signal: signal.symbol == "BTCUSDT",
                               admission, clock=lambda: 1000)
    with ThreadPoolExecutor(max_workers=1) as callers:
        delivery = callers.submit(pipeline.process, -123, 1, "long BTCUSDT entry CMP", 900)
        try:
            assert enqueued.wait(5)
            assert pipeline.close_admission()
            if outcome == "canceled":
                assert future.cancel()
            assert admission.submit(parse_signal("long ETHUSDT entry CMP")) is Admission.CLOSED
        finally:
            release.set()
        assert not delivery.result(timeout=5)
    if outcome == "dequeued":
        future.set_result(workers.handoff.call_args.args[0]())
    workers.handoff.assert_called_once()
    execute.assert_not_called()
    assert not pipeline._seen and not pipeline._dispatched and not admission._outstanding
    assert "admission closed" in caplog.text


def test_close_prevents_execution_even_if_executor_dequeued_accepted_work(caplog):
    workers, execute = Mock(), Mock()
    future = Future()
    workers.handoff.return_value = future
    admission = TradingAdmission(workers, execute, pytest.fail, initially_ready=True)
    assert admission.submit(parse_signal("long BTCUSDT entry CMP")) is Admission.ACCEPTED
    assert future.set_running_or_notify_cancel()
    admission.close()
    assert not future.cancel()
    future.set_result(workers.handoff.call_args.args[0]())
    execute.assert_not_called()
    assert not admission._outstanding
    assert caplog.text.count("[BTCUSDT] Trading task canceled before execution") == 1
