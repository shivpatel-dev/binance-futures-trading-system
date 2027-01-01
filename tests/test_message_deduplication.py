from dataclasses import replace
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Barrier, Event
from unittest.mock import Mock
import pytest
from binance_bot.admission import Admission, TradingAdmission
from binance_bot.config import Config
from binance_bot.telegram import MessagePipeline


def pipeline(*, initially_ready=True, clock=lambda: 1000, monotonic=lambda: 0):
    workers = Mock()
    completed = Future()
    completed.set_result(None)
    workers.handoff.return_value = completed
    admission = TradingAdmission(workers, pytest.fail, pytest.fail, initially_ready=initially_ready)
    processor = MessagePipeline(replace(Config(), telegram_channel_id=-123), lambda: {"BTCUSDT"},
                                admission, clock=clock, monotonic=monotonic)
    return processor, workers.handoff.call_args_list


def test_duplicate_and_edit_after_trade_do_not_dispatch_twice():
    processor, dispatched = pipeline()
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args)
    assert not processor.process(*args)
    assert not processor.process(*args, edited=True, revision=950)
    assert len(dispatched) == 1


def test_edit_can_complete_previously_incomplete_signal():
    processor, dispatched = pipeline()
    assert not processor.process(-123, 1, "long BTCUSDT", 900)
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", 900, edited=True, revision=950)
    assert not processor.process(-123, 1, "long BTCUSDT entry CMP", 900, edited=True, revision=950)
    assert len(dispatched) == 1


@pytest.mark.parametrize("text", [
    "Long BTCUSDT Entry 1e3",
    "Long BTCUSDT canceled\nShort ETHUSDT Entry CMP",
    "Long BTCUSDT Entry CMP TP 110, 120USD",
    "Entry 100\nBTCUSDT Long\nEntry CMP",
    "Long Entry 100 110USD",
    "Long Entry 100 110 USD",
    "Long Entry CMP TP 110 120USD",
    "Long BTCUſDT Entry CMP",
    "Long BTCUSDT Entry $100$",
    "Long BTCUSDT Entry 100 TP $110$",
    "Long BTCUSDT Entry CMP SL $90$",
    "Long BTCUSDT Entry CMP TP 110 $120$",
])
def test_rejected_signal_skips_lookup_and_admission_until_valid_edit(text):
    symbols = Mock(return_value={"BTCUSDT", "ETHUSDT", "110USDT", "120USDT"})
    admission = Mock(ready=True)
    admission.submit.return_value = Admission.ACCEPTED
    processor = MessagePipeline(Config(telegram_channel_id=-123), symbols, admission, clock=lambda: 1000)
    assert not processor.process(-123, 1, text, 900)
    assert not processor.process(-123, 1, text, 900, edited=True, revision=950)
    symbols.assert_not_called()
    admission.submit.assert_not_called()

    corrected = (-123, 1, "Long BTCUSDT Entry 1000", 900)
    assert processor.process(*corrected, edited=True, revision=960)
    assert not processor.process(*corrected, edited=True, revision=960)
    assert not processor.process(*corrected, edited=True, revision=970)
    symbols.assert_called_once_with()
    admission.submit.assert_called_once()
    assert admission.submit.call_args.args[0].bounds == (1000, 1000)


@pytest.mark.parametrize("chat,text,created,edited", [(-456, "long BTCUSDT entry CMP", 900, False), (-123, "hello", 900, False), (-123, "long XYZUSDT entry CMP", 900, False), (-123, "long BTCUSDT entry CMP", 600, True)])
def test_ignored_messages(chat, text, created, edited):
    processor, dispatched = pipeline()
    assert not processor.process(chat, 1, text, created, edited=edited)
    assert not dispatched


def test_concurrent_deliveries_dispatch_once():
    processor, dispatched = pipeline()
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: processor.process(-123, 1, "long BTCUSDT entry CMP", 900), range(20)))
    assert sum(results) == 1 and len(dispatched) == 1


def test_concurrent_original_and_revisions_share_identity_across_symbols():
    processor, dispatched = pipeline()
    processor.symbols = lambda: {"BTCUSDT", "ETHUSDT"}
    start = Barrier(4)

    def deliver(revision):
        start.wait(5)
        symbol = "ETHUSDT" if revision else "BTCUSDT"
        return processor.process(-123, 1, f"long {symbol} entry CMP", 900,
                                 edited=bool(revision), revision=revision)

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(deliver, [0, 950, 951, 951], timeout=5)) == 1
    assert len(dispatched) == 1


def test_edit_deadline_uses_original_creation_and_new_messages_have_no_age_limit():
    wall = 1000
    processor, dispatched = pipeline(clock=lambda: wall)
    args = (-123, 1, "long BTCUSDT entry CMP", 700)
    assert processor.process(*args, edited=True, revision=1000)
    wall = 1000.001
    assert not processor.process(-123, 2, args[2], 700, edited=True, revision=1000)
    wall += 86400
    assert processor.process(-123, 2, args[2], 700)
    assert len(dispatched) == 2


@pytest.mark.parametrize("validation,handoff", [(0, 0), (10, 0), (0, 10), (7, 3), (3600, 0)])
def test_full_retention_from_acceptance_across_original_and_changed_edits(validation, handoff):
    now = 50

    def symbols():
        nonlocal now
        now += validation
        return {"BTCUSDT", "ETHUSDT"}

    def submit(signal):
        nonlocal now
        now += handoff
        return Admission.ACCEPTED

    admission = Mock(ready=True)
    admission.submit.side_effect = submit
    processor = MessagePipeline(Config(telegram_channel_id=-123), symbols, admission,
                                clock=lambda: 1000, monotonic=lambda: now)
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args)
    accepted = now
    for elapsed in (0, 3599, 3599.999):
        now = accepted + elapsed
        assert not processor.process(*args)
        assert not processor.process(-123, 1, "short ETHUSDT entry CMP", 900, edited=True, revision=950)
    now = accepted + 3600
    assert processor.process(-123, 1, "short ETHUSDT entry CMP", 900, edited=True, revision=950)
    assert admission.submit.call_count == 2


@pytest.mark.parametrize("jump,elapsed", [(3600, 3600), (-120, 3601)])
def test_wall_clock_changes_do_not_move_dispatch_expiry(jump, elapsed):
    wall, now = 1000, 0
    processor, dispatched = pipeline(clock=lambda: wall, monotonic=lambda: now)
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args, edited=True, revision=950)
    wall += jump
    now = 1
    assert not processor.process(*args)
    now = elapsed
    assert processor.process(*args)
    assert len(dispatched) == 2


def test_unavailable_revision_expires_independently_and_allows_distinct_corrections():
    wall, now = 1000, 0
    processor, dispatched = pipeline(clock=lambda: wall, monotonic=lambda: now)
    processor.symbols = Mock(return_value=set())
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert not processor.process(*args)
    assert not processor.process(-123, 2, args[2], 900)
    processor.symbols.return_value = {"BTCUSDT"}
    wall += 3600
    now = 3599
    assert not processor.process(*args)
    assert processor.symbols.call_count == 2
    wall = 1000
    assert processor.process(-123, 2, args[2], 900, edited=True, revision=950)
    now = 3600
    assert processor.process(*args)
    assert not processor.process(-123, 2, args[2], 900)
    assert len(dispatched) == 2


@pytest.mark.parametrize("available", [False, True])
def test_retention_is_checked_and_started_after_waiting_for_pipeline_lock(available):
    now = 0
    processor, dispatched = pipeline(monotonic=lambda: now)
    processor.symbols = Mock(return_value={"BTCUSDT"} if available else set())
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args) is available
    lock, waiting = processor._lock, Event()

    class ObservedLock:
        def __enter__(self):
            waiting.set()
            lock.acquire()

        def __exit__(self, *exc):
            lock.release()

    processor._lock = ObservedLock()
    now = 3590
    with ThreadPoolExecutor(max_workers=1) as pool:
        with lock:
            delivery = pool.submit(processor.process, *args)
            assert waiting.wait(5)
            now = 3600
        assert delivery.result(timeout=5) is available
    assert processor.symbols.call_count == 2
    processor.symbols.return_value = {"BTCUSDT"}
    now = 7199
    assert not processor.process(*args)
    now = 7200
    assert processor.process(*args)
    assert len(dispatched) == (3 if available else 1)


def test_new_pipeline_does_not_inherit_accepted_identities():
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    first, _ = pipeline()
    assert first.process(*args)
    assert not first.process(*args)
    second, _ = pipeline()
    assert second.process(*args)


def test_symbol_query_failure_is_not_unavailable_symbol():
    processor, dispatched = pipeline()
    def fail():
        raise RuntimeError("unavailable")
    processor.symbols = fail
    with pytest.raises(RuntimeError):
        processor.process(-123, 1, "long BTCUSDT entry CMP", 900)
    processor.symbols = lambda: {"BTCUSDT"}
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", 900)


def test_closing_admission_during_symbol_lookup_prevents_dispatch():
    processor, dispatched = pipeline()
    looking_up, release = Event(), Event()

    def lookup():
        looking_up.set()
        assert release.wait(5)
        return {"BTCUSDT"}

    processor.symbols = lookup
    with ThreadPoolExecutor(max_workers=1) as pool:
        delivery = pool.submit(processor.process, -123, 1, "long BTCUSDT entry CMP", 900)
        try:
            assert looking_up.wait(5)
            assert processor.close_admission()
        finally:
            release.set()
        assert not delivery.result(timeout=5)

    assert not dispatched
    assert not processor._dispatched
    assert not processor._seen


def test_startup_failure_cannot_be_overridden_by_late_readiness():
    processor, dispatched = pipeline(initially_ready=False)
    assert not processor.close_admission()
    assert not processor.open_admission()
    assert not processor.process(-123, 1, "long BTCUSDT entry CMP", 900)
    assert not dispatched
