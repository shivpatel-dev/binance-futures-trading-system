import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
from threading import Barrier, Event
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch
import pytest
from binance_bot.admission import Admission, TradingAdmission
from binance_bot.config import Config
from binance_bot.signal_parser import parse_signal
from binance_bot.telegram import MessagePipeline, register_handlers


def pipeline(*, initially_ready=True, clock=lambda: 1000, monotonic=lambda: 0):
    workers = Mock()
    completed = Future()
    completed.set_result(None)
    workers.handoff.return_value = completed
    admission = TradingAdmission(workers, pytest.fail, pytest.fail, initially_ready=initially_ready)
    processor = MessagePipeline(replace(Config(), telegram_channel_id=-123), lambda signal: signal.symbol == "BTCUSDT",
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


@pytest.mark.parametrize("revision", [950, 0])
def test_changed_edits_can_correct_seen_content_without_forgetting_it(revision):
    processor, dispatched = pipeline()
    processor.entry_eligible = Mock(side_effect=lambda signal: signal.symbol == "BTCUSDT")

    def edit(text, timestamp=revision):
        return processor.process(-123, 1, text, 900, edited=True, revision=timestamp)

    valid = "long BTCUSDT entry CMP"
    unavailable = "long XYZUSDT entry CMP"
    assert not processor.process(-123, 1, "incomplete", 900)
    assert not processor.process(-123, 1, valid, 900)
    with patch("binance_bot.telegram.parse_signal", wraps=parse_signal) as parse:
        assert not edit("long BTCUSDT")
        assert not edit(unavailable)
        assert not edit("long BTCUSDT")
        assert not edit(unavailable)
        assert parse.call_count == 2
        processor.entry_eligible.assert_called_once_with(parse_signal(unavailable))
        assert not edit(unavailable, 951)
        assert processor.entry_eligible.call_count == 2
        assert edit(valid)
        assert not edit("short BTCUSDT entry CMP")
        assert not edit(valid, 952)
        assert parse.call_count == 4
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
    entry_eligible = Mock(side_effect=lambda signal: signal.symbol in {"BTCUSDT", "ETHUSDT", "110USDT", "120USDT"})
    admission = Mock(ready=True)
    admission.submit.return_value = Admission.ACCEPTED
    processor = MessagePipeline(Config(telegram_channel_id=-123), entry_eligible, admission, clock=lambda: 1000)
    assert not processor.process(-123, 1, text, 900)
    assert not processor.process(-123, 1, text, 900, edited=True, revision=950)
    entry_eligible.assert_not_called()
    admission.submit.assert_not_called()

    corrected = (-123, 1, "Long BTCUSDT Entry 1000", 900)
    assert processor.process(*corrected, edited=True, revision=950)
    assert not processor.process(*corrected, edited=True, revision=950)
    assert not processor.process(*corrected, edited=True, revision=960)
    assert not processor.process(*corrected, edited=True, revision=970)
    entry_eligible.assert_called_once_with(parse_signal(corrected[2]))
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
    processor.entry_eligible = lambda signal: signal.symbol in {"BTCUSDT", "ETHUSDT"}
    start = Barrier(4)

    def deliver(revision):
        start.wait(5)
        symbol = "ETHUSDT" if revision else "BTCUSDT"
        return processor.process(-123, 1, f"long {symbol} entry CMP", 900,
                                 edited=bool(revision), revision=revision)

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(deliver, [0, 950, 951, 951], timeout=5)) == 1
    assert len(dispatched) == 1


def test_concurrent_identical_and_changed_edits_after_incomplete_edit():
    processor, dispatched = pipeline()
    processor.entry_eligible = lambda signal: signal.symbol in {"BTCUSDT", "ETHUSDT"}
    assert not processor.process(-123, 1, "incomplete", 900, edited=True, revision=950)
    start = Barrier(4)

    def deliver(text):
        start.wait(5)
        return processor.process(-123, 1, text, 900, edited=True, revision=950)

    with ThreadPoolExecutor(max_workers=4) as pool:
        texts = ["long BTCUSDT entry CMP", "short ETHUSDT entry CMP"] * 2
        assert sum(pool.map(deliver, texts, timeout=5)) == 1
    assert len(dispatched) == 1


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("created", [700, 1000, 1005])
def test_inclusive_creation_time_window(edited, created):
    processor, dispatched = pipeline()
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", created, edited=edited, revision=1000)
    assert len(dispatched) == 1


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("created", [
    699.999, 1005.001, None, "1000", object(), True, False, float("nan"), float("inf"), -float("inf"),
])
def test_invalid_or_expired_delivery_stops_before_lock_and_processing(edited, created):
    # Keep booleans in range so numeric comparisons alone cannot reject them.
    processor, dispatched = pipeline(clock=lambda: 100 if isinstance(created, bool) else 1000)
    processor.entry_eligible = Mock(side_effect=lambda signal: signal.symbol == "BTCUSDT")
    processor._lock = MagicMock()
    with patch("binance_bot.telegram.parse_signal", return_value=None) as parse:
        assert not processor.process(-123, 1, "long BTCUSDT entry CMP", created, edited=edited, revision=1000)
    processor._lock.__enter__.assert_not_called()
    parse.assert_not_called()
    processor.entry_eligible.assert_not_called()
    assert not dispatched and not processor._seen and not processor._dispatched


@pytest.mark.parametrize("edited", [False, True])
def test_telegram_handler_uses_original_date_even_for_recent_edit(edited, caplog):
    from telethon import events

    processor, dispatched = pipeline()
    client = Mock()
    register_handlers(client, processor, -123)
    handle = client.add_event_handler.call_args_list[int(edited)].args[0]
    event = Mock(spec=events.MessageEdited.Event if edited else events.NewMessage.Event,
                 chat_id=-123, id=1, raw_text="long BTCUSDT entry CMP")
    event.message = SimpleNamespace(edit_date=datetime.fromtimestamp(1000, timezone.utc))

    async def deliver():
        await handle(event)  # Missing creation date.
        for date in (None, "synthetic-private-date", datetime.fromtimestamp(699, timezone.utc)):
            event.message.date = date
            await handle(event)
        assert not dispatched and not processor._seen and not processor._dispatched
        event.message.date = datetime.fromtimestamp(700, timezone.utc)
        await handle(event)

    asyncio.run(deliver())
    assert len(dispatched) == 1
    digest = sha256(event.raw_text.encode()).digest()
    assert set(processor._seen) == {(-123, 1, 1000, digest) if edited else (-123, 1, 0)}
    assert "synthetic-private-date" not in caplog.text
    assert event.raw_text not in caplog.text


@pytest.mark.parametrize("metadata", [
    {"edit_date": datetime.fromtimestamp(950, timezone.utc)}, {"edit_date": None}, {},
])
def test_telegram_handler_corrects_edits_without_a_new_timestamp(metadata):
    from telethon import events

    processor, dispatched = pipeline()
    processor.entry_eligible = Mock(side_effect=lambda signal: signal.symbol in {"BTCUSDT", "ETHUSDT"})
    client = Mock()
    register_handlers(client, processor, -123)
    handle = client.add_event_handler.call_args_list[1].args[0]
    message = SimpleNamespace(date=datetime.fromtimestamp(900, timezone.utc), **metadata)

    async def deliver():
        for text in ("long XYZUSDT", "long XYZUSDT entry CMP", "long XYZUSDT entry CMP",
                     "long BTCUSDT entry CMP", "short ETHUSDT entry CMP"):
            await handle(Mock(spec=events.MessageEdited.Event, chat_id=-123, id=1,
                              raw_text=text, message=message))

    with patch.object(processor.admission, "submit", wraps=processor.admission.submit) as submit:
        asyncio.run(deliver())
    assert processor.entry_eligible.call_count == 2
    submit.assert_called_once_with(parse_signal("long BTCUSDT entry CMP"))
    assert len(dispatched) == 1


@pytest.mark.parametrize("failure", ["lookup", "rejection", "handoff"])
def test_failed_correction_releases_only_its_own_revision(failure):
    processor, dispatched = pipeline()
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", 900)
    assert not processor.process(-123, 2, "long BTCUSDT", 900, edited=True, revision=950)
    seen, accepted = processor._seen.copy(), processor._dispatched.copy()

    def correct():
        return processor.process(-123, 2, "long BTCUSDT entry CMP", 900, edited=True, revision=950)

    if failure == "rejection":
        with patch.object(processor.admission, "submit", return_value=Admission.FULL) as submit:
            assert not correct()
            submit.assert_called_once()
    else:
        target = (processor, "entry_eligible") if failure == "lookup" else (processor.admission._workers, "handoff")
        with patch.object(*target, side_effect=RuntimeError(failure)), pytest.raises(RuntimeError, match=failure):
            correct()
    assert processor._seen == seen and processor._dispatched == accepted
    assert correct()
    assert not correct()
    assert len(dispatched) == 2


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("after_lookup", [1200.001, 894.999])
def test_freshness_failure_after_lookup_releases_only_current_revision(edited, after_lookup):
    wall = 1000
    processor, dispatched = pipeline(clock=lambda: wall)
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", 900)
    assert not processor.process(-123, 2, "incomplete", 900, edited=True, revision=960)
    seen, accepted = processor._seen.copy(), processor._dispatched.copy()

    def lookup(signal):
        nonlocal wall
        wall = after_lookup
        return signal.symbol == "BTCUSDT"

    processor.entry_eligible = lookup
    args = (-123, 2, "long BTCUSDT entry CMP", 900)
    with patch.object(processor.admission, "submit") as submit:
        assert not processor.process(*args, edited=edited, revision=960)
        submit.assert_not_called()
    assert processor._seen == seen and processor._dispatched == accepted
    wall = 1000
    processor.entry_eligible = lambda signal: signal.symbol == "BTCUSDT"
    assert processor.process(*args, edited=edited, revision=960)
    assert not processor.process(*args, edited=edited, revision=960)
    assert len(dispatched) == 2


@pytest.mark.parametrize("validation,handoff", [(0, 0), (10, 0), (0, 10), (7, 3), (3600, 0)])
def test_full_retention_from_acceptance_across_original_and_changed_edits(validation, handoff):
    wall, now = 1200, 50

    def entry_eligible(signal):
        nonlocal now
        now += validation
        return signal.symbol in {"BTCUSDT", "ETHUSDT"}

    def submit(signal):
        nonlocal wall, now
        # Expiry during handoff cannot undo acceptance.
        wall += handoff
        now += handoff
        return Admission.ACCEPTED

    admission = Mock(ready=True)
    admission.submit.side_effect = submit
    processor = MessagePipeline(Config(telegram_channel_id=-123), entry_eligible, admission,
                                clock=lambda: wall, monotonic=lambda: now)
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args)
    accepted = now
    wall = 1000  # Keep redeliveries fresh to isolate monotonic retention.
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
    wall = 1000
    assert not processor.process(*args)
    now = elapsed
    assert processor.process(*args)
    assert len(dispatched) == 2


def test_unavailable_revision_expires_independently_and_allows_distinct_corrections():
    wall, now = 1000, 0
    processor, dispatched = pipeline(clock=lambda: wall, monotonic=lambda: now)
    processor.entry_eligible = Mock(return_value=False)
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert not processor.process(*args)
    assert not processor.process(-123, 2, args[2], 900)
    processor.entry_eligible.return_value = True
    wall += 200
    now = 3599
    assert not processor.process(*args)
    assert processor.entry_eligible.call_count == 2
    wall = 1000
    assert processor.process(-123, 2, args[2], 900, edited=True, revision=950)
    now = 3600
    assert processor.process(*args)
    assert not processor.process(-123, 2, args[2], 900)
    assert len(dispatched) == 2


def test_same_timestamp_edits_and_acceptance_have_independent_retention():
    now = 0
    processor, dispatched = pipeline(monotonic=lambda: now)
    processor.entry_eligible = Mock(return_value=False)

    def edit(text):
        return processor.process(-123, 1, text, 900, edited=True, revision=950)

    first, second = "long BTCUSDT entry CMP", "short ETHUSDT entry CMP"
    assert not edit(first)
    now = 10
    assert not edit(second)
    processor.entry_eligible.return_value = True
    now = 3599
    assert not edit(first)
    now = 3600
    assert not edit(second)
    assert processor.entry_eligible.call_count == 2
    assert edit(first)
    now = 7199
    assert not edit(second)
    assert not processor.process(-123, 1, second, 900)
    now = 7200
    assert edit(second)
    assert len(dispatched) == 2


def observe_lock(processor):
    lock, waiting = processor._lock, Event()

    class ObservedLock:
        def __enter__(self):
            waiting.set()
            lock.acquire()

        def __exit__(self, *exc):
            lock.release()

    processor._lock = ObservedLock()
    return lock, waiting


@pytest.mark.parametrize("edited", [False, True])
def test_expiry_while_waiting_for_pipeline_lock_stops_before_deduplication(edited):
    wall = 1000
    monotonic = Mock(return_value=0)
    processor, dispatched = pipeline(clock=lambda: wall, monotonic=monotonic)
    processor.entry_eligible = Mock(side_effect=lambda signal: signal.symbol == "BTCUSDT")
    lock, waiting = observe_lock(processor)
    args = (-123, 1, "long BTCUSDT entry CMP", 700)
    with (ThreadPoolExecutor(max_workers=1) as pool,
          patch("binance_bot.telegram.parse_signal", return_value=None) as parse):
        with lock:
            delivery = pool.submit(processor.process, *args, edited=edited, revision=950)
            assert waiting.wait(5)
            wall = 1000.001
        assert not delivery.result(timeout=5)
    monotonic.assert_not_called()
    parse.assert_not_called()
    processor.entry_eligible.assert_not_called()
    assert not dispatched and not processor._seen and not processor._dispatched
    wall = 1000
    assert processor.process(*args, edited=edited, revision=950)


@pytest.mark.parametrize("available", [False, True])
def test_retention_is_checked_and_started_after_waiting_for_pipeline_lock(available):
    now = 0
    processor, dispatched = pipeline(monotonic=lambda: now)
    processor.entry_eligible = Mock(return_value=available)
    args = (-123, 1, "long BTCUSDT entry CMP", 900)
    assert processor.process(*args) is available
    lock, waiting = observe_lock(processor)
    now = 3590
    with ThreadPoolExecutor(max_workers=1) as pool:
        with lock:
            delivery = pool.submit(processor.process, *args)
            assert waiting.wait(5)
            now = 3600
        assert delivery.result(timeout=5) is available
    assert processor.entry_eligible.call_count == 2
    processor.entry_eligible.return_value = True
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
    def fail(signal):
        raise RuntimeError("unavailable")
    processor.entry_eligible = fail
    with pytest.raises(RuntimeError):
        processor.process(-123, 1, "long BTCUSDT entry CMP", 900)
    processor.entry_eligible = lambda signal: signal.symbol == "BTCUSDT"
    assert processor.process(-123, 1, "long BTCUSDT entry CMP", 900)


def test_closing_admission_during_symbol_lookup_prevents_dispatch():
    processor, dispatched = pipeline()
    looking_up, release = Event(), Event()

    def lookup(signal):
        looking_up.set()
        assert release.wait(5)
        return signal.symbol == "BTCUSDT"

    processor.entry_eligible = lookup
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
