from dataclasses import replace
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Barrier, Event
from unittest.mock import Mock
import pytest
from binance_bot.admission import Admission, TradingAdmission
from binance_bot.config import Config
from binance_bot.telegram import MessagePipeline


def pipeline(*, initially_ready=True):
    workers = Mock()
    completed = Future()
    completed.set_result(None)
    workers.handoff.return_value = completed
    admission = TradingAdmission(workers, pytest.fail, pytest.fail, initially_ready=initially_ready)
    processor = MessagePipeline(replace(Config(), telegram_channel_id=-123), lambda: {"BTCUSDT"},
                                admission, clock=lambda: 1000)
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


def test_edit_deadline_and_dispatch_cache_expire_independently():
    processor, dispatched = pipeline()
    args = (-123, 1, "long BTCUSDT entry CMP", 700)
    assert processor.process(*args, edited=True, revision=1000)
    processor.clock = lambda: 1001
    assert not processor.process(-123, 2, args[2], 700, edited=True, revision=1001)
    processor.clock = lambda: 4599
    assert not processor.process(*args)
    processor.clock = lambda: 4600
    assert processor.process(*args)
    assert len(dispatched) == 2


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
