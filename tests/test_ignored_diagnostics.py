import asyncio
from hashlib import sha256
import logging
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call, mock_open

import pytest

from binance_bot.admission import Admission
from binance_bot.config import Config
from binance_bot.telegram import MessagePipeline, TelegramNotifier


RAW = "**synthetic-private-marker** https://example.invalid/sample"
SECRET = "synthetic-credential"
VERBOSE = "Ignored message: no complete trading signal"


@pytest.fixture
def output(monkeypatch, caplog):
    caplog.set_level("DEBUG")
    opened = mock_open()
    monkeypatch.setattr(Path, "open", opened)
    yield opened
    formatter = logging.Formatter()
    for record in caplog.get_records("call"):
        logged = formatter.format(record)
        assert "synthetic-private-marker" not in logged
        assert SECRET not in logged
        assert "synthetic-exception-detail" not in logged


@pytest.fixture
def drain_notifications(monkeypatch):
    # Wait for the actual cross-thread submissions, including failed deliveries.
    schedule = asyncio.run_coroutine_threadsafe
    pending = []

    def submit(coroutine, loop):
        future = schedule(coroutine, loop)
        pending.append(future)
        return future

    async def drain():
        await asyncio.wait_for(asyncio.gather(*(asyncio.wrap_future(f) for f in pending)), 5)

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)
    return drain


def pipeline(config, client):
    notifier = TelegramNotifier(client, asyncio.get_running_loop(), config)
    admission = Mock(ready=True)
    admission.submit.return_value = Admission.ACCEPTED
    return MessagePipeline(config, lambda signal: signal.symbol == "BTCUSDT", admission, notifier,
                           send_ignored_sample=notifier.send_ignored_sample, clock=lambda: 100)


@pytest.mark.parametrize("dump", [False, True])
@pytest.mark.parametrize("forward", [False, True])
@pytest.mark.parametrize("alerts", [False, True])
@pytest.mark.parametrize("text", [RAW, f"Long BTCUSDT Entry 1e3\n{RAW}"])
def test_diagnostic_flags(output, drain_notifications, dump, forward, alerts, text):
    config = Config(telegram_channel_id=-123, dump_ignored=dump, dump_ignored_to_me=forward,
                    alert_enabled=alerts, alert_target="@alternate", verbose_alerts=True)
    client = Mock(send_message=AsyncMock())

    async def scenario():
        processor = pipeline(config, client)
        for _ in range(2):
            assert not await asyncio.to_thread(processor.process, -123, 1, text, 90)
        processor.admission.submit.assert_not_called()
        await drain_notifications()

    asyncio.run(scenario())
    if dump:
        output.assert_called_once_with("a", encoding="utf-8")
        output().write.assert_called_once_with(f"\n---\n{text}\n")
    else:
        output.assert_not_called()
    expected = [call("@alternate", VERBOSE)] if alerts else []
    if dump and forward and alerts:
        expected.append(call("me", f"Ignored sample: {text}", parse_mode=None, link_preview=False))
    assert client.send_message.await_args_list == expected


@pytest.mark.parametrize("target,recipient", [
    ("me", "me"), ("@alternate", "@alternate"), ("12345", 12345), ("-10012345", -10012345),
])
def test_only_ordinary_alerts_follow_target(output, drain_notifications, target, recipient):
    config = Config(telegram_channel_id=-123, dump_ignored=True, dump_ignored_to_me=True,
                    alert_enabled=True, alert_target=target)
    client = Mock(send_message=AsyncMock())
    text = RAW + " x" * 1600

    async def scenario():
        processor = pipeline(config, client)
        assert not await asyncio.to_thread(processor.process, -123, 1, text, 90)
        await asyncio.to_thread(processor.notify, "ordinary alert")
        await drain_notifications()

    asyncio.run(scenario())
    output().write.assert_called_once_with(f"\n---\n{text}\n")
    assert client.send_message.await_args_list == [
        call("me", f"Ignored sample: {text[:3000]}", parse_mode=None, link_preview=False),
        call(recipient, "ordinary alert"),
    ]


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("created", [699, 1006, None, float("nan")])
def test_freshness_rejection_skips_ignored_diagnostics(output, edited, created):
    config = Config(telegram_channel_id=-123, dump_ignored=True, dump_ignored_to_me=True,
                    alert_enabled=True, verbose_alerts=True)
    notify, forward = Mock(), Mock()
    processor = MessagePipeline(config, Mock(), Mock(ready=True), notify,
                                send_ignored_sample=forward, clock=lambda: 1000)
    assert not processor.process(-123, 1, RAW, created, edited=edited, revision=1000)
    output.assert_not_called()
    notify.assert_not_called()
    forward.assert_not_called()


def test_edit_fingerprint_stays_out_of_diagnostics(output, caplog):
    notify = Mock()
    config = Config(telegram_channel_id=-123, verbose_alerts=True)
    processor = MessagePipeline(config, Mock(), Mock(ready=True), notify, clock=lambda: 1000)
    for _ in range(2):
        assert not processor.process(-123, 1, RAW, 900, edited=True, revision=950)
    digest = sha256(RAW.encode()).digest()
    assert set(processor._seen) == {(-123, 1, 950, digest)}
    notify.assert_called_once_with(VERBOSE)
    output.assert_not_called()
    assert digest.hex() not in caplog.text and repr(digest) not in caplog.text


def test_missing_private_callback_never_uses_generic_callback(output):
    config = Config(telegram_channel_id=-123, dump_ignored=True, dump_ignored_to_me=True,
                    alert_enabled=True, verbose_alerts=True)
    notify = Mock()
    processor = MessagePipeline(config, Mock(), Mock(ready=True), notify, clock=lambda: 100)
    assert not processor.process(-123, 1, RAW, 90)
    output().write.assert_called_once_with(f"\n---\n{RAW}\n")
    notify.assert_called_once_with(VERBOSE)


@pytest.mark.parametrize("failure", ["open", "write", "callback", "schedule", "delivery"])
def test_failures_stay_private_and_do_not_block_edits(
        output, drain_notifications, monkeypatch, caplog, failure):
    config = Config(telegram_channel_id=-123, dump_ignored=True, dump_ignored_to_me=True,
                    alert_enabled=True, alert_target="@alternate", telegram_api_hash=SECRET)
    client = Mock(send_message=AsyncMock())
    error = RuntimeError(f"{RAW} {SECRET} synthetic-exception-detail")
    if failure == "open":
        output.side_effect = error
    elif failure == "write":
        output().write.side_effect = error
    elif failure == "schedule":
        schedule = Mock(side_effect=error)
        monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", schedule)
    elif failure == "delivery":
        client.send_message.side_effect = error

    async def scenario():
        processor = pipeline(config, client)
        if failure == "callback":
            processor.send_ignored_sample = Mock(side_effect=error)
        assert not await asyncio.to_thread(processor.process, -123, 1, RAW, 90)
        await drain_notifications()
        processor.admission.submit.assert_not_called()
        assert processor.process(-123, 1, "long BTCUSDT entry CMP", 90, edited=True, revision=95)
        processor.admission.submit.assert_called_once()

    asyncio.run(scenario())
    if failure == "delivery":
        client.send_message.assert_awaited_once_with(
            "me", f"Ignored sample: {RAW}", parse_mode=None, link_preview=False)
    else:
        client.send_message.assert_not_called()
    if failure == "schedule":
        schedule.assert_called_once()
        assert schedule.call_args.args[0].cr_frame is None
    assert any(record.levelname == "WARNING" and record.name == "binance_bot.telegram"
               for record in caplog.records)
