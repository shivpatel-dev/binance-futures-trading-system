import asyncio
from dataclasses import replace
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, Thread, current_thread
from types import SimpleNamespace
import pytest
from unittest.mock import Mock, AsyncMock, call, mock_open

from binance_bot.admission import Admission, TradingAdmission, TradingWorkers
from binance_bot.config import Config
from binance_bot.app import run
from binance_bot.exchange import ExchangeError
from binance_bot.models import ActiveOrder, EntryIntent
from binance_bot.signal_parser import parse_signal
from binance_bot.telegram import TelegramNotifier, MessagePipeline
from binance_bot.trading import TradingService
from .fakes import FakeExchange


def test_imports_do_not_start_operational_work():
    code = '''
import importlib, threading, logging, socket
def forbidden(*args, **kwargs):
    raise AssertionError("Import started operational work")
socket.socket.connect = forbidden
socket.create_connection = forbidden
import binance.client, telethon
threading.Thread.start = forbidden
binance.client.Client = forbidden
telethon.TelegramClient = forbidden
logging.basicConfig = forbidden
for module in ("config", "models", "signal_parser", "exchange", "trading", "admission", "telegram", "app"):
    importlib.import_module("binance_bot." + module)
importlib.import_module("binance_futures_bot")
'''
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_thread_notification_dispatch_and_failure():
    async def scenario():
        client = Mock()
        client.send_message = AsyncMock()
        notifier = TelegramNotifier(client, asyncio.get_running_loop(), replace(Config(), alert_enabled=True))
        await asyncio.to_thread(notifier, "test notification")
        await asyncio.sleep(0)
        client.send_message.assert_awaited_once_with("me", "test notification")
        client.send_message.side_effect = RuntimeError("unavailable")
        await notifier._send("still safe")
    asyncio.run(scenario())


def test_offline_dry_run_message_to_trade_flow():
    config = replace(Config(), telegram_channel_id=-123)
    exchange, alerts = FakeExchange(), []
    service = TradingService(config, exchange, alerts.append)
    workers = TradingWorkers()
    try:
        workers.start()
        admission = TradingAdmission(workers, service.execute, alerts.append, initially_ready=True)
        pipeline = MessagePipeline(config, exchange.entry_eligible, admission, clock=lambda: 100)
        assert pipeline.process(-123, 1, "Long Setup BTCUSDT Entry CMP", 100)
    finally:
        workers.shutdown()
    assert "DRY_RUN" in alerts[0]
    assert not exchange.created and not exchange.protections


@pytest.fixture
def runtime_clients(monkeypatch):
    return make_runtime_clients(monkeypatch)


def make_runtime_clients(monkeypatch):
    import binance
    import binance.client
    import telethon
    from binance_bot import user_stream

    client = Mock()
    client.futures_get_position_mode.return_value = {"dualSidePosition": False}
    client.futures_exchange_info.return_value = {"symbols": [{
        "symbol": "BTCUSDT", "status": "TRADING", "orderTypes": ["LIMIT", "MARKET", "STOP_MARKET"],
        "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
        ],
    }]}
    client.futures_mark_price.return_value = {"symbol": "BTCUSDT", "markPrice": "100"}
    telegram = Mock(start=AsyncMock(), get_entity=AsyncMock(), run_until_disconnected=AsyncMock(),
                    disconnect=AsyncMock())
    websocket = Mock(connect=AsyncMock(), recv=AsyncMock(), close=AsyncMock())
    stream_client = Mock(close_connection=AsyncMock())
    socket_factory = Mock(return_value=websocket)
    stream_factory = Mock(return_value=stream_client)
    monkeypatch.setattr(binance.client, "Client", Mock(return_value=client))
    monkeypatch.setattr(telethon, "TelegramClient", Mock(return_value=telegram))
    monkeypatch.setattr(binance, "AsyncClient", stream_factory)
    monkeypatch.setattr(user_stream, "futures_user_socket", socket_factory)
    return SimpleNamespace(rest=client, telegram=telegram, websocket=websocket, stream_client=stream_client,
                           stream_factory=stream_factory, socket_factory=socket_factory)


async def deliver(telegram, message_id=1, text="long BTCUSDT entry CMP"):
    handle = telegram.add_event_handler.call_args_list[0].args[0]
    await handle(SimpleNamespace(chat_id=-123, id=message_id, raw_text=text,
                                 message=SimpleNamespace(date=datetime.now(timezone.utc))))


def test_runtime_wires_private_ignored_samples(runtime_clients, monkeypatch, caplog):
    telegram = runtime_clients.telegram
    monkeypatch.setattr(Path, "open", mock_open())
    sample = "synthetic private sample"

    async def scenario():
        sent = asyncio.Event()

        async def running():
            await deliver(telegram, text=sample)
            await asyncio.wait_for(sent.wait(), 5)

        telegram.send_message = AsyncMock(side_effect=lambda *args, **kwargs: sent.set())
        telegram.run_until_disconnected.side_effect = running
        await run(Config(telegram_channel_id=-123, alert_enabled=True, alert_target="@alternate",
                         dump_ignored=True, dump_ignored_to_me=True))

    asyncio.run(scenario())
    telegram.send_message.assert_awaited_once_with(
        "me", f"Ignored sample: {sample}", parse_mode=None, link_preview=False)
    assert sample not in caplog.text


def test_runtime_blocks_restricted_direction_before_dispatch_even_after_probe(monkeypatch, runtime_clients):
    clients = runtime_clients
    row = clients.rest.futures_exchange_info.return_value["symbols"][0]
    row["filters"].append(dict(filterType="POSITION_RISK_CONTROL", positionControlSide="LONG"))
    submit = Mock(return_value=Admission.ACCEPTED)
    monkeypatch.setattr(TradingAdmission, "submit", submit)

    async def running():
        await deliver(clients.telegram)
        submit.assert_not_called()
        await deliver(clients.telegram, message_id=2, text="short BTCUSDT entry CMP")

    clients.telegram.run_until_disconnected.side_effect = running
    asyncio.run(run(Config(telegram_channel_id=-123, probe_symbols="BTCUSDT")))
    submit.assert_called_once_with(parse_signal("short BTCUSDT entry CMP"))
    clients.rest.futures_exchange_info.assert_called_once_with()
    clients.rest.futures_mark_price.assert_called_once_with(symbol="BTCUSDT")


@pytest.mark.parametrize("dry_run", [True, False])
def test_runtime_startup_and_shutdown(monkeypatch, runtime_clients, caplog, dry_run):
    clients = runtime_clients
    telegram, websocket = clients.telegram, clients.websocket
    worker_finished = Event()
    execute = TradingService.execute

    def execute_and_signal(service, signal):
        try:
            if dry_run:
                execute(service, signal)
        finally:
            worker_finished.set()

    monkeypatch.setattr(TradingService, "execute", execute_and_signal)

    async def scenario():
        receiving = asyncio.Event()

        async def receive():
            receiving.set()
            await asyncio.Future()

        async def running():
            await deliver(telegram)
            assert await asyncio.to_thread(worker_finished.wait, 5)
            if not dry_run:
                await asyncio.wait_for(receiving.wait(), 5)
                assert "websocket updates observed" not in caplog.text

        websocket.recv.side_effect = receive
        telegram.run_until_disconnected.side_effect = running
        await run(Config(dry_run=dry_run, telegram_channel_id=-123))

    caplog.set_level("INFO")
    asyncio.run(scenario())
    assert telegram.add_event_handler.call_count == 2
    telegram.disconnect.assert_awaited_once()
    clients.rest.close_connection.assert_called_once()
    clients.rest.futures_create_order.assert_not_called()
    clients.rest.futures_change_leverage.assert_not_called()
    if dry_run:
        assert "DRY_RUN MARKET" in caplog.text
        clients.stream_factory.assert_not_called()
    else:
        websocket.connect.assert_awaited_once()
        websocket.close.assert_awaited_once()
        clients.stream_client.close_connection.assert_awaited_once()


def test_admission_waits_for_validation_and_first_monitor_pass(monkeypatch, runtime_clients):
    clients = runtime_clients
    validating, release_validation = Event(), Event()
    initializing, release_monitor = Event(), Event()
    executed = Event()
    execute = Mock(side_effect=lambda *_: executed.set())
    monitor_once = TradingService.monitor_once

    def validate():
        validating.set()
        assert release_validation.wait(5)
        return {"dualSidePosition": False}

    def first_pass(service):
        initializing.set()
        assert release_monitor.wait(5)
        monitor_once(service)

    clients.rest.futures_get_position_mode.side_effect = validate
    monkeypatch.setattr(TradingService, "monitor_once", first_pass)
    monkeypatch.setattr(TradingService, "execute", execute)

    async def scenario():
        async def running():
            await asyncio.gather(*(deliver(clients.telegram) for _ in range(12)))
            assert await asyncio.to_thread(executed.wait, 5)

        clients.telegram.run_until_disconnected.side_effect = running
        runtime = asyncio.create_task(run(Config(dry_run=False, websocket_enabled=False, telegram_channel_id=-123)))
        try:
            assert await asyncio.to_thread(validating.wait, 5)
            await deliver(clients.telegram)
            release_validation.set()
            assert await asyncio.to_thread(initializing.wait, 5)
            await asyncio.gather(*(deliver(clients.telegram) for _ in range(12)))
            execute.assert_not_called()
            clients.rest.futures_exchange_info.assert_not_called()
        finally:
            release_validation.set()
            release_monitor.set()
            await asyncio.wait_for(runtime, 5)

    asyncio.run(scenario())
    execute.assert_called_once()


@pytest.mark.parametrize("phase", ["position mode", "startup probe", "monitor pass", "monitor thread"])
def test_startup_failure_keeps_admission_closed_and_cleans_up(monkeypatch, runtime_clients, phase):
    from binance_bot import app

    clients = runtime_clients
    failed_at = Event()
    release = Event()
    execute = Mock()
    workers = Mock()
    monkeypatch.setattr(app, "TradingWorkers", Mock(return_value=workers))
    monkeypatch.setattr(TradingService, "execute", execute)

    def fail(result=None):
        failed_at.set()
        assert release.wait(5)
        if result is None:
            raise TypeError("synthetic monitor initialization failure")
        return result

    if phase == "position mode":
        clients.rest.futures_get_position_mode.side_effect = lambda: fail({"dualSidePosition": "invalid"})
    elif phase == "startup probe":
        clients.rest.futures_mark_price.side_effect = lambda **_: fail({"symbol": "ETHUSDT", "markPrice": "100"})
    elif phase == "monitor pass":
        monkeypatch.setattr(TradingService, "monitor_once", lambda _: fail())
    else:
        thread = Mock()
        thread.start.side_effect = RuntimeError("synthetic thread start failure")
        monkeypatch.setattr(app, "threading", SimpleNamespace(Thread=Mock(return_value=thread)))

    async def scenario():
        runtime = asyncio.create_task(run(Config(dry_run=False, probe_symbols="BTCUSDT", telegram_channel_id=-123)))
        if phase != "monitor thread":
            try:
                assert await asyncio.to_thread(failed_at.wait, 5)
                await deliver(clients.telegram)
            finally:
                release.set()
        expected = ExchangeError if phase in ("position mode", "startup probe") else RuntimeError
        message = r"^Protection monitor initialization failed \(TypeError\)$" if phase == "monitor pass" else None
        with pytest.raises(expected, match=message):
            await asyncio.wait_for(runtime, 5)
        await deliver(clients.telegram)

    asyncio.run(scenario())
    execute.assert_not_called()
    workers.handoff.assert_not_called()
    assert workers.shutdown.call_args_list == [
        call(wait=False, cancel_futures=True), call(wait=True, cancel_futures=True),
    ]
    clients.telegram.run_until_disconnected.assert_not_awaited()
    clients.telegram.disconnect.assert_awaited_once()
    clients.rest.close_connection.assert_called_once()
    clients.stream_factory.assert_not_called()
    if phase == "monitor thread":
        thread.join.assert_not_called()


@pytest.mark.parametrize("failure", ["first", "third", "timeout"])
def test_trading_worker_initialization_failure_aborts_and_joins(monkeypatch, runtime_clients, failure, caplog):
    from binance_bot import admission

    started = []
    start = Thread.start

    def start_thread(thread):
        if thread.name.startswith("trading_"):
            if failure == "first" or (failure == "third" and len(started) == 2):
                raise RuntimeError("synthetic-private-worker-error")
            started.append(thread)
        start(thread)

    if failure == "timeout":
        # The first participant cannot complete a five-party rendezvous by itself.
        monkeypatch.setattr(admission, "_STARTUP_TIMEOUT", 0)
    monkeypatch.setattr(Thread, "start", start_thread)
    open_admission = Mock()
    monitor = Mock()
    monkeypatch.setattr(MessagePipeline, "open_admission", open_admission)
    monkeypatch.setattr(TradingService, "monitor", monitor)
    reason = "BrokenBarrierError" if failure == "timeout" else "RuntimeError"
    with pytest.raises(RuntimeError, match=rf"^Trading worker initialization failed \({reason}\)$"):
        asyncio.run(asyncio.wait_for(run(Config(dry_run=False)), 5))
    if failure == "third":
        assert len(started) == 2
    assert all(not thread.is_alive() for thread in started)
    open_admission.assert_not_called()
    monitor.assert_not_called()
    runtime_clients.telegram.run_until_disconnected.assert_not_awaited()
    runtime_clients.telegram.disconnect.assert_awaited_once()
    runtime_clients.rest.close_connection.assert_called_once()
    assert "synthetic-private" not in caplog.text


def test_cancellation_during_worker_startup_drains_before_teardown(monkeypatch, runtime_clients):
    release = Event()
    worker = TradingWorkers._worker
    started = []
    execute = Mock()
    monkeypatch.setattr(TradingService, "execute", execute)

    async def scenario():
        loop = asyncio.get_running_loop()
        initializing = asyncio.Event()

        def pause(workers):
            started.append(current_thread())
            loop.call_soon_threadsafe(initializing.set)
            assert release.wait(5)
            worker(workers)

        monkeypatch.setattr(TradingWorkers, "_worker", pause)
        runtime = asyncio.create_task(run(Config(dry_run=True, telegram_channel_id=-123)))
        try:
            await asyncio.wait_for(initializing.wait(), 5)
            await deliver(runtime_clients.telegram)
            runtime.cancel()
            await asyncio.sleep(0)
            runtime_clients.telegram.disconnect.assert_not_awaited()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runtime, 5)

    asyncio.run(scenario())
    assert len(started) == 4 and all(not thread.is_alive() for thread in started)
    execute.assert_not_called()
    runtime_clients.rest.futures_exchange_info.assert_not_called()
    runtime_clients.telegram.run_until_disconnected.assert_not_awaited()
    runtime_clients.telegram.disconnect.assert_awaited_once()
    runtime_clients.rest.close_connection.assert_called_once()


@pytest.mark.parametrize("stream_state", ["disabled", "client failure", "socket factory failure",
                                          "handshake failure", "error event", "expired event", "receive failure"])
def test_rest_reconciles_without_websocket_delivery(monkeypatch, runtime_clients, caplog, stream_state):
    clients = runtime_clients
    service_ready, poll_tick, reconciled = Event(), Event(), Event()
    services = []
    monitor_once = TradingService.monitor_once
    signal = parse_signal("long BTCUSDT entry CMP")
    intent = EntryIntent(signal, "synthetic-entry", "5", "BOTH")

    def observe_poll(service):
        if not services:
            services.append(service)
            wait = service.wake.wait

            def wait_for_poll(timeout):
                if poll_tick.is_set():
                    return wait(timeout)
                assert timeout == 5
                service_ready.set()
                assert poll_tick.wait(5)
                return False

            service.wake.wait = wait_for_poll
        monitor_once(service)

    def query_order(**kwargs):
        reconciled.set()
        return dict(symbol="BTCUSDT", orderId=1, clientOrderId=intent.client_order_id, status="NEW",
                    side="BUY", positionSide="BOTH", type="MARKET", origQty="5", executedQty="0", avgPrice="0")

    monkeypatch.setattr(TradingService, "monitor_once", observe_poll)
    clients.rest.futures_get_order.side_effect = query_order
    failure = OSError("synthetic-private-detail")
    if stream_state == "client failure":
        clients.stream_factory.side_effect = failure
    elif stream_state == "socket factory failure":
        clients.socket_factory.side_effect = failure
    elif stream_state == "handshake failure":
        clients.websocket.connect.side_effect = failure

    async def scenario():
        closed = asyncio.Event()
        updates = asyncio.Queue()
        receiving = asyncio.Queue()

        async def receive():
            receiving.put_nowait(None)
            update = await updates.get()
            if isinstance(update, Exception):
                raise update
            return update

        async def send_update(update):
            updates.put_nowait(update)
            await asyncio.wait_for(receiving.get(), 5)

        async def running():
            try:
                assert await asyncio.to_thread(service_ready.wait, 5)
                if stream_state in ("socket factory failure", "handshake failure"):
                    await asyncio.wait_for(closed.wait(), 5)
                elif stream_state in ("error event", "expired event", "receive failure"):
                    await asyncio.wait_for(receiving.get(), 5)
                    if stream_state == "receive failure":
                        updates.put_nowait(failure)
                        await asyncio.wait_for(closed.wait(), 5)
                    else:
                        event = "error" if stream_state == "error event" else "listenKeyExpired"
                        await send_update({"e": event, "m": "synthetic-private-detail"})
                        await send_update({"e": "unrecognized"})
                        assert "websocket degraded" in caplog.text
                        assert "delivery recovered" not in caplog.text
                        assert not services[0].wake.is_set()

                service = services[0]
                with service._lock:
                    service._active[signal.symbol] = ActiveOrder(signal, 1, intent=intent)
                poll_tick.set()
                assert await asyncio.to_thread(reconciled.wait, 5)

                if stream_state in ("error event", "expired event"):
                    await send_update({"e": "ORDER_TRADE_UPDATE"})
                    assert "delivery recovered" in caplog.text
            finally:
                poll_tick.set()

        clients.stream_client.close_connection.side_effect = closed.set
        clients.websocket.recv.side_effect = receive
        clients.telegram.run_until_disconnected.side_effect = running
        await run(Config(dry_run=False, websocket_enabled=stream_state != "disabled"))

    caplog.set_level("INFO")
    asyncio.run(scenario())
    clients.rest.futures_get_order.assert_called_once_with(symbol="BTCUSDT", orderId=1)
    clients.rest.futures_create_order.assert_not_called()
    clients.rest.close_connection.assert_called_once()
    assert "synthetic-private-detail" not in caplog.text
    if stream_state == "disabled":
        clients.stream_factory.assert_not_called()
        assert "websocket disabled" in caplog.text
    elif stream_state in ("client failure", "socket factory failure", "handshake failure", "receive failure"):
        assert "protection monitoring uses REST polling only" in caplog.text
    if stream_state not in ("disabled", "client failure"):
        clients.stream_client.close_connection.assert_awaited_once()
    if stream_state not in ("disabled", "client failure", "socket factory failure"):
        clients.websocket.close.assert_awaited_once()


def test_shutdown_waits_for_already_started_websocket_cleanup(runtime_clients):
    clients = runtime_clients
    clients.websocket.connect.side_effect = OSError("synthetic handshake failure")

    async def scenario():
        closing, disconnected, release_close, socket_closed = (asyncio.Event() for _ in range(4))

        async def close_socket():
            closing.set()
            await release_close.wait()
            socket_closed.set()

        clients.websocket.close.side_effect = close_socket
        clients.telegram.run_until_disconnected.side_effect = closing.wait
        clients.telegram.disconnect.side_effect = disconnected.set
        runtime = asyncio.create_task(run(Config(dry_run=False)))
        try:
            await asyncio.wait_for(disconnected.wait(), 5)
            assert not runtime.done()
        finally:
            release_close.set()
            await asyncio.wait_for(runtime, 5)
        assert socket_closed.is_set()

    asyncio.run(scenario())
    clients.stream_client.close_connection.assert_awaited_once()


def test_stalled_websocket_close_does_not_prevent_session_cleanup(monkeypatch, runtime_clients, caplog):
    from binance_bot import exchange

    clients = runtime_clients
    monkeypatch.setattr(exchange, "_STREAM_CLOSE_TIMEOUT", 0.05)
    clients.websocket.connect.side_effect = OSError("synthetic handshake failure")

    async def scenario():
        closed = asyncio.Event()

        async def close_socket():
            await asyncio.Future()

        clients.websocket.close.side_effect = close_socket
        clients.stream_client.close_connection.side_effect = closed.set
        await asyncio.wait_for(exchange.BinanceExchange(clients.rest, Config(dry_run=False))
                               .stream_updates(Mock()), 5)
        assert closed.is_set()

    asyncio.run(scenario())
    clients.websocket.close.assert_awaited_once()
    clients.stream_client.close_connection.assert_awaited_once()
    assert "websocket cleanup failed (TimeoutError)" in caplog.text


def configure_monitor_failure_after_startup(monkeypatch, reason):
    services = []

    def runtime_monitor(service, on_ready):
        service.monitor_once()
        services.append(service)
        on_ready()
        assert service.wake.wait(5)
        assert not service.stop.is_set()
        if reason == "TypeError":
            raise TypeError("synthetic sensitive marker")

    monkeypatch.setattr(TradingService, "monitor", runtime_monitor)

    def wake_monitor():
        services[0].wake.set()

    return wake_monitor


@pytest.mark.parametrize("reason", ["TypeError", "unexpected exit"])
def test_known_monitor_failure_closes_admission_before_disconnect(monkeypatch, runtime_clients, caplog, reason):
    clients = runtime_clients
    execute = Mock()
    wake_monitor = configure_monitor_failure_after_startup(monkeypatch, reason)
    monkeypatch.setattr(TradingService, "execute", execute)

    async def scenario():
        disconnected = asyncio.Event()

        async def disconnect():
            await deliver(clients.telegram)
            disconnected.set()

        async def running():
            wake_monitor()
            await asyncio.wait_for(disconnected.wait(), 5)

        clients.telegram.run_until_disconnected.side_effect = running
        clients.telegram.disconnect.side_effect = disconnect
        with pytest.raises(RuntimeError, match=rf"^Protection monitor failed \({reason}\)$"):
            await asyncio.wait_for(run(Config(dry_run=False, websocket_enabled=False, telegram_channel_id=-123)), 5)
        clients.rest.close_connection.assert_called_once()

    asyncio.run(scenario())
    assert f"Protection monitor failed ({reason})" in caplog.text
    assert "synthetic sensitive marker" not in caplog.text
    execute.assert_not_called()
    clients.rest.futures_exchange_info.assert_not_called()


def test_monitor_failure_after_readiness_still_aborts_startup(monkeypatch, runtime_clients):
    services = []
    open_admission = MessagePipeline.open_admission

    def runtime_monitor(service, on_ready):
        service.monitor_once()
        services.append(service)
        on_ready()
        assert service.wake.wait(5)
        raise TypeError("synthetic monitor fault before admission")

    def delayed_admission(pipeline):
        service = services[0]
        service.wake.set()
        assert service.stop.wait(5)
        return open_admission(pipeline)

    monkeypatch.setattr(TradingService, "monitor", runtime_monitor)
    monkeypatch.setattr(MessagePipeline, "open_admission", delayed_admission)

    async def scenario():
        with pytest.raises(RuntimeError, match=r"^Protection monitor unavailable during startup \(TypeError\)$"):
            await asyncio.wait_for(run(Config(dry_run=False)), 5)
        runtime_clients.rest.close_connection.assert_called_once()

    asyncio.run(scenario())
    runtime_clients.telegram.run_until_disconnected.assert_not_awaited()
    runtime_clients.telegram.disconnect.assert_awaited_once()
    runtime_clients.stream_factory.assert_not_called()


def configure_monitor_failure_during_shutdown(monkeypatch, clients, request_interrupt=None):
    from binance_bot import app

    pass_entered, joining, joined = Event(), Event(), Event()
    services = []
    monitor_once = TradingService.monitor_once

    def in_flight_monitor_pass(service):
        if not services:
            services.append(service)
            monitor_once(service)
            return
        pass_entered.set()
        assert joining.wait(5)
        assert service.stop.is_set()
        raise TypeError("synthetic sensitive monitor failure")

    class ObservedMonitorThread(Thread):
        def join(self):
            joining.set()
            super().join()
            joined.set()

    async def running():
        services[0].wake.set()
        assert await asyncio.to_thread(pass_entered.wait, 5)
        if request_interrupt is not None:
            request_interrupt()
            await asyncio.Future()

    monkeypatch.setattr(app, "threading", SimpleNamespace(Thread=ObservedMonitorThread))
    monkeypatch.setattr(TradingService, "monitor_once", in_flight_monitor_pass)
    clients.telegram.run_until_disconnected.side_effect = running
    return joined


@pytest.mark.parametrize("shutdown,cleanup_fault", [
    ("disconnect", None), ("cancel", None), ("disconnect", "telegram"), ("disconnect", "workers"),
])
def test_monitor_failure_during_shutdown_survives_teardown(monkeypatch, runtime_clients, caplog,
                                                           shutdown, cleanup_fault):
    from binance_bot import app

    clients = runtime_clients
    closing_rest, release_rest = Event(), Event()
    drain_order = []
    wait_for_idle = MessagePipeline.wait_for_idle
    reconcile_shutdown = TradingService.reconcile_shutdown

    def drain_pipeline(pipeline):
        assert joined.is_set()
        wait_for_idle(pipeline)
        drain_order.append("messages drained")

    def reconcile(service):
        reconcile_shutdown(service)
        drain_order.append("reconciled")

    def close_rest():
        clients.websocket.close.assert_awaited_once()
        clients.stream_client.close_connection.assert_awaited_once()
        closing_rest.set()
        assert release_rest.wait(5)
        drain_order.append("REST closed")

    if cleanup_fault == "telegram":
        clients.telegram.disconnect.side_effect = OSError("synthetic sensitive cleanup failure")
    elif cleanup_fault == "workers":
        class FailingWorkers(app.TradingWorkers):
            def shutdown(self, wait=True, *, cancel_futures=False):
                super().shutdown(wait=wait, cancel_futures=cancel_futures)
                if wait:
                    raise OSError("synthetic sensitive cleanup failure")

        monkeypatch.setattr(app, "TradingWorkers", FailingWorkers)
    clients.rest.close_connection.side_effect = close_rest
    monkeypatch.setattr(MessagePipeline, "wait_for_idle", drain_pipeline)
    monkeypatch.setattr(TradingService, "reconcile_shutdown", reconcile)
    joined = configure_monitor_failure_during_shutdown(
        monkeypatch, clients, request_interrupt=(lambda: runtime.cancel()) if shutdown == "cancel" else None,
    )
    running = clients.telegram.run_until_disconnected.side_effect
    receiving = asyncio.Event()

    async def receive():
        receiving.set()
        await asyncio.Future()

    async def running_with_stream():
        await asyncio.wait_for(receiving.wait(), 5)
        await running()

    clients.websocket.recv.side_effect = receive
    clients.telegram.run_until_disconnected.side_effect = running_with_stream

    async def scenario():
        nonlocal runtime
        runtime = asyncio.create_task(run(Config(dry_run=False)))
        try:
            assert await asyncio.to_thread(closing_rest.wait, 5)
            assert not runtime.done()
        finally:
            release_rest.set()
            with pytest.raises(RuntimeError, match=r"^Protection monitor failed \(TypeError\)$"):
                await asyncio.wait_for(runtime, 5)

    runtime = None
    asyncio.run(scenario())
    expected_order = ["messages drained", "REST closed"]
    if cleanup_fault != "workers":
        expected_order.insert(1, "reconciled")
    assert drain_order == expected_order
    assert "Protection monitor failed (TypeError)" in caplog.text
    assert "synthetic sensitive" not in caplog.text
    if cleanup_fault:
        assert "Runtime shutdown failed (OSError)" in caplog.text


def test_monitor_failure_does_not_interrupt_telegram_wait_cleanup(monkeypatch, runtime_clients):
    from telethon.client.telegrambaseclient import TelegramBaseClient
    from telethon.client.updates import UpdateMethods
    from binance_bot import app

    telegram = runtime_clients.telegram
    wake_monitor = configure_monitor_failure_after_startup(monkeypatch, "TypeError")

    async def scenario():
        loop = asyncio.get_running_loop()
        subscribed, disconnect_started, release_disconnect, monitor_finished = (asyncio.Event() for _ in range(4))
        disconnect_waiters = []
        cleanup_order = []

        class ObservedMonitorThread(Thread):
            def run(self):
                try:
                    super().run()
                finally:
                    # The monitor has already queued its failure callback on this loop.
                    loop.call_soon_threadsafe(monitor_finished.set)

        async def subscribe(_):
            subscribed.set()

        async def close_transport():
            attempt = len(disconnect_waiters)
            cleanup_order.append(f"disconnect {attempt} started")
            if attempt == 1:
                disconnect_started.set()
                await release_disconnect.wait()
            cleanup_order.append(f"disconnect {attempt} finished")

        def disconnect():
            waiter = TelegramBaseClient.disconnect(telegram)
            disconnect_waiters.append(waiter)
            return waiter

        monkeypatch.setattr(app, "threading", SimpleNamespace(Thread=ObservedMonitorThread))
        telegram.side_effect = subscribe
        telegram.loop = loop
        telegram.disconnected = loop.create_future()
        telegram.run_until_disconnected = lambda: UpdateMethods._run_until_disconnected(telegram)
        # Exercise Telethon's real shield and disconnect lifecycle with a fake transport and session.
        telegram.disconnect = disconnect
        telegram._disconnect_coro = lambda: TelegramBaseClient._disconnect_coro(telegram)
        telegram._disconnect = close_transport
        telegram.session = Mock()
        telegram._borrow_sender_lock = asyncio.Lock()
        telegram._borrowed_senders = {}
        telegram._event_handler_tasks = set()
        telegram._save_states_and_entities = AsyncMock()
        runtime_clients.rest.close_connection.side_effect = lambda: cleanup_order.append("REST closed")

        runtime = asyncio.create_task(run(Config(dry_run=False, websocket_enabled=False)))
        try:
            await asyncio.wait_for(subscribed.wait(), 5)
            runtime.cancel()
            await asyncio.wait_for(disconnect_started.wait(), 5)
            wake_monitor()
            await asyncio.wait_for(monitor_finished.wait(), 5)
            assert not disconnect_waiters[0].done(), "Monitor interrupted Telethon's disconnect waiter"
            assert cleanup_order == ["disconnect 1 started"]
            assert not runtime.done()
        finally:
            release_disconnect.set()
            with pytest.raises(RuntimeError, match=r"^Protection monitor failed \(TypeError\)$"):
                await asyncio.wait_for(runtime, 5)
        assert cleanup_order == [
            "disconnect 1 started", "disconnect 1 finished",
            "disconnect 2 started", "disconnect 2 finished", "REST closed",
        ]

    asyncio.run(scenario())


@pytest.mark.parametrize("mode,exit_status", [
    ("disconnect", 0),
    ("ctrl-c", 0),
    ("startup failure", 1),
    ("runtime failure", 1),
    ("unexpected exit", 1),
    ("shutdown failure", 1),
    ("ctrl-c with failure", 1),
])
def test_launcher_exit_status_for_monitor_outcomes(tmp_path, mode, exit_status):
    code = '''
import asyncio
import runpy
import signal
import sys
import dotenv
import pytest

def guard_network(event, args):
    if event == "socket.connect":
        address = args[1]
        if not isinstance(address, tuple) or address[0] not in {"127.0.0.1", "::1"}:
            raise AssertionError("Launcher regression must stay offline")
    if event in {"socket.getaddrinfo", "socket.gethostbyname", "socket.sendto"}:
        raise AssertionError("Launcher regression must stay offline")

sys.addaudithook(guard_network)

from binance_bot.trading import TradingService
from tests.test_lifecycle import (
    configure_monitor_failure_after_startup, configure_monitor_failure_during_shutdown,
    make_runtime_clients,
)

def interrupt():
    signal.raise_signal(signal.SIGINT)

mode = sys.argv[1]
sys.argv = ["binance_futures_bot.py"]
with pytest.MonkeyPatch.context() as patch:
    patch.setattr(dotenv, "load_dotenv", lambda: None)
    clients = make_runtime_clients(patch)
    if mode == "startup failure":
        def failed_first_pass(service):
            raise TypeError("synthetic sensitive startup failure")
        patch.setattr(TradingService, "monitor_once", failed_first_pass)
    elif mode in {"shutdown failure", "ctrl-c with failure"}:
        configure_monitor_failure_during_shutdown(
            patch, clients, request_interrupt=interrupt if mode == "ctrl-c with failure" else None,
        )
    elif mode in {"runtime failure", "unexpected exit"}:
        reason = "TypeError" if mode == "runtime failure" else mode
        wake_monitor = configure_monitor_failure_after_startup(patch, reason)
        async def running():
            wake_monitor()
            await disconnected.wait()
        async def disconnect():
            disconnected.set()
        disconnected = asyncio.Event()
        clients.telegram.run_until_disconnected.side_effect = running
        clients.telegram.disconnect.side_effect = disconnect
    elif mode == "ctrl-c":
        async def running():
            interrupt()
            await asyncio.Future()
        clients.telegram.run_until_disconnected.side_effect = running
    runpy.run_path("binance_futures_bot.py", run_name="__main__")
'''
    env = {name: os.environ[name] for name in ("SystemRoot", "WINDIR") if name in os.environ}
    system_path = str(Path(env["SystemRoot"]) / "System32") if os.name == "nt" else os.defpath
    env.update(
        PATH=system_path, TEMP=str(tmp_path), TMP=str(tmp_path), HOME=str(tmp_path),
        USERPROFILE=str(tmp_path), LOCALAPPDATA=str(tmp_path), APPDATA=str(tmp_path),
        TELEGRAM_API_ID="1", TELEGRAM_API_HASH="fake-hash", TELEGRAM_PHONE="fake-phone",
        TELEGRAM_CHANNEL_ID="-123", BINANCE_API_KEY="fake-key", BINANCE_API_SECRET="fake-secret",
        DRY_RUN="false", WEBSOCKET_ENABLED="false", LOG_FILE=str(tmp_path / "synthetic-runtime.log"),
    )
    result = subprocess.run(
        [sys.executable, "-B", "-c", code, mode], env=env, cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=20,
    )
    assert result.returncode == exit_status, result.stderr
    assert ("Runtime failed (RuntimeError)" in result.stderr) == bool(exit_status)
    assert ("Stopped" in result.stderr) == (mode == "ctrl-c")
    assert "synthetic sensitive" not in result.stderr
