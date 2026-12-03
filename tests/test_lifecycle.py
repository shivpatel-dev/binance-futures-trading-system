import asyncio
from dataclasses import replace
from datetime import datetime, timezone
import subprocess
import sys
from threading import Event
from types import SimpleNamespace
import pytest
from unittest.mock import Mock, AsyncMock, call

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
for module in ("config", "models", "signal_parser", "exchange", "trading", "telegram", "app"):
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
    pipeline = MessagePipeline(config, exchange.symbols, service.execute, clock=lambda: 100)
    assert pipeline.process(-123, 1, "Long Setup BTCUSDT Entry CMP", 100)
    assert "DRY_RUN" in alerts[0]
    assert not exchange.created and not exchange.protections


@pytest.fixture
def runtime_clients(monkeypatch):
    import binance
    import binance.client
    import telethon
    from binance_bot import user_stream

    client = Mock()
    client.futures_get_position_mode.return_value = {"dualSidePosition": False}
    client.futures_exchange_info.return_value = {"symbols": [{"symbol": "BTCUSDT", "filters": [
        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
        {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"}]}]}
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


async def deliver(telegram, message_id=1):
    handle = telegram.add_event_handler.call_args_list[0].args[0]
    await handle(SimpleNamespace(chat_id=-123, id=message_id, raw_text="long BTCUSDT entry CMP",
                                 message=SimpleNamespace(date=datetime.now(timezone.utc))))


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
    monkeypatch.setattr(app, "ThreadPoolExecutor", Mock(return_value=workers))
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
        with pytest.raises(expected):
            await asyncio.wait_for(runtime, 5)
        await deliver(clients.telegram)

    asyncio.run(scenario())
    execute.assert_not_called()
    workers.submit.assert_not_called()
    assert workers.shutdown.call_args_list == [
        call(wait=False, cancel_futures=True), call(wait=True, cancel_futures=True),
    ]
    clients.telegram.run_until_disconnected.assert_not_awaited()
    clients.telegram.disconnect.assert_awaited_once()
    clients.rest.close_connection.assert_called_once()
    clients.stream_factory.assert_not_called()
    if phase == "monitor thread":
        thread.join.assert_not_called()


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


def test_known_monitor_failure_closes_admission_before_disconnect(monkeypatch, runtime_clients, caplog):
    clients = runtime_clients
    services = []
    execute = Mock()

    def monitor_once(service):
        if services:
            raise TypeError("synthetic runtime monitor failure")
        services.append(service)

    monkeypatch.setattr(TradingService, "monitor_once", monitor_once)
    monkeypatch.setattr(TradingService, "execute", execute)

    async def scenario():
        disconnected = asyncio.Event()

        async def disconnect():
            await deliver(clients.telegram)
            disconnected.set()

        async def running():
            services[0].wake.set()
            await asyncio.wait_for(disconnected.wait(), 5)

        clients.telegram.run_until_disconnected.side_effect = running
        clients.telegram.disconnect.side_effect = disconnect
        await run(Config(dry_run=False, websocket_enabled=False, telegram_channel_id=-123))

    asyncio.run(scenario())
    assert "Protection monitor failed (TypeError)" in caplog.text
    execute.assert_not_called()
    clients.rest.futures_exchange_info.assert_not_called()
    clients.rest.close_connection.assert_called_once()
