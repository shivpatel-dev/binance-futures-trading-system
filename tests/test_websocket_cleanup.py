import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import binance
from binance.ws import reconnecting_websocket as sdk
import pytest
from websockets.protocol import State

from binance_bot import exchange, user_stream
from binance_bot.config import Config


@pytest.fixture
def sdk_stream(monkeypatch):
    client_type = binance.AsyncClient
    clients = []
    monkeypatch.setattr(client_type, "futures_stream_get_listen_key", AsyncMock(return_value="synthetic-key"))

    def new_client(*args, **kwargs):
        client = client_type(*args, **kwargs)
        clients.append(client)
        return client

    monkeypatch.setattr(binance, "AsyncClient", new_client)

    async def run_stream():
        try:
            await exchange.BinanceExchange(Mock(), Config(dry_run=False)).stream_updates(Mock())
        finally:
            # Collect session evidence before cleaning up a failed regression case.
            for client in clients:
                client.closed_by_stream = client.session.closed
                if not client.closed_by_stream:
                    await client.close_connection()

    return clients, run_stream


def install_wire(monkeypatch, receive, close):
    wire = SimpleNamespace(state=State.OPEN, transport=Mock(), recv=AsyncMock(side_effect=receive),
                           close=AsyncMock(side_effect=close))
    connector = SimpleNamespace(connection=wire, __aenter__=AsyncMock(return_value=wire))
    connect = Mock(return_value=connector)
    monkeypatch.setattr(sdk.ws, "connect", connect)
    return wire, connect


@pytest.mark.parametrize("close_failure", ["timeout", "cancelled"])
def test_interrupted_sdk_close_stops_reader_keepalive_and_transport(monkeypatch, sdk_stream, caplog, close_failure):
    clients, run_stream = sdk_stream
    monkeypatch.setattr(exchange, "_STREAM_CLOSE_TIMEOUT", 0.1)
    factory = user_stream.futures_user_socket
    sockets = []

    def start_keepalive_immediately(client):
        socket = factory(client)
        socket._user_timeout = 0
        sockets.append(socket)
        return socket

    monkeypatch.setattr(user_stream, "futures_user_socket", start_keepalive_immediately)

    async def scenario():
        reading, reader_finished = asyncio.Event(), asyncio.Event()
        keeping_alive, keepalive_finished = asyncio.Event(), asyncio.Event()

        async def receive():
            try:
                reading.set()
                await asyncio.Future()
            finally:
                reader_finished.set()

        async def keepalive(*args):
            try:
                keeping_alive.set()
                await asyncio.Future()
            finally:
                keepalive_finished.set()

        async def close():
            if close_failure == "cancelled":
                raise asyncio.CancelledError
            await asyncio.Future()

        monkeypatch.setattr(binance.async_client.AsyncClient, "futures_stream_keepalive", keepalive)
        wire, _ = install_wire(monkeypatch, receive, close)
        stream = asyncio.create_task(run_stream())
        try:
            await asyncio.wait_for(reading.wait(), 5)
            await asyncio.wait_for(keeping_alive.wait(), 5)
        finally:
            stream.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(stream, 5)

        assert reader_finished.is_set()
        assert keepalive_finished.is_set()
        assert sockets[0]._timer is None
        wire.close.assert_awaited_once()
        wire.transport.abort.assert_called_once()
        assert clients[0].closed_by_stream
        if close_failure == "timeout":
            assert "websocket cleanup failed (TimeoutError)" in caplog.text

    asyncio.run(scenario())


def test_shutdown_stops_sdk_reconnect_in_backoff(monkeypatch, sdk_stream):
    clients, run_stream = sdk_stream
    monkeypatch.setattr(sdk.ReconnectingWebsocket, "_get_reconnect_wait", lambda *_: 54321)
    factory = user_stream.futures_user_socket
    sockets = []

    def capture_socket(client):
        socket = factory(client)
        sockets.append(socket)
        return socket

    monkeypatch.setattr(user_stream, "futures_user_socket", capture_socket)

    async def scenario():
        backing_off, backoff_finished, release_backoff = (asyncio.Event() for _ in range(3))
        sleep = asyncio.sleep

        async def reconnect_sleep(delay):
            if delay != 54321:
                await sleep(delay)
                return
            try:
                backing_off.set()
                await release_backoff.wait()
            finally:
                backoff_finished.set()

        async def receive():
            # A changed listen key can trigger the SDK reconnect while the old wire is open.
            sockets[0]._reconnect()
            return '{"e":"ACCOUNT_UPDATE"}'

        wire, connect = install_wire(monkeypatch, receive, AsyncMock())
        monkeypatch.setattr(sdk.asyncio, "sleep", reconnect_sleep)
        stream = asyncio.create_task(run_stream())
        try:
            await asyncio.wait_for(backing_off.wait(), 5)
        finally:
            stream.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(stream, 5)

        assert backoff_finished.is_set()
        wire.transport.abort.assert_called_once()
        connect.assert_called_once()
        assert clients[0].closed_by_stream

    asyncio.run(scenario())
