"""Own the background work of the pinned python-binance Futures user stream."""
import asyncio

from binance import BinanceSocketManager
from binance.ws.keepalive_websocket import KeepAliveWebsocket


class _OwnedFuturesSocket(KeepAliveWebsocket):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._closing = False
        self._background = set()

    async def _run_background(self, run):
        if self._closing:
            return
        task = asyncio.current_task()
        self._background.add(task)
        try:
            await run()
        finally:
            self._background.remove(task)

    async def _read_loop(self):
        # The SDK retains a scheduling handle, so it cannot cancel an active read task.
        try:
            await self._run_background(super()._read_loop)
        finally:
            self._handle_read_loop = None

    async def _keepalive_socket(self):
        await self._run_background(super()._keepalive_socket)

    @staticmethod
    def _abort_transport(connection):
        if connection is not None:
            connection.transport.abort()

    async def before_reconnect(self):
        previous = self.ws
        try:
            await super().before_reconnect()
        finally:
            # The SDK can clear ws without closing the connection on a listen-key change.
            self._abort_transport(previous)

    async def close(self):
        self._closing = True
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        tasks = tuple(self._background)
        for task in tasks:
            task.cancel()
        try:
            if tasks:
                await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))
            await super().close()
        finally:
            # A timed-out or cancelled graceful close must still release the transport.
            self._abort_transport(self.ws)


class _FuturesSocketManager(BinanceSocketManager):
    def _get_account_socket(self, path, stream_url=None, prefix="ws/", is_binary=False):
        # futures_user_socket() still selects the SDK's live, testnet and demo URLs.
        # This manager creates one disposable socket, so it needs no connection cache.
        return _OwnedFuturesSocket(client=self._client, url=self._get_stream_url(stream_url),
                                   keepalive_type=path, prefix=prefix, is_binary=is_binary,
                                   user_timeout=self._user_timeout, https_proxy=self._client.https_proxy,
                                   max_queue_size=self._max_queue_size, **self.ws_kwargs)


def futures_user_socket(client):
    return _FuturesSocketManager(client).futures_user_socket()
