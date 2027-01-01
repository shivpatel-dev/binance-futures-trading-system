import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, current_thread
from unittest.mock import Mock

import pytest
from requests.exceptions import Timeout

from binance_bot.app import run
from binance_bot.config import Config
from binance_bot.models import EntryState, ProtectionMonitoringState, ProtectionState, ProtectionSubmissionState
from binance_bot.trading import TradingService
from .fakes import protection_response
from .test_entry_ownership import api_error, assert_no_cleanup, entry_setup, position_rows, signal, snapshot
from .test_lifecycle import deliver, runtime_clients
from .test_protection_cleanup import CleanupScenario
from .test_protection_ownership import ExchangeScenario
from .test_protection_submission_reconciliation import submit_with_lost_ack


@pytest.mark.parametrize("phase", ["leverage in flight", "leverage waiting", "entry waiting"])
def test_shutdown_prevents_unstarted_entry_mutations(monkeypatch, phase):
    service, sdk, _, alerts = entry_setup()
    paused, release = Event(), Event()
    sdk.futures_create_order.side_effect = lambda **args: snapshot(args)

    if phase == "leverage in flight":
        def leverage(**args):
            paused.set()
            assert release.wait(5)
            return args

        sdk.futures_change_leverage.side_effect = leverage
    else:
        # Pause on actual lock entry, with the request lock owned by another thread.
        original_lock = service.exchange._request_lock
        waiting_thread = None

        class ObservedLock:
            def __enter__(self):
                if current_thread() is waiting_thread:
                    paused.set()
                return original_lock.__enter__()

            def __exit__(self, *exc):
                return original_lock.__exit__(*exc)

        name = "leverage" if phase == "leverage waiting" else "entry"
        operation = getattr(service.exchange, name)
        at_adapter, lock_owned = Event(), Event()

        def wait_for_lock(*args, **kwargs):
            nonlocal waiting_thread
            waiting_thread = current_thread()
            at_adapter.set()
            assert lock_owned.wait(5)
            return operation(*args, **kwargs)

        def hold_request_lock():
            assert at_adapter.wait(5)
            with original_lock:
                lock_owned.set()
                assert release.wait(5)

        monkeypatch.setattr(service.exchange, "_request_lock", ObservedLock())
        monkeypatch.setattr(service.exchange, name, wait_for_lock)

    with ThreadPoolExecutor(max_workers=2) as pool:
        blocker = pool.submit(hold_request_lock) if phase.endswith("waiting") else None
        trade = pool.submit(service.execute, signal())
        try:
            assert paused.wait(5)
            service.shutdown()
        finally:
            release.set()
        result = trade.result(timeout=5)
        if blocker is not None:
            blocker.result(timeout=5)
    assert sdk.futures_change_leverage.call_count == (0 if phase == "leverage waiting" else 1)
    sdk.futures_create_order.assert_not_called()
    assert result is None
    assert not service._active
    assert not any("submission uncertain" in message for message in alerts)


@pytest.fixture
def shutdown_runtime(monkeypatch, runtime_clients):
    sdk = runtime_clients.rest
    sdk.futures_position_information.side_effect = lambda symbol, version: position_rows(symbol)
    sdk.futures_get_open_orders.return_value = []
    sdk.futures_get_open_algo_orders.return_value = []
    sdk.futures_change_leverage.side_effect = lambda **args: args
    service_created = []
    original = TradingService.__init__

    def capture(service, *args, **kwargs):
        original(service, *args, **kwargs)
        service_created.append(service)

    monkeypatch.setattr(TradingService, "__init__", capture)
    return runtime_clients, service_created


@pytest.mark.parametrize("outcome", ["lost", "acknowledged", "rejected", "recovered fill"])
def test_shutdown_reconciles_authorized_submission_and_reports_handoff(shutdown_runtime, caplog, outcome):
    clients, services = shutdown_runtime
    sdk, telegram = clients.rest, clients.telegram
    submitted, release = Event(), Event()
    request = {}
    protection = {}

    def create(**args):
        sdk.close_connection.assert_not_called()
        if args["type"] != "MARKET":
            order = protection_response(args, 108)
            protection[args["type"]] = order
            return order
        request.update(args)
        submitted.set()
        assert release.wait(5)
        if outcome in ("lost", "recovered fill"):
            raise Timeout("synthetic-private-transport")
        if outcome == "rejected":
            raise api_error(-2019)
        return snapshot(args)

    def lookup(**identity):
        sdk.close_connection.assert_not_called()
        if outcome == "recovered fill":
            sdk.futures_position_information.side_effect = lambda symbol, version: position_rows(
                symbol, long=request["quantity"]
            )
            return snapshot(request, status="FILLED")
        raise api_error(-2013)

    sdk.futures_create_order.side_effect = create
    sdk.futures_get_order.side_effect = lookup
    sdk.futures_get_open_orders.side_effect = lambda **_: [protection["LIMIT"]] if "LIMIT" in protection else []
    sdk.futures_get_open_algo_orders.side_effect = lambda **_: (
        [protection["STOP_MARKET"]] if "STOP_MARKET" in protection else []
    )

    async def scenario():
        disconnecting = asyncio.Event()
        telegram.disconnect.side_effect = disconnecting.set

        async def run_until_disconnected():
            await deliver(telegram)
            assert await asyncio.to_thread(submitted.wait, 5)

        telegram.run_until_disconnected.side_effect = run_until_disconnected
        task = asyncio.create_task(run(Config(dry_run=False, websocket_enabled=False, telegram_channel_id=-123)))
        try:
            await asyncio.wait_for(disconnecting.wait(), 5)
            assert services[0].stop.is_set()
            sdk.close_connection.assert_not_called()
        finally:
            release.set()
            await asyncio.wait_for(task, 5)

    asyncio.run(scenario())
    ctx = services[0]._active.get("BTCUSDT")
    if outcome == "rejected":
        assert ctx is None
        sdk.futures_get_order.assert_not_called()
        assert "Shutdown operator handoff" not in caplog.text
    else:
        assert ctx.intent.client_order_id == request["newClientOrderId"]
        assert ctx.entry_state is (EntryState.UNCERTAIN if outcome == "lost" else EntryState.CONFIRMED)
        identity = ({"origClientOrderId": ctx.intent.client_order_id}
                    if outcome in ("lost", "recovered fill") else {"orderId": 42})
        sdk.futures_get_order.assert_called_once_with(symbol="BTCUSDT", **identity)
        assert "Shutdown operator handoff" in caplog.text
        assert ctx.intent.client_order_id in caplog.text
    types = [call.kwargs["type"] for call in sdk.futures_create_order.call_args_list]
    if outcome == "recovered fill":
        assert types == ["MARKET", "LIMIT", "STOP_MARKET"]
        assert ctx.order_id == 42 and ctx.filled == ctx.remaining_exposure > 0
        assert ctx.latest_protection_coverage == (ProtectionState.VERIFIED, ProtectionState.VERIFIED)
        assert "last take-profit=verified last stop-loss=verified" in caplog.text
    else:
        assert types == ["MARKET"]
    sdk.futures_cancel_order.assert_not_called()
    sdk.futures_cancel_algo_order.assert_not_called()
    sdk.close_connection.assert_called_once()
    assert "synthetic-private-" not in caplog.text


def test_shutdown_during_fill_query_preserves_fill_and_ownership_conflict(shutdown_runtime, caplog):
    clients, services = shutdown_runtime
    sdk, telegram = clients.rest, clients.telegram
    querying, release = Event(), Event()
    request = {}

    def create(**args):
        request.update(args)
        return snapshot(args)

    def query(**identity):
        querying.set()
        assert release.wait(5)
        sdk.close_connection.assert_not_called()
        return snapshot(request, status="FILLED")

    sdk.futures_create_order.side_effect = create
    sdk.futures_get_order.side_effect = query
    sdk.futures_position_information.side_effect = lambda symbol, version: position_rows(
        symbol, long=request["quantity"] if querying.is_set() else "0"
    )
    sdk.futures_get_open_orders.side_effect = lambda **_: (
        [dict(symbol="BTCUSDT", orderId=9, clientOrderId="synthetic-unowned", side="SELL",
              positionSide="BOTH", type="LIMIT", price="101")] if querying.is_set() else []
    )

    async def scenario():
        async def running():
            await deliver(telegram)
            assert await asyncio.to_thread(querying.wait, 5)

        async def disconnect():
            assert services[0].stop.is_set()
            release.set()

        telegram.run_until_disconnected.side_effect = running
        telegram.disconnect.side_effect = disconnect
        try:
            await asyncio.wait_for(run(Config(dry_run=False, websocket_enabled=False, telegram_channel_id=-123)), 5)
        finally:
            release.set()

    asyncio.run(scenario())
    ctx = services[0]._active["BTCUSDT"]
    assert ctx.filled == ctx.observed_quantity > 0
    assert ctx.protection_until > 0
    assert "Shutdown operator handoff" in caplog.text
    assert ctx.intent.client_order_id in caplog.text
    assert "ownership conflict=True" in caplog.text
    sdk.futures_create_order.assert_called_once()
    sdk.futures_get_order.assert_called_once()
    sdk.close_connection.assert_called_once()

def test_shutdown_cancels_queued_workers_before_disconnect(monkeypatch, shutdown_runtime, caplog):
    from binance_bot import app

    clients, _ = shutdown_runtime
    symbols = clients.rest.futures_exchange_info.return_value["symbols"]
    symbols.append(dict(symbols[0], symbol="ETHUSDT"))
    started, release = Event(), Event()
    futures = []
    executed = Mock()

    class OneAvailableWorker(app.TradingWorkers):
        def start(self):
            super().start()
            occupied = Barrier(4, timeout=5)

            def hold_worker():
                occupied.wait()
                assert release.wait(5)

            for _ in range(3):
                super().handoff(hold_worker)
            occupied.wait()

        def handoff(self, *args):
            future = super().handoff(*args)
            futures.append(future)
            return future

    def execute(service, trade_signal):
        executed(trade_signal)
        started.set()
        assert release.wait(5)

    monkeypatch.setattr(app, "TradingWorkers", OneAvailableWorker)
    monkeypatch.setattr(TradingService, "execute", execute)

    async def scenario():
        async def running():
            await deliver(clients.telegram)
            assert await asyncio.to_thread(started.wait, 5)
            await deliver(clients.telegram, message_id=2, text="long ETHUSDT entry CMP")
            assert len(futures) == 2 and not futures[1].done()

        async def disconnect():
            try:
                assert futures[1].cancelled()
                clients.rest.close_connection.assert_not_called()
            finally:
                release.set()

        clients.telegram.run_until_disconnected.side_effect = running
        clients.telegram.disconnect.side_effect = disconnect
        await asyncio.wait_for(run(Config(dry_run=True, telegram_channel_id=-123)), 5)

    asyncio.run(scenario())
    executed.assert_called_once()
    assert executed.call_args.args[0].symbol == "BTCUSDT"
    assert caplog.text.count("[ETHUSDT] Trading task canceled before execution") == 1
    clients.rest.close_connection.assert_called_once()


@pytest.mark.parametrize("authorized", [False, True])
def test_shutdown_distinguishes_waiting_and_authorized_partial_entry_cancellation(monkeypatch, caplog, authorized):
    service, sdk, _, _ = entry_setup()
    paused, release = Event(), Event()
    request = {}
    service.ensure_protection = Mock()

    def create(**args):
        request.update(args)
        return snapshot(args)

    def entry_status(status):
        return dict(snapshot(request, status=status), executedQty="2", avgPrice="100")

    def query(**identity):
        return entry_status("CANCELED" if sdk.futures_cancel_order.called else "PARTIALLY_FILLED")

    def pause():
        paused.set()
        assert release.wait(5)

    sdk.futures_create_order.side_effect = create
    sdk.futures_get_order.side_effect = query
    if authorized:
        def cancel(**identity):
            pause()
            raise Timeout("synthetic-private-cancellation")

        sdk.futures_cancel_order.side_effect = cancel
    else:
        cancel_order = service.exchange.cancel_order

        def wait_at_adapter(*args, **kwargs):
            pause()
            return cancel_order(*args, **kwargs)

        monkeypatch.setattr(service.exchange, "cancel_order", wait_at_adapter)

    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(service.execute, signal())
        try:
            assert paused.wait(5)
            service.shutdown()
        finally:
            release.set()
        context = worker.result(timeout=5)
    assert context.observed_quantity == 2 and sdk.futures_get_order.call_count == 1 + authorized
    service.reconcile_shutdown()
    service.reconcile_shutdown()
    assert sdk.futures_get_order.call_count == 2
    assert sdk.futures_cancel_order.call_count == context.cancel_attempts == int(authorized)
    assert context.filled == (2 if authorized else 0)
    assert context.observed_status == ("CANCELED" if authorized else "PARTIALLY_FILLED")
    assert caplog.text.count("Shutdown operator handoff") == 1
    assert "synthetic-private-cancellation" not in caplog.text


@pytest.mark.parametrize("prior_cycles, elapsed, final_cycles", [(0, 0, 1), (1, 4, 1), (1, 5, 2), (3, 100, 3)])
def test_final_client_id_lookup_uses_existing_budget_and_cooldown(prior_cycles, elapsed, final_cycles, caplog):
    service, sdk, now, _ = entry_setup()
    sdk.futures_create_order.side_effect = Timeout()
    sdk.futures_get_order.side_effect = api_error(-2013)
    context = service.execute(signal())
    for attempt in range(prior_cycles):
        now[0] = attempt * 5
        service.monitor_once()
    now[0] += elapsed
    service.shutdown()
    service.reconcile_shutdown()
    service.reconcile_shutdown()

    assert sdk.futures_get_order.call_count == context.lookup_attempts == final_cycles
    assert context.entry_state is EntryState.UNCERTAIN
    assert service._active["BTCUSDT"] is context
    assert caplog.text.count("Shutdown operator handoff") == 1
    assert "synthetic-private-value" not in caplog.text


@pytest.mark.parametrize("shutdown_at", [600, 604])
def test_shutdown_retains_protection_evidence_after_original_repair_deadline(shutdown_at, caplog):
    scenario = ExchangeScenario()
    service = scenario.service
    context, submission, _ = submit_with_lost_ack(scenario, "ordinary")
    client_id = submission.intent.client_id
    response = scenario.protection_history.pop(client_id)
    scenario.now[0] = 599
    service.monitor_once()
    assert submission.attempts == 1 and submission.next_attempt_at == 604
    scenario.protection_history[client_id] = response

    scenario.now[0] = shutdown_at
    service.shutdown()
    service.reconcile_shutdown()

    assert context.protection_until == 600
    assert context.protection_monitoring is ProtectionMonitoringState.OPERATOR_HANDOFF
    assert scenario.client.futures_get_order.call_count == (2 if shutdown_at == 600 else 3)
    assert [order["type"] for order in scenario.writes] == ["LIMIT"]
    assert service._active["BTCUSDT"] is context
    assert f"ordinary client ID={client_id}" in caplog.text
    if shutdown_at == 600:
        assert submission.state is ProtectionSubmissionState.UNRESOLVED
        assert "exchange ID=unknown" in caplog.text
    else:
        assert submission.state is ProtectionSubmissionState.PRESENT
        assert f"exchange ID={response['orderId']}" in caplog.text
    assert_no_cleanup(scenario.client)


def test_shutdown_prevents_waiting_protection_cleanup_cancellation(monkeypatch, caplog):
    scenario = CleanupScenario()
    service = scenario.service
    paused, release = Event(), Event()
    cancel_protection = service.exchange.cancel_protection

    def wait_at_adapter(*args, **kwargs):
        paused.set()
        assert release.wait(5)
        return cancel_protection(*args, **kwargs)

    monkeypatch.setattr(service.exchange, "cancel_protection", wait_at_adapter)
    with ThreadPoolExecutor(max_workers=1) as pool:
        cleanup = pool.submit(scenario.cleanup)
        try:
            assert paused.wait(5)
            service.shutdown()
        finally:
            release.set()
        assert not cleanup.result(timeout=5)
    service.reconcile_shutdown()

    assert scenario.tp.cancellation is None and scenario.sl.cancellation is None
    scenario.client.futures_get_order.assert_not_called()
    scenario.client.futures_get_algo_order.assert_not_called()
    assert_no_cleanup(scenario.client)
    assert scenario.tp.intent.client_id in caplog.text and scenario.sl.intent.client_id in caplog.text


def test_cancellation_during_shutdown_drains_message_processing(monkeypatch, shutdown_runtime):
    from binance_bot.exchange import BinanceExchange
    from binance_bot.telegram import MessagePipeline

    clients, _ = shutdown_runtime
    started, release, lookup_done = Event(), Event(), Event()
    entry_eligible = BinanceExchange.entry_eligible
    wait_for_idle = MessagePipeline.wait_for_idle

    def lookup(exchange, signal):
        started.set()
        assert release.wait(5)
        clients.rest.close_connection.assert_not_called()
        result = entry_eligible(exchange, signal)
        lookup_done.set()
        return result

    monkeypatch.setattr(BinanceExchange, "entry_eligible", lookup)

    async def scenario():
        disconnecting, draining = asyncio.Event(), asyncio.Event()
        loop = asyncio.get_running_loop()
        handler = None

        def observe_drain(pipeline):
            loop.call_soon_threadsafe(draining.set)
            wait_for_idle(pipeline)

        monkeypatch.setattr(MessagePipeline, "wait_for_idle", observe_drain)

        async def running():
            nonlocal handler
            handler = asyncio.create_task(deliver(clients.telegram))
            assert await asyncio.to_thread(started.wait, 5)
            await asyncio.Future()

        async def disconnect():
            handler.cancel()
            await asyncio.gather(handler, return_exceptions=True)
            disconnecting.set()

        clients.telegram.run_until_disconnected.side_effect = running
        clients.telegram.disconnect.side_effect = disconnect
        runtime = asyncio.create_task(run(Config(dry_run=True, telegram_channel_id=-123)))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            runtime.cancel()
            await asyncio.wait_for(disconnecting.wait(), 5)
            await asyncio.wait_for(draining.wait(), 5)
            runtime.cancel()
            assert not runtime.done()
            clients.rest.close_connection.assert_not_called()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(runtime, 5)

    clients.rest.close_connection.side_effect = lambda: lookup_done.wait(0) or pytest.fail("Lookup still running")
    asyncio.run(scenario())
    clients.rest.close_connection.assert_called_once()
    clients.rest.futures_mark_price.assert_not_called()
