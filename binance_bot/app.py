"""Explicit startup/shutdown; --check-config validates without external clients."""
import argparse
import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
import logging
import threading
from .config import Config
from .exchange import BinanceExchange
from .telegram import MessagePipeline, TelegramNotifier, register_handlers
from .trading import TradingService

log = logging.getLogger(__name__)


async def _finish_before_cancel(operation):
    """Keep owned operations alive if the runtime task is cancelled."""
    task = asyncio.ensure_future(operation)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


async def run(config):
    from binance.client import Client
    from telethon import TelegramClient

    exchange = BinanceExchange(Client(config.binance_api_key, config.binance_api_secret,
                                      testnet=config.binance_testnet, ping=False,
                                      requests_params={"timeout": 10}), config)
    loop = asyncio.get_running_loop()
    client = workers = service = pipeline = monitor = stream = None
    telegram_wait = None
    telegram_stop_requested = False
    monitor_failure = Future()
    monitor_failure_message = "Protection monitor initialization failed"

    def report_failure(future):
        if not future.cancelled() and future.exception() is not None:
            log.error("Trading worker failed (%s)", type(future.exception()).__name__)
            notifier("Trading worker failed; inspect runtime state before further trading")

    def dispatch(signal):
        workers.submit(service.execute, signal).add_done_callback(report_failure)

    def begin_shutdown():
        if pipeline is not None:
            pipeline.close_admission()
        if service is not None and service.shutdown():
            workers.shutdown(wait=False, cancel_futures=True)

    def stop_telegram_wait():
        nonlocal telegram_stop_requested
        if telegram_wait is not None and not telegram_stop_requested and not telegram_wait.done():
            telegram_stop_requested = True
            telegram_wait.cancel()

    async def finish_shutdown():
        try:
            if client is not None:
                await client.disconnect()
        finally:
            try:
                try:
                    if workers is not None:
                        await asyncio.to_thread(workers.shutdown, wait=True, cancel_futures=True)
                finally:
                    # Join the monitor even if worker shutdown failed.
                    if monitor is not None:
                        await asyncio.to_thread(monitor.join)
                    if pipeline is not None:
                        await asyncio.to_thread(pipeline.wait_for_idle)
                if service is not None:
                    await asyncio.to_thread(service.reconcile_shutdown)
            finally:
                try:
                    if stream is not None:
                        await asyncio.gather(stream, return_exceptions=True)
                finally:
                    await asyncio.to_thread(exchange.close)

    try:
        client = TelegramClient(config.telegram_session, config.telegram_api_id, config.telegram_api_hash)
        workers = ThreadPoolExecutor(max_workers=4, thread_name_prefix="trading")
        notifier = TelegramNotifier(client, loop, config)
        service = TradingService(config, exchange, notifier)
        await client.start(phone=config.telegram_phone)
        channel = await client.get_entity(config.telegram_channel_id)
        pipeline = MessagePipeline(config, exchange.symbols, dispatch, notifier, initially_ready=False)
        register_handlers(client, pipeline, channel)
        await _finish_before_cancel(asyncio.to_thread(exchange.dual_side))
        for symbol in config.probe_symbols.split(","):
            symbol = symbol.strip().upper()
            if symbol:
                available = symbol in await _finish_before_cancel(asyncio.to_thread(exchange.symbols))
                price = await _finish_before_cancel(asyncio.to_thread(exchange.mark_price, symbol)) if available else None
                log.info("Probe %s available=%s mark=%s", symbol, available, price)
        if not config.dry_run:
            monitor_started = loop.create_future()

            def finish_monitor_start(ready):
                if not monitor_started.done():
                    monitor_started.set_result(ready)

            def stop_for_monitor_failure():
                finish_monitor_start(False)
                stop_telegram_wait()

            def monitor_runtime():
                try:
                    service.monitor(lambda: loop.call_soon_threadsafe(finish_monitor_start, True))
                except BaseException as error:
                    reason = type(error).__name__
                else:
                    if service.stop.is_set():
                        return
                    reason = "unexpected exit"

                # The monitor thread publishes once, independently of readiness and shutdown.
                monitor_failure.set_result(reason)
                try:
                    begin_shutdown()
                    notifier("Protection monitor failed; stopping runtime, inspect existing positions")
                except Exception as error:
                    log.error("Protection monitor shutdown request failed (%s)", type(error).__name__)
                finally:
                    log.error("Protection monitor failed (%s)", reason)
                    loop.call_soon_threadsafe(stop_for_monitor_failure)

            monitor_thread = threading.Thread(target=monitor_runtime, name="protection-monitor")
            monitor_thread.start()
            monitor = monitor_thread
            if not await monitor_started:
                return  # The recorded startup failure is raised after teardown.
            monitor_failure_message = "Protection monitor unavailable during startup"
        if not pipeline.open_admission():
            raise RuntimeError("Protection monitor unavailable during startup")
        monitor_failure_message = "Protection monitor failed"
        if not config.dry_run:
            if config.websocket_enabled:
                log.info("Protection monitoring uses REST polling while awaiting user-data websocket updates")
                stream = asyncio.create_task(exchange.stream_updates(service.on_user_update))
            else:
                log.info("User-data websocket disabled; protection monitoring uses REST polling only")
        log.info("Started testnet=%s dry_run=%s", config.binance_testnet, config.dry_run)
        telegram_wait = asyncio.ensure_future(client.run_until_disconnected())
        try:
            # Route runtime and monitor cancellation through one stop request so
            # Telethon can finish the disconnect it awaits while unwinding.
            await asyncio.shield(telegram_wait)
        except asyncio.CancelledError:
            stop_telegram_wait()
            await _finish_before_cancel(telegram_wait)
            raise
    finally:
        try:
            try:
                begin_shutdown()
            finally:
                if stream is not None:
                    stream.cancel()
                await _finish_before_cancel(finish_shutdown())
        except Exception as error:
            if monitor_failure.done():
                log.error("Runtime shutdown failed (%s)", type(error).__name__)
            raise
        finally:
            if monitor_failure.done():
                raise RuntimeError(f"{monitor_failure_message} ({monitor_failure.result()})") from None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-config", action="store_true")
    args = parser.parse_args()
    from dotenv import load_dotenv
    load_dotenv()
    try:
        config = Config.from_env()
    except ValueError as error:
        parser.error(str(error))
    if args.check_config:
        print("Configuration valid (no external clients started)")
        return
    logging.basicConfig(level=config.log_level, format="%(asctime)s | %(levelname)s | %(message)s",
                        handlers=[logging.FileHandler(config.log_file, encoding="utf-8"), logging.StreamHandler()])
    for name in ("binance", "telethon", "urllib3"):
        logging.getLogger(name).setLevel(logging.WARNING)
    try:
        asyncio.run(run(config))
    except KeyboardInterrupt:
        log.info("Stopped")
    except Exception as error:
        log.error("Runtime failed (%s)", type(error).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
