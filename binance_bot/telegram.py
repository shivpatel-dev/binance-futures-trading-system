"""One message pipeline and thread-safe Telegram notifications."""
import asyncio
import logging
from pathlib import Path
import threading
import time
from .admission import Admission
from .signal_parser import parse_signal

log = logging.getLogger(__name__)
RETENTION_SECONDS = 3600


class MessagePipeline:
    def __init__(self, config, symbols, admission, notify=lambda message: None, *,
                 send_ignored_sample=None, clock=time.time, monotonic=time.monotonic):
        self.config, self.symbols, self.admission = config, symbols, admission
        self.notify, self.clock, self.monotonic = notify, clock, monotonic
        self.send_ignored_sample = send_ignored_sample
        self._seen, self._dispatched = {}, {}
        self._lock = threading.Lock()
        self._idle = threading.Condition()
        self._processing = 0

    @property
    def ready(self):
        return self.admission.ready

    def open_admission(self):
        return self.admission.open()

    def close_admission(self):
        return self.admission.close()

    def wait_for_idle(self):
        with self._idle:
            self._idle.wait_for(lambda: self._processing == 0)

    def process(self, chat_id, message_id, text, created_at, *, edited=False, revision=0):
        if chat_id != self.config.telegram_channel_id or not text or not text.strip():
            return False
        with self._idle:
            if not self.ready:
                return False
            self._processing += 1
        try:
            return self._process(chat_id, message_id, text, created_at, edited, revision)
        finally:
            with self._idle:
                self._processing -= 1
                if not self._processing:
                    self._idle.notify_all()

    def _process(self, chat_id, message_id, text, created_at, edited, revision):
        if edited and self.clock() - created_at > 300:
            log.info("Ignored expired message edit")
            return False
        identity = (chat_id, message_id)
        key = (*identity, revision if edited else 0)
        with self._lock:
            now = self.monotonic()
            self._seen = {k: v for k, v in self._seen.items() if now - v < RETENTION_SECONDS}
            self._dispatched = {k: v for k, v in self._dispatched.items() if now - v < RETENTION_SECONDS}
            if key in self._seen or identity in self._dispatched:
                return False
            self._seen[key] = now
            signal = parse_signal(text)
            if signal is None:
                if self.config.verbose_alerts:
                    self.notify("Ignored message: no complete trading signal")
                if self.config.dump_ignored:
                    self._record_ignored(text)
                return False
            try:
                if signal.symbol not in self.symbols():
                    self.notify(f"[{signal.symbol}] Unavailable in configured environment")
                    return False
                outcome = self.admission.submit(signal)
            except BaseException:
                self._seen.pop(key, None)
                raise
            if outcome is not Admission.ACCEPTED:
                self._seen.pop(key, None)
                log.warning("[%s] Trading dispatch rejected (%s)", signal.symbol, outcome.value)
                return False
            # Validation and worker handoff do not count toward accepted retention.
            self._dispatched[identity] = self.monotonic()
            return True

    def _record_ignored(self, text):
        try:
            with Path("ignored_samples.log").open("a", encoding="utf-8") as output:
                output.write(f"\n---\n{text}\n")
        except Exception:
            log.warning("Could not write ignored message sample")
            return
        if (self.config.dump_ignored_to_me and self.config.alert_enabled
                and self.send_ignored_sample is not None):
            try:
                self.send_ignored_sample(text[:3000])
            except Exception:
                log.warning("Could not schedule private ignored message notification")


class TelegramNotifier:
    def __init__(self, client, loop, config):
        self.client, self.loop, self.config = client, loop, config

    async def _send(self, message):
        try:
            target = self.config.alert_target
            if target.lstrip("-").isdigit():
                target = int(target)
            await self.client.send_message(target, message[:3500])
        except Exception:
            log.warning("Telegram notification unavailable; see local event log")

    async def _send_ignored_sample(self, sample):
        try:
            await self.client.send_message("me", f"Ignored sample: {sample}",
                                           parse_mode=None, link_preview=False)
        except Exception:
            log.warning("Private ignored message notification unavailable")

    def __call__(self, message):
        if self.config.alert_enabled:
            self._schedule(self._send(message))

    def send_ignored_sample(self, sample):
        if self.config.dump_ignored and self.config.dump_ignored_to_me and self.config.alert_enabled:
            self._schedule(self._send_ignored_sample(sample))

    def _schedule(self, coroutine):
        try:
            asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        except Exception:
            coroutine.close()
            log.warning("Telegram notification loop unavailable")


def register_handlers(client, pipeline, channel):
    from telethon import events

    async def handle(event):
        if not pipeline.ready:
            return
        try:
            edited = isinstance(event, events.MessageEdited.Event)
            date = event.message.edit_date if edited else event.message.date
            await asyncio.to_thread(pipeline.process, event.chat_id, event.id, event.raw_text,
                                    event.message.date.timestamp(), edited=edited,
                                    revision=date.timestamp() if date else 0)
        except Exception as error:
            log.error("Message processing failed (%s)", type(error).__name__)

    client.add_event_handler(handle, events.NewMessage(chats=channel))
    client.add_event_handler(handle, events.MessageEdited(chats=channel))
