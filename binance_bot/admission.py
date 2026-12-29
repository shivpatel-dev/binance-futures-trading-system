"""Process-local admission for the runtime's trading executor."""
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from enum import Enum
import logging
import threading

log = logging.getLogger(__name__)
TRADING_WORKERS = 4
_STARTUP_TIMEOUT = 5


class TradingWorkers:
    """Only the four worker loops ever enter the executor's queue."""

    def __init__(self):
        self._pool = ThreadPoolExecutor(max_workers=TRADING_WORKERS, thread_name_prefix="trading")
        self._startup = threading.Barrier(TRADING_WORKERS + 1, timeout=_STARTUP_TIMEOUT)
        self._work = threading.Condition()
        self._pending = deque()
        self._started = False
        self._ready = False
        self._closed = False

    def start(self):
        """Run off the event loop. Each participant must occupy a distinct worker."""
        with self._work:
            if self._started or self._closed:
                raise RuntimeError("Trading workers cannot be restarted")
            self._started = True
        try:
            for _ in range(TRADING_WORKERS):
                self._pool.submit(self._worker)
            self._startup.wait()
        except Exception as error:
            self.shutdown(wait=False, cancel_futures=True)
            log.error("Trading worker initialization failed (%s)", type(error).__name__)
            raise RuntimeError(f"Trading worker initialization failed ({type(error).__name__})") from None
        with self._work:
            if self._closed:
                raise RuntimeError("Trading workers closed during initialization")
            self._ready = True

    def handoff(self, run) -> Future:
        """Publish one reserved call or leave no pending work on failure."""
        future = Future()
        with self._work:
            size = len(self._pending)
            if not self._ready or size >= TRADING_WORKERS:
                raise RuntimeError("Trading workers unavailable")
            # Roll back before releasing the lock, even if notification fails.
            try:
                self._pending.append((future, run))
                self._work.notify()
            except BaseException:
                if len(self._pending) > size:
                    self._pending.pop()
                raise
        return future

    def _worker(self):
        try:
            self._startup.wait()
        except threading.BrokenBarrierError:
            return
        while True:
            with self._work:
                self._work.wait_for(lambda: self._pending or self._closed)
                if not self._pending:
                    return
                job = self._pending.popleft()
            self._run(*job)
            del job

    @staticmethod
    def _run(future, run):
        if not future.set_running_or_notify_cancel():
            return
        try:
            result = run()
        except BaseException as error:
            future.set_exception(error)
        else:
            future.set_result(result)

    def shutdown(self, wait=True, *, cancel_futures=False):
        with self._work:
            if not self._ready:
                self._startup.abort()
            self._ready = False
            self._closed = True
            canceled = []
            if cancel_futures:
                while self._pending:
                    canceled.append(self._pending.popleft()[0])
            self._work.notify_all()
        # Cancellation runs callbacks synchronously.
        for future in canceled:
            future.cancel()
        self._pool.shutdown(wait=wait, cancel_futures=cancel_futures)


class Admission(Enum):
    ACCEPTED = "accepted"
    BUSY = "symbol busy"
    FULL = "capacity exhausted"
    CLOSED = "admission closed"


class TradingAdmission:
    def __init__(self, workers: TradingWorkers, execute, notify, *, initially_ready=False):
        self._workers, self._execute, self._notify = workers, execute, notify
        self._lock = threading.Lock()
        self._ready = initially_ready
        self._closed = False
        self._outstanding = set()

    @property
    def ready(self):
        with self._lock:
            return self._ready

    def open(self):
        with self._lock:
            if self._closed:
                return False
            self._ready = True
            return True

    def close(self):
        with self._lock:
            was_ready = self._ready
            self._closed = True
            self._ready = False
            return was_ready

    def submit(self, signal) -> Admission:
        """Reserve without waiting for capacity. Acceptance only confirms dispatch."""
        symbol = signal.symbol
        submitted = Future()
        with self._lock:
            if not self._ready:
                return Admission.CLOSED
            if symbol in self._outstanding:
                return Admission.BUSY
            if len(self._outstanding) >= TRADING_WORKERS:
                return Admission.FULL
            self._outstanding.add(symbol)

        # A worker may take the call before submit returns. Execution requires
        # successful dispatch and admission still being open.
        def run():
            if not submitted.result():
                return
            if not self.ready:
                log.warning("[%s] Trading task canceled before execution", symbol)
                return
            return self._execute(signal)

        def done(future):
            with self._lock:
                self._outstanding.remove(symbol)
            if future.cancelled():
                log.warning("[%s] Trading task canceled before execution", symbol)
            elif (error := future.exception()) is not None:
                log.error("[%s] Trading worker failed (%s)", symbol, type(error).__name__)
                self._notify("Trading worker failed; inspect runtime state before further trading")

        try:
            future = self._workers.handoff(run)
        except BaseException as error:
            with self._lock:
                self._outstanding.remove(symbol)
                closed = self._closed
            submitted.set_result(False)
            if closed and isinstance(error, RuntimeError):
                return Admission.CLOSED
            raise

        # Closing during submission wins over a late acknowledgement. Register
        # outside the lock because a finished future calls back synchronously.
        accepted = self.ready
        submitted.set_result(accepted)
        future.add_done_callback(done)
        return Admission.ACCEPTED if accepted else Admission.CLOSED
