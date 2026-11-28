"""Schedule durable pending work with bounded concurrency and retry cooldown."""

import logging
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from uuid import UUID

from services.coordinator import store
from services.coordinator.protocol import TwoPhaseProtocol
from services.coordinator.store import DatabasePool
from shared.observability import RECOVERY_FAILURES

logger = logging.getLogger("banking.coordinator")


class Engine:
    def __init__(
        self,
        pool: DatabasePool,
        endpoints: dict[str, list[str]],
        token: str,
        workers: int = 8,
        poll_interval: float = 0.5,
    ) -> None:
        if workers < 1 or poll_interval <= 0:
            raise ValueError("workers and poll_interval must be positive")
        self.pool = pool
        self.workers = workers
        self.poll_interval = poll_interval
        self.protocol = TwoPhaseProtocol(pool, endpoints, token)
        self.executor = ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix="2pc"
        )
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()

        self.inflight: dict[UUID, Future[None]] = {}
        self.cooldown: dict[UUID, float] = {}
        self.thread = threading.Thread(
            target=self.run, name="2pc-recovery", daemon=True
        )

    def start(self) -> None:
        self.thread.start()
        self.wake()

    def stop(self) -> None:
        self.stop_event.set()
        self.wake()
        self.thread.join()
        self.executor.shutdown(wait=True, cancel_futures=True)
        self.collect_finished()
        self.protocol.close()

    def wake(self) -> None:
        self.wake_event.set()

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.schedule_pending()
            except Exception:
                logger.exception("Coordinator scan failed; retrying")
            self.wake_event.wait(self.poll_interval)
            self.wake_event.clear()

    def collect_finished(self) -> None:
        now = time.monotonic()
        self.cooldown = {
            txid: expiry for txid, expiry in self.cooldown.items() if expiry > now
        }
        for txid, future in list(self.inflight.items()):
            if not future.done():
                continue
            try:
                if not future.cancelled():
                    future.result()
            except Exception:
                RECOVERY_FAILURES.inc()
                logger.exception("Failed to resolve transaction %s", txid)
            del self.inflight[txid]
            self.cooldown[txid] = now + 1.5

    def schedule_pending(self) -> None:
        self.collect_finished()
        if len(self.inflight) >= self.workers:
            return
        for txid in store.pending_ids(self.pool):
            if len(self.inflight) >= self.workers:
                break
            if txid not in self.inflight and txid not in self.cooldown:
                self.inflight[txid] = self.executor.submit(self.protocol.resolve, txid)
