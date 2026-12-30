"""Bounded asynchronous feed pipeline."""
from __future__ import annotations
import asyncio, time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from .controller import BackpressureController
from .models import FeedEvent

Handler = Callable[[FeedEvent], Awaitable[None]]

@dataclass(slots=True)
class PipelineStats:
    accepted: int = 0
    processed: int = 0
    failed: int = 0
    dead_lettered: int = 0
    duplicates: int = 0

class BackpressurePipeline:
    def __init__(self, handler: Handler, *, capacity: int = 1000, workers: int = 4,
                 max_retries: int = 3, retry_base: float = 0.05,
                 dead_letter: Callable[[FeedEvent, Exception], Awaitable[None]] | None = None) -> None:
        if workers < 1: raise ValueError("workers must be >= 1")
        self.handler, self.workers = handler, workers
        self.queue: asyncio.Queue[FeedEvent | None] = asyncio.Queue(maxsize=capacity)
        self.controller = BackpressureController(capacity)
        self.max_retries, self.retry_base = max_retries, retry_base
        self.dead_letter = dead_letter or self._discard_dead_letter
        self.stats = PipelineStats()
        self._seen: set[str] = set()
        self._seen_lock = asyncio.Lock()
        self._tasks: list[asyncio.Task] = []
        self._running = False

    async def _discard_dead_letter(self, event: FeedEvent, error: Exception) -> None:
        return None

    async def start(self) -> None:
        if self._running: return
        self._running = True
        self._tasks = [asyncio.create_task(self._worker(), name=f"feed-worker-{i}")
                       for i in range(self.workers)]

    async def submit(self, event: FeedEvent) -> bool:
        if not self._running: raise RuntimeError("pipeline.start() must be called first")
        async with self._seen_lock:
            if event.event_id in self._seen:
                self.stats.duplicates += 1
                return False
            self._seen.add(event.event_id)
        await self.controller.before_admit()
        await self.queue.put(event)  # bounded queue: blocks rather than growing memory
        self.stats.accepted += 1
        await self.controller.observe_queue(self.queue.qsize())
        return True

    async def _worker(self) -> None:
        while True:
            event = await self.queue.get()
            if event is None:
                self.queue.task_done(); return
            started = time.monotonic()
            try:
                while True:
                    try:
                        await self.handler(event)
                        self.stats.processed += 1
                        break
                    except Exception as exc:
                        event.attempts += 1; self.stats.failed += 1
                        if event.attempts > self.max_retries:
                            await self.dead_letter(event, exc)
                            self.stats.dead_lettered += 1
                            break
                        await asyncio.sleep(self.retry_base * (2 ** (event.attempts - 1)))
            finally:
                await self.controller.observe_latency(time.monotonic() - started)
                self.queue.task_done()
                await self.controller.observe_queue(self.queue.qsize())

    async def join(self) -> None:
        await self.queue.join()

    async def close(self) -> None:
        if not self._running: return
        await self.join()
        for _ in self._tasks: await self.queue.put(None)
        await asyncio.gather(*self._tasks)
        self._tasks.clear(); self._running = False

    def metrics(self) -> dict[str, Any]:
        snap = self.controller.snapshot()
        return {"queue_depth": self.queue.qsize(), "queue_capacity": self.queue.maxsize,
                "queue_utilization": self.queue.qsize() / self.queue.maxsize,
                "paused": snap.paused, "ewma_handler_latency_seconds": round(snap.ewma_latency, 6),
                "admission_delay_seconds": round(snap.admission_delay, 6),
                "accepted": self.stats.accepted, "processed": self.stats.processed,
                "failed_attempts": self.stats.failed, "dead_lettered": self.stats.dead_lettered,
                "duplicates": self.stats.duplicates}
