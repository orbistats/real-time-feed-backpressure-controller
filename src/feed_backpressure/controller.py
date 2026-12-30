"""Queue-pressure controller with hysteresis and latency-aware pacing."""
from __future__ import annotations
import asyncio
from dataclasses import dataclass

@dataclass(frozen=True, slots=True)
class ControllerSnapshot:
    paused: bool
    queue_depth: int
    high_watermark: int
    low_watermark: int
    ewma_latency: float
    admission_delay: float

class BackpressureController:
    """Pauses admission at a high watermark and resumes below a low watermark.

    A bounded queue is the hard memory limit. Hysteresis avoids rapid pause/resume
    oscillation; EWMA latency adds a small producer delay when consumers slow down.
    """
    def __init__(self, capacity: int, *, high_ratio: float = 0.80,
                 low_ratio: float = 0.35, target_latency: float = 0.25,
                 max_delay: float = 0.25, ewma_alpha: float = 0.20) -> None:
        if capacity < 2: raise ValueError("capacity must be at least 2")
        if not 0 < low_ratio < high_ratio < 1: raise ValueError("require 0 < low_ratio < high_ratio < 1")
        self.capacity = capacity
        self.high = max(1, int(capacity * high_ratio))
        self.low = int(capacity * low_ratio)
        self.target_latency = target_latency
        self.max_delay = max_delay
        self.alpha = ewma_alpha
        self.ewma_latency = 0.0
        self.paused = False
        self._resume = asyncio.Event(); self._resume.set()
        self._queue_depth = 0
        self._lock = asyncio.Lock()

    async def observe_queue(self, depth: int) -> None:
        async with self._lock:
            self._queue_depth = max(0, depth)
            if not self.paused and depth >= self.high:
                self.paused = True; self._resume.clear()
            elif self.paused and depth <= self.low:
                self.paused = False; self._resume.set()

    async def observe_latency(self, seconds: float) -> None:
        seconds = max(0.0, seconds)
        async with self._lock:
            self.ewma_latency = seconds if self.ewma_latency == 0 else (
                self.alpha * seconds + (1 - self.alpha) * self.ewma_latency)

    async def before_admit(self) -> None:
        await self._resume.wait()
        delay = self.snapshot().admission_delay
        if delay: await asyncio.sleep(delay)
        # Recheck pause after pacing delay; the queue itself remains the final guard.
        await self._resume.wait()

    def snapshot(self) -> ControllerSnapshot:
        pressure = max(0.0, self.ewma_latency / max(self.target_latency, 1e-9) - 1.0)
        delay = min(self.max_delay, pressure * 0.02)
        return ControllerSnapshot(self.paused, self._queue_depth, self.high, self.low,
                                  self.ewma_latency, delay)
