"""Optional single-loop delivery for interactive streams (Python 3.11+).

    async with plan.start(request, allowed) as run:
        while await run.deliver(out.append):
            await downstream_ready()

Use synchronous, nonblocking allowed and commit callbacks. No await separates
the last check from commit. Applications own network writes and must signal
revocation or disconnect explicitly if the reader stops pulling.
"""

from __future__ import annotations

import asyncio
import math
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from threading import Lock
from typing import Any
from weakref import WeakValueDictionary

__all__ = ["InteractivePlan", "InteractiveRun"]


class _BoundedStreamChannel:
    """One writer and one reader on the same loop.

    Separate events let synchronous abort wake both sides without spawning
    a notifier task. There is no await between testing and clearing an event.
    """

    def __init__(self, capacity: int, max_bytes: int | None):
        self.capacity = capacity
        self.max_bytes = max_bytes
        self.items: deque[tuple[Any, int]] = deque()
        self.readable = asyncio.Event()
        self.writable = asyncio.Event()
        self.closed = False
        self.current_bytes = self.peak_bytes = self.peak = self.blocked = 0

    async def put(self, item: Any, size: int) -> bool:
        if self.max_bytes is not None and size > self.max_bytes:
            raise ValueError("single frame exceeds max_bytes")
        waited = False
        while not self.closed:
            if len(self.items) < self.capacity and (
                self.max_bytes is None or self.current_bytes + size <= self.max_bytes
            ):
                self.items.append((item, size))
                self.current_bytes += size
                self.peak = max(self.peak, len(self.items))
                self.peak_bytes = max(self.peak_bytes, self.current_bytes)
                self.readable.set()
                return True
            if not waited:
                self.blocked += 1
                waited = True
            self.writable.clear()
            await self.writable.wait()
        return False

    async def get(self) -> tuple[Any, int] | None:
        while not self.items:
            if self.closed:
                return None
            self.readable.clear()
            await self.readable.wait()
        frame = self.items.popleft()
        self.current_bytes -= frame[1]
        self.writable.set()
        return frame

    def close(self) -> None:
        self.closed = True
        self.readable.set()
        self.writable.set()

    def abort(self) -> None:
        self.items.clear()
        self.current_bytes = 0
        self.close()


@dataclass(frozen=True, slots=True)
class InteractivePlan:
    """Reusable callbacks and limits. Each start creates a new producer.

    max_concurrency limits active producers (including prepare and cleanup)
    per plan per loop. Waiting runs and completed runs' buffers are separate.
    With max_bytes, supply size_of returning nonnegative integer bytes.
    A single oversize frame fails immediately with ValueError. Limits cover
    queued frames only, excluding the producer's in-flight frame.
    close_timeout bounds cooperative source.aclose cancellation in seconds;
    None waits indefinitely. Sources must yield control and honor cancellation.
    """

    prepare: Callable[[Any], Awaitable[Any]]
    stream: Callable[[Any, Any], AsyncIterator[Any]]
    capacity: int = 8
    max_bytes: int | None = None
    size_of: Callable[[Any], int] | None = None
    max_concurrency: int | None = None
    close_timeout: float | None = 5.0
    _limits: WeakValueDictionary[int, asyncio.Semaphore] = field(
        default_factory=WeakValueDictionary, init=False, compare=False, repr=False
    )
    _lock: Lock = field(default_factory=Lock, init=False, compare=False, repr=False)

    def __post_init__(self) -> None:
        for name in ("capacity", "max_bytes", "max_concurrency"):
            value = getattr(self, name)
            if value is None and name != "capacity":
                continue
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if (self.max_bytes is not None or self.size_of is not None) and not callable(self.size_of):
            raise ValueError("provide a callable size_of for byte accounting")
        timeout = self.close_timeout
        if timeout is not None and (
            type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
        ):
            raise ValueError("close_timeout must be positive and finite or None")

    def _limit(self) -> asyncio.Semaphore | None:
        if self.max_concurrency is None:
            return None
        key = id(asyncio.get_running_loop())
        # Producers hold the strong references. Never retain a finished loop.
        with self._lock:
            limit = self._limits.get(key)
            if limit is None:
                limit = self._limits[key] = asyncio.Semaphore(self.max_concurrency)
            return limit

    def start(self, request: Any, allowed: Callable[[Any], bool]) -> InteractiveRun:
        """Start on the running loop. Use async with or await run.aclose()."""
        return InteractiveRun(self, request, allowed)


class InteractiveRun:
    """Single-reader run. Only abort_threadsafe may be called off-loop."""

    def __init__(self, plan: InteractivePlan, request: Any, allowed: Callable[[Any], bool]):
        self._loop = asyncio.get_running_loop()
        self._channel = _BoundedStreamChannel(plan.capacity, plan.max_bytes)
        self._allowed = allowed
        self._closed = self._reading = self._closing_source = False
        self.close_timed_out = False
        self._error: BaseException | None = None
        self._task = self._loop.create_task(self._produce(plan, request))

    @property
    def depth(self) -> int:
        return len(self._channel.items)

    @property
    def peak(self) -> int:
        return self._channel.peak

    @property
    def peak_bytes(self) -> int:
        return self._channel.peak_bytes

    @property
    def current_bytes(self) -> int:
        return self._channel.current_bytes

    @property
    def blocked(self) -> int:
        """Count frames that had to wait at least once."""
        return self._channel.blocked

    def _fail(self, error: BaseException) -> None:
        # Publish failure before cleanup can suspend. Explicit abort has
        # already closed the reader and must not turn into a read error.
        if not self._closed and self._error is None:
            self._error = error
        self._channel.abort()

    async def _close_source(self, source: AsyncIterator[Any], timeout: float | None) -> None:
        self._closing_source = True
        close = getattr(source, "aclose", None)
        if close is None:
            return
        deadline = asyncio.timeout(timeout)
        try:
            async with deadline:
                await close()
        except TimeoutError:
            if not deadline.expired():
                raise
        finally:
            self.close_timed_out = timeout is not None and deadline.expired()

    async def _produce(self, plan: InteractivePlan, request: Any) -> None:
        limit = plan._limit()
        pending_exit: KeyboardInterrupt | SystemExit | None = None
        acquired = False
        source = None
        try:
            if limit is not None:
                await limit.acquire()
                acquired = True
            context = await plan.prepare(request)
            if self._closed:
                return
            source = plan.stream(request, context)
            async for item in source:
                if self._closed or not self._allowed(item):
                    self._channel.abort()
                    return
                size = plan.size_of(item) if plan.size_of is not None else 0
                if type(size) is not int or size < 0:
                    raise ValueError("size_of must return a nonnegative integer")
                if not await self._channel.put(item, size):
                    return
        except BaseException as exc:
            self._fail(exc)
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                pending_exit = exc
                raise
            if isinstance(exc, asyncio.CancelledError):
                raise
        finally:
            try:
                if source is not None:
                    await self._close_source(source, plan.close_timeout)
            except BaseException as exc:
                self._fail(exc)
                # Let the original exit keep unwinding through the finally
                # block, even if cleanup is cancelled or raises another exit.
                if pending_exit is None and isinstance(
                    exc, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
                ):
                    raise
            finally:
                if acquired and limit is not None:
                    limit.release()
                self._channel.close()

    def abort(self) -> None:
        """Discard queued frames immediately and request producer cancellation."""
        if not self._closed:
            self._closed = True
            self._channel.abort()
            if not self._closing_source:
                self._task.cancel()

    def abort_threadsafe(self) -> None:
        """Schedule abort from another thread. This is not a delivery barrier."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is self._loop:
            self.abort()
        else:
            try:
                self._loop.call_soon_threadsafe(self.abort)
            except RuntimeError:
                self._closed = True

    async def deliver(self, commit: Callable[[Any], None]) -> bool:
        """Commit one permitted frame or return False at EOF or revocation.

        Producer errors discard pending frames and are raised on the next
        read unless aborted. This includes cancellation raised by the source.
        Only expiry of our own close deadline sets close_timed_out. An
        earlier production error takes precedence over a cleanup failure.
        Callback failures abort and propagate unchanged.
        """
        if self._reading:
            raise RuntimeError("only one reader is supported")
        self._reading = True
        try:
            frame = await self._channel.get()
            if self._closed:
                return False
            if self._error is not None:
                raise self._error
            if frame is None:
                return False
            item, _ = frame
            if not self._allowed(item) or self._closed:
                self.abort()
                return False
            commit(item)
            return True
        except BaseException:
            self.abort()
            raise
        finally:
            self._reading = False

    async def aclose(self) -> None:
        """Abort and join the producer, including cooperative source cleanup."""
        self.abort()
        await asyncio.gather(self._task, return_exceptions=True)

    async def __aenter__(self) -> InteractiveRun:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()
