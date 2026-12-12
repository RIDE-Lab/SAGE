"""Local job outcome and execution liveness are separate observations."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .pipeline_compiler import CompiledActorGraph, _StreamingFlowHandle


@dataclass
class JobRecord:
    """Order detachment with snapshots, not with the duration of external calls.

    A snapshot taken after detachment cannot obtain the old handle. Earlier
    snapshots may still call it outside the lock; generation checks discard
    their stale observations/completions instead of promising to revoke calls.
    """

    uuid: str
    env_name: str
    pipeline_size: int
    autostop: bool
    compiled_graph: CompiledActorGraph | None = None
    status: str = "created"
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    completed_at: float | None = None
    handle: _StreamingFlowHandle | None = None
    error: str | None = None
    node_stop_signals: list[str] = field(default_factory=list)
    _lock: Any = field(default_factory=threading.Lock, init=False, repr=False, compare=False)

    _generation: int = field(default=0, init=False, repr=False, compare=False)
    _detached: bool = field(default=False, init=False, repr=False, compare=False)

    def _execution_snapshot(self) -> tuple[Any, Any, int]:
        with self._lock:
            return self.handle, self.compiled_graph, self._generation

    def _is_current_locked(self, handle: Any, generation: int) -> bool:
        return self.handle is handle and self._generation == generation

    def _detach_execution_locked(self) -> None:
        """Caller holds _lock; no external handle code or waiting is allowed here.

        Detachment and later snapshots are ordered by _lock. A call which
        already obtained a reference before detachment may still finish outside
        the lock; its observation must be revalidated and discarded if stale.
        We deliberately do not wait for such calls or claim to revoke them.
        """
        self._mark_stopped_locked()
        self.handle = None
        self.compiled_graph = None
        self._generation += 1
        self._detached = True

    def _stop_if_current(self, handle: Any, generation: int, timeout: float | None) -> bool:
        with self._lock:
            if self._detached or not self._is_current_locked(handle, generation):
                return False
        # Stop is authorized for this generation, but runs outside every lock.
        # Detachment after authorization cannot retract the in-flight call.
        try:
            if timeout is None:
                handle.stop()
            else:
                handle.stop(timeout=timeout)
        except Exception:
            with self._lock:
                if not self._is_current_locked(handle, generation):
                    return False
            raise
        with self._lock:
            return self._is_current_locked(handle, generation)

    def bind_graph(self, graph: CompiledActorGraph) -> None:
        with self._lock:
            if self._detached:
                raise RuntimeError("Job execution has already been detached")
            self.compiled_graph = graph
            self._generation += 1
            if hasattr(graph, "_on_stream_failure"):
                graph._on_stream_failure = self.mark_failed
            if self.handle is not None:
                graph._execution_handle = self.handle
                if self.status == "failed":
                    self.handle._stop_event.set()

    def mark_running(self, handle: _StreamingFlowHandle | None = None) -> None:
        with self._lock:
            if self._detached:
                return
            if self.started_at is None:
                self.started_at = time.time()
            # A source can fail before submit returns its still-draining handle.
            if handle is not None or self.status != "failed":
                self.handle = handle
                self._generation += 1
            if self.status in {"failed", "stopping"}:
                return
            if self.status == "stopped" and handle is None:
                return
            self.status = "running" if handle is not None else "stopped"
            if handle is None:
                self.completed_at = time.time()

    def _mark_stopped_locked(self) -> None:
        if self.status not in {"stopped", "failed"}:
            self.status = "stopped"
            self.completed_at = time.time()

    def mark_stopped(self) -> None:
        with self._lock:
            self._mark_stopped_locked()

    def mark_failed(self, error: Exception | str) -> None:
        with self._lock:
            if not self._detached and self.status != "failed":
                self.status = "failed"
                self.error = str(error) or type(error).__name__
                self.completed_at = time.time()

    def get_status(self) -> dict[str, Any]:
        # Even a failed job may have in-flight calls. Only a detached handle
        # needs no probe; never equate a business failure with quiescence.
        for _ in range(2):
            handle, _, generation = self._execution_snapshot()
            try:
                running = handle is not None and bool(handle.is_running)
            except Exception:
                with self._lock:
                    if not self._is_current_locked(handle, generation):
                        continue
                raise
            with self._lock:
                if not self._is_current_locked(handle, generation):
                    continue
                if not running and self.status in {"running", "stopping"}:
                    self._mark_stopped_locked()
                return self._status_snapshot(running=running)
        # An unobserved replacement cannot be certified quiescent.
        with self._lock:
            return self._status_snapshot(running=self.handle is not None)

    def _status_snapshot(self, *, running: bool) -> dict[str, Any]:
        return {
            "success": self.status != "failed",
            "uuid": self.uuid,
            "status": self.status,
            "env_name": self.env_name,
            "pipeline_size": self.pipeline_size,
            "autostop": self.autostop,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "error": self.error,
            "running": running,
            "node_stop_signals": list(self.node_stop_signals),
        }
