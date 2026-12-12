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

    def bind_graph(self, graph: CompiledActorGraph) -> None:
        with self._lock:
            self.compiled_graph = graph
            if hasattr(graph, "_on_stream_failure"):
                graph._on_stream_failure = self.mark_failed
            if self.handle is not None:
                graph._execution_handle = self.handle
                if self.status == "failed":
                    self.handle._stop_event.set()

    def mark_running(self, handle: _StreamingFlowHandle | None = None) -> None:
        with self._lock:
            if self.started_at is None:
                self.started_at = time.time()
            # A source can fail before submit returns its still-draining handle.
            if handle is not None or self.status != "failed":
                self.handle = handle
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
            if self.status != "failed":
                self.status = "failed"
                self.error = str(error) or type(error).__name__
                self.completed_at = time.time()

    def get_status(self) -> dict[str, Any]:
        # Even a failed job may have in-flight calls. Only a detached handle
        # needs no probe; never equate a business failure with quiescence.
        for _ in range(2):
            with self._lock:
                handle = self.handle
            running = handle is not None and bool(handle.is_running)
            with self._lock:
                if self.handle is not handle:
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
