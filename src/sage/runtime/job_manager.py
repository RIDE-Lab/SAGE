from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from sage.foundation import CustomLogger

from .local_backend import get_local_runtime_backend
from .pipeline_compiler import CompiledActorGraph, PipelineCompiler, _StreamingFlowHandle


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
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )

    def mark_running(self, handle: _StreamingFlowHandle | None = None) -> None:
        with self._lock:
            if self.status in {"failed", "stopped"}:
                return
            self.started_at = time.time()
            self.handle = handle
            self.status = "running" if handle is not None else "stopped"
            if handle is None:
                self.completed_at = self.started_at

    def mark_stopped(self) -> None:
        with self._lock:
            self._mark_stopped_locked()

    def _mark_stopped_locked(self) -> None:
        if self.status in {"stopped", "failed"}:
            return
        self.status = "stopped"
        self.completed_at = time.time()

    def mark_failed(self, error: Exception | str) -> None:
        with self._lock:
            if self.status == "failed":
                return
            self.status = "failed"
            self.error = str(error)
            self.completed_at = time.time()

    def get_status(self) -> dict[str, Any]:
        # Observe handles outside the record lock, then validate their identity.
        for _ in range(2):
            with self._lock:
                handle = self.handle
            running = handle is not None and bool(handle.is_running)
            with self._lock:
                if self.handle is not handle:
                    continue
                if not running and self.status in {"running", "stopping"}:
                    self._mark_stopped_locked()
                return self._get_status_locked(running)
        # Repeated rebinding must not spin or certify completion of an unobserved handle.
        with self._lock:
            return self._get_status_locked(self.handle is not None)

    def _get_status_locked(self, running: bool) -> dict[str, Any]:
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


class JobManager:
    """Main-repo owned lightweight local job orchestrator."""

    instance: JobManager | None = None
    instance_lock = threading.RLock()

    def __new__(cls, *args, **kwargs):
        if cls.instance is None:
            with cls.instance_lock:
                if cls.instance is None:
                    cls.instance = super().__new__(cls)
                    cls.instance._initialized = False
        return cls.instance

    def __init__(self) -> None:
        with self.instance_lock:
            if self._initialized:
                return
            self._initialized = True
            self._jobs_lock = threading.Lock()
            self.jobs: dict[str, JobRecord] = {}
            self.deleted_jobs: dict[str, dict[str, Any]] = {}
            self.logger = CustomLogger(name="JobManager")

    def _get_job_record(self, env_uuid: str) -> JobRecord | None:
        with self._jobs_lock:
            return self.jobs.get(env_uuid)

    def submit_job(self, env: Any, autostop: bool = False) -> str:
        job_uuid = str(uuid.uuid4())
        stop_event = threading.Event()
        handle = _StreamingFlowHandle(
            threading.current_thread() if autostop else [],
            stop_event=stop_event,
            batch=autostop,
        )
        record = JobRecord(
            uuid=job_uuid,
            env_name=env.name,
            pipeline_size=len(env.pipeline),
            autostop=autostop,
        )
        record.mark_running(handle)
        # Publish a cancellable record before exposing its ID or entering compilation.
        with self._jobs_lock:
            self.jobs[job_uuid] = record
        env.uuid = job_uuid
        env.env_uuid = job_uuid
        env.jobmanager_host = "local"
        env.jobmanager_port = 0

        try:
            compiler = PipelineCompiler()
            adapter = get_local_runtime_backend()
            compiled_graph = compiler.compile(env.pipeline, adapter, stop_event=stop_event)
            with record._lock:
                record.compiled_graph = compiled_graph
                compiled_graph._execution_handle = record.handle
                if record.status == "failed":
                    stop_event.set()
            compiled_graph.submit(autostop=autostop)
            if autostop or not handle.is_running:
                record.mark_stopped()
            return job_uuid
        except Exception as exc:
            record.mark_failed(exc)
            raise
        finally:
            # Also settle startup when compilation fails before graph.submit's finally.
            handle._submission_done.set()

    def pause_job(self, env_uuid: str, timeout: float = 30.0) -> dict[str, Any]:
        record = self._get_job_record(env_uuid)
        if record is None:
            return {
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }

        with record._lock:
            handle = record.handle
        running = handle is not None and handle.is_running
        with record._lock:
            # Liveness observation may race with failure; recheck under the lock.
            if record.handle is handle and running and record.status not in {"failed", "stopped"}:
                record.status = "stopping"
        if handle is not None and running:
            # Waiting must not block failure publication or status readers.
            handle.stop(timeout=timeout)
        snapshot = record.get_status()
        return {
            "uuid": env_uuid,
            "status": snapshot["status"],
            "message": (
                "Cancellation requested; in-flight execution is still stopping"
                if snapshot["status"] == "stopping"
                else (
                    "Job failed; failure state has been preserved"
                    if snapshot["status"] == "failed"
                    else "Job stopped successfully"
                )
            ),
        }

    def get_job_status(self, env_uuid: str) -> dict[str, Any]:
        record = self._get_job_record(env_uuid)
        if record is None:
            return {
                "success": False,
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }
        return record.get_status()

    def receive_node_stop_signal(self, env_uuid: str, node_name: str) -> dict[str, Any]:
        record = self._get_job_record(env_uuid)
        if record is None:
            return {
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }
        with record._lock:
            record.node_stop_signals.append(node_name)
        return {
            "uuid": env_uuid,
            "status": "success",
            "message": f"Node stop signal received for {node_name}",
        }

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._jobs_lock:
            records = list(self.jobs.values())
        return [record.get_status() for record in records]

    def delete_job(self, env_uuid: str, force: bool = False) -> dict[str, Any]:
        record = self._get_job_record(env_uuid)
        if record is None:
            return {
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }
        if record.get_status()["running"]:
            if not force:
                return {
                    "uuid": env_uuid,
                    "status": "running",
                    "message": "Job is still running. Pass force=True to stop and delete it.",
                }
            self.pause_job(env_uuid)
            if record.get_status()["running"]:
                return {
                    "uuid": env_uuid,
                    "status": "stopping",
                    "message": "Job is still stopping; its execution handle has been retained.",
                }
        record.mark_stopped()
        snapshot = record.get_status()
        with self._jobs_lock:
            if self.jobs.get(env_uuid) is not record:
                return {
                    "uuid": env_uuid,
                    "status": "not_found",
                    "message": f"Job with UUID {env_uuid} not found",
                }
            self.jobs.pop(env_uuid)
            self.deleted_jobs[env_uuid] = snapshot
        return {
            "uuid": env_uuid,
            "status": "deleted",
            "message": "Job deleted successfully",
        }

    def continue_job(self, env_uuid: str) -> dict[str, Any]:
        return {
            "uuid": env_uuid,
            "status": "unsupported",
            "message": "Lightweight in-process jobs cannot be resumed once stopped.",
        }

    def resume_job(self, env_uuid: str) -> dict[str, Any]:
        return self.continue_job(env_uuid)

    def health_check(self) -> dict[str, Any]:
        with self._jobs_lock:
            jobs_count = len(self.jobs)
        return {
            "status": "healthy",
            "timestamp": time.time(),
            "jobs_count": jobs_count,
            "mode": "in-process",
        }

    def cleanup_all_jobs(self) -> dict[str, Any]:
        with self._jobs_lock:
            job_ids = list(self.jobs)
        for env_uuid in job_ids:
            self.delete_job(env_uuid, force=True)
        return {"status": "success", "message": "All jobs cleaned up"}

    def shutdown(self) -> None:
        self.cleanup_all_jobs()
        JobManager.instance = None

    @property
    def handle(self) -> JobManager:
        return self
