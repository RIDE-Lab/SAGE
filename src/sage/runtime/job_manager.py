from __future__ import annotations

import threading
import time
from typing import Any

from sage.foundation import CustomLogger

from .job_state import JobRecord
from .job_submission import submit_local_job
from .local_backend import get_local_runtime_backend
from .pipeline_compiler import PipelineCompiler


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
            self.released_jobs: dict[str, dict[str, Any]] = {}
            self.logger = CustomLogger(name="JobManager")

    def get_job_record(self, env_uuid: str) -> JobRecord | None:
        with self._jobs_lock:
            return self.jobs.get(env_uuid)

    def submit_job(self, env: Any, autostop: bool = False) -> str:
        return submit_local_job(
            self, env, autostop, get_local_runtime_backend(), PipelineCompiler()
        )

    def pause_job(self, env_uuid: str, timeout: float | None = None) -> dict[str, Any]:
        record = self.get_job_record(env_uuid)
        if record is None:
            return {
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }

        for _ in range(2):
            handle, _, generation = record._execution_snapshot()
            try:
                running = handle is not None and bool(handle.is_running)
            except Exception:
                with record._lock:
                    if not record._is_current_locked(handle, generation):
                        continue
                raise
            with record._lock:
                if not record._is_current_locked(handle, generation):
                    continue
                if running and record.status not in {"failed", "stopped"}:
                    record.status = "stopping"
                break
        else:
            # Do not stop a stale handle after repeated rebinding.
            handle, running = None, False
        if handle is not None and running:
            # Never stop a generation already known to be detached/rebound.
            # An authorized lock-free call may still overlap later detachment.
            record._stop_if_current(handle, generation, timeout)
        snapshot = record.get_status()
        return {
            "uuid": env_uuid,
            "status": snapshot["status"],
            "message": (
                "Cancellation requested; in-flight execution is still stopping"
                if snapshot["status"] == "stopping"
                else (
                    "Job failed" if snapshot["status"] == "failed" else "Job stopped successfully"
                )
            ),
        }

    def get_job_status(self, env_uuid: str) -> dict[str, Any]:
        with self._jobs_lock:
            record = self.jobs.get(env_uuid)
            released = self.released_jobs.get(env_uuid)
            if record is None and released is not None:
                return dict(released)
        if record is None:
            return {
                "success": False,
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }
        return record.get_status()

    def receive_node_stop_signal(self, env_uuid: str, node_name: str) -> dict[str, Any]:
        record = self.get_job_record(env_uuid)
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

    def _remove_job_record(
        self, record: JobRecord, handle: Any, generation: int, *, released: bool = False
    ) -> dict[str, Any]:
        # Strict order when both are needed: record lock, then registry lock.
        # Registry readers release their lock before touching a record/handle.
        with record._lock:
            if record._detached:
                return {"uuid": record.uuid, "status": "not_found"}
            if not record._is_current_locked(handle, generation):
                return {"uuid": record.uuid, "status": "stopping"}
            with self._jobs_lock:
                if self.jobs.get(record.uuid) is not record:
                    return {"uuid": record.uuid, "status": "not_found"}
                record._detach_execution_locked()
                snapshot = record._status_snapshot(running=False)
                self.jobs.pop(record.uuid)
                summaries = self.released_jobs if released else self.deleted_jobs
                summaries[record.uuid] = snapshot
        return {
            "uuid": record.uuid,
            "status": "released" if released else "deleted",
            "message": "Job released successfully" if released else "Job deleted successfully",
        }

    def delete_job(self, env_uuid: str, force: bool = False) -> dict[str, Any]:
        record = self.get_job_record(env_uuid)
        if record is None:
            return {
                "uuid": env_uuid,
                "status": "not_found",
                "message": f"Job with UUID {env_uuid} not found",
            }
        handle, _, generation = record._execution_snapshot()
        snapshot = record.get_status()
        if snapshot["running"]:
            if not force:
                return {
                    "uuid": env_uuid,
                    "status": "running",
                    "message": "Job is still running. Pass force=True to stop and delete it.",
                }
            self.pause_job(env_uuid)
            handle, _, generation = record._execution_snapshot()
            snapshot = record.get_status()
            if snapshot["running"]:
                return {
                    "uuid": env_uuid,
                    "status": "stopping",
                    "message": "Job is still stopping; its execution handle has been retained.",
                }
        return self._remove_job_record(record, handle, generation)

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

    def release_job(self, env_uuid: str) -> dict[str, Any]:
        """Detach a quiescent execution without waiting for other readers' probes."""
        record = self.get_job_record(env_uuid)
        if record is None:
            return {"uuid": env_uuid, "status": "not_found"}
        handle, graph, generation = record._execution_snapshot()
        if graph is not None and graph._batch_running:
            return {"uuid": env_uuid, "status": "running"}
        if record.get_status()["running"]:
            return {"uuid": env_uuid, "status": "running"}
        return self._remove_job_record(record, handle, generation, released=True)
