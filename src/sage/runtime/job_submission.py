"""Publish local jobs before compilation using optional backend cancellation."""

from __future__ import annotations

import uuid
from typing import Any

from .job_state import JobRecord


def submit_local_job(manager: Any, env: Any, autostop: bool, adapter: Any, compiler: Any) -> str:
    job_uuid = str(uuid.uuid4())
    prepare = getattr(adapter, "prepare_submission", None)
    handle = prepare(autostop) if prepare is not None else None
    record = JobRecord(job_uuid, env.name, len(env.pipeline), autostop)
    if handle is not None:
        record.mark_running(handle)
    # Publish a cancellable record before exposing its ID or entering compilation.
    with manager._jobs_lock:
        manager.jobs[job_uuid] = record
    env.uuid = job_uuid
    env.env_uuid = job_uuid
    env.jobmanager_host = "local"
    env.jobmanager_port = 0
    try:
        options = {"stop_event": handle._stop_event} if handle is not None else {}
        graph = compiler.compile(env.pipeline, adapter, **options)
        record.bind_graph(graph)
        result = graph.submit(autostop=autostop)
        if autostop:
            record.mark_stopped()
        elif handle is None:
            record.mark_running(result)
        return job_uuid
    except Exception as exc:
        record.mark_failed(exc)
        raise
    finally:
        if handle is not None:
            handle._submission_done.set()
