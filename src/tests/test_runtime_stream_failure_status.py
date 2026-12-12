from __future__ import annotations

import threading

import pytest

from sage.foundation import SourceFunction
from sage.runtime import LocalEnvironment
from sage.runtime.job_manager import JobRecord
from sage.runtime.pipeline_compiler import CompiledActorGraph
from sage.stream._runtime_kernel_types import StopSignal


def join_job(env, job):
    handle = env.jobmanager.jobs[job].handle
    for thread in handle._threads:
        thread.join(timeout=3)
    assert not handle.is_running


@pytest.mark.parametrize("failure_stage", ["source", "map", "sink"])
def test_stream_failure_is_recorded_before_query_and_survives_stop(failure_stage):
    def fail(value=None):
        raise ValueError(f"broken {failure_stage}")

    class BadSource(SourceFunction):
        execute = staticmethod(fail)

    env = LocalEnvironment("failed-stream")
    stream = env.from_source(BadSource) if failure_stage == "source" else env.from_batch([1, 2])
    stream.map(fail if failure_stage == "map" else lambda value: value).sink(
        fail if failure_stage == "sink" else lambda value: None
    )
    try:
        job = env.submit(autostop=False)
        join_job(env, job)
        record = env.jobmanager.jobs[job]
        assert record.status == "failed"
        assert record.completed_at is not None
        completed_at = record.completed_at
        assert record.handle._stop_event.is_set()
        for _ in range(2):
            env.stop()
            status = env.jobmanager.get_job_status(job)
            assert status["status"] == "failed"
            assert status["success"] is False
            assert status["error"] == f"broken {failure_stage}"
            assert status["completed_at"] == completed_at
    finally:
        env.close()


@pytest.mark.parametrize("manual_stop", [False, True])
def test_normal_stream_completion_and_manual_stop_remain_stopped(manual_stop):
    entered = threading.Event()

    class IdleSource(SourceFunction):
        def execute(self):
            entered.set()
            return None

    env = LocalEnvironment("normal-stream")
    stream = env.from_source(IdleSource) if manual_stop else env.from_batch([1, 2])
    seen = []
    stream.sink(seen.append)
    try:
        job = env.submit(autostop=False)
        if manual_stop:
            assert entered.wait(2)
            env.stop()
        join_job(env, job)
        status = env.jobmanager.get_job_status(job)
        assert status["status"] == "stopped"
        assert status["success"] is True
        assert status["error"] is None
        assert seen == ([] if manual_stop else [1, 2])
    finally:
        env.close()


def test_batch_failure_baseline_is_preserved():
    def fail(value):
        raise ValueError("batch failure")

    env = LocalEnvironment("failed-batch")
    env.from_batch([1]).map(fail).sink(lambda value: None)
    try:
        with pytest.raises(ValueError, match="batch failure"):
            env.submit(autostop=True)
        status = env.jobmanager.get_job_status(env.env_uuid)
        assert status["status"] == "failed"
        assert status["success"] is False
        assert status["error"] == "batch failure"
    finally:
        env.close()


def test_failure_before_handle_registration_cannot_be_overwritten():
    record = JobRecord("job", "stream", 0, False, CompiledActorGraph([], None))
    record.mark_failed(ValueError("first failure"))
    completed_at = record.completed_at
    record.mark_running()
    record.mark_stopped()
    record.mark_failed(ValueError("later failure"))
    assert record.status == "failed"
    assert record.error == "first failure"
    assert record.completed_at == completed_at


def test_failed_source_stops_other_sources_before_downstream_dispatch():
    waiting, release, failing = threading.Event(), threading.Event(), threading.Event()
    seen = []

    class BlockedSource(SourceFunction):
        def execute(self):
            waiting.set()
            assert release.wait(3)
            return 7

    class FailingSource(SourceFunction):
        def execute(self):
            assert waiting.wait(2)
            failing.set()
            raise ValueError("stop sibling")

    env = LocalEnvironment("sibling-source-failure")
    env.from_source(BlockedSource).sink(seen.append)
    env.from_source(FailingSource).sink(lambda value: StopSignal("unused"))
    try:
        job = env.submit(autostop=False)
        assert failing.wait(2)
        assert env.jobmanager.jobs[job].handle._stop_event.wait(2)
        release.set()
        join_job(env, job)
        assert seen == []
        assert env.jobmanager.get_job_status(job)["status"] == "failed"
    finally:
        release.set()
        env.close()
