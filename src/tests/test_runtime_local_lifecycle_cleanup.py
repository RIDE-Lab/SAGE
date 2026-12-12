from __future__ import annotations

import gc
import threading
import weakref

import pytest

from sage.foundation import MapFunction, SinkFunction, SourceFunction
from sage.runtime import LocalEnvironment


@pytest.mark.parametrize("keyed", [False, True])
@pytest.mark.parametrize("values", [[], [1, 2]])
def test_batch_closes_actual_functions_once_and_releases_graph(keyed, values):
    closed, finalized, seen, mapped = [], [], [], []

    class TrackingMap(MapFunction):
        def execute(self, value):
            mapped.append(id(self))
            return value

        def close(self):
            closed.append(("map", id(self)))

        def finalize(self):
            finalized.append(id(self))

    class TrackingSink(SinkFunction):
        def execute(self, value):
            seen.append((value, id(self)))

        def close(self):
            closed.append(("sink", id(self)))

    env = LocalEnvironment("batch-lifecycle")
    stream = env.from_batch(values)
    if keyed:
        stream = stream.keyby(lambda value: value)
    stream.map(TrackingMap).sink(TrackingSink)
    job = env.submit(autostop=True)
    record = env.jobmanager.jobs[job]
    graph_ref = weakref.ref(record.compiled_graph)
    assert len(closed) == 2
    assert len(finalized) == 1
    if values:
        assert set(mapped) == {identity for name, identity in closed if name == "map"}
        assert {identity for _, identity in seen} == {
            identity for name, identity in closed if name == "sink"
        }
    env.close()
    env.close()
    gc.collect()
    assert len(closed) == 2
    assert job not in env.jobmanager.jobs
    assert record.compiled_graph is None
    assert graph_ref() is None
    assert env.pipeline == []
    assert env.jobmanager.get_job_status(job)["status"] == "stopped"


@pytest.mark.parametrize("keyed", [False, True])
def test_failed_batch_closes_every_function_even_when_one_close_fails(keyed):
    closed = []

    class BadMap(MapFunction):
        def execute(self, value):
            raise ValueError("execute failed")

        def close(self):
            closed.append("map")
            raise RuntimeError("close failed")

        def finalize(self):
            closed.append("finalize")

    class ClosingSink(SinkFunction):
        def execute(self, value):
            pass

        def close(self):
            closed.append("sink")

    env = LocalEnvironment("failed-lifecycle")
    stream = env.from_batch([1])
    if keyed:
        stream = stream.keyby(lambda value: value)
    stream.map(BadMap).sink(ClosingSink)
    try:
        with pytest.raises(ValueError, match="execute failed"):
            env.submit(autostop=True)
        assert closed == ["map", "finalize", "sink"]
        job = env.env_uuid
        env.close()
        assert env.jobmanager.get_job_status(job)["status"] == "failed"
        assert closed == ["map", "finalize", "sink"]
    finally:
        env.close()


@pytest.mark.parametrize("natural", [False, True])
def test_stream_cleanup_uses_only_its_own_sources(natural):
    closed, seen = [], []
    entered = threading.Event()

    class IdleSource(SourceFunction):
        def execute(self):
            entered.set()
            return None

    class ClosingSink(SinkFunction):
        def execute(self, value):
            seen.append(value)

        def close(self):
            closed.append("sink")

    other = LocalEnvironment("other-stream")
    other.from_source(IdleSource).sink(lambda value: None)
    other_job = other.submit(autostop=False)
    env = LocalEnvironment("stream-lifecycle")
    source = env.from_batch([1]) if natural else env.from_source(IdleSource)
    source.sink(ClosingSink)
    try:
        job = env.submit(autostop=False)
        handle = env.jobmanager.jobs[job].handle
        if natural:
            for thread in handle._threads:
                thread.join(2)
        else:
            assert entered.wait(2)
            env.stop()
        assert not handle.is_running
        assert closed == ["sink"]
        env.close()
        env.close()
        assert closed == ["sink"]
        assert job not in env.jobmanager.jobs
        assert other.jobmanager.jobs[other_job].handle.is_running
    finally:
        env.close()
        other.close()


def test_close_retains_an_active_batch_until_it_can_be_released():
    entered, release = threading.Event(), threading.Event()
    closed, errors = [], []

    class BlockingMap(MapFunction):
        def execute(self, value):
            entered.set()
            assert release.wait(3)
            return value

    class ClosingSink(SinkFunction):
        def execute(self, value):
            pass

        def close(self):
            closed.append("sink")

    env = LocalEnvironment("active-batch-close")
    env.from_batch([1]).map(BlockingMap).sink(ClosingSink)

    def submit():
        try:
            env.submit(autostop=True)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=submit)
    thread.start()
    try:
        assert entered.wait(2)
        job = env.env_uuid
        env.close()
        assert job in env.jobmanager.jobs
        assert env.env_uuid == job
        assert env.pipeline
        assert closed == []
    finally:
        release.set()
        thread.join(3)
        env.close()
    assert not thread.is_alive()
    assert errors == []
    assert closed == ["sink"]
    assert job not in env.jobmanager.jobs


def test_close_does_not_clear_a_stream_after_a_stop_timeout(monkeypatch):
    entered, release = threading.Event(), threading.Event()

    class BlockedSource(SourceFunction):
        def execute(self):
            entered.set()
            assert release.wait(3)
            raise StopIteration

    env = LocalEnvironment("active-stream-close")
    env.from_source(BlockedSource).sink(lambda value: None)
    job = env.submit(autostop=False)
    handle = env.jobmanager.jobs[job].handle
    try:
        assert entered.wait(2)
        monkeypatch.setattr(handle, "stop", lambda: handle._stop_event.set())
        env.close()
        assert env.env_uuid == job
        assert job in env.jobmanager.jobs
        assert env.pipeline
    finally:
        release.set()
        for thread in handle._threads:
            thread.join(3)
        env.close()
    assert job not in env.jobmanager.jobs


def test_explicit_delete_keeps_its_existing_contract():
    env = LocalEnvironment("explicit-delete")
    env.from_batch([1]).sink(lambda value: None)
    job = env.submit(autostop=True)
    assert env.jobmanager.delete_job(job)["status"] == "deleted"
    assert env.jobmanager.get_job_status(job)["status"] == "not_found"
    env.close()


def test_failed_linear_stage_waits_for_other_calls_before_closing():
    entered, release = threading.Event(), threading.Event()
    closed, errors = [], []

    class FailingMap(MapFunction):
        def execute(self, value):
            if value == 0:
                assert entered.wait(2)
                raise ValueError("stage failed")
            entered.set()
            assert release.wait(3)
            return value

        def close(self):
            assert release.is_set()
            closed.append("map")

    env = LocalEnvironment("stage-finalization")
    env.from_batch([0, 1]).map(FailingMap, parallelism=2).sink(lambda value: None)

    def submit():
        try:
            env.submit(autostop=True)
        except ValueError as exc:
            errors.append(str(exc))

    thread = threading.Thread(target=submit)
    thread.start()
    try:
        assert entered.wait(2)
        assert closed == []
        assert thread.is_alive()
    finally:
        release.set()
        thread.join(3)
        env.close()
    assert not thread.is_alive()
    assert errors == ["stage failed"]
    assert closed == ["map", "map"]


def test_replica_selection_precedes_executor_scheduling():
    from concurrent.futures import Future

    from sage.runtime.local_backend import LocalRuntimeAdapter

    class ReverseExecutor:
        def __init__(self):
            self.calls = []

        def submit(self, function, *args, **kwargs):
            future = Future()
            self.calls.append((function, args, kwargs, future))
            return future

        def flush(self):
            for function, args, kwargs, future in reversed(self.calls):
                future.set_result(function(*args, **kwargs))

        def shutdown(self, wait=True):
            pass

    class Actor:
        next_index = 0

        def __init__(self):
            self.index = Actor.next_index
            Actor.next_index += 1

        def execute(self, value):
            return value, self.index

    adapter = LocalRuntimeAdapter()
    adapter.start()
    adapter._executor.shutdown(wait=True)
    executor = ReverseExecutor()
    adapter._executor = executor
    try:
        handle = adapter.create(Actor, actor_config={"parallelism": 2})
        method = handle.get_method("execute")
        futures = [method.async_call(value) for value in range(4)]
        executor.flush()
        assert [future.result() for future in futures] == [(0, 0), (1, 1), (2, 0), (3, 1)]
    finally:
        adapter.stop()
