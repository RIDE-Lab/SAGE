from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock, Thread

import pytest

from sage.foundation import BaseCoMapFunction, MapFunction, SourceFunction
from sage.runtime import LocalEnvironment
from sage.stream._runtime_kernel_types import StopSignal


@pytest.fixture
def env():
    environment = LocalEnvironment("cooperative-cancellation")
    yield environment
    job_uuid = environment.env_uuid
    environment.close()
    if job_uuid is not None:
        environment.jobmanager.delete_job(job_uuid, force=True)


def _start_submit(env: LocalEnvironment, autostop: bool) -> tuple[Thread, list[Exception]]:
    errors = []

    def submit():
        try:
            env.submit(autostop=autostop)
        except Exception as exc:
            errors.append(exc)

    thread = Thread(target=submit, daemon=True)
    thread.start()
    return thread, errors


def _handle(env: LocalEnvironment):
    return env.jobmanager.jobs[env.env_uuid].handle


def _join_execution(env: LocalEnvironment, submitter: Thread) -> None:
    submitter.join(3)
    assert not submitter.is_alive()
    handle = _handle(env)
    if not handle._batch:
        for thread in handle._threads:
            thread.join(3)
            assert not thread.is_alive()
    assert not handle.is_running


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
@pytest.mark.parametrize("dag", [False, True], ids=["linear", "graph"])
def test_cancel_during_map_blocks_downstream_and_retains_live_handle(env, autostop, dag):
    entered, release, stop_returned = Event(), Event(), Event()
    seen = []

    def blocked(item):
        entered.set()
        assert release.wait(3)
        return item

    stream = env.from_batch([1])
    if dag:
        stream = stream.keyby(lambda item: item)
    stream.map(blocked).sink(lambda item: seen.append((item, stop_returned.is_set())))
    thread, errors = _start_submit(env, autostop)
    try:
        assert entered.wait(3)
        handle = _handle(env)
        assert handle is not None
        assert handle.is_running
        assert env.stop(timeout=0) is None
        stop_returned.set()
        status = env.jobmanager.get_job_status(env.env_uuid)
        assert handle._stop_event.is_set()
        assert _handle(env) is handle
        assert status["status"] == "stopping"
        assert status["running"] is True
        assert status["completed_at"] is None
        env.stop(timeout=0)
        assert seen == []
    finally:
        release.set()
        _join_execution(env, thread)
    assert errors == []
    assert seen == []
    status = env.jobmanager.get_job_status(env.env_uuid)
    assert status["status"] == "stopped"
    assert status["running"] is False
    assert status["completed_at"] is not None


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
def test_stop_waits_for_blocked_source_and_discards_its_returned_item(env, autostop):
    entered, release, stop_returned = Event(), Event(), Event()
    errors, seen = [], []

    class BlockingSource(SourceFunction):
        def execute(self):
            entered.set()
            assert release.wait(3)
            return 1

    env.from_source(BlockingSource).sink(seen.append)
    submitter, submit_errors = _start_submit(env, autostop)
    stopper = None
    try:
        assert entered.wait(3)
        handle = _handle(env)

        def stop():
            try:
                env.stop()
            except Exception as exc:
                errors.append(exc)
            finally:
                stop_returned.set()

        stopper = Thread(target=stop, daemon=True)
        stopper.start()
        assert handle._stop_event.wait(2)
        assert not stop_returned.wait(0.03)
        assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopping"
        assert seen == []
    finally:
        release.set()
        if stopper is not None:
            stopper.join(3)
            assert not stopper.is_alive()
        _join_execution(env, submitter)
    assert stop_returned.is_set()
    assert errors == submit_errors == seen == []
    assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"


class _FeedbackMerge(BaseCoMapFunction):
    def map0(self, item):
        return item

    def map1(self, item):
        return item


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
def test_cancel_exits_feedback_queue_without_another_iteration(env, autostop):
    entered, release = Event(), Event()
    executed, seen = [], []

    def rework(item):
        executed.append(item)
        if item == 1:
            entered.set()
            assert release.wait(3)
        return item + 1

    future = env.from_future("feedback")
    merged = env.from_batch([0]).connect(future).comap(_FeedbackMerge)
    merged.sink(seen.append)
    merged.map(rework).fill_future(future)
    thread, errors = _start_submit(env, autostop)
    try:
        assert entered.wait(3)
        env.stop(timeout=0)
        assert _handle(env)._stop_event.is_set()
    finally:
        release.set()
        _join_execution(env, thread)
    assert errors == []
    assert executed == [0, 1]
    assert seen == [0, 1]
    assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"


@pytest.mark.parametrize("parallelism", [1, 2])
def test_cancel_skips_queued_actor_calls_and_waits_for_all_in_flight(env, parallelism):
    all_entered, release, last_release = Event(), Event(), Event()
    lock = Lock()
    started, seen = [], []
    first_finished = Event()

    class BlockedMap(MapFunction):
        def execute(self, item):
            with lock:
                started.append(item)
                if len(started) == 8:
                    all_entered.set()
            if item == 7:
                assert last_release.wait(3)
            else:
                assert release.wait(3)
                first_finished.set()
            return item

    env.from_batch(list(range(32))).map(BlockedMap, parallelism=parallelism).sink(seen.append)
    thread, errors = _start_submit(env, True)
    try:
        assert all_entered.wait(3)
        env.stop(timeout=0)
        release.set()
        assert first_finished.wait(2)
        assert _handle(env).is_running
        assert thread.is_alive()
        assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopping"
        assert seen == []
    finally:
        release.set()
        last_release.set()
        _join_execution(env, thread)
    assert errors == []
    assert sorted(started) == list(range(8))
    assert seen == []


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
@pytest.mark.parametrize("in_map", [False, True], ids=["sink", "map"])
def test_operator_can_stop_its_own_job_without_self_join_or_more_dispatch(env, autostop, in_map):
    seen = []

    def consume(item):
        seen.append(item)
        env.stop()
        return item

    stream = env.from_batch([1] if in_map else [1, 2, 3])
    if in_map:
        stream.map(consume).sink(lambda item: pytest.fail("Cancelled map reached the sink"))
    else:
        stream.sink(consume)
    thread, errors = _start_submit(env, autostop)
    _join_execution(env, thread)
    assert errors == []
    assert seen == [1]
    assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
@pytest.mark.parametrize("source_kind", ["batch", "stream"])
def test_natural_completion_drains_and_repeated_stop_preserves_terminal_state(
    env, autostop, source_kind
):
    seen = []

    class FiniteSource(SourceFunction):
        def __init__(self):
            super().__init__()
            self.items = iter([1, 2, 3])

        def execute(self):
            return next(self.items, StopSignal("done"))

    stream = env.from_batch([1, 2, 3]) if source_kind == "batch" else env.from_source(FiniteSource)
    stream.map(lambda item: item * 2).filter(lambda item: item > 2).flatmap(
        lambda item: [item, item + 1]
    ).sink(seen.append)
    thread, errors = _start_submit(env, autostop)
    _join_execution(env, thread)
    assert errors == []
    assert seen == [4, 5, 6, 7]
    before = env.jobmanager.get_job_status(env.env_uuid)
    assert before["status"] == "stopped"
    assert not _handle(env)._stop_event.is_set()
    env.stop()
    env.stop(timeout=0)
    assert env.jobmanager.get_job_status(env.env_uuid) == before


def test_batch_completion_does_not_depend_on_submitter_thread_lifetime(env):
    env.from_batch([1]).sink(lambda item: None)
    with ThreadPoolExecutor(max_workers=1) as executor:
        executor.submit(env.submit, True).result(timeout=3)
        handle = _handle(env)
        assert handle._threads[0].is_alive()
        assert not handle.is_running
        assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"


def test_stop_preserves_batch_failure(env):
    def fail(item):
        raise ValueError("bad item")

    env.from_batch([1]).map(fail).sink(lambda item: None)
    with pytest.raises(ValueError, match="bad item"):
        env.submit(autostop=True)
    before = env.jobmanager.get_job_status(env.env_uuid)
    env.stop()
    assert before["status"] == "failed"
    assert env.jobmanager.get_job_status(env.env_uuid) == before


def test_forced_delete_retains_handle_when_cancellation_times_out(env, monkeypatch):
    entered, release = Event(), Event()

    def blocked(item):
        entered.set()
        assert release.wait(3)
        return item

    env.from_batch([1]).map(blocked).sink(lambda item: None)
    thread, errors = _start_submit(env, True)
    try:
        assert entered.wait(3)
        handle = _handle(env)
        original_stop = handle.stop
        monkeypatch.setattr(handle, "stop", lambda timeout=30.0: original_stop(timeout=0))
        result = env.jobmanager.delete_job(env.env_uuid, force=True)
        assert result["status"] == "stopping"
        assert env.env_uuid in env.jobmanager.jobs
        assert _handle(env) is handle
        assert handle.is_running
    finally:
        release.set()
        _join_execution(env, thread)
    assert errors == []


def test_cancel_during_stream_startup_prevents_source_execution(env, monkeypatch):
    from sage.runtime.pipeline_compiler import CompiledActorGraph

    entered, release = Event(), Event()
    executed = []
    original = CompiledActorGraph._build_instances

    def blocked_build(graph):
        entered.set()
        assert release.wait(3)
        return original(graph)

    monkeypatch.setattr(CompiledActorGraph, "_build_instances", blocked_build)
    env.from_batch([1]).map(lambda item: executed.append(item)).sink(lambda item: None)
    thread, errors = _start_submit(env, False)
    try:
        assert entered.wait(3)
        env.stop(timeout=0)
        assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopping"
    finally:
        release.set()
        _join_execution(env, thread)
    assert errors == executed == []
    assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"
