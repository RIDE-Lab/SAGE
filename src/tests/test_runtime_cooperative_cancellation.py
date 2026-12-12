from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock, Thread, local

import pytest

from sage.foundation import BaseCoMapFunction, MapFunction, SinkFunction, SourceFunction
from sage.runtime import LocalEnvironment
from sage.runtime.job_manager import JobManager, JobRecord
from sage.runtime.pipeline_compiler import PipelineCompiler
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
def test_cancel_skips_queued_actor_calls_and_waits_for_all_in_flight(env, parallelism, monkeypatch):
    from sage.runtime.local_backend import LocalRuntimeAdapter

    # Bound the worker count as well as the replica count. This has the same
    # in-flight limit before and after the replica-serialization PR is merged.
    adapter = LocalRuntimeAdapter()
    adapter.start()
    adapter._executor.shutdown(wait=True)
    adapter._executor = ThreadPoolExecutor(max_workers=parallelism)
    monkeypatch.setattr("sage.runtime.job_manager.get_local_runtime_backend", lambda: adapter)
    all_entered, release, last_release = Event(), Event(), Event()
    lock = Lock()
    started, seen = [], []
    first_finished = Event()
    all_submitted = Event()
    submission_count = 0
    submit = adapter._executor.submit

    def tracked_submit(*args, **kwargs):
        nonlocal submission_count
        future = submit(*args, **kwargs)
        submission_count += 1
        if submission_count == 8:
            all_submitted.set()
        return future

    monkeypatch.setattr(adapter._executor, "submit", tracked_submit)

    class BlockedMap(MapFunction):
        def execute(self, item):
            with lock:
                started.append(item)
                if len(started) == parallelism:
                    all_entered.set()
            if item == parallelism - 1:
                assert last_release.wait(3)
            else:
                assert release.wait(3)
                first_finished.set()
            return item

    env.from_batch(list(range(8))).map(BlockedMap, parallelism=parallelism).sink(seen.append)
    thread, errors = _start_submit(env, True)
    try:
        assert all_entered.wait(3)
        assert all_submitted.wait(3)
        env.stop(timeout=0)
        release.set()
        if parallelism > 1:
            assert first_finished.wait(2)
        assert _handle(env).is_running
        assert thread.is_alive()
        assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopping"
        assert seen == []
    finally:
        release.set()
        last_release.set()
        _join_execution(env, thread)
        adapter.stop()
    assert errors == []
    assert sorted(started) == list(range(parallelism))
    assert submission_count == 8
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


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
@pytest.mark.parametrize("timeout", [0.0, 5.0], ids=["request", "wait"])
def test_stop_during_compile_is_retained_and_waits_for_startup(env, monkeypatch, autostop, timeout):
    entered, release, returned = Event(), Event(), Event()
    seen, stop_errors, constructed = [], [], []
    original = PipelineCompiler.compile

    def blocked_compile(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)

    class TrackedSink(SinkFunction):
        def __init__(self):
            super().__init__()
            constructed.append("sink")

        def execute(self, item):
            seen.append(item)

    monkeypatch.setattr(PipelineCompiler, "compile", blocked_compile)
    env.from_batch([1]).sink(TrackedSink)
    submitter, errors = _start_submit(env, autostop)
    stopper = None
    try:
        assert entered.wait(3)
        record = env.jobmanager.jobs.get(env.env_uuid)
        assert record is not None
        handle = record.handle
        assert handle is not None

        def stop():
            try:
                env.stop(timeout=timeout)
            except Exception as exc:
                stop_errors.append(exc)
            finally:
                returned.set()

        stopper = Thread(target=stop, daemon=True)
        stopper.start()
        assert handle._stop_event.wait(2)
        if timeout == 0:
            assert returned.wait(2)
        else:
            assert not returned.wait(0.03)
        status = env.jobmanager.get_job_status(env.env_uuid)
        assert status["status"] == "stopping"
        assert status["running"] is True
        assert status["completed_at"] is None
    finally:
        release.set()
        submitter.join(3)
        if stopper is not None:
            stopper.join(3)
            assert not stopper.is_alive()
    assert not submitter.is_alive()
    assert returned.is_set()
    assert errors == stop_errors == seen == constructed == []
    record = env.jobmanager.jobs[env.env_uuid]
    assert record.handle is handle
    assert record.compiled_graph._stop_event is handle._stop_event
    assert handle._submission_done.is_set()
    assert not handle.is_running
    assert env.jobmanager.get_job_status(env.env_uuid)["status"] == "stopped"


@pytest.mark.parametrize("autostop", [True, False], ids=["batch", "stream"])
@pytest.mark.parametrize("cancel_first", [False, True], ids=["failure", "cancel-then-failure"])
def test_compile_failure_settles_startup_and_is_not_overwritten(
    env, monkeypatch, autostop, cancel_first
):
    entered, release = Event(), Event()

    def fail_compile(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        raise ValueError("compile failed")

    monkeypatch.setattr(PipelineCompiler, "compile", fail_compile)
    env.from_batch([1]).sink(lambda item: pytest.fail("Compilation failure reached sink"))
    submitter, errors = _start_submit(env, autostop)
    try:
        assert entered.wait(3)
        record = env.jobmanager.jobs.get(env.env_uuid)
        assert record is not None
        if cancel_first:
            env.stop(timeout=0)
            assert record.handle._stop_event.is_set()
    finally:
        release.set()
        submitter.join(3)
    assert not submitter.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], ValueError)
    before = env.jobmanager.get_job_status(env.env_uuid)
    assert before["status"] == "failed"
    assert before["success"] is False
    assert before["error"] == "compile failed"
    assert before["completed_at"] is not None
    assert before["running"] is False
    assert record.handle._submission_done.is_set()
    env.stop(timeout=5)
    record.mark_stopped()
    record.mark_failed("later failure")
    assert env.jobmanager.get_job_status(env.env_uuid) == before


def test_pause_rechecks_failure_after_reading_handle_liveness():
    entered, release = Event(), Event()

    class Handle:
        first = True

        @property
        def is_running(self):
            if self.first:
                self.first = False
                entered.set()
                assert release.wait(5)
                return True
            return False

        def stop(self, timeout=30.0):
            pass

    manager = JobManager()
    record = JobRecord("failure-before-stop", "failure-race", 1, True, None)
    record.mark_running(Handle())
    manager.jobs[record.uuid] = record
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            paused = executor.submit(manager.pause_job, record.uuid, 0)
            try:
                assert entered.wait(3)
                record.mark_failed("operator failed")
                failed_at = record.get_status()["completed_at"]
            finally:
                release.set()
            paused.result(timeout=3)
        status = manager.get_job_status(record.uuid)
        assert status["status"] == "failed"
        assert status["error"] == "operator failed"
        assert status["completed_at"] == failed_at
    finally:
        release.set()
        manager.jobs.pop(record.uuid, None)


def test_pause_waits_outside_record_lock_and_preserves_failure():
    entered, release = Event(), Event()

    class Handle:
        is_running = True

        def stop(self, timeout=30.0):
            entered.set()
            assert release.wait(5)
            self.is_running = False

    manager = JobManager()
    record = JobRecord("failure-during-stop", "failure-race", 1, True, None)
    record.mark_running(Handle())
    manager.jobs[record.uuid] = record
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            paused = executor.submit(manager.pause_job, record.uuid, 5)
            try:
                assert entered.wait(3)
                record.mark_failed("in-flight failure")
                before = manager.get_job_status(record.uuid)
                assert before["status"] == "failed"
                assert before["running"] is True
            finally:
                release.set()
            assert paused.result(timeout=3)["status"] == "failed"
        after = manager.get_job_status(record.uuid)
        assert after["status"] == "failed"
        assert after["error"] == before["error"] == "in-flight failure"
        assert after["completed_at"] == before["completed_at"]
        assert after["running"] is False
    finally:
        release.set()
        manager.jobs.pop(record.uuid, None)


def test_concurrent_pause_status_and_failure_have_consistent_snapshots():
    class Handle:
        is_running = True

        def stop(self, timeout=30.0):
            pass

    manager = JobManager()
    record = JobRecord("concurrent-lifecycle", "concurrent-lifecycle", 1, True, None)
    record.mark_running(Handle())
    manager.jobs[record.uuid] = record
    barrier = Barrier(7)

    def run(operation):
        barrier.wait(timeout=5)
        snapshots = []
        for _ in range(200):
            if operation == "stop":
                manager.pause_job(record.uuid, timeout=0)
            elif operation.startswith("failure"):
                record.mark_failed(operation)
            snapshots.append(manager.get_job_status(record.uuid))
        return snapshots

    try:
        with ThreadPoolExecutor(max_workers=7) as executor:
            futures = [
                executor.submit(run, operation)
                for operation in ["stop", "stop", "stop", "read", "read", "failure-a", "failure-b"]
            ]
            snapshots = [snapshot for future in futures for snapshot in future.result(timeout=10)]
        failures = []
        for snapshot in snapshots:
            if snapshot["status"] == "failed":
                assert snapshot["success"] is False
                assert snapshot["error"] in {"failure-a", "failure-b"}
                assert snapshot["completed_at"] is not None
                failures.append((snapshot["error"], snapshot["completed_at"]))
            else:
                assert snapshot["status"] in {"running", "stopping"}
                assert snapshot["success"] is True
                assert snapshot["error"] is None
                assert snapshot["completed_at"] is None
        assert failures and len(set(failures)) == 1
        assert manager.get_job_status(record.uuid)["status"] == "failed"
    finally:
        manager.jobs.pop(record.uuid, None)


def test_blocked_status_observation_does_not_block_failure_publication():
    entered, release, marked = Event(), Event(), Event()

    class Handle:
        @property
        def is_running(self):
            entered.set()
            assert release.wait(3)
            return True

    record = JobRecord("status-observation", "status-observation", 1, True)
    record.mark_running(Handle())

    def fail():
        assert entered.wait(2)
        record.mark_failed("boom")
        marked.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        failure = executor.submit(fail)
        snapshot = executor.submit(record.get_status)
        try:
            assert entered.wait(2)
            progressed = marked.wait(0.2)
        finally:
            release.set()
        result = snapshot.result(timeout=3)
        failure.result(timeout=3)
    assert progressed, "Handle observation held the record lock"
    assert result["status"] == "failed"
    assert result["error"] == "boom"
    assert result["success"] is False
    assert result["completed_at"] is not None


def test_concurrent_delete_removes_and_archives_exactly_once(monkeypatch):
    manager = JobManager()
    record = JobRecord("concurrent-delete", "concurrent-delete", 1, True)
    record.mark_stopped()
    expected = record.get_status()
    original = record.get_status
    barrier, state = Barrier(2), local()

    def snapshot():
        if not getattr(state, "seen", False):
            state.seen = True
            barrier.wait(timeout=3)
        return original()

    class CountingArchive(dict):
        writes = 0

        def __setitem__(self, key, value):
            if key == record.uuid:
                self.writes += 1
            super().__setitem__(key, value)

    archive = CountingArchive(manager.deleted_jobs)
    monkeypatch.setattr(manager, "deleted_jobs", archive)
    monkeypatch.setattr(record, "get_status", snapshot)
    manager.jobs[record.uuid] = record
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(manager.delete_job, record.uuid) for _ in range(2)]
            results = [future.result(timeout=5) for future in futures]
        assert sorted(result["status"] for result in results) == ["deleted", "not_found"]
        assert record.uuid not in manager.jobs
        assert archive.writes == 1
        assert archive[record.uuid] == expected
    finally:
        manager.jobs.pop(record.uuid, None)


def test_status_reobserves_a_rebound_handle_before_marking_stopped():
    record = JobRecord("rebound-status", "rebound-status", 1, True)

    class LiveHandle:
        is_running = True

    replacement = LiveHandle()

    class PreviousHandle:
        @property
        def is_running(self):
            record.mark_running(replacement)
            return False

    record.mark_running(PreviousHandle())
    snapshot = record.get_status()
    assert record.handle is replacement
    assert snapshot["running"] is True
    assert snapshot["status"] == "running"
    assert snapshot["completed_at"] is None


def test_repeated_handle_rebinding_has_a_bounded_conservative_snapshot():
    record = JobRecord("changing-status", "changing-status", 1, True)
    observations = []

    class ChangingHandle:
        @property
        def is_running(self):
            observations.append(self)
            record.mark_running(ChangingHandle())
            return False

    record.mark_running(ChangingHandle())
    snapshot = record.get_status()
    assert len(observations) == 2
    assert snapshot["status"] == "running"
    assert snapshot["running"] is True
    assert snapshot["completed_at"] is None


def test_manager_calls_handles_outside_both_lifecycle_locks():
    manager = JobManager()
    record = JobRecord("lifecycle-locks", "lifecycle-locks", 1, True)

    class Handle:
        active = True

        @property
        def is_running(self):
            assert not record._lock.locked()
            assert not manager._jobs_lock.locked()
            return self.active

        def stop(self, timeout=30.0):
            assert not record._lock.locked()
            assert not manager._jobs_lock.locked()
            self.active = False

    record.mark_running(Handle())
    with manager._jobs_lock:
        manager.jobs[record.uuid] = record
    try:
        assert record.get_status()["running"] is True
        assert manager.get_job_status(record.uuid)["running"] is True
        assert any(snapshot["uuid"] == record.uuid for snapshot in manager.list_jobs())
        assert manager.receive_node_stop_signal(record.uuid, "source")["status"] == "success"
        assert manager.delete_job(record.uuid, force=True)["status"] == "deleted"
        with manager._jobs_lock:
            archived = manager.deleted_jobs[record.uuid]
        assert archived["status"] == "stopped"
        assert archived["node_stop_signals"] == ["source"]
    finally:
        with manager._jobs_lock:
            manager.jobs.pop(record.uuid, None)
            manager.deleted_jobs.pop(record.uuid, None)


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


@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.parametrize("removal", ["delete_job"])
@pytest.mark.parametrize(
    "query,phase",
    [
        ("get_status", "before_probe"),
        ("get_status", "in_probe"),
        ("pause_job", "before_probe"),
        ("pause_job", "before_stop"),
        ("pause_job", "in_stop"),
    ],
)
def test_detachment_orders_snapshots_without_waiting_for_in_flight_calls(
    monkeypatch, failed, removal, query, phase
):
    from threading import Event, Thread, current_thread
    from types import SimpleNamespace

    from sage.runtime.job_manager import JobManager, JobRecord

    class CheckedRecord(JobRecord):
        check_detachment = False

        def __setattr__(self, name, value):
            if self.check_detachment and name in {"handle", "compiled_graph"} and value is None:
                assert self._lock.locked(), "execution fields were detached without the record lock"
            super().__setattr__(name, value)

    manager = JobManager()
    record = CheckedRecord(
        f"detach-{query}-{phase}-{removal}-{failed}",
        "detachment",
        1,
        False,
        SimpleNamespace(_batch_running=False),
    )
    ready, resume, removed = Event(), Event(), Event()
    calls, results, removals, errors = [], [], [], []
    gated = False
    reader = None

    def wait_outside_locks():
        assert not record._lock.locked()
        assert not manager._jobs_lock.locked()
        ready.set()
        assert resume.wait(5)

    class Handle:
        @property
        def is_running(self):
            assert not record._lock.locked()
            assert not manager._jobs_lock.locked()
            is_reader = current_thread() is reader
            calls.append(("probe", is_reader))
            if is_reader and phase == "in_probe":
                wait_outside_locks()
            # A late True observation must never revive the detached record.
            return is_reader

        def stop(self, timeout=None):
            calls.append(("stop", current_thread() is reader))
            assert phase == "in_stop", "a known stale handle was stopped"
            wait_outside_locks()

    handle = Handle()
    record.mark_running(handle)
    record.check_detachment = True
    original_snapshot = record._execution_snapshot
    original_stop = record._stop_if_current

    def snapshot():
        nonlocal gated
        value = original_snapshot()
        if current_thread() is reader and phase == "before_probe" and not gated:
            gated = True
            wait_outside_locks()
        return value

    def stop(*args):
        if current_thread() is reader and phase == "before_stop":
            wait_outside_locks()
        return original_stop(*args)

    monkeypatch.setattr(record, "_execution_snapshot", snapshot)
    monkeypatch.setattr(record, "_stop_if_current", stop)
    with manager._jobs_lock:
        manager.jobs[record.uuid] = record

    def read():
        try:
            results.append(
                record.get_status() if query == "get_status" else manager.pause_job(record.uuid)
            )
        except Exception as exc:
            errors.append(exc)

    def remove():
        try:
            if failed:
                record.mark_failed("first failure")
            removals.append(getattr(manager, removal)(record.uuid))
        except Exception as exc:
            errors.append(exc)
        finally:
            removed.set()

    reader = Thread(target=read, daemon=True)
    remover = Thread(target=remove, daemon=True)
    reader.start()
    try:
        assert ready.wait(2)
        remover.start()
        # This must finish while A is still parked outside the lock. No lease
        # count or slow in-flight probe/stop is allowed to hold removal hostage.
        assert removed.wait(2), "detachment waited for another request's external call"
        assert errors == []
        assert removals[0]["status"] == ("released" if removal == "release_job" else "deleted")
        with record._lock:
            assert record.handle is record.compiled_graph is None
            assert record._detached
        terminal = record.get_status()
        expected = "failed" if failed else "stopped"
        assert terminal["status"] == expected
        assert terminal["running"] is False
        before = list(calls)
        # Fresh requests after detachment must make exactly zero handle calls.
        assert record.get_status() == terminal
        assert manager.pause_job(record.uuid)["status"] == "not_found"
        manager.get_job_status(record.uuid)
        assert calls == before
        resume.set()
        reader.join(3)
        remover.join(3)
        assert not reader.is_alive() and not remover.is_alive()
        assert errors == []
        assert results[0]["status"] == expected
        assert record.get_status() == terminal
        assert sum(kind == "stop" for kind, _ in calls) == (phase == "in_stop")
        # Delayed callbacks cannot attach an execution to an archived record.
        record.mark_running(handle)
        record.mark_failed("late callback")
        before = list(calls)
        assert record.get_status() == terminal
        assert manager.pause_job(record.uuid)["status"] == "not_found"
        assert calls == before
        summaries = manager.released_jobs if removal == "release_job" else manager.deleted_jobs
        assert summaries[record.uuid] == terminal
    finally:
        resume.set()
        reader.join(3)
        if remover.ident is not None:
            remover.join(3)
        with manager._jobs_lock:
            manager.jobs.pop(record.uuid, None)
            manager.deleted_jobs.pop(record.uuid, None)
            manager.released_jobs.pop(record.uuid, None)
