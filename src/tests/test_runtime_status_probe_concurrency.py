from __future__ import annotations

import threading
import time
import uuid

import pytest

from sage.runtime.job_manager import JobManager, JobRecord


@pytest.mark.parametrize("query", ["get_status", "pause_job"])
def test_blocked_probe_does_not_block_failure_and_returns_consistent_failure(query):
    entered, release, failed = threading.Event(), threading.Event(), threading.Event()
    record = JobRecord(str(uuid.uuid4()), "blocked-probe", 0, False, None)
    manager = JobManager()
    results, errors, timings = [], [], []

    class Handle:
        @property
        def is_running(self):
            entered.set()
            assert release.wait(3)
            return True

        def stop(self):
            pass

    record.mark_running(Handle())
    manager.jobs[record.uuid] = record

    def read():
        try:
            results.append(
                record.get_status() if query == "get_status" else manager.pause_job(record.uuid)
            )
        except Exception as exc:
            errors.append(exc)

    def fail():
        start = time.perf_counter()
        record.mark_failed("boom")
        timings.append(time.perf_counter() - start)
        failed.set()

    reader = threading.Thread(target=read)
    writer = threading.Thread(target=fail)
    reader.start()
    try:
        assert entered.wait(2)
        writer.start()
        assert failed.wait(0.2), "failure transition waited for a blocked handle probe"
        assert timings[0] < 0.2
    finally:
        release.set()
        reader.join(timeout=3)
        if writer.ident is not None:
            writer.join(timeout=3)
        manager.jobs.pop(record.uuid, None)
    assert not reader.is_alive()
    assert not writer.is_alive()
    assert errors == []
    assert results[0]["status"] == "failed"
    if query == "get_status":
        assert results[0]["error"] == "boom"
        assert results[0]["success"] is False
    else:
        assert results[0]["message"] == "Job failed"
    assert record.get_status()["error"] == "boom"


def test_status_rechecks_a_rebound_handle_once():
    record = JobRecord("rebound", "probe", 0, False, None)
    calls = []

    class Replacement:
        @property
        def is_running(self):
            calls.append("replacement")
            return False

    replacement = Replacement()

    class Original:
        @property
        def is_running(self):
            calls.append("original")
            record.mark_running(replacement)
            return True

    record.mark_running(Original())
    status = record.get_status()
    assert calls == ["original", "replacement"]
    assert record.handle is replacement
    assert status["status"] == "stopped"
    assert status["running"] is False


def test_status_probe_budget_is_bounded_during_repeated_rebinding():
    record = JobRecord("moving", "probe", 0, False, None)
    calls = []

    class MovingHandle:
        @property
        def is_running(self):
            calls.append("probe")
            record.mark_running(MovingHandle())
            return True

    record.mark_running(MovingHandle())
    status = record.get_status()
    assert calls == ["probe", "probe"]
    assert status["status"] == "running"
    assert status["running"] is True


def test_failed_status_does_not_probe_a_detached_handle():
    record = JobRecord("terminal", "probe", 0, False, None)

    class Handle:
        @property
        def is_running(self):
            raise AssertionError("detached handles must not be probed")

    record.mark_running(Handle())
    record.mark_failed("boom")
    with record._lock:
        record.handle = None
    status = record.get_status()
    assert status["status"] == "failed"
    assert status["error"] == "boom"
    assert status["running"] is False


@pytest.mark.parametrize("active", [False, True])
def test_failed_status_probes_an_attached_handle_outside_the_lock(active):
    record = JobRecord("draining", "probe", 0, False, None)
    calls = []

    class Handle:
        @property
        def is_running(self):
            assert not record._lock.locked()
            calls.append("probe")
            return active

    record.mark_running(Handle())
    record.mark_failed("first failure")
    completed_at = record.completed_at
    status = record.get_status()
    record.mark_stopped()
    record.mark_failed("later failure")
    assert calls == ["probe"]
    assert status["running"] is active
    assert status["status"] == record.status == "failed"
    assert status["error"] == record.error == "first failure"
    assert status["completed_at"] == record.completed_at == completed_at


def test_pause_rechecks_identity_before_stopping_a_rebound_handle():
    record = JobRecord("pause-rebound", "probe", 0, False, None)
    manager = JobManager()
    calls = []

    class Replacement:
        active = True

        @property
        def is_running(self):
            calls.append("replacement")
            return self.active

        def stop(self):
            calls.append("stop replacement")
            self.active = False

    replacement = Replacement()

    class Original:
        @property
        def is_running(self):
            calls.append("original")
            record.mark_running(replacement)
            return True

        def stop(self):
            pytest.fail("pause must not stop a stale handle")

    record.mark_running(Original())
    with manager._jobs_lock:
        manager.jobs[record.uuid] = record
    try:
        status = manager.pause_job(record.uuid)
        assert calls == ["original", "replacement", "stop replacement", "replacement"]
        assert status["status"] == "stopped"
        assert record.handle is replacement
    finally:
        with manager._jobs_lock:
            manager.jobs.pop(record.uuid, None)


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


@pytest.mark.parametrize("failed", [False, True])
def test_generation_rejects_an_observation_after_same_handle_rebinding(failed):
    record = JobRecord("same-handle-generation", "generation", 1, False, None)
    observations = []

    class Handle:
        @property
        def is_running(self):
            observations.append("probe")
            if len(observations) == 1:
                record.mark_running(self)
                return False
            return True

    handle = Handle()
    record.mark_running(handle)
    if failed:
        record.mark_failed("first failure")
    completed_at = record.completed_at
    status = record.get_status()
    assert observations == ["probe", "probe"]
    assert status["status"] == ("failed" if failed else "running")
    assert status["running"] is True
    assert status["completed_at"] == completed_at
    assert status["error"] == ("first failure" if failed else None)
