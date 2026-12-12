from __future__ import annotations

import threading

import pytest

from sage.runtime import LocalEnvironment


@pytest.mark.parametrize(
    "operations",
    [("release_job", "delete_job"), ("release_job", "release_job"), ("delete_job", "delete_job")],
)
def test_concurrent_removal_has_one_winner_and_one_matching_summary(monkeypatch, operations):
    env = LocalEnvironment("concurrent-removal")
    env.from_batch([1]).sink(lambda value: None)
    job = env.submit(autostop=True)
    manager = env.jobmanager
    record = manager.get_job_record(job)
    original = record.get_status
    barrier = threading.Barrier(2)
    results, errors = [], []

    def snapshot():
        result = original()
        barrier.wait(timeout=2)
        return result

    def remove(operation):
        try:
            results.append(getattr(manager, operation)(job))
        except Exception as exc:
            errors.append(exc)

    monkeypatch.setattr(record, "get_status", snapshot)
    threads = [threading.Thread(target=remove, args=(operation,)) for operation in operations]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=3)
        assert not any(thread.is_alive() for thread in threads)
        assert errors == []
        statuses = [result["status"] for result in results]
        assert statuses.count("not_found") == 1
        assert sum(status in {"released", "deleted"} for status in statuses) == 1
        with manager._jobs_lock:
            assert job not in manager.jobs
            summaries = [
                table[job]
                for table in (manager.released_jobs, manager.deleted_jobs)
                if job in table
            ]
            assert len(summaries) == 1
            assert summaries[0]["uuid"] == job
            assert summaries[0]["status"] == "stopped"
            assert summaries[0]["running"] is False
            assert (job in manager.released_jobs) == ("released" in statuses)
        assert record.compiled_graph is None
        assert record.handle is None
    finally:
        monkeypatch.setattr(record, "get_status", original)
        env.close()
    assert env.env_uuid is None
    assert env.pipeline == []


def test_environment_close_racing_delete_still_clears_environment(monkeypatch):
    env = LocalEnvironment("close-versus-delete")
    env.from_batch([1]).sink(lambda value: None)
    job = env.submit(autostop=True)
    manager = env.jobmanager
    record = manager.get_job_record(job)
    original = record.get_status
    barrier = threading.Barrier(2)
    local = threading.local()
    errors = []

    def snapshot():
        result = original()
        if not getattr(local, "observed", False):
            local.observed = True
            barrier.wait(timeout=2)
        return result

    def delete():
        try:
            manager.delete_job(job)
        except Exception as exc:
            errors.append(exc)

    monkeypatch.setattr(record, "get_status", snapshot)
    thread = threading.Thread(target=delete)
    thread.start()
    try:
        env.close()
        thread.join(timeout=3)
        assert not thread.is_alive()
        assert errors == []
        assert manager.get_job_record(job) is None
        assert env.env_uuid is None
        assert env.pipeline == []
        assert record.compiled_graph is None
        with manager._jobs_lock:
            assert (job in manager.released_jobs) != (job in manager.deleted_jobs)
    finally:
        monkeypatch.setattr(record, "get_status", original)
        thread.join(timeout=3)
        env.close()


@pytest.mark.parametrize(
    "operation", ["get_job_status", "pause_job", "release_job", "delete_job", "list_jobs"]
)
def test_handle_probes_never_hold_the_registry_lock(operation):
    env = LocalEnvironment("registry-lock-order")
    env.from_batch([1]).sink(lambda value: None)
    job = env.submit(autostop=True)
    manager = env.jobmanager
    record = manager.get_job_record(job)

    class Handle:
        @property
        def is_running(self):
            assert manager._jobs_lock.acquire(blocking=False)
            manager._jobs_lock.release()
            return True

        def stop(self):
            assert manager._jobs_lock.acquire(blocking=False)
            manager._jobs_lock.release()

    record.mark_running(Handle())
    try:
        method = getattr(manager, operation)
        method() if operation == "list_jobs" else method(
            job, force=True
        ) if operation == "delete_job" else method(job)
    finally:
        record.handle = None
        env.close()


@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.parametrize("removal", ["delete_job", "release_job"])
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
