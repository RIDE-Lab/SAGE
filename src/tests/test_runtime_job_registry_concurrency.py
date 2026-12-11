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
