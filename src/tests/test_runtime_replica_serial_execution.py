from __future__ import annotations

import threading
import time

import pytest

from sage.foundation import MapFunction
from sage.runtime import LocalEnvironment
from sage.runtime.local_backend import LocalRuntimeAdapter


@pytest.mark.parametrize("parallelism", [1, 4])
def test_replica_calls_are_serial_but_distinct_replicas_overlap(parallelism):
    lock = threading.Lock()
    overlapped = threading.Event()
    active = peak = 0
    per_active, per_peak, instances = {}, {}, set()
    seen = []

    class StatefulMap(MapFunction):
        def __init__(self):
            super().__init__()
            self.count = 0
            self.items = []

        def execute(self, value):
            nonlocal active, peak
            identity = id(self)
            with lock:
                instances.add(identity)
                active += 1
                peak = max(peak, active)
                per_active[identity] = per_active.get(identity, 0) + 1
                per_peak[identity] = max(per_peak.get(identity, 0), per_active[identity])
                if active > 1:
                    overlapped.set()
            try:
                previous = self.count
                if parallelism > 1:
                    assert overlapped.wait(2), "distinct replicas did not overlap"
                time.sleep(0.005)
                self.count = previous + 1
                self.items = [*self.items, value]
                return identity, self.count, tuple(self.items)
            finally:
                with lock:
                    active -= 1
                    per_active[identity] -= 1

    env = LocalEnvironment("replica-serialization")
    env.from_batch(list(range(32))).map(StatefulMap, parallelism=parallelism).sink(seen.append)
    try:
        env.submit(autostop=True)
        assert len(instances) == parallelism
        assert len(seen) == 32
        assert set(per_peak.values()) == {1}
        assert peak == 1 if parallelism == 1 else peak >= 2
        for identity in instances:
            records = [record for record in seen if record[0] == identity]
            assert sorted(record[1] for record in records) == list(range(1, len(records) + 1))
            final_items = max(records, key=lambda record: record[1])[2]
            assert len(final_items) == len(records) == len(set(final_items))
    finally:
        env.close()


@pytest.mark.parametrize("parallelism", [1, 4])
def test_lock_is_shared_across_methods_and_released_after_an_exception(parallelism):
    entered, release, second_entered = threading.Event(), threading.Event(), threading.Event()

    class Actor:
        def fail(self, packet):
            entered.set()
            assert release.wait(2)
            raise ValueError("first call failed")

        def next(self, packet):
            second_entered.set()
            return packet.payload

    from sage.stream._runtime_kernel_types import Packet

    backend = LocalRuntimeAdapter()
    handle = backend.create(Actor, actor_config={"parallelism": parallelism})
    packet = Packet(payload=7, partition_key="same-replica")
    first = handle.get_method("fail").async_call(packet)
    try:
        assert entered.wait(2)
        second = handle.get_method("next").async_call(packet)
        assert not second_entered.wait(0.05)
        release.set()
        with pytest.raises(ValueError, match="first call failed"):
            first.result(timeout=2)
        assert second.result(timeout=2) == 7
        assert second_entered.is_set()
    finally:
        release.set()
        backend.stop()
