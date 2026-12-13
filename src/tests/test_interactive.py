import asyncio
import gc
import threading

import pytest

from sage.runtime.interactive import InteractivePlan


async def prepare(value):
    return value


async def stream(value, context):
    assert context == value
    for i in range(value):
        yield i


def allow(_):
    return True


def unexpected(_):
    pytest.fail("unexpected delivery")


async def drain(run):
    out = []
    while await run.deliver(out.append):
        pass
    return out


@pytest.mark.parametrize("capacity", [4, 8])
@pytest.mark.asyncio
async def test_order_and_pressure(capacity):
    async with InteractivePlan(prepare, stream, capacity).start(500, allow) as run:
        await asyncio.sleep(0)
        assert run.depth == capacity and run.blocked == 1
        assert await drain(run) == list(range(500))
        assert run.peak == capacity
        assert run.depth == 0


@pytest.mark.parametrize("key", ["capacity", "max_bytes", "max_concurrency", "close_timeout"])
@pytest.mark.parametrize("bad", [True, 0, -1, "4", float("nan"), float("inf")])
def test_limits(key, bad):
    with pytest.raises(ValueError, match=key):
        InteractivePlan(prepare, stream, size_of=len, **{key: bad})


def test_size_required():
    with pytest.raises(ValueError, match="size_of"):
        InteractivePlan(prepare, stream, max_bytes=5)


@pytest.mark.parametrize("size", [-1, True, 1.5, 6])
@pytest.mark.asyncio
async def test_invalid_or_oversize_frame(size):
    plan = InteractivePlan(prepare, stream, max_bytes=5, size_of=lambda _: size)
    async with plan.start(1, allow) as run:
        with pytest.raises(ValueError, match="size_of|max_bytes"):
            await asyncio.wait_for(run.deliver(unexpected), 2)
        assert run.depth == run.current_bytes == 0


@pytest.mark.asyncio
async def test_byte_pressure():
    plan = InteractivePlan(prepare, stream, max_bytes=5, size_of=lambda i: [2, 3, 4, 0][i])
    async with plan.start(4, allow) as run:
        await asyncio.sleep(0)
        assert run.depth == 2 and run.blocked == 1
        out = []
        assert await run.deliver(out.append)
        await asyncio.sleep(0)
        assert run.current_bytes == 3 and run.blocked == 1
        assert out + await drain(run) == list(range(4))
        assert run.peak_bytes == 5 and run.current_bytes == 0


def test_concurrency_across_loops():
    async def gated(state):
        state["active"] += 1
        state["peak"] = max(state["active"], state["peak"])
        try:
            await state["gate"].wait()
        finally:
            state["active"] -= 1
        if state.pop("fail", False):
            raise ValueError("prepare")
        return state

    async def one(*_):
        yield 1

    plan = InteractivePlan(gated, one, max_concurrency=2)

    async def exercise():
        state = dict(active=0, peak=0, gate=asyncio.Event(), fail=True)
        runs = [plan.start(state, allow) for _ in range(6)]
        await asyncio.sleep(0)
        assert state["active"] == 2
        runs[0].abort()
        runs[-1].abort()
        await runs[0].aclose()
        await asyncio.sleep(0)
        assert state["active"] == 2
        state["gate"].set()
        results = await asyncio.gather(*(drain(run) for run in runs), return_exceptions=True)
        assert results.count([]) == 2 and results.count([1]) == 3
        assert sum(isinstance(r, ValueError) for r in results) == 1
        assert state["peak"] == 2 and state["active"] == 0
        for run in runs:
            await run.aclose()

    for _ in range(2):
        asyncio.run(asyncio.wait_for(exercise(), 3))


@pytest.mark.asyncio
async def test_revoke_without_notification():
    version = 1
    out = []
    async with InteractivePlan(prepare, stream).start(500, lambda _: version == 1) as run:
        await asyncio.sleep(0)
        assert run.depth == 8
        version = 2
        assert not await run.deliver(out.append)
        assert not out and run.depth == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("pending", [True, False])
async def test_thread_abort(pending):
    async def setup(value):
        if pending:
            await asyncio.Event().wait()
        return value

    plan = InteractivePlan(setup, stream, max_bytes=2, size_of=lambda _: 1)
    async with plan.start(500, allow) as run:
        reader = asyncio.create_task(run.deliver(unexpected)) if pending else None
        await asyncio.sleep(0)
        assert run.depth == (0 if pending else 2)
        # Thread completion only confirms scheduling. Queue a marker after
        # abort on the same loop before checking post-abort delivery.
        loop = asyncio.get_running_loop()
        processed = asyncio.Event()

        def notify():
            run.abort_threadsafe()
            loop.call_soon_threadsafe(processed.set)

        thread = threading.Thread(target=notify)
        thread.start()
        await asyncio.wait_for(processed.wait(), 2)
        await asyncio.to_thread(thread.join)
        assert run.depth == run.current_bytes == 0
        if reader is not None:
            assert not await asyncio.wait_for(reader, 2)
        assert not await run.deliver(unexpected)
        assert run.depth == run.current_bytes == 0
    assert run._task.done()


def test_loop_closed():
    async def exercise():
        run = InteractivePlan(prepare, stream).start(1, allow)
        assert await drain(run) == [0]
        return run

    run = asyncio.run(exercise())
    run.abort_threadsafe()
    assert run._closed


@pytest.mark.asyncio
async def test_single_reader_and_same_loop_abort():
    async def pending(_):
        await asyncio.Event().wait()

    async with InteractivePlan(pending, stream).start(1, allow) as run:
        reader = asyncio.create_task(run.deliver(unexpected))
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="reader"):
            await run.deliver(unexpected)
        run.abort_threadsafe()
        assert not await asyncio.wait_for(reader, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["prepare", "stream", "producer", "reader", "commit"])
async def test_failure(where):
    error = LookupError(where)

    async def setup(value):
        if where == "prepare":
            raise error
        return value

    async def source(*_):
        yield 1
        if where == "stream":
            raise error
        yield 2

    def check(_):
        if where == "producer" or (where == "reader" and reading):
            raise error
        return True

    def commit(_):
        if where == "commit":
            raise error
        pytest.fail("stale frame")

    reading = False
    plan = InteractivePlan(setup, source, capacity=1, max_concurrency=1)
    async with plan.start(1, check) as run:
        await asyncio.sleep(0)
        reading = True
        with pytest.raises(LookupError) as caught:
            await run.deliver(commit)
        assert caught.value is error and run.depth == 0
    assert run._task.done()
    # Hold the first run alive while checking the next admission.
    if where in ("commit", "reader", "producer"):
        async with plan.start(1, allow) as next_run:
            assert await asyncio.wait_for(drain(next_run), 2) == [1, 2]


@pytest.mark.asyncio
async def test_close_timeout():
    cancelled = asyncio.Event()

    class Source:
        def __aiter__(self):
            return self

        async def __anext__(self):
            return 1

        async def aclose(self):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    plan = InteractivePlan(prepare, lambda *_: Source(), close_timeout=0.05)
    run = plan.start(None, allow)
    await asyncio.sleep(0)
    await asyncio.wait_for(run.aclose(), 2)
    assert cancelled.is_set() and run.close_timed_out and run.depth == 0


@pytest.mark.asyncio
async def test_mixed_cleanup():
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    errors = []
    loop.set_exception_handler(lambda _, context: errors.append(context))

    def resources():
        return asyncio.all_tasks(), {h for h in loop._scheduled if not h.cancelled()}

    async def mixed(i):
        async def source(*_):
            yield None
            if i % 4 == 3:
                raise ValueError("failed")
            yield 2

        async with InteractivePlan(prepare, source, capacity=1).start(i, allow) as run:
            if i % 4 == 0:
                assert await drain(run) == [None, 2]
            elif i % 4 == 1:
                await asyncio.sleep(0)
                assert run.blocked == 1
                assert await run.deliver(lambda _: None)
            elif i % 4 == 2:
                await asyncio.sleep(0)
                run.abort()
                assert not await run.deliver(unexpected)
            else:
                with pytest.raises(ValueError, match="failed"):
                    await drain(run)
        assert run._task.done() and run.depth == 0

    try:
        before = resources()
        for i in range(100):
            await mixed(i)
        await asyncio.sleep(0)
        gc.collect()
        assert resources() == before and not errors
    finally:
        loop.set_exception_handler(previous)


@pytest.mark.asyncio
async def test_abort_before_start_and_while_waiting_for_admission():
    entered = []

    async def hold(value):
        entered.append(value)
        await asyncio.Event().wait()

    plan = InteractivePlan(hold, stream, max_concurrency=1)
    first = plan.start(1, allow)
    second = plan.start(2, allow)
    third = plan.start(3, allow)
    third.abort()
    await asyncio.sleep(0)
    await second.aclose()
    await first.aclose()
    await third.aclose()
    assert entered == [1]


@pytest.mark.asyncio
async def test_slots_reused_while_other_producer_stays_active():
    gate = asyncio.Event()

    async def gated(value):
        if value == 0:
            await gate.wait()
        if value == 1:
            raise ValueError("prepare")
        return value

    plan = InteractivePlan(gated, stream, max_concurrency=2, capacity=1)
    async with plan.start(0, allow):
        async with plan.start(1, allow) as failed:
            with pytest.raises(ValueError, match="prepare"):
                await asyncio.wait_for(drain(failed), 2)
        async with plan.start(5, allow) as cancelled:
            await asyncio.sleep(0)
            assert cancelled.blocked == 1
        async with plan.start(2, allow) as last:
            assert await asyncio.wait_for(drain(last), 2) == [0, 1]


@pytest.mark.asyncio
async def test_producer_denial_discards_tail():
    plan = InteractivePlan(prepare, stream)
    async with plan.start(3, lambda x: x < 2) as run:
        assert await drain(run) == []
        assert run.peak == 2 and run.depth == 0


@pytest.mark.asyncio
async def test_source_without_close():
    class Source:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise StopAsyncIteration

    async with InteractivePlan(prepare, lambda *_: Source()).start(None, allow) as run:
        assert not await run.deliver(unexpected)


@pytest.mark.asyncio
async def test_cancel_pending_reader():
    async def pending(_):
        await asyncio.Event().wait()

    async with InteractivePlan(pending, stream).start(None, allow) as run:
        reader = asyncio.create_task(run.deliver(unexpected))
        await asyncio.sleep(0)
        reader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reader
    assert run._task.cancelled()


class Fatal(BaseException):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type", [Fatal, asyncio.CancelledError])
@pytest.mark.parametrize("where", ["prepare", "construct", "iterate", "allowed", "size", "close"])
async def test_first_producer_failure(where, error_type):
    error = error_type(where)
    closing = asyncio.Event()
    release = asyncio.Event()

    def fail(stage):
        if where == stage:
            raise error

    async def setup(value):
        fail("prepare")
        return value

    class Source:
        def __aiter__(self):
            self.index = 0
            return self

        async def __anext__(self):
            self.index += 1
            if self.index == 2:
                fail("iterate")
            if self.index > 2:
                raise StopAsyncIteration
            return self.index

        async def aclose(self):
            fail("close")
            closing.set()
            await release.wait()

    def construct(*_):
        fail("construct")
        return Source()

    def allowed(item):
        if item == 2:
            fail("allowed")
        return True

    def size(item):
        if item == 2:
            fail("size")
        return 1

    plan = InteractivePlan(setup, construct, size_of=size, max_concurrency=1)
    limit = plan._limit()
    out = []
    async with plan.start(None, allowed) as run:
        try:
            if where in ("iterate", "allowed", "size"):
                await asyncio.wait_for(closing.wait(), 2)
                assert run.peak == run.peak_bytes == 1
                assert limit.locked() and not run._task.done()
            else:
                await asyncio.sleep(0)
            assert run.depth == run.current_bytes == 0
            with pytest.raises(error_type) as caught:
                await run.deliver(out.append)
            assert caught.value is error
            assert not await run.deliver(out.append)
            assert not out
        finally:
            release.set()
    assert not limit.locked()
    assert run._task.cancelled() == (error_type is asyncio.CancelledError)


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["abort", "aclose"])
async def test_requested_cancellation_is_quiet(stop):
    plan = InteractivePlan(prepare, stream, capacity=1, max_concurrency=1, size_of=lambda _: 1)
    limit = plan._limit()
    run = plan.start(3, allow)
    await asyncio.sleep(0)
    assert run.blocked == 1 and limit.locked()
    if stop == "abort":
        run.abort()
    await run.aclose()
    assert not await run.deliver(unexpected)
    assert run.depth == run.current_bytes == 0
    assert run._task.cancelled() and not limit.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timeout", "failure", "cleanup"),
    [
        (None, None, TimeoutError("source")),
        (5.0, None, TimeoutError("source")),
        (0.01, None, None),
        (5.0, LookupError("stream"), TimeoutError("source")),
        (5.0, LookupError("stream"), ValueError("cleanup")),
    ],
)
async def test_close_deadline_and_failure_priority(timeout, failure, cleanup):
    class Source:
        def __aiter__(self):
            return self

        async def __anext__(self):
            if failure is not None:
                raise failure
            raise StopAsyncIteration

        async def aclose(self):
            if cleanup is not None:
                raise cleanup
            await asyncio.Event().wait()

    plan = InteractivePlan(prepare, lambda *_: Source(), close_timeout=timeout, max_concurrency=1)
    limit = plan._limit()
    async with asyncio.timeout(2), plan.start(None, allow) as run:
        expected = failure if failure is not None else cleanup
        if expected is not None:
            with pytest.raises(type(expected)) as caught:
                await run.deliver(unexpected)
            assert caught.value is expected
        assert not await run.deliver(unexpected)
    assert run.close_timed_out is (cleanup is None)
    assert run.depth == run.current_bytes == 0
    assert not limit.locked()


@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("cancel_close", [False, True])
def test_exit_survives_cleanup_without_reader(kind, cancel_close):
    signal = kind()
    loop = asyncio.new_event_loop()

    class Source:
        sent = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.sent:
                raise signal
            self.sent = True
            return 1

        async def aclose(self):
            await asyncio.sleep(0)
            if cancel_close:
                raise asyncio.CancelledError

    async def start():
        plan = InteractivePlan(prepare, lambda *_: Source(), size_of=lambda _: 1, max_concurrency=1)
        limit = plan._limit()
        run = plan.start(None, allow)
        await asyncio.sleep(0)
        assert limit.locked()
        await run.aclose()
        return run, limit

    task = loop.create_task(start())
    try:
        with pytest.raises(kind) as caught:
            loop.run_until_complete(task)
        assert caught.value is signal
        run, limit = loop.run_until_complete(task)
        assert run._task.exception() is signal
        assert run.peak == run.peak_bytes == 1
        assert run.depth == run.current_bytes == 0
        assert not limit.locked()
        assert not asyncio.all_tasks(loop)
    finally:
        loop.close()
