from __future__ import annotations

import pytest

from sage.foundation import BaseCoMapFunction
from sage.runtime import LocalEnvironment
from sage.runtime.local_backend import get_local_runtime_backend
from sage.runtime.pipeline_compiler import PipelineCompiler


def _submit(env: LocalEnvironment, *, linear: bool = False) -> None:
    compiled = PipelineCompiler().compile(env.pipeline, get_local_runtime_backend())
    assert compiled._can_execute_linear_actor_batch() is linear
    compiled.submit(autostop=True)


@pytest.mark.parametrize("after_map", [False, True])
def test_batch_fork_delivers_every_item_to_both_sinks(after_map: bool) -> None:
    env = LocalEnvironment("batch-fork")
    seen_a, seen_b = [], []
    stream = env.from_batch([1, 2])
    if after_map:
        stream = stream.map(lambda item: item)
    stream.sink(seen_a.append)
    stream.sink(seen_b.append)

    _submit(env)

    assert seen_a == [1, 2]
    assert seen_b == [1, 2]


def test_batch_three_way_fork() -> None:
    env = LocalEnvironment("batch-three-way-fork")
    seen = [[], [], []]
    stream = env.from_batch([1, 2]).map(lambda item: item * 2)
    for values in seen:
        stream.sink(values.append)

    _submit(env)

    assert seen == [[2, 4], [2, 4], [2, 4]]


def test_batch_nested_fork() -> None:
    env = LocalEnvironment("batch-nested-fork")
    seen_c, seen_d, seen_e = [], [], []
    stream = env.from_batch([1, 2])
    branch_b = stream.map(lambda item: item + 10)
    stream.sink(seen_c.append)
    branch_b.sink(seen_d.append)
    branch_b.map(lambda item: item * 2).sink(seen_e.append)

    _submit(env)

    assert seen_c == [1, 2]
    assert seen_d == [11, 12]
    assert seen_e == [22, 24]


def test_batch_short_sink_does_not_discard_long_branch() -> None:
    env = LocalEnvironment("batch-unequal-depth")
    short, long = [], []
    stream = env.from_batch([1, 2, 3])
    stream.sink(short.append)
    stream.map(lambda item: item * 10).filter(lambda item: item > 10).sink(long.append)

    _submit(env)

    assert short == [1, 2, 3]
    assert long == [20, 30]


@pytest.mark.parametrize("empty_flatmap", [False, True])
def test_empty_branch_does_not_starve_sibling(empty_flatmap: bool) -> None:
    env = LocalEnvironment("batch-empty-branch")
    empty, sibling = [], []
    stream = env.from_batch([1, 2])
    if empty_flatmap:
        stream.flatmap(lambda item: []).sink(empty.append)
    else:
        stream.filter(lambda item: False).sink(empty.append)
    stream.sink(sibling.append)

    _submit(env)

    assert empty == []
    assert sibling == [1, 2]


@pytest.mark.parametrize("items", [[], [1, 2, 3]])
def test_strict_linear_batch_keeps_actor_fast_path(items: list[int]) -> None:
    env = LocalEnvironment("batch-linear")
    seen = []
    (
        env.from_batch(items)
        .map(lambda item: item * 2)
        .filter(lambda item: item > 2)
        .flatmap(lambda item: [item, item + 1])
        .sink(seen.append)
    )

    _submit(env, linear=True)

    assert seen == [value for item in items if item * 2 > 2 for value in (item * 2, item * 2 + 1)]


def test_non_topological_pipeline_order_uses_graph_edges() -> None:
    env = LocalEnvironment("batch-reordered")
    seen = []
    env.from_batch([1, 2]).map(lambda item: item + 1).map(lambda item: item * 10).sink(seen.append)
    env.pipeline[1], env.pipeline[2] = env.pipeline[2], env.pipeline[1]

    _submit(env)

    assert seen == [20, 30]


class _FeedbackMerge(BaseCoMapFunction):
    def map0(self, item: int) -> int:
        return item

    def map1(self, item: int) -> int:
        return item


def test_filled_future_feedback_and_terminal_fork_drain() -> None:
    env = LocalEnvironment("batch-feedback-fork")
    seen = []
    future = env.from_future("feedback")
    merged = env.from_batch([0]).connect(future).comap(_FeedbackMerge)
    merged.sink(seen.append)
    merged.filter(lambda item: item < 3).map(lambda item: item + 1).fill_future(future)

    _submit(env)

    assert seen == [0, 1, 2, 3]
