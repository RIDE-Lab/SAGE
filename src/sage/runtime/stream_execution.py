"""Shared streaming startup and per-graph source completion accounting."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .pipeline_compiler import CompiledActorGraph, _StreamingFlowHandle


def start_streaming(graph: CompiledActorGraph) -> _StreamingFlowHandle:
    from .pipeline_compiler import _StreamingFlowHandle

    stop_event = getattr(graph, "_stop_event", None)
    if stop_event is None:
        stop_event = threading.Event()
    prepare = getattr(graph, "_prepare_execution_handle", None)
    handle = (
        prepare(False) if prepare is not None else _StreamingFlowHandle([], stop_event=stop_event)
    )
    instances = graph._build_instances()
    lock = threading.Lock()
    # The startup sentinel prevents early sources from closing a graph while
    # more threads are being started, including cancellation during startup.
    remaining = 1

    def finish() -> None:
        nonlocal remaining
        with lock:
            remaining -= 1
            last = remaining == 0
        if last:
            graph._finalize_functions(instances)

    def run(transformation: Any) -> None:
        try:
            graph._run_source_thread(transformation, instances, stop_event)
        finally:
            finish()

    try:
        for transformation in graph.source_transformations:
            if stop_event.is_set():
                break
            thread = threading.Thread(
                target=run,
                args=(transformation,),
                daemon=True,
                name=f"sage-source-{transformation.basename}",
            )
            with lock:
                remaining += 1
            handle._threads.append(thread)
            try:
                thread.start()
            except BaseException:
                handle._threads.remove(thread)
                finish()
                raise
    finally:
        finish()
    return handle
