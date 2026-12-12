"""Cancellation at actor entry, including after a replica lock wait."""

from __future__ import annotations

from contextvars import ContextVar
from threading import Event
from typing import Any

_current_stop_event: ContextVar[Event | None] = ContextVar("local_stop_event", default=None)


def is_current_local_call(stop_event: Event) -> bool:
    return _current_stop_event.get() is stop_event


class CancellableActor:
    def __init__(self, target: Any, stop_event: Event) -> None:
        self._target = target
        self._stop_event = stop_event

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._target, name)
        if not callable(attribute):
            return attribute

        def call(*args: Any, **kwargs: Any) -> Any:
            if self._stop_event.is_set():
                return None
            token = _current_stop_event.set(self._stop_event)
            try:
                return attribute(*args, **kwargs)
            finally:
                _current_stop_event.reset(token)

        return call
