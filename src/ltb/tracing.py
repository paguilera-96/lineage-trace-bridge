"""Minimal recording tracer with the OpenTelemetry API's shape.

The demo and tests run with no collector and no SDK. In production, pass a
real tracer from `opentelemetry.trace.get_tracer(...)`; the serving code only
uses `start_as_current_span`, `set_attribute(s)` and `set_status`.
"""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any


@dataclass
class RecordedSpan:
    name: str
    trace_id: str
    span_id: str
    parent_id: str | None
    kind: str = "INTERNAL"
    attributes: dict[str, Any] = field(default_factory=dict)
    status: str = "UNSET"

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value

    def set_attributes(self, attrs: dict[str, Any]) -> None:
        self.attributes.update(attrs)

    def set_status(self, status: str) -> None:
        self.status = status


class RecordingTracer:
    def __init__(self) -> None:
        self.spans: list[RecordedSpan] = []
        self._stack: list[RecordedSpan] = []

    @contextmanager
    def start_as_current_span(self, name: str, kind: str = "INTERNAL") -> Iterator[RecordedSpan]:
        parent = self._stack[-1] if self._stack else None
        span = RecordedSpan(name=name, kind=kind,
                            trace_id=parent.trace_id if parent else secrets.token_hex(16),
                            span_id=secrets.token_hex(8),
                            parent_id=parent.span_id if parent else None)
        self._stack.append(span)
        try:
            yield span
        except Exception:
            span.set_status("ERROR")
            raise
        finally:
            self._stack.pop()
            self.spans.append(span)

    def trace(self, trace_id: str) -> list[RecordedSpan]:
        return [s for s in self.spans if s.trace_id == trace_id]
