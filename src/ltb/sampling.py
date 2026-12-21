"""Python mirror of the collector's tail-sampling policy (principle P5).

A trace is kept when any keep-policy matches. The healthy baseline is decided
from the trace ID, so the decision is deterministic and reproducible.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class TraceSummary:
    trace_id: str
    error: bool = False
    duration_s: float = 0.0
    groundedness: float = 1.0
    lag_snapshots: int = 0
    flagged: bool = False
    policy_hit: bool = False
    manifest_digest: str = ""


@dataclass
class TailPolicy:
    p95_s: float = 3.0
    min_groundedness: float = 0.6
    use_errors: bool = True
    use_latency: bool = True
    use_groundedness: bool = True
    use_staleness: bool = True
    baseline: float = 0.02
    watchlist: set[str] = field(default_factory=set)

    def reasons(self, t: TraceSummary) -> list[str]:
        r = []
        if self.use_errors and t.error:
            r.append("errors")
        if self.use_latency and t.duration_s >= self.p95_s:
            r.append("slow-p95")
        if self.use_groundedness and t.groundedness < self.min_groundedness:
            r.append("ungrounded")
        if self.use_staleness and t.lag_snapshots >= 1:
            r.append("stale-input")
        if t.flagged:
            r.append("user-flagged")
        if t.policy_hit:
            r.append("policy-hit")
        if t.manifest_digest and t.manifest_digest in self.watchlist:
            r.append("manifest-watchlist")
        if not r and self.baseline > 0 and int(t.trace_id[-8:], 16) / 0xFFFFFFFF < self.baseline:
            r.append("healthy-baseline")
        return r

    def keep(self, t: TraceSummary) -> bool:
        return bool(self.reasons(t))
