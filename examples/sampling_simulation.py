"""Compare head and tail sampling on 200,000 synthetic RAG requests in one day.

Traffic: 0.4% errors, lognormal latency, 3% low-groundedness answers, and a
stale index that serves part of the traffic during a six-hour window. Each
strategy is scored on storage and on how much of the bad traffic it keeps.
The numbers are synthetic; the shape of the result is the point.
"""

from __future__ import annotations

import json

import numpy as np

from ltb.sampling import TailPolicy, TraceSummary

N, SEED = 200_000, 7


def simulate(n: int = N, seed: int = SEED) -> dict:
    rng = np.random.default_rng(seed)
    t = rng.uniform(0, 24, n)                                   # hour of day
    error = rng.random(n) < 0.004
    latency = rng.lognormal(mean=np.log(1.2), sigma=0.55, size=n)
    ungrounded = rng.random(n) < 0.03
    window = (t >= 8) & (t < 14)                                # six-hour incident window
    stale = window & (rng.random(n) < 0.24)                     # replica serves ~24% inside it
    g = np.where(ungrounded, rng.uniform(0.1, 0.59, n), rng.uniform(0.8, 1.0, n))
    ids = ["".join(f"{w:08x}" for w in row) for row in rng.integers(0, 2**32, (n, 4), dtype=np.uint64)]
    p95 = float(np.quantile(latency, 0.95))
    bad = error | ungrounded | stale

    def head(rate: float) -> np.ndarray:
        return np.array([int(i[:8], 16) / 0xFFFFFFFF < rate for i in ids])

    def tail(**kw) -> np.ndarray:
        pol = TailPolicy(p95_s=p95, **kw)
        return np.array([pol.keep(TraceSummary(trace_id=ids[k], error=bool(error[k]),
                                                duration_s=float(latency[k]), groundedness=float(g[k]),
                                                lag_snapshots=int(stale[k]))) for k in range(n)])

    strategies = {
        "Head sampling 5%": head(0.05),
        "Head sampling 1%": head(0.01),
        "Tail: errors + p95 latency only": tail(use_groundedness=False, use_staleness=False, baseline=0),
        "Tail: + groundedness + 2% baseline": tail(use_staleness=False),
        "Tail: + stale-input signal (this design)": tail(),
    }
    pct = lambda a, b: round(100 * a.sum() / max(1, b.sum()), 1)
    table = {name: {"stored": pct(k, np.ones(n, bool)), "bad_kept": pct(k & bad, bad),
                    "stale_kept": pct(k & stale, stale)} for name, k in strategies.items()}
    return {"requests": n, "p95_s": round(p95, 2), "bad_share": round(100 * bad.mean(), 1),
            "stale_share": round(100 * stale.mean(), 1), "table": table}


if __name__ == "__main__":
    res = simulate()
    print(f"requests {res['requests']:,}  p95 {res['p95_s']} s  bad {res['bad_share']}%  "
          f"stale {res['stale_share']}%\n")
    print(f"{'Strategy':44s} {'stored':>8s} {'bad kept':>9s} {'stale kept':>11s}")
    for name, r in res["table"].items():
        print(f"{name:44s} {r['stored']:7.1f}% {r['bad_kept']:8.1f}% {r['stale_kept']:10.1f}%")
    print("\n" + json.dumps(res["table"]))
