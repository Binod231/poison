"""Experiments behind the post. Each function returns plain data; the CLI prints Markdown tables.

  python -m poisonpill.experiments regimes     strategies x load regimes
  python -m poisonpill.experiments theory      simulation against the closed form
  python -m poisonpill.experiments knobs       hand-out order, maxReceiveCount, visibility timeout
"""
from __future__ import annotations

import statistics as st
import sys
from dataclasses import replace

from .model import Params, simulate

SEEDS = (1, 2, 3, 4, 5)


def closed_form(batch: int, p: float) -> float:
    """Share of healthy messages dead-lettered when a failed batch returns together and re-forms
    identically until maxReceiveCount is used up: a healthy message dies iff one of its B-1
    batch-mates is poison."""
    return 100.0 * (1.0 - (1.0 - p) ** (batch - 1))


def mean_summary(base: Params, seeds=SEEDS) -> dict:
    rows = [simulate(replace(base, seed=s)).summary() for s in seeds]
    return {k: st.mean(r[k] for r in rows) for k in rows[0]}


REGIMES = [
    ("idle, no batching window", dict(rate=30.0, window=0.0)),
    ("busy, no batching window", dict(rate=100.0, window=0.0)),
    ("idle, 2 s batching window", dict(rate=30.0, window=2.0)),
]
LABEL = {"batch_fail": "default (whole batch fails)", "batch_fail_idem": "default + idempotent consumer",
         "partial": "ReportBatchItemFailures"}


def regimes(n=5000):
    out = []
    for name, kw in REGIMES:
        for strat in ("batch_fail", "batch_fail_idem", "partial"):
            out.append((name, strat, mean_summary(Params(n=n, strategy=strat, order="fifo", **kw))))
    return out


def theory(n=20000, seeds=tuple(range(1, 9))):
    pts = []
    for b in (1, 5, 10, 25, 50):
        for p in (0.001, 0.005, 0.01, 0.02, 0.05):
            sim = mean_summary(Params(n=n, rate=100.0, window=2.0, batch=b, poison_rate=p,
                                      strategy="batch_fail", order="fifo"), seeds)["healthy_dlq_pct"]
            pts.append((b, p, sim, closed_form(b, p)))
    return pts


def knobs(n=5000):
    rows = []
    base = Params(n=n, rate=30.0, window=2.0, strategy="batch_fail")
    for order in ("fifo", "shuffle", "fifo_back3"):
        for mr in (3, 5, 10):
            rows.append(("order/maxReceive", f"{order}, maxReceiveCount={mr}", mean_summary(replace(base, order=order, max_receive=mr))))
    for v in (5.0, 30.0, 120.0):
        rows.append(("visibility", f"visibility timeout {v:g} s", mean_summary(replace(base, visibility=v))))
    return rows


def md_regimes():
    print("| Load regime | Handler | Healthy messages in DLQ | Healthy messages retried | Extra side effects per 1,000 | p99 time to resolution | Invocations per 1,000 |")
    print("|---|---|---|---|---|---|---|")
    for name, strat, r in regimes():
        print(f"| {name} | {LABEL[strat]} | {r['healthy_dlq_pct']:.2f}% | {r['retried_pct']:.2f}% | {r['extra_effects_per_1k']:.1f} | {r['p99_s']:.1f} s | {r['invocations_per_1k']:.0f} |")


def md_theory():
    print("| Batch size | Poison rate | Simulated | Closed form 1-(1-p)^(B-1) | Difference |")
    print("|---|---|---|---|---|")
    for b, p, sim, cf in theory():
        print(f"| {b} | {p*100:g}% | {sim:.2f}% | {cf:.2f}% | {sim-cf:+.2f} |")


def md_knobs():
    print("| Setting | Healthy messages in DLQ | Healthy messages retried | Extra side effects per 1,000 | p99 time to resolution |")
    print("|---|---|---|---|---|")
    for _, label, r in knobs():
        print(f"| {label} | {r['healthy_dlq_pct']:.2f}% | {r['retried_pct']:.2f}% | {r['extra_effects_per_1k']:.1f} | {r['p99_s']:.0f} s |")


if __name__ == "__main__":
    {"regimes": md_regimes, "theory": md_theory, "knobs": md_knobs}[sys.argv[1]]()
