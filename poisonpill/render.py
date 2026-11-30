"""Figures drawn from real simulation output (nothing is hand-placed)."""
from __future__ import annotations

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker
from matplotlib.lines import Line2D

from .experiments import closed_form, regimes, theory
from .model import Params, simulate

SURFACE, INK, INK2, GRID = "#ffffff", "#191919", "#666666", "#e7e7e7"
CRIT, SERIOUS, GOOD, BLUE = "#dc3c3d", "#f18a59", "#0aac23", "#257de0"
plt.rcParams["font.family"] = ["Inter", "DejaVu Sans"]


def _style(ax):
    ax.set_facecolor(SURFACE)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#c2c2c2")
    ax.tick_params(colors=INK2, labelsize=9)


def anatomy(path: str):
    """One failed batch of ten, from the real event log: naive handler above, partial reporting below."""
    fig, axes = plt.subplots(2, 1, figsize=(10.4, 7.2), dpi=140, sharex=True)
    fig.patch.set_facecolor(SURFACE)
    ids = list(range(50, 60))
    for ax, strat, title in ((axes[0], "batch_fail", "Default: the function throws, so the whole batch stays in the queue"),
                             (axes[1], "partial", "ReportBatchItemFailures: only the failed message stays")):
        r = simulate(Params(n=100, arrivals=[0.0] * 100, poison_ids={55}, workers=1, batch=10,
                            strategy=strat, order="fifo"))
        recv = {i: [t for t, k, pl in r.log if k == "receive" and i in pl] for i in ids}
        _style(ax)
        for row, i in enumerate(ids):
            m = r.msgs[i]
            colour = CRIT if m.poison else (SERIOUS if m.state == "dlq" else GOOD)
            ax.plot([recv[i][0], m.t_done], [row, row], color=colour, lw=2, alpha=.35, solid_capstyle="round", zorder=1)
            ax.scatter(recv[i], [row] * len(recv[i]), s=46, color=colour, edgecolor=SURFACE, linewidth=1.5, zorder=3)
            ax.text(m.t_done + 1.2, row, "✓ deleted" if m.state == "deleted" else "× dead-lettered",
                    va="center", fontsize=8.8, color=colour, fontweight="bold" if m.poison else "normal")
        ax.set_yticks(range(len(ids)))
        ax.set_yticklabels([f"message {i}" + ("  (poison)" if r.msgs[i].poison else "") for i in ids], fontsize=8.8)
        for tick, i in zip(ax.get_yticklabels(), ids):
            tick.set_color(CRIT if r.msgs[i].poison else INK2)
        ax.invert_yaxis()
        ax.grid(axis="x", color=GRID, lw=.8); ax.set_axisbelow(True)
        n_h = sum(1 for i in ids if i != 55 and r.msgs[i].state == "dlq")
        ax.set_title(f"{title}   ·   {n_h} of 9 healthy neighbours dead-lettered", loc="left", fontsize=10.8,
                     fontweight="bold", color=INK, pad=8)
        ax.set_xlim(0, 118)
    axes[1].set_xlabel("seconds since the start of the run   (one worker, batch of 10, visibility timeout 30 s, maxReceiveCount 3)", fontsize=9.2, color=INK2)
    fig.legend(handles=[Line2D([], [], marker="o", ls="", color=c, label=l, markersize=7)
                        for c, l in ((CRIT, "poison message"), (SERIOUS, "healthy, dead-lettered"), (GOOD, "healthy, processed"))] +
                       [Line2D([], [], marker="o", ls="", color=INK2, label="each dot = one receive", markersize=5)],
               loc="lower center", ncol=4, frameon=False, fontsize=9.4, labelcolor=INK, bbox_to_anchor=(0.5, 0.0))
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    fig.savefig(path, facecolor=SURFACE); plt.close(fig)


def theory_chart(path: str):
    pts = theory()
    shades = {5: "#7fb2ea", 10: "#4f90dc", 25: "#2468b8", 50: "#12427d"}
    fig, ax = plt.subplots(figsize=(10.0, 5.6), dpi=140)
    fig.patch.set_facecolor(SURFACE); _style(ax)
    xs = [x / 1000 for x in range(1, 51)]
    for b, col in shades.items():
        ax.plot([x * 100 for x in xs], [closed_form(b, x) for x in xs], color=col, lw=2, zorder=2)
        sim = [(p * 100, s) for bb, p, s, _ in pts if bb == b]
        ax.scatter([a for a, _ in sim], [s for _, s in sim], s=54, color=col, edgecolor=SURFACE, linewidth=1.8, zorder=4)
        ax.annotate(f"batch size {b}", (5.0, closed_form(b, 0.05)), xytext=(8, -3 if b != 50 else 4), textcoords="offset points",
                    fontsize=9.6, color=INK, va="center")
    ax.axhline(0, color=GOOD, lw=2, zorder=2)
    ax.annotate("batch size 1, or ReportBatchItemFailures: always 0", (3.1, 0), xytext=(0, 9), textcoords="offset points", fontsize=9.4, color=GOOD)
    ax.set_xlim(0, 6.6); ax.set_ylim(-3, 100)
    ax.set_xlabel("share of messages that are poison, %", fontsize=9.6, color=INK2)
    ax.set_ylabel("healthy messages dead-lettered, %", fontsize=9.6, color=INK2)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{int(v)}"))
    ax.grid(axis="y", color=GRID, lw=.8); ax.set_axisbelow(True)
    ax.set_title("One formula predicts the damage: 1 − (1 − p)^(B − 1).  Lines are the formula, dots are simulations",
                 loc="left", fontsize=11.2, fontweight="bold", color=INK, pad=10)
    fig.tight_layout(); fig.savefig(path, facecolor=SURFACE); plt.close(fig)


def regime_chart(path: str):
    data = regimes()
    names = []
    for n, _, _ in data:
        if n not in names:
            names.append(n)
    strat_col = {"batch_fail": "#8a5cd6", "batch_fail_idem": "#12a594", "partial": BLUE}
    label = {"batch_fail": "default", "batch_fail_idem": "default + idempotent consumer", "partial": "ReportBatchItemFailures"}
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 4.9), dpi=140, gridspec_kw={"width_ratios": [1.15, 1]})
    fig.patch.set_facecolor(SURFACE)
    for ax, key, title, fmt in ((axes[0], "healthy_dlq_pct", "Healthy messages sent to the DLQ, %", "{:.1f}"),
                                (axes[1], "invocations_per_1k", "Lambda invocations per 1,000 messages (cost)", "{:,.0f}")):
        _style(ax)
        w = 0.26
        for si, strat in enumerate(("batch_fail", "batch_fail_idem", "partial")):
            for ni, n in enumerate(names):
                v = next(r[key] for nn, ss, r in data if nn == n and ss == strat)
                x = ni + (si - 1) * (w + 0.02)
                ax.bar(x, v, width=w, color=strat_col[strat], zorder=3,
                       linewidth=0, label=label[strat] if ni == 0 else None)
                ax.text(x, v + (0.15 if key == "healthy_dlq_pct" else 18), fmt.format(v), ha="center", va="bottom", fontsize=8.2, color=INK)
        ax.set_xticks(range(len(names)))
        ax.set_xticklabels([n.replace(", ", ",\n") for n in names], fontsize=8.8)
        ax.grid(axis="y", color=GRID, lw=.8); ax.set_axisbelow(True)
        ax.set_title(title, loc="left", fontsize=10.6, fontweight="bold", color=INK, pad=8)
    axes[0].legend(frameon=False, fontsize=8.8, loc="upper left", labelcolor=INK)
    fig.tight_layout(); fig.savefig(path, facecolor=SURFACE); plt.close(fig)
