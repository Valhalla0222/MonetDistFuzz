"""Generate publication-quality 300 DPI comparison charts from MonetDistFuzz experiment JSONs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

# Configure fonts with clean fallback (supports Chinese & English labels cleanly)
plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
CHARTS = RESULTS / "charts"
CHARTS.mkdir(parents=True, exist_ok=True)

COLORS = {
    "baseline": "#7F8C8D",
    "ablation": "#2E86C1",
    "guided": "#E74C3C",
    "accent": "#27AE60",
    "gold": "#F39C12",
}


def load_json(name: str) -> Dict:
    p = RESULTS / name
    if not p.exists():
        raise FileNotFoundError(f"Missing result file: {p}")
    return json.loads(p.read_text(encoding="utf-8"))


def plot_coverage_over_time(base: Dict, abl: Dict, guid: Dict) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=300)

    series = [
        ("Baseline (Standard SQLsmith)", base["timeseries"], COLORS["baseline"], "o--"),
        ("Ablation (Dist-Random)", abl["timeseries"], COLORS["ablation"], "s-."),
        ("MonetDistFuzz (Guided)", guid["timeseries"], COLORS["guided"], "D-"),
    ]

    # Left: Global Line Coverage
    ax = axes[0]
    for label, ts, col, style in series:
        xs = [0] + [p["elapsed_s"] for p in ts]
        ys = [0.0] + [p["line_pct"] for p in ts]
        ax.plot(xs, ys, style, color=col, linewidth=2.3, markersize=6, label=label)
        ax.annotate(
            f"{ys[-1]:.2f}%",
            xy=(xs[-1], ys[-1]),
            xytext=(-28, 8 if label.startswith("Monet") else -15),
            textcoords="offset points",
            fontsize=9,
            fontweight="bold",
            color=col,
        )
    ax.set_title("Global Source-Level Line Coverage over Time", fontsize=12, fontweight="bold")
    ax.set_xlabel("Fuzzing Time (seconds)", fontsize=10.5)
    ax.set_ylabel("Line Coverage (%)", fontsize=10.5)
    ax.set_ylim(-1.0, max(p["line_pct"] for _, ts, _, _ in series for p in ts) * 1.15)
    ax.grid(True, linestyle=":", alpha=0.6)
    ax.legend(loc="lower right", frameon=True)

    # Right: Distributed Subsystem Line Coverage
    ax = axes[1]
    for label, ts, col, style in series:
        xs = [0] + [p["elapsed_s"] for p in ts]
        ys = [0.0] + [p["distributed_line_pct"] for p in ts]
        ax.plot(xs, ys, style, color=col, linewidth=2.3, markersize=6, label=label)
        ax.annotate(
            f"{ys[-1]:.2f}%",
            xy=(xs[-1], ys[-1]),
            xytext=(-28, 8 if label.startswith("Monet") else -15),
            textcoords="offset points",
            fontsize=9,
            fontweight="bold",
            color=col,
        )
    ax.set_title("Distributed Remote/Merge/Mitosis Coverage over Time", fontsize=12, fontweight="bold")
    ax.set_xlabel("Fuzzing Time (seconds)", fontsize=10.5)
    ax.set_ylabel("Distributed Code Line Coverage (%)", fontsize=10.5)
    ax.set_ylim(-1.0, max(p["distributed_line_pct"] for _, ts, _, _ in series for p in ts) * 1.15)
    ax.grid(True, linestyle=":", alpha=0.6)
    ax.legend(loc="lower right", frameon=True)

    fig.suptitle("MonetDB Fuzzing Coverage Progression (Unified GCC gcov Denominator)", fontsize=13.5, fontweight="bold", y=1.01)
    fig.tight_layout()
    fig.savefig(CHARTS / "coverage_over_time.png", bbox_inches="tight", dpi=300)
    plt.close(fig)


def plot_subsystem_breakdown(base: Dict, abl: Dict, guid: Dict) -> None:
    target_subs = [
        "sql/server",
        "sql/backends/monet5",
        "sql/storage",
        "sql/common",
        "monetdb5/optimizer",
        "monetdb5/mal",
        "monetdb5/modules",
        "gdk",
    ]
    b_sub = base["final_coverage"]["subsystems"]
    a_sub = abl["final_coverage"]["subsystems"]
    g_sub = guid["final_coverage"]["subsystems"]

    present = [s for s in target_subs if s in g_sub]
    b_vals = [b_sub.get(s, {}).get("line_pct", 0.0) for s in present]
    a_vals = [a_sub.get(s, {}).get("line_pct", 0.0) for s in present]
    g_vals = [g_sub.get(s, {}).get("line_pct", 0.0) for s in present]

    x = np.arange(len(present))
    w = 0.26

    fig, ax = plt.subplots(figsize=(12.5, 5.6), dpi=300)
    r1 = ax.bar(x - w, b_vals, w, label="Baseline (SQLsmith)", color=COLORS["baseline"])
    r2 = ax.bar(x, a_vals, w, label="Ablation (Dist-Random)", color=COLORS["ablation"])
    r3 = ax.bar(x + w, g_vals, w, label="MonetDistFuzz (Guided)", color=COLORS["guided"])

    for bars in (r1, r2, r3):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.8,
            )

    ax.set_xticks(x)
    ax.set_xticklabels(present, rotation=18, ha="right", fontsize=10)
    ax.set_ylabel("Line Coverage (%)", fontsize=11)
    ax.set_title("Per-Subsystem Line Coverage Comparison Across MonetDB Architecture", fontsize=13, fontweight="bold")
    ax.set_ylim(0, max(g_vals + a_vals + b_vals + [10]) * 1.18)
    ax.grid(axis="y", linestyle=":", alpha=0.6)
    ax.legend(frameon=True)
    fig.tight_layout()
    fig.savefig(CHARTS / "subsystem_coverage_comparison.png", bbox_inches="tight", dpi=300)
    plt.close(fig)


def plot_overall_metrics(base: Dict, abl: Dict, guid: Dict) -> None:
    metrics = [
        ("Global Line %", "line_pct"),
        ("Global Branch %", "branch_pct"),
        ("Function %", "func_pct"),
        ("Distributed Line %", "distributed_line_pct"),
        ("Distributed Branch %", "distributed_branch_pct"),
    ]
    labels = [m[0] for m in metrics]
    b_vals = [base["final_coverage"][m[1]] for m in metrics]
    a_vals = [abl["final_coverage"][m[1]] for m in metrics]
    g_vals = [guid["final_coverage"][m[1]] for m in metrics]

    x = np.arange(len(labels))
    w = 0.25

    fig, ax = plt.subplots(figsize=(11.5, 5.2), dpi=300)
    r1 = ax.bar(x - w, b_vals, w, label="Baseline (SQLsmith)", color=COLORS["baseline"])
    r2 = ax.bar(x, a_vals, w, label="Ablation (Dist-Random)", color=COLORS["ablation"])
    r3 = ax.bar(x + w, g_vals, w, label="MonetDistFuzz (Guided)", color=COLORS["guided"])

    for bars in (r1, r2, r3):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.2f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
            )

    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=10.5)
    ax.set_ylabel("Coverage (%)", fontsize=11)
    ax.set_title("Multi-Dimensional Coverage Metrics: Baseline vs Ablation vs MonetDistFuzz", fontsize=13, fontweight="bold")
    ax.set_ylim(0, max(g_vals + a_vals + b_vals + [10]) * 1.18)
    ax.grid(axis="y", linestyle=":", alpha=0.6)
    ax.legend(frameon=True)
    fig.tight_layout()
    fig.savefig(CHARTS / "overall_metrics_comparison.png", bbox_inches="tight", dpi=300)
    plt.close(fig)


def plot_ucb1_arms(guid: Dict) -> None:
    arms = sorted(guid.get("arms", []), key=lambda a: a["pulls"], reverse=True)
    if not arms:
        return
    names = [a["name"] for a in arms]
    pulls = [a["pulls"] for a in arms]
    rewards = [a["mean_reward"] for a in arms]
    plans = [a["plan_discoveries"] for a in arms]

    y = np.arange(len(names))
    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.8), dpi=300, sharey=True)

    axes[0].barh(y, pulls, color=COLORS["ablation"], alpha=0.9)
    axes[0].invert_yaxis()
    axes[0].set_xlabel("Total UCB1 Arm Pulls", fontsize=10.5)
    axes[0].set_title("Adaptive UCB1 Arm Selection Budget", fontsize=12, fontweight="bold")
    axes[0].grid(axis="x", linestyle=":", alpha=0.6)
    for i, v in enumerate(pulls):
        axes[0].text(v + max(pulls) * 0.015, i, str(v), va="center", fontsize=8.5)

    axes[1].barh(y - 0.18, rewards, height=0.35, color=COLORS["guided"], label="Mean Reward")
    axes[1].barh(y + 0.18, [p * 0.1 for p in plans], height=0.35, color=COLORS["accent"], label="New PLAN Sigs (x0.1)")
    axes[1].set_xlabel("Score / Scaled Plan Discoveries", fontsize=10.5)
    axes[1].set_title("Per-Arm Reward & Relational PLAN Novelty", fontsize=12, fontweight="bold")
    axes[1].grid(axis="x", linestyle=":", alpha=0.6)
    axes[1].legend(loc="lower right", frameon=True)

    axes[0].set_yticks(y)
    axes[0].set_yticklabels(names, fontsize=9.5)
    fig.suptitle("MonetDistFuzz UCB1 Feedback Scheduler Diagnostics", fontsize=13.5, fontweight="bold", y=1.01)
    fig.tight_layout()
    fig.savefig(CHARTS / "ucb1_arm_diagnostics.png", bbox_inches="tight", dpi=300)
    plt.close(fig)


def main() -> None:
    base = load_json("baseline_sqlsmith_results.json")
    abl = load_json("ablation_random_results.json")
    guid = load_json("guided_results.json")
    plot_coverage_over_time(base, abl, guid)
    plot_subsystem_breakdown(base, abl, guid)
    plot_overall_metrics(base, abl, guid)
    plot_ucb1_arms(guid)
    print(f"[+] Generated 4 charts in {CHARTS}")


if __name__ == "__main__":
    main()
