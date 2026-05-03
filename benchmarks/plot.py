import csv
import json
import os
from pathlib import Path
from statistics import mean, median

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent
OUT = ROOT
OUT.mkdir(exist_ok=True)


def read_csv(name):
    with open(ROOT / name, newline="") as fp:
        return list(csv.DictReader(fp))


def chart_throughput(rows):
    strategies = ["range", "hash_mod_n", "consistent_hashing"]
    write = [float(next(r for r in rows if r["strategy"] == s and r["label"] == "write_heavy")["opsPerSec"]) for s in strategies]
    read = [float(next(r for r in rows if r["strategy"] == s and r["label"] == "read_heavy")["opsPerSec"]) for s in strategies]

    x = range(len(strategies))
    width = 0.35
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.bar([i - width / 2 for i in x], write, width, label="write-heavy (putRatio=0.8)")
    ax.bar([i + width / 2 for i in x], read, width, label="read-heavy (putRatio=0.2)")
    ax.set_xticks(list(x))
    ax.set_xticklabels(strategies)
    ax.set_ylabel("Throughput (ops/sec)")
    ax.set_title("Throughput by strategy & workload (5 nodes, 10000 ops, 16 threads)")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    fig.tight_layout()
    fig.savefig(OUT / "chart_throughput.png", dpi=120)
    plt.close(fig)


def chart_p95(rows):
    strategies = ["range", "hash_mod_n", "consistent_hashing"]
    write = [float(next(r for r in rows if r["strategy"] == s and r["label"] == "write_heavy")["p95Ms"]) for s in strategies]
    read = [float(next(r for r in rows if r["strategy"] == s and r["label"] == "read_heavy")["p95Ms"]) for s in strategies]

    x = range(len(strategies))
    width = 0.35
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.bar([i - width / 2 for i in x], write, width, label="write-heavy")
    ax.bar([i + width / 2 for i in x], read, width, label="read-heavy")
    ax.set_xticks(list(x))
    ax.set_xticklabels(strategies)
    ax.set_ylabel("Latency p95 (ms)")
    ax.set_title("Latency p95 by strategy & workload (5 nodes)")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    fig.tight_layout()
    fig.savefig(OUT / "chart_latency_p95.png", dpi=120)
    plt.close(fig)


def chart_migration(rows):
    from statistics import stdev
    ops = ["add_4to5", "remove_5to4"]

    def stats(strategy, op):
        vals = [float(r["pct"]) for r in rows if r["strategy"] == strategy and r["op"] == op]
        m = mean(vals) if vals else 0
        s = stdev(vals) if len(vals) > 1 else 0
        return m, s, vals

    fig, ax = plt.subplots(figsize=(7.5, 4.8))
    width = 0.35
    x = list(range(len(ops)))

    hmn_mean, hmn_err, hmn_pts = [], [], []
    ch_mean, ch_err, ch_pts = [], [], []
    for op in ops:
        m, s, v = stats("hash_mod_n", op); hmn_mean.append(m); hmn_err.append(s); hmn_pts.append(v)
        m, s, v = stats("consistent_hashing", op); ch_mean.append(m); ch_err.append(s); ch_pts.append(v)

    ax.bar([i - width / 2 for i in x], hmn_mean, width, yerr=hmn_err, capsize=6, label="hash_mod_n", color="#1f77b4")
    ax.bar([i + width / 2 for i in x], ch_mean, width, yerr=ch_err, capsize=6, label="consistent_hashing", color="#ff7f0e")

    ax.axhline(80, color="#1f77b4", linestyle=":", alpha=0.5, label="theory hash_mod_n: 80%")
    ax.axhline(20, color="#ff7f0e", linestyle=":", alpha=0.5, label="theory consistent_hashing: 20%")

    for i, vals in enumerate(hmn_pts):
        ax.scatter([i - width / 2] * len(vals), vals, color="black", s=8, zorder=3)
    for i, vals in enumerate(ch_pts):
        ax.scatter([i + width / 2] * len(vals), vals, color="black", s=8, zorder=3)

    ax.set_xticks(x)
    ax.set_xticklabels(["add 4 → 5", "remove 5 → 4"])
    ax.set_ylabel("Migrated keys (% of total)")
    ax.set_title("Rebalance cost: hash_mod_n vs consistent_hashing (5 trials, ±1σ)")
    ax.legend(loc="center right", fontsize=9)
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    for i, (m, s) in enumerate(zip(hmn_mean, hmn_err)):
        ax.text(i - width / 2, m + s + 1.5, f"{m:.2f}±{s:.2f}%", ha="center", fontsize=9)
    for i, (m, s) in enumerate(zip(ch_mean, ch_err)):
        ax.text(i + width / 2, m + s + 1.5, f"{m:.2f}±{s:.2f}%", ha="center", fontsize=9)
    ax.set_ylim(0, 95)
    fig.tight_layout()
    fig.savefig(OUT / "chart_migration.png", dpi=120)
    plt.close(fig)


def chart_vnodes(rows):
    rows = sorted(rows, key=lambda r: int(r["vnodes"]))
    Vs = [int(r["vnodes"]) for r in rows]
    max_avg = [float(r["maxOverAvg"]) for r in rows]

    fig, ax = plt.subplots(figsize=(7.5, 4.8))
    ax.plot(Vs, max_avg, marker="o", color="tab:blue", linewidth=2)
    ax.axhline(1.0, color="grey", linestyle=":", alpha=0.6, label="ideal (1.0)")
    ax.set_xscale("log")
    ax.set_xlabel("Virtual nodes per physical node (V), log scale")
    ax.set_ylabel("max/avg  (worst node load ÷ mean load)")
    ax.grid(linestyle="--", alpha=0.5)
    for x, y in zip(Vs, max_avg):
        ax.annotate(f"{y:.2f}", (x, y), textcoords="offset points",
                    xytext=(8, 8), fontsize=9)
    ax.legend(loc="upper right")
    ax.set_title("Distribution unevenness vs virtual node count (5 nodes, 10000 keys)")
    fig.tight_layout()
    fig.savefig(OUT / "chart_vnodes.png", dpi=120)
    plt.close(fig)


def main():
    a = read_csv("part_a_throughput.csv")
    b = read_csv("part_b_rebalance.csv")
    c = read_csv("part_c_vnodes.csv")
    trials = read_csv("migration_trials.csv")

    chart_throughput(a)
    chart_p95(a)
    chart_migration(trials)
    chart_vnodes(c)
    print("Charts written to", OUT)


if __name__ == "__main__":
    main()
