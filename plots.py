"""Turn results/experiments.db into graphs (one PNG per experiment).

    python plots.py --db results/experiments.db --out results/plots
"""
import argparse
import csv
import json
import os
import sqlite3

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

COLORS = {"threads": "#2a6fdb", "processes": "#d9531e", "asyncio": "#1a9850",
          "hybrid": "#8e44ad", "sequential": "#555555"}


def load(conn, exp):
    cur = conn.execute(
        "SELECT r.run_id, r.params_json, r.error AS run_error, m.total_time, m.speedup, m.efficiency,"
        " m.throughput, m.cpu_pct, m.mem_mb, m.imbalance, m.ok_count, m.failed_count, m.lost_count,"
        " m.correct_count FROM experiment_run r LEFT JOIN metric m USING(run_id)"
        " WHERE r.experiment=? ORDER BY r.run_id", (exp,))
    cols = [c[0] for c in cur.description]
    rows = []
    for t in cur:
        d = dict(zip(cols, t))
        d.update(json.loads(d.pop("params_json")))
        rows.append(d)
    return rows


def save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, name)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)
    print("wrote", path)


def series(rows, key_x, key_y, **where):
    pts = sorted((r[key_x], r[key_y]) for r in rows
                 if r.get(key_y) is not None and all(r.get(k) == v for k, v in where.items()))
    return [p[0] for p in pts], [p[1] for p in pts]


def plot_scaling(conn, out):
    rows = load(conn, "scaling")
    if not rows:
        return
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.6))
    ws = sorted({r["workers"] for r in rows})
    ax[0].plot(ws, ws, "k--", lw=1, label="ideal")
    for f in (0.01, 0.05, 0.10):
        ax[0].plot(ws, [1 / (f + (1 - f) / p) for p in ws], ":", lw=1, label=f"Amdahl, serial={f:.0%}")
    kf = []
    for a in ("threads", "processes", "asyncio"):
        x, y = series(rows, "workers", "speedup", approach=a)
        ax[0].plot(x, y, "o-", color=COLORS[a], label=a)
        x, y = series(rows, "workers", "efficiency", approach=a)
        ax[1].plot(x, y, "o-", color=COLORS[a], label=a)
        for w, s in zip(*series(rows, "workers", "speedup", approach=a)):
            if w > 1:  # Karp-Flatt experimentally determined serial fraction
                kf.append((a, w, s, (1 / s - 1 / w) / (1 - 1 / w)))
    for axis, title, yl in ((ax[0], "Speedup vs workers", "speedup"), (ax[1], "Efficiency vs workers", "speedup / workers")):
        axis.set_xscale("log", base=2)
        axis.set_xlabel("workers")
        axis.set_ylabel(yl)
        axis.set_title(title)
        axis.grid(alpha=.3)
        axis.legend(fontsize=8)
    ax[0].set_yscale("log", base=2)
    save(fig, out, "scaling_speedup_efficiency.png")
    with open(os.path.join(out, "karp_flatt.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["approach", "workers", "speedup", "karp_flatt_serial_fraction"])
        w.writerows(kf)


def plot_latency(conn, out):
    rows = load(conn, "latency")
    if not rows:
        return
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.6))
    for a in ("threads", "processes", "asyncio"):
        x, y = series(rows, "latency_ms", "throughput", approach=a)
        ax[0].plot(x, y, "o-", color=COLORS[a], label=a)
        x, y = series(rows, "latency_ms", "speedup", approach=a)
        ax[1].plot(x, y, "o-", color=COLORS[a], label=a)
    for axis, t, yl in ((ax[0], "Throughput vs server latency", "URLs / s"), (ax[1], "Speedup vs server latency", "speedup")):
        axis.set_xscale("symlog", linthresh=1)
        axis.set_xlabel("latency per page (ms)")
        axis.set_ylabel(yl)
        axis.set_title(t)
        axis.grid(alpha=.3)
        axis.legend()
    save(fig, out, "latency_throughput.png")


def plot_cpu(conn, out):
    rows = load(conn, "cpu")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(8, 4.8))
    for a in ("threads", "asyncio", "processes", "hybrid"):
        x, y = series(rows, "cpu_rounds", "total_time", approach=a)
        ax.plot(x, y, "o-", color=COLORS[a], label=a)
    best = {}
    for r in rows:
        if r["total_time"] and (r["cpu_rounds"] not in best or r["total_time"] < best[r["cpu_rounds"]][1]):
            best[r["cpu_rounds"]] = (r["approach"], r["total_time"])
    for x, (a, t) in best.items():
        ax.annotate(a, (x, t), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=7)
    ax.set_xscale("symlog", linthresh=1000)
    ax.set_yscale("log")
    ax.set_xlabel("CPU work per page (sha256 rounds)")
    ax.set_ylabel("total time (s)")
    ax.set_title("Crossover: CPU work per page vs best approach (label = fastest)")
    ax.grid(alpha=.3)
    ax.legend()
    save(fig, out, "cpu_crossover.png")


def plot_gil(conn, out):
    rows = load(conn, "gil")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(7, 4.6))
    ws = sorted({r["workers"] for r in rows})
    ax.plot(ws, ws, "k--", lw=1, label="ideal")
    for a in ("threads", "processes"):
        x, y = series(rows, "workers", "speedup", approach=a)
        ax.plot(x, y, "o-", color=COLORS[a], label=a)
    r0 = rows[0]
    ax.set_title(f"CPU-bound speedup (Python {r0['python']}, GIL enabled: {r0['gil_enabled']}, {r0['cores']} cores)")
    ax.set_xlabel("workers")
    ax.set_ylabel("speedup")
    ax.grid(alpha=.3)
    ax.legend()
    save(fig, out, "gil_cpu_bound.png")


def plot_skew(conn, out):
    rows = load(conn, "skew")
    if not rows:
        return
    cases = sorted({r["case"] for r in rows})
    strategies = ["static", "roundrobin", "queue"]
    fig, ax = plt.subplots(figsize=(7, 4.6))
    width = 0.25
    for i, s in enumerate(strategies):
        ys = [next((r["total_time"] for r in rows if r["case"] == c and r["strategy"] == s), 0) for c in cases]
        ax.bar([k + (i - 1) * width for k in range(len(cases))], ys, width, label=s)
    ax.set_xticks(range(len(cases)))
    ax.set_xticklabels(cases)
    ax.set_ylabel("total time (s)")
    ax.set_title("Load balancing under skew (10% of pages 40x slower)")
    ax.legend()
    ax.grid(axis="y", alpha=.3)
    save(fig, out, "skew_load_balancing.png")
    # per-worker Gantt charts
    fig, axes = plt.subplots(len(cases), len(strategies), figsize=(15, 3.6 * len(cases)), squeeze=False)
    for i, c in enumerate(cases):
        for j, s in enumerate(strategies):
            run = next((r for r in rows if r["case"] == c and r["strategy"] == s), None)
            a = axes[i][j]
            if not run:
                continue
            att = conn.execute(
                "SELECT w.label, a.start_time, a.end_time FROM task_assignment a"
                " JOIN worker w ON a.worker_id=w.worker_id JOIN url_task t ON a.task_id=t.task_id"
                " WHERE t.run_id=?", (run["run_id"],)).fetchall()
            t0 = min(x[1] for x in att)
            labels = sorted({x[0] for x in att}, key=lambda s_: int(s_[1:]) if s_[1:].isdigit() else 0)
            for lab, st, en in att:
                a.barh(labels.index(lab), en - st, left=st - t0, height=0.7, color="#2a6fdb", edgecolor="white", lw=.3)
            a.set_yticks(range(len(labels)))
            a.set_yticklabels(labels)
            a.set_title(f"{c} / {s}  ({run['total_time']:.2f}s, imbalance {run['imbalance']:.2f})", fontsize=9)
            a.set_xlabel("seconds")
    save(fig, out, "skew_gantt.png")


def plot_breaking(conn, out):
    rows = load(conn, "breaking")
    if not rows:
        return
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.6))
    for a in ("threads", "asyncio"):
        x, y = series(rows, "workers", "total_time", approach=a)
        ax[0].plot(x, y, "o-", color=COLORS[a], label=a)
        x, y = series(rows, "workers", "mem_mb", approach=a)
        ax[1].plot(x, y, "o-", color=COLORS[a], label=a)
        for r in rows:
            if r["approach"] == a and r["run_error"]:
                ax[0].axvline(r["workers"], color=COLORS[a], ls=":", alpha=.6)
                ax[0].annotate(f"{a} failed:\n{r['run_error'][:40]}", (r["workers"], ax[0].get_ylim()[1]),
                               fontsize=6, rotation=90, va="top")
    for axis, t, yl in ((ax[0], "Total time vs workers (find the peak and collapse)", "seconds"),
                        (ax[1], "Extra memory vs workers", "MB")):
        axis.set_xscale("log")
        axis.set_xlabel("threads / coroutines")
        axis.set_ylabel(yl)
        axis.set_title(t)
        axis.grid(alpha=.3)
        axis.legend()
    save(fig, out, "breaking_point.png")


def plot_oversub(conn, out):
    rows = load(conn, "oversub")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(7, 4.6))
    x, y = series(rows, "workers", "total_time")
    ax.plot(x, y, "o-", color=COLORS["processes"])
    ax.axvline(rows[0]["cores"], color="k", ls="--", label=f"{rows[0]['cores']} CPU cores")
    ax.set_xscale("log", base=2)
    ax.set_xlabel("processes")
    ax.set_ylabel("total time (s)")
    ax.set_title("CPU-bound work with more processes than cores")
    ax.legend()
    ax.grid(alpha=.3)
    save(fig, out, "oversubscription.png")


def plot_failures(conn, out):
    rows = load(conn, "failures")
    if not rows:
        return
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.6))
    for retries in (0, 2, 5):
        pts = sorted((r["fail_rate"], r["ok_count"] / r["n_urls"], r["throughput"]) for r in rows
                     if r["retries"] == retries and r["poison"] == 0 and r["ok_count"] is not None)
        ax[0].plot([p[0] for p in pts], [p[1] for p in pts], "o-", label=f"retries={retries}")
        ax[1].plot([p[0] for p in pts], [p[2] for p in pts], "o-", label=f"retries={retries}")
    for axis, t, yl in ((ax[0], "Fraction of pages collected", "ok / total"), (ax[1], "Throughput", "ok URLs / s")):
        axis.set_xlabel("server failure rate")
        axis.set_ylabel(yl)
        axis.set_title(t)
        axis.grid(alpha=.3)
        axis.legend()
    save(fig, out, "failures_retries.png")


def plot_bar(conn, out, exp, fname, title, label_fn, value="total_time", ylabel="seconds"):
    rows = [r for r in load(conn, exp) if r.get(value) is not None]
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(9, 4.6))
    labels = [label_fn(r) for r in rows]
    ax.bar(range(len(rows)), [r[value] for r in rows], color="#2a6fdb")
    ax.set_xticks(range(len(rows)))
    ax.set_xticklabels(labels, rotation=30, ha="right", fontsize=8)
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(axis="y", alpha=.3)
    save(fig, out, fname)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="results/experiments.db")
    ap.add_argument("--out", default="results/plots")
    a = ap.parse_args()
    conn = sqlite3.connect(a.db)
    for fn in (plot_scaling, plot_latency, plot_cpu, plot_gil, plot_skew, plot_breaking,
               plot_oversub, plot_failures):
        fn(conn, a.out)
    plot_bar(conn, a.out, "crash", "crash_recovery.png", "Tasks lost when a worker crashes",
             lambda r: f"{r['strategy']}{' +crash' if r['crash_after'] is not None else ''}{' +requeue' if r['requeue'] else ''}",
             value="lost_count", ylabel="lost URLs")
    plot_bar(conn, a.out, "blocking", "blocking_event_loop.png", "Blocking call inside a coroutine",
             lambda r: f"{r['approach']} block={r['blocking_ms']}ms")
    plot_bar(conn, a.out, "pythonopts", "python_options.png", "fork vs spawn, default loop vs uvloop",
             lambda r: f"{r['approach']} {r['start_method'] or ''} {'uvloop' if r['uvloop'] else ''}")
    plot_bar(conn, a.out, "balancer", "balancer_policies.png", "Load-balancer policies under skew",
             lambda r: f"{r['case']}\n{r['approach'] if r['approach'] != 'balanced' else r['strategy']}")
    plot_bar(conn, a.out, "proxy", "load_balancer_proxy.png", "HTTP load balancer: policy vs backend trouble",
             lambda r: f"{r['case']}\n{r['strategy'] if r['approach'] == 'proxy' else 'direct'}")
    plot_bar(conn, a.out, "size", "page_size.png", "Total time vs page size",
             lambda r: f"{r['approach']} {r['size_kb']}KB")


if __name__ == "__main__":
    main()
