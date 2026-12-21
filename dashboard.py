"""dashboard.py: turn the SQLite results into the data the web dashboard draws.

Two ways to use it
------------------
1. Live:    python app.py          (app.py calls render_page() on every page load)
2. Offline: python dashboard.py    (writes ONE self-contained results/dashboard.html
                                    that you can email or open by double-click)

How the pieces fit
------------------
    experiments.db --(build_data)--> python dict --(json)--> web/dashboard.html
                                                            (plain JavaScript draws it)

The HTML file has a placeholder `__DATA__`. We replace it with the JSON text, so the
page needs no network and no libraries.
"""
import argparse
import json
import os

import db

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE_PATH = os.path.join(HERE, "web", "dashboard.html")
DEFAULT_DB = os.path.join(HERE, "results", "experiments.db")


def fetch_runs(conn, experiment):
    """All finished runs of one experiment as a list of dicts (metrics + saved config)."""
    cur = conn.execute(
        "SELECT r.run_id, r.approach, r.num_workers, r.strategy, r.params_json,"
        "       m.total_time, m.speedup, m.efficiency, m.throughput, m.imbalance,"
        "       m.ok_count, m.lost_count, m.mem_mb"
        " FROM experiment_run r JOIN metric m USING(run_id)"
        " WHERE r.experiment=? ORDER BY r.run_id", (experiment,))
    columns = [c[0] for c in cur.description]
    runs = []
    for row in cur:
        run = dict(zip(columns, row))
        run.update(json.loads(run.pop("params_json")))  # merge the full config in (latency_ms, ...)
        runs.append(run)
    return runs


def fetch_timeline(conn, run_id):
    """One bar per task attempt: [worker_index, start_seconds, end_seconds].

    Times are relative to the first start, so the replay always begins at 0.
    This is the same data the Gantt charts in plots.py use.
    """
    rows = conn.execute(
        "SELECT w.label, a.start_time, a.end_time"
        " FROM task_assignment a"
        " JOIN worker w ON a.worker_id = w.worker_id"
        " JOIN url_task t ON a.task_id = t.task_id"
        " WHERE t.run_id=?", (run_id,)).fetchall()
    if not rows:
        return {"workers": [], "tasks": [], "end": 0}
    t0 = min(r[1] for r in rows)
    # sort labels like t0, t1, ..., t10 (numeric, not alphabetic)
    labels = sorted({r[0] for r in rows}, key=lambda s: (s[0], int(s[1:]) if s[1:].isdigit() else 0))
    return {"workers": labels,
            "end": max(r[2] for r in rows) - t0,
            "tasks": [[labels.index(r[0]), r[1] - t0, r[2] - t0] for r in rows]}


def pick(rows, *keys):
    """Keep only some keys of each row (the browser does not need the rest)."""
    return [{k: r[k] for k in keys} for r in rows]


def build_data(db_path=DEFAULT_DB):
    """Everything the dashboard needs, as one JSON-friendly dict."""
    conn = db.connect(db_path)  # creates empty tables if the file is new, so this never crashes
    scaling = fetch_runs(conn, "scaling")
    data = {
        "python": scaling[0]["python"] if scaling else "?",
        "cores": scaling[0]["cores"] if scaling else 1,
        "scaling": pick(scaling, "approach", "workers", "total_time", "speedup", "efficiency"),
        "latency": pick(fetch_runs(conn, "latency"), "approach", "latency_ms", "throughput", "speedup"),
        "cpu": pick(fetch_runs(conn, "cpu"), "approach", "cpu_rounds", "total_time"),
        "failures": pick(fetch_runs(conn, "failures"), "fail_rate", "retries", "poison", "ok_count", "n_urls"),
        "skew": [],
        "replay": [],
        "lb": [],
    }
    # Panel 7: load-balancer policies (thread balancer + HTTP proxy), shown as plain bars
    for exp in ("balancer", "proxy"):
        for r in fetch_runs(conn, exp):
            who = r["strategy"] if r["approach"] in ("balanced", "proxy") else r["approach"] + " (shared queue)" \
                if r["approach"] == "threads" else "direct"
            data["lb"].append({"group": f"{exp}: {r['case']}", "label": who, "total_time": r["total_time"],
                               "ok": r["ok_count"], "n": r["n_urls"],
                               "hits": (r.get("lb_stats") or {}).get("hits")})
    # Panel 3: for each skew run also include its per-worker timeline
    for r in fetch_runs(conn, "skew"):
        data["skew"].append({"case": r["case"], "strategy": r["strategy"],
                             "total_time": r["total_time"], "imbalance": r["imbalance"],
                             "tl": fetch_timeline(conn, r["run_id"])})
    # Panel 2: replay the largest run (up to 16 workers) of each approach
    for approach in ("threads", "processes", "asyncio"):
        mine = [r for r in scaling if r["approach"] == approach and r["workers"] <= 16]
        if mine:
            best = max(mine, key=lambda r: r["workers"])
            data["replay"].append({"name": f"{approach} ({best['workers']} workers)",
                                   "approach": approach,
                                   "tl": fetch_timeline(conn, best["run_id"])})
    conn.close()
    return data


def render_page(db_path=DEFAULT_DB):
    """The full HTML page with fresh data inside."""
    with open(TEMPLATE_PATH, encoding="utf-8") as fh:
        template = fh.read()
    return template.replace("__DATA__", json.dumps(build_data(db_path)))


def main():
    ap = argparse.ArgumentParser(description="Write a stand-alone dashboard.html")
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--out", default=os.path.join(HERE, "results", "dashboard.html"))
    args = ap.parse_args()
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        fh.write(render_page(args.db))
    print("wrote", args.out)


if __name__ == "__main__":
    main()
