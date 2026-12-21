"""SQLite storage that mirrors the ERD in the project doc.

experiment_run 1--N worker, 1--N url_task, 1--1 metric
url_task       1--N task_assignment (one row per attempt), 1--1 page_result, 1--N error_log
worker         1--N task_assignment
"""
import json
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS experiment_run(
  run_id INTEGER PRIMARY KEY AUTOINCREMENT,
  experiment TEXT, approach TEXT, num_workers INTEGER, strategy TEXT,
  latency_setting TEXT, cpu_rounds INTEGER, fail_rate REAL, n_urls INTEGER,
  params_json TEXT, started_at REAL, ended_at REAL, error TEXT);
CREATE TABLE IF NOT EXISTS worker(
  worker_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id INTEGER REFERENCES experiment_run(run_id),
  label TEXT, type TEXT, pid INTEGER);
CREATE TABLE IF NOT EXISTS url_task(
  task_id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id INTEGER REFERENCES experiment_run(run_id),
  url TEXT, status TEXT, retries INTEGER);
CREATE TABLE IF NOT EXISTS task_assignment(
  assignment_id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id INTEGER REFERENCES url_task(task_id),
  worker_id INTEGER REFERENCES worker(worker_id),
  start_time REAL, end_time REAL);
CREATE TABLE IF NOT EXISTS page_result(
  result_id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id INTEGER REFERENCES url_task(task_id),
  status_code INTEGER, bytes INTEGER, fetch_ms REAL, parse_ms REAL);
CREATE TABLE IF NOT EXISTS error_log(
  error_id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id INTEGER REFERENCES url_task(task_id),
  error_type TEXT, message TEXT, ts REAL);
CREATE TABLE IF NOT EXISTS metric(
  run_id INTEGER PRIMARY KEY REFERENCES experiment_run(run_id),
  total_time REAL, speedup REAL, efficiency REAL, throughput REAL,
  cpu_pct REAL, mem_mb REAL, imbalance REAL,
  ok_count INTEGER, failed_count INTEGER, lost_count INTEGER, correct_count INTEGER);
CREATE INDEX IF NOT EXISTS ix_task_run ON url_task(run_id);
CREATE INDEX IF NOT EXISTS ix_assign_task ON task_assignment(task_id);
CREATE INDEX IF NOT EXISTS ix_worker_run ON worker(run_id);
"""

WORKER_TYPES = {"t": "thread", "p": "process", "c": "coroutine", "m": "main"}


def connect(path):
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    return conn


def delete_experiment(conn, experiment):
    """Forget all stored runs of one experiment, so a re-run REPLACES old results
    (old numbers from another machine must not mix into the new charts)."""
    ids = "SELECT run_id FROM experiment_run WHERE experiment=?"
    tasks = f"SELECT task_id FROM url_task WHERE run_id IN ({ids})"
    for table in ("page_result", "error_log", "task_assignment"):
        conn.execute(f"DELETE FROM {table} WHERE task_id IN ({tasks})", (experiment,))
    for table in ("url_task", "worker", "metric", "experiment_run"):
        conn.execute(f"DELETE FROM {table} WHERE run_id IN ({ids})", (experiment,))
    conn.commit()


def save_run(conn, experiment, cfg, started, ended, results, metrics, error=None):
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO experiment_run(experiment,approach,num_workers,strategy,latency_setting,"
        "cpu_rounds,fail_rate,n_urls,params_json,started_at,ended_at,error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (experiment, cfg["approach"], cfg["workers"], cfg["strategy"],
         f'{cfg["dist"]}:{cfg["latency_ms"]}ms', cfg["cpu_rounds"], cfg["fail_rate"],
         cfg["n_urls"], json.dumps(cfg), started, ended, error))
    run_id = cur.lastrowid
    workers = {}

    def worker_id(att):
        label = att["worker"]
        if label not in workers:
            cur.execute("INSERT INTO worker(run_id,label,type,pid) VALUES(?,?,?,?)",
                        (run_id, label, WORKER_TYPES.get(label[0], "other"), att.get("pid")))
            workers[label] = cur.lastrowid
        return workers[label]

    for r in results:
        cur.execute("INSERT INTO url_task(run_id,url,status,retries) VALUES(?,?,?,?)",
                    (run_id, r["url"], "ok" if r["ok"] else "failed", max(0, len(r["attempts"]) - 1)))
        task_id = cur.lastrowid
        for att in r["attempts"]:
            cur.execute("INSERT INTO task_assignment(task_id,worker_id,start_time,end_time) VALUES(?,?,?,?)",
                        (task_id, worker_id(att), att["start"], att["end"]))
            if att["error"]:
                cur.execute("INSERT INTO error_log(task_id,error_type,message,ts) VALUES(?,?,?,?)",
                            (task_id, att["error"].split(" ")[0], att["error"], att["end"]))
        if r["ok"]:
            cur.execute("INSERT INTO page_result(task_id,status_code,bytes,fetch_ms,parse_ms) VALUES(?,?,?,?,?)",
                        (task_id, r["status"], r["bytes"], r["fetch_ms"], r["parse_ms"]))
    if metrics:
        cur.execute(
            "INSERT INTO metric VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, metrics["total_time"], metrics["speedup"], metrics["efficiency"],
             metrics["throughput"], metrics["cpu_pct"], metrics["mem_mb"], metrics["imbalance"],
             metrics["ok"], metrics["failed"], metrics["lost"], metrics["correct"]))
    conn.commit()
    return run_id
