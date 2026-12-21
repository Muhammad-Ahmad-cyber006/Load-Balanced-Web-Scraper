"""app.py: the live web app. One command, one browser tab.

    python app.py              # then open http://127.0.0.1:8080  (opens by itself)
    python app.py --port 9000  # use another port

What it does
------------
Browser (web/dashboard.html)  <--HTTP-->  app.py  --subprocess-->  bench.py --> experiments.db
                                             |
                                             +--> dashboard.py reads the DB and builds the page data

Routes
------
GET  /                 the dashboard page, with the latest results inside
GET  /api/experiments  list of experiments: [{name, about}]
GET  /api/status       state of the background job: {running, name, log: [...lines]}
POST /api/run          start bench.py in the background: {"experiments": "scaling,skew", "quick": true}

Design notes (why it is this small)
-----------------------------------
* Only the Python standard library: http.server + subprocess. No Flask needed.
* Experiments take minutes, so /api/run returns at once and a background thread
  collects bench.py's output. The page polls /api/status once per second.
* Only ONE job at a time. Two benchmarks at once would disturb each other's timings.
* bench.py starts its OWN test server on a free port it picks itself (see bench.free_port).
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import bench
import dashboard

HERE = os.path.dirname(os.path.abspath(__file__))

# The one background job. `lock` protects it because several request threads can touch it.
job = {"running": False, "name": "", "log": [], "exit_code": None}
lock = threading.Lock()


def run_job(experiments, quick):
    """Start bench.py as a child process and copy its output into job["log"] line by line."""
    cmd = [sys.executable, "-u", os.path.join(HERE, "bench.py"), "--experiments", experiments]
    if quick:
        cmd.append("--quick")
    with lock:
        job.update(running=True, name=experiments, log=[f"$ {' '.join(cmd[2:])}"], exit_code=None)
    proc = subprocess.Popen(cmd, cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for line in proc.stdout:                      # blocks until bench prints something
        with lock:
            job["log"].append(line.rstrip())
            del job["log"][:-300]                 # keep only the last 300 lines
    proc.wait()
    with lock:
        job.update(running=False, exit_code=proc.returncode)


def start_job(experiments, quick):
    """Validate the request, then launch run_job in a thread. Returns (http_status, message)."""
    names = experiments.split(",") if experiments != "all" else ["all"]
    unknown = [n for n in names if n != "all" and n not in bench.EXPERIMENTS]
    if unknown:
        return 400, f"unknown experiment: {', '.join(unknown)}"
    with lock:
        if job["running"]:
            return 409, "a job is already running"
        job["running"] = True                     # claim the slot before the thread starts
    threading.Thread(target=run_job, args=(experiments, quick), daemon=True).start()
    return 202, "started"


class Handler(BaseHTTPRequestHandler):
    def send(self, status, body, content_type):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")   # results change, never cache
        self.end_headers()
        self.wfile.write(data)

    def send_json(self, obj, status=200):
        self.send(status, json.dumps(obj), "application/json")

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self.send(200, dashboard.render_page(), "text/html; charset=utf-8")
        elif self.path == "/api/experiments":
            self.send_json([{"name": n, "about": (f.__doc__ or "").strip()}
                            for n, f in bench.EXPERIMENTS.items()])
        elif self.path == "/api/status":
            with lock:
                self.send_json(job)
        else:
            self.send_json({"error": "not found"}, 404)

    def do_POST(self):
        if self.path != "/api/run":
            return self.send_json({"error": "not found"}, 404)
        size = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(size) or b"{}")
        except json.JSONDecodeError:
            return self.send_json({"error": "bad JSON"}, 400)
        status, message = start_job(str(body.get("experiments", "scaling")), bool(body.get("quick", True)))
        self.send_json({"message": message}, status)

    def log_message(self, *args):                 # silence the default per-request console spam
        pass


def open_server(preferred):
    """Bind the web server. Windows sometimes forbids a port (error 10013) or it is already
    in use, so try the next 20 ports, then let the OS choose any free one (port 0)."""
    for port in list(range(preferred, preferred + 20)) + [0]:
        try:
            return ThreadingHTTPServer(("127.0.0.1", port), Handler)
        except OSError as err:
            print(f"port {port} not usable ({err.strerror or err}), trying another...")
    raise SystemExit("could not open any port")


def main():
    ap = argparse.ArgumentParser(description="Live dashboard for the PDC scraper benchmarks")
    ap.add_argument("--port", type=int, default=8080, help="first port to try; later ports are tried if it is blocked")
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()
    server = open_server(args.port)
    url = f"http://127.0.0.1:{server.server_address[1]}"
    print(f"Dashboard running at {url}   (Ctrl+C to stop)")
    if not args.no_browser:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


if __name__ == "__main__":
    main()
