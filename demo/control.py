"""Demo helper: starts the system again from TBO's own catalogue, with or without the suppliers merged.

    python3 demo/control.py            (on the computer that runs docker compose; leave it running)

The console's Settings > Database > Demo calls it from the browser at http://localhost:8890. It does what tests/fresh.sh does:
docker compose down -v (every merge, review decision, retrained model and database choice is deleted), docker compose up -d,
and then, for "merged", merges suppliers A, B and C and the tour suppliers X, Y and Z. It runs outside Docker because the
console itself is stopped and started again.

It listens on 127.0.0.1 only and accepts a reset only from the console's page (its Origin), one at a time.
"""
import json
import os
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parent.parent


def env():
    vals = {}
    f = ROOT / ".env"
    if f.exists():
        for ln in f.read_text().splitlines():
            if "=" in ln and not ln.lstrip().startswith("#"):
                k, v = ln.split("=", 1)
                vals[k.strip()] = v.strip()
    return {**vals, **os.environ}


E = env()
PORT = int(E.get("DEMO_PORT", 8890))
CONSOLE = E.get("CONSOLE_PORT", "8830")
ORIGINS = {f"http://localhost:{CONSOLE}", f"http://127.0.0.1:{CONSOLE}"}
ING = f"http://127.0.0.1:{E.get('INGESTOR_PORT', '8820')}"
TOURS = f"http://127.0.0.1:{E.get('TOURS_PORT', '8850')}"

state = dict(running=False, mode=None, step="idle", steps=[], ok=None, error=None, started_at=None, finished_at=None)
lock = threading.Lock()


def http(url, post=False):
    req = urllib.request.Request(url, data=b"" if post else None, method="POST" if post else "GET")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read() or b"null")


def step(text):
    state["step"] = text
    state["steps"].append(dict(t=round(time.time() - state["started_at"], 1), text=text))
    print(f"[demo] {text}", flush=True)


def compose(*args):
    r = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError(f"docker compose {' '.join(args)} failed: {(r.stderr or r.stdout).strip().splitlines()[-1:]}")


def until(check, what, limit=600):
    end = time.time() + limit
    while time.time() < end:
        try:
            if check():
                return
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError(f"gave up waiting for {what} after {limit} s")


def merged(code):
    return any(j["supplier"] == code and j["state"] == "done" for j in http(ING + "/status")["jobs"])


def run(mode):
    try:
        step("Stopping the system and deleting its data")
        compose("down", "-v")
        step("Starting the system: TBO's own catalogue")
        compose("up", "-d")
        until(lambda: http(ING + "/status"), "the ingestor")
        until(lambda: http(TOURS + "/status"), "the tours service")
        if mode == "merged":
            for code in "ABC":
                step(f"Merging supplier {code}")
                http(f"{ING}/merge/{code}", post=True)
                until(lambda: merged(code), f"the merge of {code}")
                until(lambda: http(ING + "/status")["totals"]["hotels_waiting_for_photos"] <= 5, f"the photos of {code}")
            for code in "XYZ":
                step(f"Merging tour supplier {code}")
                http(f"{TOURS}/merge/{code}", post=True)
        step("Ready: TBO's catalogue and the three suppliers merged" if mode == "merged" else "Ready: TBO's own catalogue, nothing merged")
        state["ok"] = True
    except Exception as e:                                   # shown in the console as it is
        state["ok"], state["error"] = False, str(e)
        step("Failed: " + str(e))
    finally:
        state["running"], state["finished_at"] = False, time.time()


class Handler(BaseHTTPRequestHandler):
    def cors(self):
        origin = self.headers.get("Origin", "")
        if origin in ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")

    def reply(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        self.send_response(204)
        self.cors()
        self.send_header("Access-Control-Allow-Methods", "GET, POST")
        self.end_headers()

    def do_GET(self):
        if urlsplit(self.path).path != "/status":
            return self.reply(404, {"error": "not found"})
        self.reply(200, state)

    def do_POST(self):
        u = urlsplit(self.path)
        if u.path != "/start":
            return self.reply(404, {"error": "not found"})
        if self.headers.get("Origin", "") not in ORIGINS:     # only the console's page may reset the system
            return self.reply(403, {"error": "only the console can start a demo"})
        mode = (parse_qs(u.query).get("mode") or [""])[0]
        if mode not in ("empty", "merged"):
            return self.reply(400, {"error": "mode must be empty or merged"})
        with lock:
            if state["running"]:
                return self.reply(409, {"error": "a reset is already running"})
            state.update(running=True, mode=mode, steps=[], ok=None, error=None, started_at=time.time(), finished_at=None)
        threading.Thread(target=run, args=(mode,), daemon=True).start()
        self.reply(202, state)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    print(f"Demo helper on http://localhost:{PORT} for the console on :{CONSOLE}. Ctrl+C stops it.", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
