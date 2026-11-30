#!/usr/bin/env python3
"""
Host-side incident webhook listener on the Mac mini.
Receives deduplicated playback/server incidents from streamd over the local Docker bridge,
persists the diagnostic bundle, runs a bounded `codex exec` triage/fix session, and pushes
the diagnosis/outcome to ntfy.
"""
import http.server
import json
import os
import queue
import re
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

BIND_HOST = os.environ.get("DISPATCHER_BIND", "172.17.0.1")
BIND_PORT = int(os.environ.get("DISPATCHER_PORT", "7479"))
INCIDENT_DIR = Path(os.environ.get("INCIDENT_DIR", "/home/bryce/videos-incidents"))
WORK_DIR = Path(os.environ.get("VIDEOS_WORK_DIR", "/home/bryce/videos-server-build"))
DEPLOY_DIR = Path.home() / "videos-deploy"
CODEX_BIN = os.environ.get("CODEX_BIN", "/home/bryce/.opencodex/bin/codex")
STREAMD_BASE = os.environ.get("STREAMD_BASE", "http://192.168.86.38:7477")
ENV_FILE = Path(os.environ.get("STREAMD_ENV_FILE", "/home/bryce/stremio-mini/config/env"))
MAX_RUNS_PER_HOUR = int(os.environ.get("MAX_CODEX_RUNS_PER_HOUR", "3"))
CODEX_TIMEOUT_S = int(os.environ.get("CODEX_TIMEOUT_S", "300"))

INCIDENT_DIR.mkdir(parents=True, exist_ok=True)
work_q: queue.Queue[dict] = queue.Queue(maxsize=16)
run_timestamps: list[float] = []


def load_ntfy_url() -> str:
    if os.environ.get("ALERT_NTFY_URL"):
        return os.environ["ALERT_NTFY_URL"]
    try:
        for line in ENV_FILE.read_text().splitlines():
            if line.startswith("ALERT_NTFY_URL="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return ""


def notify(title: str, body: str) -> None:
    url = load_ntfy_url()
    if not url:
        return
    try:
        req = urllib.request.Request(
            url,
            data=body[:3500].encode("utf-8"),
            headers={"Title": title[:120]},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=8).read()
    except Exception as e:
        print(f"dispatcher: ntfy failed: {e}", flush=True)


def mark_resolved(incident_id: str) -> None:
    try:
        req = urllib.request.Request(
            f"{STREAMD_BASE}/api/incidents/{incident_id}/resolve",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=5).read()
    except Exception:
        pass


def deployed_release() -> tuple[str, str, Path]:
    try:
        release = json.loads((DEPLOY_DIR / "routing/routes.json").read_text())["active"]
        if release != "legacy" and re.fullmatch(r"[a-z0-9]{1,48}", release):
            source = DEPLOY_DIR / "source" / release
            return f"videos-streamd-{release}", f"videos-torrentd-{release}", source
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return "stremio", "videos-vpn", WORK_DIR


def run_codex_for_incident(payload: dict) -> None:
    now = time.time()
    run_timestamps[:] = [t for t in run_timestamps if now - t < 3600]
    if len(run_timestamps) >= MAX_RUNS_PER_HOUR:
        print("dispatcher: hourly Codex dispatch budget reached; skipping", flush=True)
        return
    run_timestamps.append(now)

    iid = str(payload.get("incidentId") or f"inc-{int(now)}")
    code = str(payload.get("code") or "UNKNOWN")
    diag = str(payload.get("diagnosticId") or "-")
    media_id = str(payload.get("mediaId") or "-")
    bundle_path = INCIDENT_DIR / f"{iid}.json"
    report_path = INCIDENT_DIR / f"{iid}.report.md"
    bundle_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    stream, torrent, source = deployed_release()
    if not source.is_dir():
        print(f"dispatcher: deployed source checkout unavailable for {stream}", flush=True)
        return

    prompt = (
        f"Automated Videos streaming incident {iid} (code={code}, diagnostic={diag}, media={media_id}).\n"
        f"1. Read the full diagnostic bundle at {bundle_path}.\n"
        f"2. Inspect `docker logs {stream} --tail 60` and `docker logs {torrent} --tail 30`, then "
        f"`curl -s {STREAMD_BASE}/status.json`. Check the release serving the incident if it differs from the active release.\n"
        f"3. Determine the exact root cause. Distinguish between a transient dead/unseeded torrent vs a real server bug.\n"
        f"4. For a server bug, implement a minimal fix in {source}. Promote it with "
        f"`bash scripts/deploy-mini.sh deploy {source} 0` and verify the active release and retained playback. "
        f"Keep the existing playback workers and tunnel running during the rollout.\n"
        f"5. If it is an external swarm/provider outage or single unseeded title, do NOT modify code; just explain the cause clearly.\n"
        f"6. Reply concisely (<12 lines) with: Root cause, Action taken, Verification status."
    )

    print(f"dispatcher: launching codex exec for {iid} ({code} / {media_id})", flush=True)
    cmd = [
        CODEX_BIN,
        "exec",
        "--skip-git-repo-check",
        "--dangerously-bypass-approvals-and-sandbox",
        "-C",
        str(source),
        "-o",
        str(report_path),
        prompt,
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=CODEX_TIMEOUT_S,
            env={**os.environ, "HOME": "/home/bryce"},
        )
        summary = ""
        if report_path.exists():
            summary = report_path.read_text(encoding="utf-8").strip()
        if not summary:
            summary = (proc.stdout or proc.stderr or f"codex exited {proc.returncode}")[-1200:]
        print(f"dispatcher: codex finished {iid} rc={proc.returncode}", flush=True)
        if proc.returncode == 0:
            mark_resolved(iid)
        notify(f"[Codex] {code} ({diag})", summary)
    except subprocess.TimeoutExpired:
        print(f"dispatcher: codex timed out for {iid}", flush=True)
        notify(f"[Codex Timeout] {code} ({diag})", f"Triage exceeded {CODEX_TIMEOUT_S}s. Bundle: {bundle_path}")
    except Exception as e:
        print(f"dispatcher: codex launch error for {iid}: {e}", flush=True)
        notify(f"[Codex Error] {code} ({diag})", f"Failed to launch codex: {e}")


def worker_loop() -> None:
    while True:
        payload = work_q.get()
        try:
            run_codex_for_incident(payload)
        finally:
            work_q.task_done()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if self.path == "/healthz":
            body = json.dumps({"ok": True, "queued": work_q.qsize(), "codex": CODEX_BIN}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        if self.path != "/dispatch":
            self.send_response(404)
            self.end_headers()
            return
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > 512 * 1024:
            self.send_response(400)
            self.end_headers()
            return
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            self.send_response(400)
            self.end_headers()
            return
        try:
            work_q.put_nowait(payload)
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"accepted":true}')
        except queue.Full:
            self.send_response(429)
            self.end_headers()


def main() -> None:
    t = threading.Thread(target=worker_loop, daemon=True)
    t.start()
    server = http.server.ThreadingHTTPServer((BIND_HOST, BIND_PORT), Handler)
    print(f"dispatcher: listening on http://{BIND_HOST}:{BIND_PORT} -> {CODEX_BIN}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
