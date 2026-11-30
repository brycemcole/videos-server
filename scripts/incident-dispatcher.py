#!/usr/bin/env python3
"""Host-side incident webhook listener on the Mac mini."""
import http.server, json, os, queue, re, subprocess, threading, time, urllib.request
from pathlib import Path

env = os.environ.get
BIND_HOST, BIND_PORT = env("DISPATCHER_BIND", "172.17.0.1"), int(env("DISPATCHER_PORT", "7479"))
INCIDENT_DIR = Path(env("INCIDENT_DIR", "/home/bryce/videos-incidents"))
WORK_DIR = Path(env("VIDEOS_WORK_DIR", "/home/bryce/videos-server-build"))
DEPLOY_DIR = Path.home() / "videos-deploy"
CODEX_BIN = env("CODEX_BIN", "/home/bryce/.opencodex/bin/codex")
STREAMD_BASE = env("STREAMD_BASE", "http://192.168.86.38:7477")
ENV_FILE = Path(env("STREAMD_ENV_FILE", "/home/bryce/stremio-mini/config/env"))
MAX_RUNS_PER_HOUR = int(env("MAX_CODEX_RUNS_PER_HOUR", "3"))
CODEX_TIMEOUT_S = int(env("CODEX_TIMEOUT_S", "300"))

INCIDENT_DIR.mkdir(parents=True, exist_ok=True)
work_q: queue.Queue[dict] = queue.Queue(maxsize=16)
run_timestamps: list[float] = []


def load_ntfy_url() -> str:
    if url := env("ALERT_NTFY_URL"):
        return url
    try:
        for line in ENV_FILE.read_text().splitlines():
            if line.startswith("ALERT_NTFY_URL="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return ""


def http_post(url: str, data: bytes, headers: dict, timeout: int) -> None:
    urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers, method="POST"), timeout=timeout).read()


def notify(title: str, body: str) -> None:
    if not (url := load_ntfy_url()):
        return
    try:
        http_post(url, body[:3500].encode("utf-8"), {"Title": title[:120]}, 8)
    except Exception as e:
        print(f"dispatcher: ntfy failed: {e}", flush=True)


def deployed_release() -> tuple[str, str, Path]:
    try:
        rel = json.loads((DEPLOY_DIR / "routing/routes.json").read_text())["active"]
        if rel != "legacy" and re.fullmatch(r"[a-z0-9]{1,48}", rel):
            return f"videos-streamd-{rel}", f"videos-torrentd-{rel}", DEPLOY_DIR / "source" / rel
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
    code, diag, media_id = str(payload.get("code") or "UNKNOWN"), str(payload.get("diagnosticId") or "-"), str(payload.get("mediaId") or "-")
    bundle_path, report_path = INCIDENT_DIR / f"{iid}.json", INCIDENT_DIR / f"{iid}.report.md"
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
    cmd = [CODEX_BIN, "exec", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox", "-C", str(source), "-o", str(report_path), prompt]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=CODEX_TIMEOUT_S, env={**os.environ, "HOME": "/home/bryce"})
        summary = report_path.read_text(encoding="utf-8").strip() if report_path.exists() else ""
        summary = summary or (proc.stdout or proc.stderr or f"codex exited {proc.returncode}")[-1200:]
        print(f"dispatcher: codex finished {iid} rc={proc.returncode}", flush=True)
        if proc.returncode == 0:
            try:
                http_post(f"{STREAMD_BASE}/api/incidents/{iid}/resolve", b"{}", {"Content-Type": "application/json"}, 5)
            except Exception:
                pass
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
    def log_message(self, fmt, *args): pass

    def reply(self, code: int, body: bytes | None = None):
        self.send_response(code)
        if body is not None:
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body is not None:
            self.wfile.write(body)

    def do_GET(self):
        if self.path == "/healthz":
            self.reply(200, json.dumps({"ok": True, "queued": work_q.qsize(), "codex": CODEX_BIN}).encode())
        else:
            self.reply(404)

    def do_POST(self):
        if self.path != "/dispatch":
            return self.reply(404)
        length = int(self.headers.get("Content-Length", "0"))
        if not (0 < length <= 512 * 1024):
            return self.reply(400)
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return self.reply(400)
        try:
            work_q.put_nowait(payload)
            self.reply(202, b'{"accepted":true}')
        except queue.Full:
            self.reply(429)


if __name__ == "__main__":
    threading.Thread(target=worker_loop, daemon=True).start()
    print(f"dispatcher: listening on http://{BIND_HOST}:{BIND_PORT} -> {CODEX_BIN}", flush=True)
    http.server.ThreadingHTTPServer((BIND_HOST, BIND_PORT), Handler).serve_forever()
