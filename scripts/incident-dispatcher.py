#!/usr/bin/env python3
"""Host-side incident recorder. Authenticated; stores bundles and sends notifications only."""
import hmac, http.server, json, os, queue, re, sys, threading, urllib.request
from pathlib import Path

env = os.environ.get
BIND_HOST, BIND_PORT = env("DISPATCHER_BIND", "172.17.0.1"), int(env("DISPATCHER_PORT", "7479"))
INCIDENT_DIR = Path(env("INCIDENT_DIR", "/home/bryce/videos-incidents"))
ENV_FILE = Path(env("STREAMD_ENV_FILE", "/home/bryce/stremio-mini/config/env"))
TOKEN = env("INCIDENT_DISPATCH_TOKEN", "")

if len(TOKEN) < 24:
    sys.exit("dispatcher: INCIDENT_DISPATCH_TOKEN (24+ chars) is required")
INCIDENT_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
work_q: queue.Queue[dict] = queue.Queue(maxsize=16)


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


IID_RE = re.compile(r"^inc-[0-9]{1,12}-[A-Za-z0-9_.:-]{1,40}$")
TEXT_FIELDS = ("code", "diagnosticId", "mediaId", "mediaType", "platform", "source")


def clean(v, limit: int = 120) -> str:
    return "".join(c for c in str(v if v is not None else "-") if c.isprintable())[:limit] or "-"


def record_incident(payload: dict) -> None:
    """Store the bundle and notify; never executes anything derived from the payload."""
    iid = payload.get("incidentId")
    if not isinstance(iid, str) or not IID_RE.fullmatch(iid):
        print("dispatcher: rejected incident with invalid id", flush=True)
        return
    root = INCIDENT_DIR.resolve()
    bundle_path = (root / f"{iid}.json").resolve()
    if bundle_path.parent != root:
        return
    try:
        fd = os.open(bundle_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    except FileExistsError:
        return
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    code, diag = clean(payload.get("code"), 64), clean(payload.get("diagnosticId"), 40)
    print(f"dispatcher: recorded {iid} ({code})", flush=True)
    notify(f"[Videos] {code} ({diag})", f"Incident {iid} recorded for manual review.\nMedia: {clean(payload.get('mediaId'))}\nBundle: {bundle_path}")


def worker_loop() -> None:
    while True:
        payload = work_q.get()
        try:
            record_incident(payload)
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
            self.reply(200, json.dumps({"ok": True, "queued": work_q.qsize()}).encode())
        else:
            self.reply(404)

    def do_POST(self):
        if self.path != "/dispatch":
            return self.reply(404)
        if not hmac.compare_digest(self.headers.get("Authorization", "").encode(), f"Bearer {TOKEN}".encode()):
            return self.reply(401)
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return self.reply(400)
        if not (0 < length <= 512 * 1024):
            return self.reply(400)
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError
        except Exception:
            return self.reply(400)
        try:
            work_q.put_nowait(payload)
            self.reply(202, b'{"accepted":true}')
        except queue.Full:
            self.reply(429)


if __name__ == "__main__":
    threading.Thread(target=worker_loop, daemon=True).start()
    print(f"dispatcher: listening on http://{BIND_HOST}:{BIND_PORT} ", flush=True)
    http.server.ThreadingHTTPServer((BIND_HOST, BIND_PORT), Handler).serve_forever()
