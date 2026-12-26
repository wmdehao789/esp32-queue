#!/usr/bin/env python3
"""Standalone esp32_cmd queue service for Altare / any Python 3 host.

API:
  POST /api/boss/promo/queue          enqueue {platform,title,body,image_url,tags}
  POST /api/boss/promo/queue/status   board status update {id,status,note,note_id}
  POST /api/boss/promo/queue/query    query {id} or {status,platform,limit}
  GET  /api/boss/promo/queue          query via ?id= / ?status=&platform=&limit=
  GET  /api/boss/promo/queue/status   alias for ?id=
  GET  /healthz                       liveness

Auth: X-Boss-Key (or X-Promo-Key / X-Access-Key / ?key=) == BOSS_KEY env.
Key is read from env BOSS_KEY or file BOSS_KEY_FILE; never hardcoded.
"""
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", "8080"))
DB_PATH = os.environ.get("DB_PATH", "/opt/esp32-queue/queue.db")
# Relay queues that must stay served by the legacy server (avoids Aliyun DuckDNS domain block for clients).
# Huawei phone helper keeps polling http://121.41.61.196 by direct IP; clients call this Altare HTTPS URL.
OLD_SERVER_URL = os.environ.get("OLD_SERVER_URL", "http://121.41.61.196").rstrip("/")
PROXY_PLATFORMS = set(
    (os.environ.get("PROXY_PLATFORMS", "a11y_cmd_hw")).split()
)
PROXY_PLATFORMS = {p.strip() for p in PROXY_PLATFORMS if p.strip()}


def load_key():
    k = os.environ.get("BOSS_KEY", "").strip()
    if k:
        return k
    p = os.environ.get("BOSS_KEY_FILE", "").strip()
    if p and os.path.isfile(p):
        return open(p, encoding="utf-8").read().strip()
    return ""


BOSS_KEY = load_key()
LOCK = threading.RLock()

COLS = ("id", "platform", "image_url", "title", "body", "tags",
        "status", "note", "created_at", "updated_at", "note_id")


def db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    con.execute("""CREATE TABLE IF NOT EXISTS promo_queue (
        id TEXT PRIMARY KEY, platform TEXT DEFAULT '', image_url TEXT DEFAULT '',
        title TEXT DEFAULT '', body TEXT DEFAULT '', tags TEXT DEFAULT '',
        status TEXT DEFAULT 'pending', note TEXT DEFAULT '',
        created_at TEXT DEFAULT '', updated_at TEXT DEFAULT '', note_id TEXT DEFAULT '')""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_pq_stat_plat ON promo_queue(status, platform, created_at)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_pq_created ON promo_queue(created_at)")
    con.commit()
    return con


def row_dict(r):
    return {c: (r[c] if r[c] is not None else "") for c in COLS}


def now():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def select_tasks(cond, args, limit=100):
    with LOCK:
        con = db()
        try:
            q = "SELECT * FROM promo_queue"
            if cond:
                q += " WHERE " + cond
            q += " ORDER BY created_at ASC LIMIT ?"
            rows = con.execute(q, tuple(args) + (max(1, min(500, int(limit))),)).fetchall()
            return [row_dict(r) for r in rows]
        finally:
            con.close()


def insert_task(d):
    tid = "pq_" + uuid.uuid4().hex[:12]
    ts = now()
    with LOCK:
        con = db()
        try:
            con.execute("""INSERT INTO promo_queue
                (id, platform, image_url, title, body, tags, status, note, created_at, updated_at, note_id)
                VALUES (?,?,?,?,?,?,'pending','',?,?,'')""",
                (tid, str(d.get("platform", "esp32_cmd")), str(d.get("image_url", "")),
                 str(d.get("title", "")), str(d.get("body", "")), str(d.get("tags", "")),
                 ts, ts))
            con.commit()
            r = con.execute("SELECT * FROM promo_queue WHERE id=?", (tid,)).fetchone()
            return row_dict(r)
        finally:
            con.close()


def update_task(d):
    tid = str(d.get("id", "")).strip()
    if not tid:
        return None
    allowed = {"status", "note", "note_id"}
    sets = [k + "=?" for k in allowed if k in d]
    if not sets:
        return None
    sets.append("updated_at=?")
    args = [str(d[k]) for k in allowed if k in d] + [now(), tid]
    with LOCK:
        con = db()
        try:
            con.execute("UPDATE promo_queue SET " + ",".join(sets) + " WHERE id=?", args)
            con.commit()
            r = con.execute("SELECT * FROM promo_queue WHERE id=?", (tid,)).fetchone()
            return row_dict(r) if r else None
        finally:
            con.close()


# Board firmware hardcodes platform=esp32_cmd in its poll URL.
# Alias map lets the Huawei board consume the dedicated huawei_cmd queue without reflashing,
# while huawei_cmd is never returned to other platform polls (e.g. OPPO a11y_cmd).
def load_platform_aliases():
    raw = os.environ.get("PLATFORM_ALIASES", "").strip()
    if raw:
        try:
            m = json.loads(raw)
            if isinstance(m, dict):
                return {str(k): [str(x) for x in v] for k, v in m.items() if isinstance(v, list)}
        except Exception:
            pass
    return {"esp32_cmd": ["esp32_cmd", "huawei_cmd"]}


PLATFORM_ALIASES = load_platform_aliases()


def query(d):
    limit = int(d.get("limit", 100) or 100)
    limit = max(1, min(500, limit))
    tid = str(d.get("id", "")).strip()
    if tid:
        tasks = select_tasks("id=?", (tid,), 1)
        return {"ok": True, "count": len(tasks), "tasks": tasks, "task": tasks[0] if tasks else None}
    cond, args = [], []
    st = str(d.get("status", "")).strip()
    if st:
        cond.append("status=?")
        args.append(st)
    plat = str(d.get("platform", "")).strip()
    if plat:
        plats = PLATFORM_ALIASES.get(plat, [plat])
        cond.append("platform IN (%s)" % ",".join("?" * len(plats)))
        args.extend(plats)
    tags = str(d.get("tags", "")).strip()
    if tags:
        cond.append("tags=?")
        args.append(tags)
    tasks = select_tasks(" AND ".join(cond), args, limit)
    return {"ok": True, "count": len(tasks), "tasks": tasks,
            "task": tasks[0] if len(tasks) == 1 else None}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, obj):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def _authorized(self, qs):
        if not BOSS_KEY:
            return True
        hdr = (self.headers.get("X-Boss-Key") or self.headers.get("X-Promo-Key")
               or self.headers.get("X-Access-Key") or "")
        qk = qs.get("key", [""])[0]
        import hmac
        return hmac.compare_digest(hdr or qk, BOSS_KEY)

    def _body(self):
        try:
            n = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return {}
        if n <= 0 or n > 1024 * 1024:
            return {}
        try:
            obj = json.loads(self.rfile.read(n).decode("utf-8"))
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def _proxy_old(self, method, subpath, query_str="", payload=None):
        import urllib.error
        import urllib.request
        url = OLD_SERVER_URL + subpath + (("?" + query_str) if query_str else "")
        data = None
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, method=method, headers={
            "X-Boss-Key": BOSS_KEY,
            "User-Agent": "CaicaiRelay/1.0",
            "Content-Type": "application/json; charset=utf-8",
            "Connection": "close",
        })
        try:
            with urllib.request.urlopen(req, timeout=12) as r:
                self._send_raw(r.status, r.read())
        except urllib.error.HTTPError as e:
            self._send_raw(e.code, e.read())
        except Exception as e:
            self._send(502, {"ok": False, "error": "relay to old server failed: " + str(e)})

    def _send_raw(self, code, raw):
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/")
        qs = parse_qs(u.query)
        if path == "/healthz":
            return self._send(200, {"ok": True, "time": now()})
        if not self._authorized(qs):
            return self._send(401, {"ok": False, "error": "unauthorized"})
        if path in ("/api/boss/promo/queue", "/api/boss/promo/queue/status"):
            d = {k: v[0] for k, v in qs.items()}
            plat = str(d.get("platform", "")).strip()
            tid = str(d.get("id", "")).strip()
            if plat in PROXY_PLATFORMS:
                return self._proxy_old("GET", "/api/boss/promo/queue", u.query)
            r = query(d)
            if tid and r.get("count", 0) == 0:
                return self._proxy_old("GET", "/api/boss/promo/queue", u.query)
            return self._send(200, r)
        return self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/")
        qs = parse_qs(u.query)
        if not self._authorized(qs):
            return self._send(401, {"ok": False, "error": "unauthorized"})
        d = self._body()
        plat = str(d.get("platform", "")).strip()
        if path == "/api/boss/promo/queue":
            if plat in PROXY_PLATFORMS:
                return self._proxy_old("POST", "/api/boss/promo/queue", payload=d)
            if not d.get("body") and not d.get("title"):
                return self._send(400, {"ok": False, "error": "empty task"})
            t = insert_task(d)
            return self._send(200, {"ok": True, "task": t, "tasks": [t], "count": 1})
        if path == "/api/boss/promo/queue/status":
            t = update_task(d)
            if t:
                return self._send(200, {"ok": True, "task": t})
            return self._proxy_old("POST", "/api/boss/promo/queue/status", payload=d)
        if path == "/api/boss/promo/queue/query":
            if plat in PROXY_PLATFORMS:
                return self._proxy_old("POST", "/api/boss/promo/queue/query", payload=d)
            r = query(d)
            if str(d.get("id", "")).strip() and r.get("count", 0) == 0:
                return self._proxy_old("POST", "/api/boss/promo/queue/query", payload=d)
            return self._send(200, r)
        return self._send(404, {"ok": False, "error": "not found"})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "X-Boss-Key, Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Content-Length", "0")
        self.end_headers()


class CakeHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256


if __name__ == "__main__":
    db()
    srv = CakeHTTPServer(("0.0.0.0", PORT), Handler)
    print("esp32 queue listening on 0.0.0.0:%d db=%s auth=%s" %
          (PORT, DB_PATH, "on" if BOSS_KEY else "off"), flush=True)
    srv.serve_forever()
