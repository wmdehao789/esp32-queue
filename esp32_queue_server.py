#!/usr/bin/env python3
"""Standalone esp32_cmd queue service for Altare / any Python 3 host.

API:
  POST /api/boss/promo/queue          enqueue {platform,title,body,image_url,tags}
  POST /api/boss/promo/queue/status   board status update {id,status,note,note_id}
  POST /api/boss/promo/queue/query    query {id} or {status,platform,limit}
  GET  /api/boss/promo/queue          query via ?id= / ?status=&platform=&limit=&wait=<sec>
                                      wait>0 enables long-poll (up to 20s), returns at once on new task
  GET  /api/boss/promo/queue/status   alias for ?id=
  POST /api/boss/wx/event             record {sender,time,body}
  GET  /api/boss/wx/event?since=<id>  poll {ok,has_new,count,last_id,events:[{id,sender,time,body}]}
  GET  /healthz                       liveness

Auth: X-Boss-Key (or X-Promo-Key / X-Access-Key / ?key=) == BOSS_KEY env.
Key is read from env BOSS_KEY or file BOSS_KEY_FILE; never hardcoded.
Fails closed: without BOSS_KEY the service refuses to start, unless
ALLOW_INSECURE_NO_AUTH=1 is set explicitly (local testing only).
Enqueue platform must be in ALLOWED_PLATFORMS (comma-separated env,
default "esp32_cmd,huawei_cmd,a11y_cmd_hw,a11y_shot_hw"); anything else is rejected.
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


def load_key():
    k = os.environ.get("BOSS_KEY", "").strip()
    if k:
        return k
    p = os.environ.get("BOSS_KEY_FILE", "").strip()
    if p and os.path.isfile(p):
        return open(p, encoding="utf-8").read().strip()
    return ""


BOSS_KEY = load_key()
ALLOW_INSECURE_NO_AUTH = os.environ.get("ALLOW_INSECURE_NO_AUTH", "").strip() == "1"


def load_allowed_platforms():
    raw = os.environ.get("ALLOWED_PLATFORMS", "").strip()
    if raw:
        return {p.strip() for p in raw.split(",") if p.strip()}
    return {"esp32_cmd", "huawei_cmd", "a11y_cmd_hw", "a11y_shot_hw"}


ALLOWED_PLATFORMS = load_allowed_platforms()
LOCK = threading.RLock()
TASK_SIGNAL = threading.Condition()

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
    con.execute("""CREATE TABLE IF NOT EXISTS wx_notify_event (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender TEXT DEFAULT '', event_time TEXT DEFAULT '', created_at TEXT DEFAULT '',
        body TEXT DEFAULT '')""")
    cols = {r[1] for r in con.execute("PRAGMA table_info(wx_notify_event)")}
    if "body" not in cols:
        con.execute("ALTER TABLE wx_notify_event ADD COLUMN body TEXT DEFAULT ''")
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
    platform = str(d.get("platform", "esp32_cmd") or "esp32_cmd").strip()
    if platform not in ALLOWED_PLATFORMS:
        raise ValueError("platform not allowed: %s" % platform)
    tid = "pq_" + uuid.uuid4().hex[:12]
    ts = now()
    with LOCK:
        con = db()
        try:
            con.execute("""INSERT INTO promo_queue
                (id, platform, image_url, title, body, tags, status, note, created_at, updated_at, note_id)
                VALUES (?,?,?,?,?,?,'pending','',?,?,'')""",
                (tid, platform, str(d.get("image_url", "")),
                 str(d.get("title", "")), str(d.get("body", "")), str(d.get("tags", "")),
                 ts, ts))
            con.commit()
            r = con.execute("SELECT * FROM promo_queue WHERE id=?", (tid,)).fetchone()
        finally:
            con.close()
    with TASK_SIGNAL:
        TASK_SIGNAL.notify_all()
    return row_dict(r)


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


# WeChat notification event: sender + timestamp + message body.
def _clean(s, limit):
    return str(s or "").replace("\r", " ").replace("\n", " ").strip()[:limit]


def insert_wx_event(d):
    sender = _clean(d.get("sender", ""), 80)
    if not sender:
        return None
    body = _clean(d.get("body", d.get("text", "")), 1000)
    t = _clean(d.get("time", ""), 32) or str(int(time.time() * 1000))
    with LOCK:
        con = db()
        try:
            cur = con.execute(
                "INSERT INTO wx_notify_event (sender, event_time, created_at, body) VALUES (?,?,?,?)",
                (sender, t, now(), body))
            con.commit()
            return {"ok": True, "id": int(cur.lastrowid), "time": t, "body": body}
        finally:
            con.close()


def wx_events(since=0, limit=50):
    limit = max(1, min(200, int(limit)))
    with LOCK:
        con = db()
        try:
            rows = con.execute(
                "SELECT id, sender, event_time, body FROM wx_notify_event "
                "WHERE id > ? ORDER BY id ASC LIMIT ?", (since, limit)).fetchall()
        finally:
            con.close()
    evs = [{"id": int(r["id"]), "sender": r["sender"], "time": r["event_time"],
            "body": (r["body"] if r["body"] is not None else "")} for r in rows]
    return {"ok": True, "has_new": bool(evs), "count": len(evs),
            "last_id": evs[-1]["id"] if evs else since, "events": evs}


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
        plats = [p for p in PLATFORM_ALIASES.get(plat, [plat]) if p in ALLOWED_PLATFORMS]
        if plats:
            cond.append("platform IN (%s)" % ",".join("?" * len(plats)))
            args.extend(plats)
        else:
            cond.append("1=0")
    tags = str(d.get("tags", "")).strip()
    if tags:
        cond.append("tags=?")
        args.append(tags)
    tasks = select_tasks(" AND ".join(cond), args, limit)
    return {"ok": True, "count": len(tasks), "tasks": tasks,
            "task": tasks[0] if len(tasks) == 1 else None}


def query_wait(d, wait):
    """Long-poll: hold up to wait seconds until a matching pending task appears."""
    if wait <= 0 or d.get("id"):
        return query(d)
    end = time.time() + min(20.0, float(wait))
    while True:
        r = query(d)
        if r["tasks"] or time.time() >= end:
            return r
        with TASK_SIGNAL:
            TASK_SIGNAL.wait(0.25)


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
            return ALLOW_INSECURE_NO_AUTH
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

    def do_GET(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/")
        qs = parse_qs(u.query)
        if path == "/healthz":
            return self._send(200, {"ok": True, "time": now()})
        if not self._authorized(qs):
            return self._send(401, {"ok": False, "error": "unauthorized"})
        if path == "/api/boss/wx/event":
            try:
                since = int(qs.get("since", ["0"])[0])
            except ValueError:
                since = 0
            try:
                limit = int(qs.get("limit", ["50"])[0])
            except ValueError:
                limit = 50
            return self._send(200, wx_events(since, limit))
        if path in ("/api/boss/promo/queue", "/api/boss/promo/queue/status"):
            d = {k: v[0] for k, v in qs.items()}
            try:
                wait = max(0, min(20, int(qs.get("wait", ["0"])[0] or 0)))
            except ValueError:
                wait = 0
            return self._send(200, query_wait(d, wait))
        return self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        path = u.path.rstrip("/")
        qs = parse_qs(u.query)
        if not self._authorized(qs):
            return self._send(401, {"ok": False, "error": "unauthorized"})
        d = self._body()
        if path == "/api/boss/wx/event":
            ev = insert_wx_event(d)
            if not ev:
                return self._send(400, {"ok": False, "error": "empty sender"})
            return self._send(200, ev)
        if path == "/api/boss/promo/queue":
            if not d.get("body") and not d.get("title"):
                return self._send(400, {"ok": False, "error": "empty task"})
            try:
                t = insert_task(d)
            except ValueError as e:
                return self._send(400, {"ok": False, "error": str(e)})
            return self._send(200, {"ok": True, "task": t, "tasks": [t], "count": 1})
        if path == "/api/boss/promo/queue/status":
            t = update_task(d)
            if not t:
                return self._send(404, {"ok": False, "error": "task not found"})
            return self._send(200, {"ok": True, "task": t})
        if path == "/api/boss/promo/queue/query":
            return self._send(200, query(d))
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
    if not BOSS_KEY and not ALLOW_INSECURE_NO_AUTH:
        raise SystemExit(
            "refusing to start: BOSS_KEY/BOSS_KEY_FILE not configured "
            "(set ALLOW_INSECURE_NO_AUTH=1 only for local testing)")
    db()
    srv = CakeHTTPServer(("0.0.0.0", PORT), Handler)
    print("esp32 queue listening on 0.0.0.0:%d db=%s auth=%s" %
          (PORT, DB_PATH, "on" if BOSS_KEY else "off"), flush=True)
    srv.serve_forever()
