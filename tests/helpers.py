"""Shared test helpers (stdlib only).

Temp DBs go under $EOC_TMPDIR (set it to keep temp files in one place)
or the system temp dir. Tests never delete anything.
"""

import http.client
import json
import os
import tempfile
import threading


def temp_db(name="t"):
    base = os.environ.get("EOC_TMPDIR") or tempfile.gettempdir()
    os.makedirs(base, exist_ok=True)
    return os.path.join(tempfile.mkdtemp(prefix="eoc-%s-" % name, dir=base), "charges.db")


class FakeClock(object):
    def __init__(self, start=1_800_000_000.0):
        self.now = start
        self._lock = threading.Lock()

    def __call__(self):
        with self._lock:
            return self.now

    def advance(self, seconds):
        with self._lock:
            self.now += seconds


class Response(object):
    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers  # list of (name, value) in wire order
        self.body = body        # raw bytes

    def header(self, name):
        for k, v in self.headers:
            if k.lower() == name.lower():
                return v
        return None

    @property
    def json(self):
        return json.loads(self.body.decode("utf-8"))

    @property
    def replayed(self):
        return self.header("Idempotent-Replayed") == "true"


def post(server, body, key=None, path="/charge", raw=None, timeout=30, extra=None):
    """POST and return Response. Raises on connection drop (chaos)."""
    host, port = server.server_address
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        payload = raw if raw is not None else json.dumps(body).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if key is not None:
            headers["Idempotency-Key"] = key
        headers.update(extra or {})
        conn.request("POST", path, body=payload, headers=headers)
        r = conn.getresponse()
        return Response(r.status, r.getheaders(), r.read())
    finally:
        conn.close()


_FAST = None
SLOW_DISK_SKIP = ("slow disk: exact-sequence check skipped (invariants passed). "
                  "Remedy: run on local disk, e.g. EOC_TMPDIR=/tmp/eoc python3 -m unittest")
SLOW_DISK_SKIP_DEMO = ("slow disk: full demo not run (its timing margins need local disk). "
                       "Remedy: run on local disk, e.g. EOC_TMPDIR=/tmp/eoc python3 demo.py")


def disk_is_fast(limit=0.03):
    """True if a Phase 1 + Phase 2 cycle in the temp dir averages under
    `limit` seconds. The exact-sequence (determinism) asserts rely on timing
    margins of ~0.2 s that a slow, fsync-bound drive breaks."""
    global _FAST
    if _FAST is None:
        import time
        from store import Store, request_hash
        s = Store(temp_db("probe"))
        h = request_hash("POST", "/charge", {"amount": 1, "customer": "p"})
        t0 = time.monotonic()
        for i in range(3):
            o = s.begin("probe-%d" % i, h)
            s.finish(o.rowid, o.fence, "probe-%d" % i, 1, "p",
                     lambda cid, created: (201, {"id": cid}))
        _FAST = (time.monotonic() - t0) / 3 < limit
    return _FAST
