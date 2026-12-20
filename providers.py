"""Fake providers for the agent demo. Nothing leaves the machine.

Both honour an Idempotency-Key the way Stripe's API does: the first request
for a key does the work and stores the result; a later request with the same
key gets the stored result back (replayed=True) and no second effect. The same
key with different arguments is refused (ProviderMismatch).

  FakeEmailProvider   one SQLite table `emails` (key UNIQUE).
  FakeChargeProvider  the checkout demo's store (store.py) reused as is:
                      begin() + finish(), two UNIQUE constraints, fenced.

Faults are a fixed plan: {call number: "lose_request" | "lose_reply" | "reject"}.
  reject        the provider answers 402 card_declined (charge only); no effect.
  lose_request  nothing reaches the provider; the caller sees a timeout.
  lose_reply    the provider COMMITS, then the reply is lost; the caller
                sees the same timeout and cannot tell the two apart.

honour_keys=False turns a provider into the naive baseline: every call is a
new effect, which is what an agent retry does to a provider (or a tool) that
takes no key.
"""

import json
import sqlite3

from actions import ProviderRejected, ProviderTimeout, args_hash
from store import Store, canonical_json, is_memory_uri, request_hash


class ProviderMismatch(Exception):
    pass


class _Base(object):
    kind = "?"

    def __init__(self, faults=None, honour_keys=True):
        self.faults = dict(faults or {})
        self.honour_keys = honour_keys
        self.calls = 0
        self.replays = 0
        self.lost_requests = 0
        self.lost_replies = 0

    def __call__(self, key, args):
        self.calls += 1
        fault = self.faults.get(self.calls)
        if fault == "lose_request":
            self.lost_requests += 1
            raise ProviderTimeout("%s: request lost" % self.kind)
        if fault == "reject":
            raise ProviderRejected(402, {"error": "card_declined"})
        if not self.honour_keys:
            key = "%s#%d" % (key, self.calls)   # naive: every call is new
        result = self._do(key, args)
        if result.get("replayed"):
            self.replays += 1
        if fault == "lose_reply":
            self.lost_replies += 1
            raise ProviderTimeout("%s: reply lost after commit" % self.kind)
        return result


class FakeEmailProvider(_Base):
    kind = "email"

    def __init__(self, path, clock, **kw):
        _Base.__init__(self, **kw)
        self.path = path
        self.clock = clock
        self._keeper = None
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS emails ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " key TEXT NOT NULL UNIQUE, args_hash TEXT NOT NULL,"
                " to_addr TEXT NOT NULL, subject TEXT NOT NULL,"
                " result_json TEXT NOT NULL, created_at REAL NOT NULL)")
        finally:
            if is_memory_uri(path):
                self._keeper = conn
            else:
                conn.close()

    def _connect(self):
        return sqlite3.connect(self.path, timeout=30, isolation_level=None,
                               uri=self.path.startswith("file:"))

    def _do(self, key, args):
        h = args_hash("send_email", args)
        conn = self._connect()
        try:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT args_hash, result_json FROM emails"
                               " WHERE key = ?", (key,)).fetchone()
            if row is not None:
                conn.execute("ROLLBACK")
                if row[0] != h:
                    raise ProviderMismatch("email key reused with other args")
                res = _json(row[1])
                res["replayed"] = True
                return res
            cur = conn.execute(
                "INSERT INTO emails (key, args_hash, to_addr, subject,"
                " result_json, created_at) VALUES (?, ?, ?, ?, '', ?)",
                (key, h, args["to"], args["subject"], self.clock()))
            res = {"id": "em_%06d" % cur.lastrowid, "object": "email",
                   "to": args["to"], "status": "sent"}
            conn.execute("UPDATE emails SET result_json = ? WHERE id = ?",
                         (canonical_json(res), cur.lastrowid))
            conn.execute("COMMIT")
            return res
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def count(self):
        conn = self._connect()
        try:
            return conn.execute("SELECT COUNT(*) FROM emails").fetchone()[0]
        finally:
            conn.close()


class FakeChargeProvider(_Base):
    """The checkout demo's charge store, called in-process."""
    kind = "charge"

    def __init__(self, path, clock, **kw):
        _Base.__init__(self, **kw)
        self.store = Store(path, clock=clock)

    def _do(self, key, args):
        body = {"amount": int(args["amount"]), "customer": args["customer"]}
        o = self.store.begin(key, request_hash("POST", "/charge", body))
        if o.kind == "mismatch":
            raise ProviderMismatch("charge key reused with other args")
        if o.kind == "replay":
            res = _json(o.body)
            res["replayed"] = True
            return res
        if o.kind == "in_flight":
            raise ProviderTimeout("charge: 409 in progress")

        def build(charge_id, created):
            return 201, {"id": "ch_%06d" % charge_id, "object": "charge",
                         "amount": body["amount"], "customer": body["customer"]}

        done = self.store.finish(o.rowid, o.fence, key, body["amount"],
                                 body["customer"], build)
        res = _json(done.body)
        if done.kind == "replay":
            res["replayed"] = True
        return res

    def count(self):
        return self.store.charge_count()


def _json(s):
    return json.loads(s)
