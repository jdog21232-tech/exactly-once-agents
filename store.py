"""Idempotency store for the fake charge API (SQLite, stdlib only).

Two short transactions per request (see README.md, "How it works"):

  Phase 1  begin():  claim the key (or replay / 422 / 409 / lease takeover).
  Phase 2  finish(): insert the charge AND mark the key complete in ONE
                     transaction, fenced by the lease token.

Guarantees enforced by the database itself, not only by code paths:
  * keys.key is UNIQUE: one live record per idempotency key.
  * charges.key_rowid is UNIQUE: one charge per keys row. Rows use
    AUTOINCREMENT so a swept key that is reused gets a NEW rowid (SQLite
    would otherwise be free to hand the old rowid out again).
  * keys.fence grows by 1 on every lease grant; Phase 2 only commits if its
    fence still matches, so a worker revived after losing its lease cannot
    overwrite anything (its charge insert is rolled back with it).
"""

import hashlib
import json
import math
import os
import sqlite3
import time

DEFAULT_LEASE_SECONDS = 5.0
KEY_TTL_SECONDS = 24 * 60 * 60
SYNC_MODES = ("FULL", "NORMAL")

SCHEMA = """
CREATE TABLE IF NOT EXISTS keys (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    key           TEXT    NOT NULL UNIQUE,
    request_hash  TEXT    NOT NULL,
    status        TEXT    NOT NULL CHECK (status IN ('in_progress', 'complete')),
    response_code INTEGER,
    response_json TEXT,
    lease_until   REAL,
    fence         INTEGER NOT NULL,
    attempts      INTEGER NOT NULL,
    created_at    REAL    NOT NULL
);
CREATE TABLE IF NOT EXISTS charges (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    key_rowid  INTEGER NOT NULL UNIQUE,
    key        TEXT    NOT NULL,
    amount     INTEGER NOT NULL CHECK (amount > 0),
    customer   TEXT    NOT NULL,
    created_at REAL    NOT NULL
);
"""


def is_memory_uri(path):
    return path.startswith("file:") and "mode=memory" in path


def canonical_json(obj):
    """Stable bytes for hashing and for stored responses."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def request_hash(method, path, body):
    """sha256 over method + path + canonical JSON of the VALIDATED body."""
    raw = "%s %s\n%s" % (method.upper(), path, canonical_json(body))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class Outcome(object):
    """Result of begin()/finish(). kind is one of:

    proceed   -> caller owns the lease (rowid, fence set); do the work
    created   -> Phase 2 committed; code/body is the fresh response
    replay    -> stored response; code/body must be sent byte-identical
    mismatch  -> same key, different request hash (422)
    in_flight -> another attempt holds a live lease (409, retry_after secs)
    """

    __slots__ = ("kind", "rowid", "fence", "code", "body", "retry_after", "reason")

    def __init__(self, kind, rowid=None, fence=None, code=None, body=None,
                 retry_after=None, reason=None):
        self.kind = kind
        self.rowid = rowid
        self.fence = fence
        self.code = code
        self.body = body
        self.retry_after = retry_after
        self.reason = reason

    def __repr__(self):
        return "Outcome(%s, reason=%s, fence=%s, code=%s)" % (
            self.kind, self.reason, self.fence, self.code)


class Store(object):
    def __init__(self, path, lease_seconds=DEFAULT_LEASE_SECONDS, clock=time.time,
                 synchronous=None):
        # CP2 Q1: FULL is the default. NORMAL is an opt-in test/demo knob for
        # slow drives (env EOC_SQLITE_SYNC=NORMAL): under WAL a commit still
        # survives a process crash, but an OS crash / power cut could lose
        # the last commits.
        sync = (synchronous or os.environ.get("EOC_SQLITE_SYNC") or "FULL").upper()
        if sync not in SYNC_MODES:
            raise ValueError("synchronous must be one of %s" % (SYNC_MODES,))
        self.synchronous = sync
        self.path = path
        self.lease_seconds = float(lease_seconds)
        self.clock = clock
        # A "file:...?mode=memory&cache=shared" URI is an in-memory database
        # (used by the agent simulator so a 500-seed sweep never touches a
        # disk). It lives while one connection is open, so keep one.
        self._keeper = None
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)
        finally:
            if is_memory_uri(path):
                self._keeper = conn
            else:
                conn.close()

    # -- plumbing ---------------------------------------------------------
    def _connect(self):
        # One connection per call: sqlite3 connections are not shared across
        # the server's threads. Autocommit mode + explicit BEGIN IMMEDIATE so
        # each phase takes the write lock up front (no upgrade deadlocks).
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None,
                               uri=self.path.startswith("file:"))
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=%s" % self.synchronous)
        return conn

    def _retry_after(self, row, now):
        remaining = (row["lease_until"] or now) - now
        return max(1, int(math.ceil(remaining)))

    def _answer_from_row(self, row, now, reason):
        """What to tell a caller that lost a race: replay if done, else 409."""
        if row is not None and row["status"] == "complete":
            return Outcome("replay", rowid=row["id"], code=row["response_code"],
                           body=row["response_json"], reason=reason)
        return Outcome("in_flight",
                       retry_after=self._retry_after(row, now) if row else 1,
                       reason=reason)

    # -- Phase 1 ----------------------------------------------------------
    def begin(self, key, req_hash):
        now = self.clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM keys WHERE key = ?", (key,)).fetchone()
            expired = None
            if (row is not None and row["status"] == "complete"
                    and row["created_at"] < now - KEY_TTL_SECONDS):
                # CP2 Q4 lazy expiry: a completed record past the 24 h window
                # is gone for good; this request is a NEW operation (fresh
                # rowid via AUTOINCREMENT, old charge untouched).
                conn.execute("DELETE FROM keys WHERE id = ?", (row["id"],))
                expired, row = row["id"], None
            if row is None:
                cur = conn.execute(
                    "INSERT INTO keys (key, request_hash, status, lease_until,"
                    " fence, attempts, created_at)"
                    " VALUES (?, ?, 'in_progress', ?, 1, 1, ?)",
                    (key, req_hash, now + self.lease_seconds, now))
                conn.execute("COMMIT")
                return Outcome("proceed", rowid=cur.lastrowid, fence=1,
                               reason="new" if expired is None else "expired_new")
            if row["request_hash"] != req_hash:
                conn.execute("ROLLBACK")
                return Outcome("mismatch", rowid=row["id"], reason="hash_differs")
            if row["status"] == "complete":
                conn.execute("ROLLBACK")
                return Outcome("replay", rowid=row["id"], code=row["response_code"],
                               body=row["response_json"], reason="complete")
            if row["lease_until"] is not None and row["lease_until"] > now:
                conn.execute("ROLLBACK")
                return Outcome("in_flight", rowid=row["id"],
                               retry_after=self._retry_after(row, now),
                               reason="lease_live")
            # in_progress with an expired lease: the earlier attempt died
            # midway. Take over with a new fence token.
            fence = row["fence"] + 1
            conn.execute(
                "UPDATE keys SET fence = ?, lease_until = ?, attempts = attempts + 1"
                " WHERE id = ?",
                (fence, now + self.lease_seconds, row["id"]))
            conn.execute("COMMIT")
            return Outcome("proceed", rowid=row["id"], fence=fence, reason="takeover")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    # -- recovery point: handled failure before Phase 2 ----------------------
    def release(self, rowid, fence):
        """CP2 Q2: release the lease NOW after a HANDLED failure where nothing
        durable happened after Phase 1 (the recovery point is "Phase 1 done,
        no side effects"), so the next retry takes over at once instead of
        waiting for expiry. Fence-checked: a worker that already lost its
        lease releases nothing. A crash (or any doubt about whether a side
        effect committed) never calls this; lease expiry decides then.
        Returns True if this worker's lease was released."""
        now = self.clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE keys SET lease_until = ?"
                " WHERE id = ? AND fence = ? AND status = 'in_progress'",
                (now, rowid, fence))
            conn.execute("COMMIT")
            return cur.rowcount == 1
        finally:
            conn.close()

    # -- Phase 2 ----------------------------------------------------------
    def finish(self, rowid, fence, key, amount, customer, build_response):
        """Insert the charge and complete the key atomically.

        build_response(charge_id, created) -> (code, body_dict). The body is
        stored as canonical JSON and that exact string is what gets sent now
        and on every replay.
        """
        now = self.clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    "INSERT INTO charges (key_rowid, key, amount, customer, created_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (rowid, key, amount, customer, now))
            except sqlite3.IntegrityError:
                # A charge for this keys row already exists: someone else
                # finished first. Never a 500 -> answer from the stored row.
                conn.execute("ROLLBACK")
                return self._answer_from_row(self._row_by_id(conn, rowid), now,
                                             "unique_conflict")
            code, body = build_response(cur.lastrowid, int(now))
            body_json = canonical_json(body)
            upd = conn.execute(
                "UPDATE keys SET status = 'complete', response_code = ?,"
                " response_json = ?, lease_until = NULL"
                " WHERE id = ? AND fence = ? AND status = 'in_progress'",
                (code, body_json, rowid, fence))
            if upd.rowcount != 1:
                # Fenced out: our lease was taken over. Roll back the WHOLE
                # transaction, charge included.
                conn.execute("ROLLBACK")
                return self._answer_from_row(self._row_by_id(conn, rowid), now,
                                             "fenced_out")
            conn.execute("COMMIT")
            return Outcome("created", rowid=rowid, fence=fence, code=code,
                           body=body_json, reason="committed")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    # -- Phase 2, generic (agent action ledger) ----------------------------
    def complete(self, rowid, fence, code, body):
        """Store a result and complete the key, fenced by the lease token.

        Used by the agent action ledger (actions.py), where the side effect
        lives in another system and only the RESULT is stored here. body is a
        dict; it is stored as canonical JSON. Returns Outcome created, or
        (fenced out / already complete) the answer from the stored row.
        """
        now = self.clock()
        body_json = canonical_json(body)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            upd = conn.execute(
                "UPDATE keys SET status = 'complete', response_code = ?,"
                " response_json = ?, lease_until = NULL"
                " WHERE id = ? AND fence = ? AND status = 'in_progress'",
                (code, body_json, rowid, fence))
            if upd.rowcount != 1:
                conn.execute("ROLLBACK")
                return self._answer_from_row(self._row_by_id(conn, rowid), now,
                                             "fenced_out")
            conn.execute("COMMIT")
            return Outcome("created", rowid=rowid, fence=fence, code=code,
                           body=body_json, reason="committed")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    # -- housekeeping / inspection ---------------------------------------
    def sweep(self, max_age=KEY_TTL_SECONDS):
        """Delete key records older than max_age (policy: 24 h window).

        CP2 Q3: a row whose lease is still live is never swept, whatever its
        age; an in_progress row older than 24 h with an expired lease is
        abandoned and is swept.

        Charges are the money ledger and are never deleted. A key reused
        after its record is swept is a NEW operation and may charge again;
        that is the documented meaning of a 24 h idempotency window.
        """
        now = self.clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "DELETE FROM keys WHERE created_at < ?"
                " AND (lease_until IS NULL OR lease_until <= ?)",
                (now - max_age, now))
            conn.execute("COMMIT")
            return cur.rowcount
        finally:
            conn.close()

    def _row_by_id(self, conn, rowid):
        return conn.execute("SELECT * FROM keys WHERE id = ?", (rowid,)).fetchone()

    def get_key(self, key):
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM keys WHERE key = ?", (key,)).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def charge_count(self, key=None):
        conn = self._connect()
        try:
            if key is None:
                return conn.execute("SELECT COUNT(*) FROM charges").fetchone()[0]
            return conn.execute("SELECT COUNT(*) FROM charges WHERE key = ?",
                                (key,)).fetchone()[0]
        finally:
            conn.close()
