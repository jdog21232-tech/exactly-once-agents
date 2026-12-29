"""Store policies: synchronous mode, lease release, sweep, and lazy expiry."""

import os
import sqlite3
import threading
import unittest
from unittest import mock

from server import ChargeServer
from store import KEY_TTL_SECONDS, Store, request_hash
from tests.helpers import FakeClock, post, temp_db

BODY = {"amount": 1000, "customer": "cus_demo"}
H = request_hash("POST", "/charge", BODY)


def build(charge_id, created):
    return 201, {"id": "ch_%06d" % charge_id, "created": created}


def sync_level(store):
    conn = store._connect()
    try:
        return conn.execute("PRAGMA synchronous").fetchone()[0]
    finally:
        conn.close()


class SynchronousModeTest(unittest.TestCase):
    def test_full_is_default(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("EOC_SQLITE_SYNC", None)
            s = Store(temp_db("sync"))
        self.assertEqual(s.synchronous, "FULL")
        self.assertEqual(sync_level(s), 2)  # 2 == FULL

    def test_normal_is_opt_in_by_env(self):
        with mock.patch.dict(os.environ, {"EOC_SQLITE_SYNC": "normal"}):
            s = Store(temp_db("syncn"))
        self.assertEqual((s.synchronous, sync_level(s)), ("NORMAL", 1))

    def test_unknown_mode_rejected(self):
        with self.assertRaises(ValueError):
            Store(temp_db("syncx"), synchronous="OFF")


class LeaseReleaseTest(unittest.TestCase):
    def test_store_release_is_fence_checked(self):
        clock = FakeClock()
        s = Store(temp_db("rel"), lease_seconds=5, clock=clock)
        a = s.begin("k", H)
        clock.advance(6)
        b = s.begin("k", H)                     # takeover, fence 2
        self.assertFalse(s.release(a.rowid, a.fence))  # stale worker: no-op
        self.assertEqual(s.begin("k", H).kind, "in_flight")  # B's lease intact
        self.assertTrue(s.release(b.rowid, b.fence))
        self.assertEqual(s.begin("k", H).reason, "takeover")

    def test_handled_failure_releases_now_next_retry_takes_over(self):
        class Flaky(ChargeServer):
            fails = 1

            def work(self, key, body):
                if self.fails:
                    self.fails -= 1
                    raise RuntimeError("card network said: try again")

        srv = Flaky(temp_db("relh"), port=0, lease_seconds=60, clock=FakeClock())
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        self.assertEqual(post(srv, BODY, key="kh").status, 500)
        # No waiting for the 60 s lease: released at the recovery point.
        r = post(srv, BODY, key="kh")
        self.assertEqual((r.status, r.replayed), (201, False))
        self.assertEqual(srv.store.get_key("kh")["fence"], 2)
        self.assertEqual(srv.store.charge_count(), 1)

    # The crash path (SimulatedCrash keeps the lease) is
    # tests.test_server.FailureModeTest.test_mode_b_fail_midway_lease_takeover_charges_once


class SweepPolicyTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()

    def test_sweep_skips_live_lease_whatever_its_age(self):
        s = Store(temp_db("sweep"), lease_seconds=KEY_TTL_SECONDS * 2, clock=self.clock)
        s.begin("k", H)
        self.clock.advance(KEY_TTL_SECONDS + 1)
        self.assertEqual(s.sweep(), 0)
        self.assertIsNotNone(s.get_key("k"))

    def test_sweep_removes_abandoned_in_progress(self):
        s = Store(temp_db("sweepa"), lease_seconds=5, clock=self.clock)
        s.begin("k", H)
        self.clock.advance(KEY_TTL_SECONDS + 1)
        self.assertEqual(s.sweep(), 1)
        self.assertIsNone(s.get_key("k"))


class LazyExpiryTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.s = Store(temp_db("ttl"), lease_seconds=5, clock=self.clock)
        first = self.s.begin("k", H)
        self.s.finish(first.rowid, first.fence, "k", 1000, "cus_demo", build)
        self.first = first

    def test_within_24h_replays(self):
        self.clock.advance(KEY_TTL_SECONDS - 1)
        self.assertEqual(self.s.begin("k", H).kind, "replay")

    def test_after_25h_same_payload_is_new_charge_not_replay(self):
        self.clock.advance(25 * 3600)
        o = self.s.begin("k", H)   # no sweep was run
        self.assertEqual((o.kind, o.reason), ("proceed", "expired_new"))
        self.assertGreater(o.rowid, self.first.rowid)
        self.assertEqual(self.s.finish(o.rowid, o.fence, "k", 1000, "cus_demo",
                                       build).kind, "created")
        self.assertEqual(self.s.charge_count("k"), 2)
        conn = sqlite3.connect(self.s.path)
        try:  # the old charge row is untouched
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM charges WHERE key_rowid = ?",
                (self.first.rowid,)).fetchone()[0], 1)
        finally:
            conn.close()

    def test_after_25h_different_payload_is_new_not_422(self):
        self.clock.advance(25 * 3600)
        h2 = request_hash("POST", "/charge", {"amount": 5, "customer": "cus_demo"})
        self.assertEqual(self.s.begin("k", h2).reason, "expired_new")


if __name__ == "__main__":
    unittest.main()
