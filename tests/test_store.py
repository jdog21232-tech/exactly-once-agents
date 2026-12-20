"""Store-level tests: Phase 1 / Phase 2 semantics, fencing, unique guard, sweep."""

import sqlite3
import threading
import unittest

from store import KEY_TTL_SECONDS, Store, canonical_json, request_hash
from tests.helpers import FakeClock, temp_db

BODY = {"amount": 1000, "customer": "cus_demo"}
H = request_hash("POST", "/charge", BODY)


def build(charge_id, created):
    return 201, {"id": "ch_%06d" % charge_id, "amount": 1000, "created": created}


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.store = Store(temp_db("store"), lease_seconds=5, clock=self.clock)

    def finish(self, outcome, key="k1"):
        return self.store.finish(outcome.rowid, outcome.fence, key, 1000,
                                 "cus_demo", build)

    # -- hashing ----------------------------------------------------------
    def test_request_hash_ignores_key_order_but_not_values(self):
        a = request_hash("POST", "/charge", {"amount": 1, "customer": "x"})
        b = request_hash("post", "/charge", {"customer": "x", "amount": 1})
        c = request_hash("POST", "/charge", {"amount": 2, "customer": "x"})
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)

    # -- Phase 1 ----------------------------------------------------------
    def test_new_key_proceeds_with_fence_1(self):
        o = self.store.begin("k1", H)
        self.assertEqual((o.kind, o.reason, o.fence), ("proceed", "new", 1))
        row = self.store.get_key("k1")
        self.assertEqual(row["status"], "in_progress")
        self.assertEqual(row["lease_until"], self.clock() + 5)

    def test_live_lease_gives_in_flight_with_retry_after(self):
        self.store.begin("k1", H)
        self.clock.advance(1.5)
        o = self.store.begin("k1", H)
        self.assertEqual((o.kind, o.reason), ("in_flight", "lease_live"))
        self.assertEqual(o.retry_after, 4)  # ceil(3.5)

    def test_hash_mismatch_wins_over_in_progress_and_complete(self):
        o = self.store.begin("k1", H)
        other = request_hash("POST", "/charge", {"amount": 999, "customer": "cus_demo"})
        self.assertEqual(self.store.begin("k1", other).kind, "mismatch")
        self.finish(o)
        self.assertEqual(self.store.begin("k1", other).kind, "mismatch")
        self.assertEqual(self.store.charge_count(), 1)

    def test_complete_key_replays_exact_stored_body(self):
        o = self.store.begin("k1", H)
        done = self.finish(o)
        self.assertEqual(done.kind, "created")
        r = self.store.begin("k1", H)
        self.assertEqual((r.kind, r.code, r.body), ("replay", 201, done.body))

    def test_expired_lease_is_taken_over_with_bumped_fence(self):
        self.store.begin("k1", H)
        self.clock.advance(5.01)
        o = self.store.begin("k1", H)
        self.assertEqual((o.kind, o.reason, o.fence), ("proceed", "takeover", 2))
        self.assertEqual(self.store.get_key("k1")["attempts"], 2)

    def test_lease_seconds_is_configurable(self):
        s = Store(temp_db("lease"), lease_seconds=0.2, clock=self.clock)
        s.begin("k1", H)
        self.clock.advance(0.21)
        self.assertEqual(s.begin("k1", H).reason, "takeover")

    # -- Phase 2 + fencing -------------------------------------------------
    def test_fencing_revived_worker_after_new_holder_completed(self):
        """A (fence 1) stalls past its lease, B takes over (fence 2) and
        completes. A wakes and runs Phase 2: the charges UNIQUE guard fires,
        the tx rolls back, A gets B's stored response; nothing overwritten."""
        a = self.store.begin("k1", H)
        self.clock.advance(6)
        b = self.store.begin("k1", H)
        done_b = self.finish(b)
        done_a = self.finish(a)
        self.assertEqual((done_a.kind, done_a.reason), ("replay", "unique_conflict"))
        self.assertEqual(done_a.body, done_b.body)
        self.assertEqual(self.store.get_key("k1")["response_json"], done_b.body)
        self.assertEqual(self.store.charge_count(), 1)

    def test_fencing_revived_worker_before_new_holder_completes(self):
        """A wakes while B still holds the lease: A's charge insert succeeds
        inside its tx but the fenced UPDATE matches 0 rows, so the WHOLE tx
        (charge included) rolls back and A is told 409. B then completes."""
        a = self.store.begin("k1", H)
        self.clock.advance(6)
        b = self.store.begin("k1", H)
        done_a = self.finish(a)
        self.assertEqual((done_a.kind, done_a.reason), ("in_flight", "fenced_out"))
        self.assertEqual(self.store.charge_count(), 0)
        self.assertEqual(self.store.get_key("k1")["status"], "in_progress")
        done_b = self.finish(b)
        self.assertEqual(done_b.kind, "created")
        self.assertEqual(self.store.charge_count(), 1)
        # A retrying now gets the replay of B's charge.
        self.assertEqual(self.finish(a).reason, "unique_conflict")
        self.assertEqual(self.store.charge_count(), 1)

    def test_db_unique_guard_on_key_rowid(self):
        o = self.store.begin("k1", H)
        self.finish(o)
        conn = sqlite3.connect(self.store.path)
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("INSERT INTO charges (key_rowid, key, amount, customer,"
                             " created_at) VALUES (?, 'k1', 1, 'x', 0)", (o.rowid,))
        finally:
            conn.close()

    def test_schema_rejects_non_positive_amount(self):
        conn = sqlite3.connect(self.store.path)
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("INSERT INTO charges (key_rowid, key, amount, customer,"
                             " created_at) VALUES (99, 'k', 0, 'x', 0)")
        finally:
            conn.close()

    # -- concurrency --------------------------------------------------------
    def test_concurrent_full_flows_same_key_charge_once(self):
        s = Store(temp_db("conc"), lease_seconds=5)  # real clock
        results, barrier = [], threading.Barrier(16)

        def worker():
            barrier.wait()
            o = s.begin("k1", H)
            if o.kind == "proceed":
                o = s.finish(o.rowid, o.fence, "k1", 1000, "cus_demo", build)
            results.append(o.kind)

        threads = [threading.Thread(target=worker) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results.count("created"), 1, results)
        self.assertTrue(set(results) <= {"created", "in_flight", "replay"}, results)
        self.assertEqual(s.charge_count(), 1)

    # -- sweep ---------------------------------------------------------------
    def test_sweep_keeps_young_keys(self):
        self.finish(self.store.begin("k1", H))
        self.clock.advance(KEY_TTL_SECONDS - 1)
        self.assertEqual(self.store.sweep(), 0)
        self.assertEqual(self.store.begin("k1", H).kind, "replay")

    def test_sweep_then_reuse_is_a_new_operation(self):
        first = self.store.begin("k1", H)
        self.finish(first)
        self.clock.advance(KEY_TTL_SECONDS + 1)
        self.assertEqual(self.store.sweep(), 1)
        self.assertIsNone(self.store.get_key("k1"))
        self.assertEqual(self.store.charge_count(), 1)  # ledger is never swept
        # Reuse with a DIFFERENT body: no 422, the old record is gone.
        h2 = request_hash("POST", "/charge", {"amount": 2500, "customer": "cus_demo"})
        second = self.store.begin("k1", h2)
        self.assertEqual((second.kind, second.reason), ("proceed", "new"))
        self.assertNotEqual(second.rowid, first.rowid)  # AUTOINCREMENT, no reuse
        self.assertEqual(self.finish(second).kind, "created")
        self.assertEqual(self.store.charge_count("k1"), 2)

    def test_swept_highest_rowid_is_not_reused(self):
        """Without AUTOINCREMENT SQLite may reuse max(rowid)+1 after a delete,
        which would collide with the old charge's key_rowid."""
        o = self.store.begin("only", H)
        self.finish(o, key="only")
        self.clock.advance(KEY_TTL_SECONDS + 1)
        self.store.sweep()
        o2 = self.store.begin("only", H)
        self.assertGreater(o2.rowid, o.rowid)
        self.assertEqual(self.finish(o2, key="only").kind, "created")

    def test_canonical_json_is_stable(self):
        self.assertEqual(canonical_json({"b": 1, "a": [1, 2]}), '{"a":[1,2],"b":1}')


if __name__ == "__main__":
    unittest.main()
