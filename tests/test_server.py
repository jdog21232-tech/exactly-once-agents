"""HTTP-level tests for POST /charge.

Chaos stays a no-op unless a Chaos object is plugged in. These tests plug a
small scripted hook object into the same hook points to force the three
network failure modes:
  (a) connection fails before work  -> test_mode_a_drop_before_...
  (b) server fails midway           -> test_mode_b_fail_midway_...
  (c) reply lost after commit       -> test_mode_c_drop_after_commit_...
"""

import os
import threading
import time
import unittest
from unittest import mock

from server import DROP, ChargeServer, NoChaos, SimulatedCrash
from tests.helpers import FakeClock, post, temp_db

BODY = {"amount": 1000, "customer": "cus_demo"}


class ScriptedChaos(NoChaos):
    """Per hook point, a queue of actions consumed one per request.

    Actions: None (no-op), DROP, "raise" (SimulatedCrash: a crash, lease kept),
    or a threading.Event to block on.
    """

    def __init__(self, before=(), midway=(), after=()):
        self.q = {"before": list(before), "midway": list(midway), "after": list(after)}
        self.lock = threading.Lock()

    def _next(self, point):
        with self.lock:
            return self.q[point].pop(0) if self.q[point] else None

    def before_processing(self, key, headers):
        return self._next("before")

    def midway(self, key, headers):
        action = self._next("midway")
        if action == "raise":
            raise SimulatedCrash("chaos: fail midway")
        if isinstance(action, threading.Event):
            action.wait(30)

    def after_commit(self, key, headers):
        return self._next("after")


def wait_for_key(srv, key, timeout=30):
    """Block until Phase 1 for `key` has committed (no fixed sleeps)."""
    deadline = time.monotonic() + timeout
    while srv.store.get_key(key) is None:
        if time.monotonic() > deadline:
            raise AssertionError("key %r never reached Phase 1" % key)
        time.sleep(0.01)


class ServerCase(unittest.TestCase):
    lease = 0.2

    def start(self, chaos=None, lease=None, clock=None):
        srv = ChargeServer(temp_db("srv"), port=0,
                           lease_seconds=self.lease if lease is None else lease,
                           chaos=chaos, clock=clock)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return srv


class ValidationTest(ServerCase):
    def setUp(self):
        self.srv = self.start()

    def test_missing_key_is_400_and_not_stored(self):
        r = post(self.srv, BODY)
        self.assertEqual((r.status, r.json["error"]), (400, "missing_idempotency_key"))
        self.assertEqual(self.srv.store.charge_count(), 0)

    def test_bad_bodies_are_400_never_stored_and_fixed_retry_same_key_works(self):
        bad = [
            ({"amount": 10.0, "customer": "c"}, "invalid_amount"),
            ({"amount": 10.5, "customer": "c"}, "invalid_amount"),
            ({"amount": True, "customer": "c"}, "invalid_amount"),
            ({"amount": -5, "customer": "c"}, "invalid_amount"),
            ({"amount": 0, "customer": "c"}, "invalid_amount"),
            ({"amount": "100", "customer": "c"}, "invalid_amount"),
            ({"amount": 100}, "invalid_customer"),
            ({"amount": 100, "customer": "  "}, "invalid_customer"),
            ({"amount": 100, "customer": "c", "currency": "usd"}, "unknown_field"),
            ([1, 2], "invalid_json"),
        ]
        for body, err in bad:
            r = post(self.srv, body, key="k-fixme")
            self.assertEqual((r.status, r.json["error"]), (400, err), body)
        r = post(self.srv, None, key="k-fixme", raw=b"{not json")
        self.assertEqual((r.status, r.json["error"]), (400, "invalid_json"))
        self.assertIsNone(self.srv.store.get_key("k-fixme"))
        # Same key, corrected body -> a normal first charge (not 422).
        r = post(self.srv, BODY, key="k-fixme")
        self.assertEqual(r.status, 201)
        self.assertFalse(r.replayed)
        self.assertEqual(self.srv.store.charge_count(), 1)

    def test_invalid_key_value_is_400(self):
        r = post(self.srv, BODY, key="has space")
        self.assertEqual((r.status, r.json["error"]), (400, "invalid_idempotency_key"))

    def test_unknown_path_is_404(self):
        self.assertEqual(post(self.srv, BODY, key="k", path="/charges").status, 404)


class SemanticsTest(ServerCase):
    def test_replay_is_byte_identical_with_replay_header(self):
        srv = self.start()
        first = post(srv, BODY, key="k1")
        again = post(srv, BODY, key="k1")
        self.assertEqual(first.status, 201)
        self.assertFalse(first.replayed)
        self.assertTrue(again.replayed)
        self.assertEqual(again.status, first.status)
        self.assertEqual(again.body, first.body)
        strip = [h for h in again.headers if h[0].lower() != "idempotent-replayed"]
        self.assertEqual(strip, first.headers)
        self.assertEqual(srv.store.charge_count(), 1)

    def test_same_key_different_amount_is_422_and_no_new_charge(self):
        srv = self.start()
        post(srv, BODY, key="k1")
        r = post(srv, {"amount": 9999, "customer": "cus_demo"}, key="k1")
        self.assertEqual((r.status, r.json["error"]), (422, "idempotency_key_reused"))
        self.assertEqual(srv.store.charge_count(), 1)
        # Equivalent JSON with different key order is NOT a mismatch.
        r = post(srv, None, key="k1",
                 raw=b'{"customer": "cus_demo", "amount": 1000}')
        self.assertEqual((r.status, r.replayed), (201, True))

    def test_in_flight_duplicate_gets_409_retry_after_then_replay(self):
        gate = threading.Event()
        srv = self.start(chaos=ScriptedChaos(midway=[gate]), lease=5, clock=FakeClock())
        first = {}
        t = threading.Thread(target=lambda: first.setdefault("r", post(srv, BODY, key="k1")))
        t.start()
        wait_for_key(srv, "k1")  # the first request holds the lease
        dup = post(srv, BODY, key="k1")
        self.assertEqual((dup.status, dup.json["error"]), (409, "request_in_progress"))
        self.assertEqual(dup.header("Retry-After"), "5")
        gate.set()
        t.join(30)
        self.assertEqual(first["r"].status, 201)
        retry = post(srv, BODY, key="k1")
        self.assertEqual((retry.status, retry.replayed, retry.body),
                         (201, True, first["r"].body))
        self.assertEqual(srv.store.charge_count(), 1)

    def test_double_click_concurrent_same_key_charges_once(self):
        srv = self.start(lease=5)
        barrier, out = threading.Barrier(10), []

        def click():
            barrier.wait()
            out.append(post(srv, BODY, key="dbl"))

        ts = [threading.Thread(target=click) for _ in range(10)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(30)
        fresh = [r for r in out if r.status == 201 and not r.replayed]
        self.assertEqual(len(fresh), 1, [(r.status, r.replayed) for r in out])
        self.assertTrue(all(r.status in (201, 409) for r in out))
        self.assertEqual(srv.store.charge_count(), 1)

    def test_lease_seconds_env_var(self):
        with mock.patch.dict(os.environ, {"LEASE_SECONDS": "0.75"}):
            srv = ChargeServer(temp_db("env"), port=0)
        self.addCleanup(srv.server_close)
        self.assertEqual(srv.store.lease_seconds, 0.75)


class FailureModeTest(ServerCase):
    """The three network failure modes from the Stripe post."""

    def test_mode_a_drop_before_processing_then_retry_charges_once(self):
        srv = self.start(chaos=ScriptedChaos(before=[DROP, DROP]))
        for _ in range(2):
            with self.assertRaises(Exception):
                post(srv, BODY, key="ka")
        self.assertIsNone(srv.store.get_key("ka"))  # server never saw it
        r = post(srv, BODY, key="ka")
        self.assertEqual((r.status, r.replayed), (201, False))
        self.assertEqual(srv.store.charge_count(), 1)

    def test_mode_b_fail_midway_lease_takeover_charges_once(self):
        clock = FakeClock()  # deterministic lease expiry, no sleeps
        srv = self.start(chaos=ScriptedChaos(midway=["raise"]), clock=clock)
        r = post(srv, BODY, key="kb")
        self.assertEqual(r.status, 500)
        self.assertEqual(srv.store.charge_count(), 0)
        r = post(srv, BODY, key="kb")  # lease (0.2 s) still live
        self.assertEqual((r.status, r.header("Retry-After")), (409, "1"))
        clock.advance(0.25)
        r = post(srv, BODY, key="kb")  # expired -> takeover, fence 2
        self.assertEqual((r.status, r.replayed), (201, False))
        self.assertEqual(srv.store.get_key("kb")["fence"], 2)
        self.assertEqual(post(srv, BODY, key="kb").replayed, True)
        self.assertEqual(srv.store.charge_count(), 1)

    def test_mode_c_drop_after_commit_replays_and_charges_once(self):
        srv = self.start(chaos=ScriptedChaos(after=[DROP] * 5))
        for _ in range(5):
            with self.assertRaises(Exception):
                post(srv, BODY, key="kc")
        # The charge committed on the first attempt; later attempts replayed
        # (and their replies were dropped too).
        self.assertEqual(srv.store.charge_count(), 1)
        r = post(srv, BODY, key="kc")
        self.assertEqual((r.status, r.replayed), (201, True))
        self.assertEqual(r.json["id"], "ch_000001")
        self.assertEqual(srv.store.charge_count(), 1)

    def test_fenced_revived_worker_over_http_cannot_overwrite(self):
        """Worker A blocks midway past its lease; B takes over and commits.
        A then finishes: UNIQUE guard -> A's reply is B's stored response."""
        gate, clock = threading.Event(), FakeClock()
        srv = self.start(chaos=ScriptedChaos(midway=[gate, None]), clock=clock)
        a = {}
        t = threading.Thread(target=lambda: a.setdefault("r", post(srv, BODY, key="kf")))
        t.start()
        wait_for_key(srv, "kf")
        clock.advance(0.25)  # A's 0.2 s lease expires while it is blocked
        b = post(srv, BODY, key="kf")
        self.assertEqual((b.status, b.replayed), (201, False))
        stored = srv.store.get_key("kf")
        self.assertEqual(stored["fence"], 2)
        gate.set()
        t.join(30)
        self.assertEqual((a["r"].status, a["r"].replayed, a["r"].body),
                         (201, True, b.body))
        self.assertEqual(srv.store.get_key("kf")["response_json"], stored["response_json"])
        self.assertEqual(srv.store.charge_count(), 1)


if __name__ == "__main__":
    unittest.main()
