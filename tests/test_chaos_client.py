"""Phase 3: seeded chaos, retrying client, and the two together."""

import socket
import threading
import unittest

import chaos
import client
from chaos import Chaos
from server import ChargeServer
from tests.helpers import SLOW_DISK_SKIP, disk_is_fast, post, temp_db

BODY = {"amount": 1000, "customer": "cus_demo"}


# -- chaos ---------------------------------------------------------------------
class ChaosScheduleTest(unittest.TestCase):
    def test_same_seed_same_schedule(self):
        self.assertEqual(chaos.schedule(7, "k1", 50), chaos.schedule(7, "k1", 50))

    def test_other_seed_or_key_differs(self):
        base = chaos.schedule(7, "k1", 50)
        self.assertNotEqual(base, chaos.schedule(8, "k1", 50))
        self.assertNotEqual(base, chaos.schedule(7, "k2", 50))

    def test_schedule_uses_every_mode(self):
        self.assertEqual(set(chaos.schedule(7, "k1", 200)), set(chaos.MODES))

    def test_max_faults_caps_injected_faults(self):
        s = chaos.schedule(7, "k1", 50, max_faults=3)
        self.assertEqual(sum(m != "ok" for m in s), 3)

    def test_live_chaos_matches_pure_schedule(self):
        c = Chaos(seed=7, sleep=lambda s: None)
        seen = []
        for _ in range(30):
            c.before_processing("k1", {})
            seen.append(c._local.mode)
        self.assertEqual(seen, chaos.schedule(7, "k1", 30))

    def test_plan_parsing(self):
        self.assertEqual(chaos.parse_plan(" drop_before, ok "), ["drop_before", "ok"])
        with self.assertRaises(chaos.ChaosPlanError):
            chaos.parse_plan("drop_before,explode")


class ServerCase(unittest.TestCase):
    def start(self, chaos_obj, lease=0.3):
        srv = ChargeServer(temp_db("p3"), port=0, lease_seconds=lease, chaos=chaos_obj)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        return srv


class ChaosHeaderTest(ServerCase):
    def test_plan_header_ignored_unless_allowed(self):
        srv = self.start(Chaos(allow_header=False))
        r = post(srv, BODY, key="k", extra={"X-Chaos-Plan": "drop_before"})
        self.assertEqual(r.status, 201)

    def test_bad_plan_is_400_and_not_stored(self):
        srv = self.start(Chaos(allow_header=True))
        r = post(srv, BODY, key="k", extra={"X-Chaos-Plan": "nope"})
        self.assertEqual((r.status, r.json["error"]), (400, "invalid_chaos_plan"))
        self.assertIsNone(srv.store.get_key("k"))


# -- client (fake transport: no network, no real sleeps) -------------------------
class FakeNet(object):
    """Scripted transport. Items: 'timeout', 'conn', or (status, headers)."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def __call__(self, key, payload, headers, timeout):
        self.calls.append((key, payload, timeout))
        item = self.script.pop(0) if self.script else (201, {})
        if item == "timeout":
            raise socket.timeout("timed out")
        if item == "conn":
            raise ConnectionResetError("reset")
        status, headers = item
        return status, headers, b'{"id":"ch_000001"}'


class FakeTime(object):
    def __init__(self):
        self.t = 0.0
        self.sleeps = []

    def clock(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s


def run(script, **kw):
    net, ft = FakeNet(script), FakeTime()
    r = client.charge("127.0.0.1", 0, 1000, "cus_demo", transport=net,
                      sleep=ft.sleep, clock=ft.clock, **kw)
    return r, net, ft


class ClientTest(unittest.TestCase):
    def test_same_key_on_every_retry_and_uuid4_default(self):
        r, net, _ = run(["timeout", "conn", (503, {}), (201, {})])
        self.assertTrue(r.ok)
        self.assertEqual(len({k for k, _, _ in net.calls}), 1)
        self.assertEqual(len(r.key), 36)  # uuid4 string

    def test_full_jitter_bounds(self):
        r, _, ft = run(["conn"] * 10, seed=3)
        self.assertTrue(r.ok)
        for n, s in enumerate(ft.sleeps):
            self.assertTrue(0 <= s <= min(client.CAP, client.BASE * 2 ** n), (n, s))

    def test_seeded_sleeps_are_reproducible(self):
        a = run(["conn"] * 8, seed=42)[2].sleeps
        b = run(["conn"] * 8, seed=42)[2].sleeps
        c = run(["conn"] * 8, seed=43)[2].sleeps
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)

    def test_409_honours_retry_after_and_has_its_own_budget(self):
        script = [(409, {"Retry-After": "3"})] * 40 + [(201, {"Idempotent-Replayed": "true"})]
        r, _, ft = run(script, deadline=10_000)
        self.assertTrue(r.ok)
        self.assertTrue(r.replayed)
        self.assertEqual((r.conflicts, r.failures), (40, 0))  # 40 > 30: no failure budget used
        self.assertTrue(all(s >= 3 for s in ft.sleeps))

    def test_gives_up_after_30_failures(self):
        r, net, _ = run(["conn"] * 100)
        self.assertEqual((r.gave_up, r.failures, len(net.calls)), ("max_failures", 30, 30))

    def test_gives_up_after_50_conflicts(self):
        r, net, _ = run([(409, {"Retry-After": "1"})] * 100, deadline=10_000)
        self.assertEqual((r.gave_up, r.conflicts), ("max_conflicts", 50))

    def test_deadline_bounds_conflict_waits(self):
        r, _, ft = run([(409, {"Retry-After": "5"})] * 100, deadline=60)
        self.assertEqual(r.gave_up, "deadline")
        self.assertLess(ft.t, 60)

    def test_no_retry_on_400_or_422(self):
        for status in (400, 422):
            r, net, _ = run([(status, {})])
            self.assertEqual((r.status, len(net.calls), r.ok), (status, 1, False))

    def test_attempt_timeout_clipped_to_deadline(self):
        _, net, _ = run(["conn"], deadline=1.5, timeout=2.0)
        self.assertEqual(net.calls[0][2], 1.5)


# -- chaos + client end to end -------------------------------------------------------
class EndToEndTest(ServerCase):
    def test_forced_plan_21_failures_all_modes_one_charge(self):
        plan = chaos.FORCED_PLAN
        self.assertEqual(set(plan), set(chaos.MODES))
        self.assertGreaterEqual(plan.count("drop_after"), 5)
        srv = self.start(Chaos(allow_header=True, delay_seconds=chaos.PROOF_DELAY),
                         lease=chaos.PROOF_LEASE)
        host, port = srv.server_address
        r = client.charge(host, port, 1000, "cus_demo", key="e2e-plan", seed=1,
                          timeout=chaos.PROOF_TIMEOUT, base=0.01, cap=0.05,
                          extra_headers={"X-Chaos-Plan": ",".join(plan)})
        # Invariants: hold on any disk.
        self.assertEqual(srv.store.charge_count(), 1, r.accounting())
        self.assertTrue(r.ok, r.accounting())
        self.assertTrue(r.replayed)  # the commit happened on an earlier attempt
        # Exact sequence (incl. >= 20 failures): needs local-disk timing
        # margins. On a slow disk a commit can land before a planned 409 slot
        # and the client finishes early (seen on a slow network drive: 7 attempts).
        if not disk_is_fast():
            self.skipTest(SLOW_DISK_SKIP)
        self.assertGreaterEqual(r.failures, 20, r.accounting())
        self.assertEqual((r.failures, r.conflicts, len(r.attempts)),
                         (21, 3, len(plan)), r.accounting())

    def test_seeded_chaos_one_charge(self):
        srv = self.start(Chaos(seed=21, delay_seconds=chaos.PROOF_DELAY, max_faults=12),
                         lease=chaos.PROOF_LEASE)
        host, port = srv.server_address
        r = client.charge(host, port, 1000, "cus_demo", key="proof-seeded", seed=1,
                          timeout=chaos.PROOF_TIMEOUT, base=0.01, cap=0.05)
        self.assertTrue(r.ok, r.accounting())
        self.assertEqual(srv.store.charge_count(), 1)
        if not disk_is_fast():
            self.skipTest(SLOW_DISK_SKIP)
        # crash, 409, crash after takeover, 409, commit + lost reply, replay
        self.assertEqual([a.outcome for a in r.attempts],
                         ["5xx", "409", "5xx", "409", "conn_error", "ok"])
        self.assertEqual((r.failures, r.conflicts, r.replayed), (3, 2, True))
        self.assertEqual(srv.store.get_key("proof-seeded")["fence"], 3)
        self.assertEqual(srv.store.charge_count(), 1)


if __name__ == "__main__":
    unittest.main()
