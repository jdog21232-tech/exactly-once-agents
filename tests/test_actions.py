"""Agent action layer: one test (or more) per failure mode.

Deterministic tests use in-memory SQLite and a fake clock. The thread race
and the HTTP test use real files under $EOC_TMPDIR.
"""

import os
import threading
import unittest

import sim
from actions import (Action, ArgsMismatch, InFlight, Ledger, OutcomeUnknown,
                     ToolFailed, Worker, WorkerCrashed, action_key)
from providers import FakeChargeProvider, FakeEmailProvider
from tests.helpers import temp_db

RUN = "run-t"
EMAIL = sim.PLAN[0][2]
CHARGE = sim.PLAN[1][2]


def world(email_faults=None, charge_faults=None, on_disk=False, lease=30.0):
    clock = sim.FakeClock()
    if on_disk:
        d = os.path.dirname(temp_db("eoa"))
        pe, pc, pl = (os.path.join(d, n) for n in ("e.db", "c.db", "l.db"))
    else:
        pe, pc, pl = sim.db_paths(0, True, False)
    email = FakeEmailProvider(pe, clock, faults=email_faults)
    charge = FakeChargeProvider(pc, clock, faults=charge_faults)
    ledger = Ledger(pl, clock, lease_seconds=lease)
    tools = {"send_email": email, "charge_card": charge}
    return clock, email, charge, ledger, tools


def email_action(call, args=EMAIL):
    return Action(RUN, 1, "send_email", args, call)


def charge_action(call, args=CHARGE):
    return Action(RUN, 2, "charge_card", args, call)


class KeyTests(unittest.TestCase):
    def test_key_is_run_step_tool_only(self):
        a = email_action("call_1")
        b = email_action("call_2", dict(EMAIL, subject="different"))
        self.assertEqual(a.key, b.key)              # call id and args ignored
        self.assertNotEqual(a.args_hash, b.args_hash)
        self.assertNotEqual(a.key, action_key(RUN, 2, "send_email"))
        self.assertNotEqual(a.key, action_key("run-other", 1, "send_email"))
        self.assertNotEqual(a.key, action_key(RUN, 1, "charge_card"))

    def test_key_is_stable_across_processes(self):
        self.assertEqual(action_key("run-1042", 1, "send_email"),
                         "act_292754e3f682a2726141f56b13f2c289")


class LostReplyTests(unittest.TestCase):
    def test_timeout_after_commit_retries_same_key_one_email(self):
        clock, email, charge, ledger, tools = world({1: "lose_reply"})
        w = Worker("w1", ledger, tools)
        a = email_action("call_1")
        res = w.run(a)
        self.assertEqual(email.count(), 1)
        self.assertEqual((email.calls, email.replays, email.lost_replies), (2, 1, 1))
        self.assertEqual(a.source, "provider-replay")
        self.assertEqual(res["id"], "em_000001")
        self.assertEqual(ledger.get(a.key)["status"], "complete")

    def test_lost_request_then_success_one_email(self):
        clock, email, charge, ledger, tools = world({1: "lose_request"})
        a = email_action("call_1")
        Worker("w1", ledger, tools).run(a)
        self.assertEqual((email.count(), email.calls, email.replays), (1, 2, 0))
        self.assertEqual(a.source, "provider")

    def test_every_reply_lost_is_outcome_unknown_and_keeps_lease(self):
        faults = {1: "lose_reply", 2: "lose_reply", 3: "lose_reply"}
        clock, email, charge, ledger, tools = world(faults)
        a = email_action("call_1")
        with self.assertRaises(OutcomeUnknown):
            Worker("w1", ledger, tools).run(a)
        self.assertEqual(email.count(), 1)          # it DID send
        row = ledger.get(a.key)
        self.assertEqual(row["status"], "in_progress")
        with self.assertRaises(InFlight):            # lease kept on doubt
            Worker("w2", ledger, tools).run(email_action("call_2"))
        clock.advance(31)
        b = email_action("call_3")
        Worker("w2", ledger, tools).run(b)           # takeover finds out
        self.assertEqual(b.source, "provider-replay")
        self.assertEqual(email.count(), 1)
        self.assertEqual(ledger.get(a.key)["fence"], 2)


class CrashTests(unittest.TestCase):
    def test_crash_before_provider_no_effect_takeover_charges_once(self):
        clock, email, charge, ledger, tools = world()
        w1 = Worker("w1", ledger, tools, faults={(2, "crash_before_provider")})
        with self.assertRaises(WorkerCrashed):
            w1.run(charge_action("call_1"))
        self.assertEqual((charge.count(), charge.calls), (0, 0))
        with self.assertRaises(InFlight) as cm:
            Worker("w2", ledger, tools).run(charge_action("call_2"))
        self.assertEqual(cm.exception.retry_after, 30)
        clock.advance(30)
        a = charge_action("call_3")
        Worker("w2", ledger, tools).run(a)
        self.assertEqual(a.source, "provider")
        self.assertEqual(a.fence, 2)
        self.assertEqual(charge.count(), 1)

    def test_crash_after_provider_takeover_gets_provider_replay(self):
        clock, email, charge, ledger, tools = world()
        w1 = Worker("w1", ledger, tools, faults={(2, "crash_after_provider")})
        with self.assertRaises(WorkerCrashed):
            w1.run(charge_action("call_1"))
        self.assertEqual(charge.count(), 1)
        clock.advance(30)
        a = charge_action("call_2")
        Worker("w2", ledger, tools).run(a)
        self.assertEqual(a.source, "provider-replay")
        self.assertEqual(charge.count(), 1)
        self.assertEqual(a.result["id"], "ch_000001")


class ReplanTests(unittest.TestCase):
    def test_replan_same_args_is_ledger_replay_without_provider_call(self):
        clock, email, charge, ledger, tools = world()
        w = Worker("w1", ledger, tools)
        first = w.run(email_action("call_1"))
        a = email_action("call_2")
        again = w.run(a)
        self.assertEqual(first, again)
        self.assertEqual(a.source, "ledger-replay")
        self.assertEqual((email.calls, email.count()), (1, 1))

    def test_replan_changed_args_after_complete_is_mismatch_no_effect(self):
        clock, email, charge, ledger, tools = world()
        w = Worker("w1", ledger, tools)
        w.run(email_action("call_1"))
        with self.assertRaises(ArgsMismatch):
            w.run(email_action("call_2", dict(EMAIL, subject="reworded")))
        self.assertEqual((email.calls, email.count()), (1, 1))

    def test_replan_changed_args_while_in_flight_is_mismatch(self):
        clock, email, charge, ledger, tools = world()
        Worker("w1", ledger, tools).claim(charge_action("call_1"))
        with self.assertRaises(ArgsMismatch):
            Worker("w2", ledger, tools).run(
                charge_action("call_2", dict(CHARGE, amount=4300)))
        self.assertEqual(charge.calls, 0)

    def test_new_step_with_same_args_is_a_new_action(self):
        clock, email, charge, ledger, tools = world()
        w = Worker("w1", ledger, tools)
        w.run(email_action("call_1"))
        w.run(Action(RUN, 3, "send_email", EMAIL, "call_2"))   # a 2nd email IS planned
        self.assertEqual(email.count(), 2)


class ProviderRefusalTests(unittest.TestCase):
    """Decision: a DEFINITE provider refusal (it answered,
    e.g. 402 card_declined) is stored with its code and replayed, like
    Stripe's stored 4xx. Ambiguous failures (no reply) are never stored."""

    def test_refusal_is_stored_and_replayed_without_new_provider_call(self):
        clock, email, charge, ledger, tools = world(charge_faults={1: "reject"})
        w = Worker("w1", ledger, tools)
        with self.assertRaises(ToolFailed) as cm:
            w.run(charge_action("call_1"))
        self.assertEqual(cm.exception.action.code, 402)
        self.assertEqual((charge.calls, charge.count()), (1, 0))
        row = ledger.get(charge_action("x").key)
        self.assertEqual((row["status"], row["response_code"]), ("complete", 402))
        with self.assertRaises(ToolFailed) as cm2:          # re-plan: same refusal
            Worker("w2", ledger, tools).run(charge_action("call_2"))
        self.assertEqual(cm2.exception.action.source, "ledger-replay")
        self.assertEqual(cm2.exception.action.result, {"error": "card_declined"})
        self.assertEqual(charge.calls, 1)

    def test_lost_reply_is_not_stored_as_a_failure(self):
        clock, email, charge, ledger, tools = world(
            charge_faults={1: "lose_reply", 2: "lose_reply", 3: "lose_reply"})
        with self.assertRaises(OutcomeUnknown):
            Worker("w1", ledger, tools).run(charge_action("call_1"))
        self.assertEqual(ledger.get(charge_action("x").key)["status"], "in_progress")


class RaceAndFencingTests(unittest.TestCase):
    def test_two_workers_claim_one_wins_other_gets_stored_result(self):
        clock, email, charge, ledger, tools = world()
        w2, w3 = Worker("w2", ledger, tools), Worker("w3", ledger, tools)
        a2, a3 = charge_action("call_2"), charge_action("call_3")
        self.assertEqual(w2.claim(a2), "proceed")
        with self.assertRaises(InFlight):
            w3.claim(a3)
        w2.execute(a2)
        w2.commit(a2)
        a3 = charge_action("call_4")
        self.assertEqual(w3.claim(a3), "replay")
        self.assertEqual(a2.result, a3.result)
        self.assertEqual((charge.calls, charge.count()), (1, 1))

    def test_stale_worker_fenced_out_after_new_holder_completed(self):
        clock, email, charge, ledger, tools = world()
        w2, w3 = Worker("w2", ledger, tools), Worker("w3", ledger, tools)
        a2 = charge_action("call_2")
        w2.claim(a2)
        w2.execute(a2)
        clock.advance(31)                       # w2 stalls past its lease
        a3 = charge_action("call_3")
        w3.run(a3)
        self.assertEqual(a3.fence, 2)
        self.assertEqual(a3.source, "provider-replay")
        res = w2.commit(a2)                     # wakes up: fenced out
        self.assertEqual(a2.source, "ledger-replay")
        self.assertEqual(res, a3.result)
        self.assertEqual(ledger.get(a2.key)["fence"], 2)
        self.assertEqual(charge.count(), 1)

    def test_stale_worker_fenced_out_before_new_holder_completes(self):
        clock, email, charge, ledger, tools = world()
        w2, w3 = Worker("w2", ledger, tools), Worker("w3", ledger, tools)
        a2 = charge_action("call_2")
        w2.claim(a2)
        w2.execute(a2)
        clock.advance(31)
        a3 = charge_action("call_3")
        w3.claim(a3)                            # fence 2, not finished yet
        with self.assertRaises(InFlight):
            w2.commit(a2)                       # cannot overwrite
        self.assertEqual(ledger.get(a2.key)["status"], "in_progress")
        w3.execute(a3)
        w3.commit(a3)
        self.assertEqual(ledger.get(a2.key)["status"], "complete")
        self.assertEqual(charge.count(), 1)

    def test_real_threads_race_same_action_on_disk(self):
        clock, email, charge, ledger, tools = world(on_disk=True)
        results, errors = [], []

        def go(i):
            w = Worker("t%d" % i, ledger, tools)
            while True:
                try:
                    results.append(w.run(email_action("call_t%d" % i)))
                    return
                except InFlight:
                    clock.advance(0)   # lease is live; the winner finishes it
                except Exception as e:  # pragma: no cover
                    errors.append(e)
                    return

        threads = [threading.Thread(target=go, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(120)
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 8)
        self.assertEqual(len({r["id"] for r in results}), 1)
        self.assertEqual(email.count(), 1)


class HttpProviderTests(unittest.TestCase):
    """The action layer in front of the ORIGINAL checkout server (server.py,
    loopback HTTP) whose replies are lost after commit."""

    def test_agent_charge_through_checkout_server_lost_replies(self):
        import client
        from chaos import Chaos
        from server import ChargeServer

        srv = ChargeServer(temp_db("eoa-http"), chaos=Chaos(allow_header=True))
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            host, port = srv.server_address
            sent = []

            def http_charge(key, args):
                sent.append(key)
                r = client.charge(host, port, args["amount"], args["customer"],
                                  key=key, base=0.01, cap=0.05,
                                  extra_headers={"X-Chaos-Plan":
                                                 "drop_after,drop_after,ok"})
                if not r.ok:
                    from actions import ProviderTimeout
                    raise ProviderTimeout(r.gave_up)
                res = dict(r.json)
                res["replayed"] = r.replayed
                return res

            clock = sim.FakeClock()
            ledger = Ledger(temp_db("eoa-ledger"), clock)
            a = charge_action("call_1")
            Worker("w1", ledger, {"charge_card": http_charge}).run(a)
            self.assertEqual(srv.store.charge_count(), 1)
            self.assertTrue(a.result["id"].startswith("ch_"))
            b = charge_action("call_2")              # re-plan: ledger replay
            Worker("w2", ledger, {"charge_card": http_charge}).run(b)
            self.assertEqual(b.source, "ledger-replay")
            self.assertEqual(sent, [a.key])          # one provider call, agent key
            self.assertEqual(srv.store.charge_count(), 1)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
