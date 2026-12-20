"""Seeded simulator and the agent demo's exit code."""

import io
import unittest
from contextlib import redirect_stdout

import agent_demo
import sim


class SimTests(unittest.TestCase):
    def test_500_seeds_exactly_one_email_and_one_charge(self):
        rows, s = sim.sweep(500, guarded=True)
        bad = [r["seed"] for r in rows
               if (r["emails"], r["charges"]) != (1, 1)
               or r["max_emails_seen"] > 1 or r["max_charges_seen"] > 1]
        self.assertEqual(bad, [])
        self.assertTrue(s["all_agree"])
        self.assertEqual(sum(r["result_disagree"] for r in rows), 0)
        # the sweep really exercised every mode
        self.assertEqual(s["fenced_out"], s["fenced_stored"] + s["fenced_409"])
        for k in ("crashes", "lost_replies", "lost_requests", "mismatch",
                  "takeovers", "fenced_out", "fenced_stored", "fenced_409",
                  "ledger_replays", "provider_replays"):
            self.assertGreater(s[k], 0, k)

    def test_naive_baseline_duplicates(self):
        _, s = sim.sweep(100, guarded=False)
        self.assertEqual(s["duplicate_runs"], 100)

    def test_seeded_runs_are_deterministic(self):
        for seed in (1, 7, 42, 499):
            self.assertEqual(sim.simulate(seed), sim.simulate(seed))

    def test_on_disk_matches_in_memory(self):
        self.assertEqual(sim.simulate(3, on_disk=True), sim.simulate(3))


class DemoTests(unittest.TestCase):
    def test_scripted_numbers(self):
        g = agent_demo.scripted_guarded()
        n = agent_demo.scripted_naive()
        self.assertEqual((g["emails"], g["charges"]), (1, 1))
        self.assertEqual((g["email_calls"], g["charge_calls"]), (2, 3))
        self.assertTrue(g["same_result"])
        self.assertEqual((n["emails"], n["charges"]), (4, 3))
        events = [e["event"] for e in g["log"]]
        self.assertIn("mismatch: changed args, no effect", events)
        self.assertIn("CRASH (crash_after_provider)", events)
        self.assertIn("lease (fence 3, takeover)", events)
        self.assertIn("fenced out (fence 2); stored result used", events)
        i = events.index("mismatch: changed args, no effect")
        self.assertTrue(events[i + 1].startswith("(scripted model)"))
        self.assertEqual(events[i + 2], "ledger replay (no provider call)")

    def test_demo_exits_zero(self):
        out = io.StringIO()
        with redirect_stdout(out):
            code = agent_demo.main(["--seeds", "100"])
        self.assertEqual(code, 0, out.getvalue())
        self.assertIn("RESULT: PASS", out.getvalue())


if __name__ == "__main__":
    unittest.main()
