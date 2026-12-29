"""One command: an agent run meets four failure modes and ends at exactly
1 email and exactly 1 charge. Then 500 seeded random schedules do the same.

    python3 agent_demo.py            # exit 0 = PASS, 1 = FAIL
    python3 agent_demo.py --seeds 2000

All fake: in-memory SQLite, a fake clock, fake email and charge providers.
No network, no keys, no real API. Python 3.9 stdlib.

The scripted run (one agent run "run-1042", plan: 1 send_email, 2 charge_card):
  A  timeout after commit   the email provider sends, the reply is lost;
                            the worker retries with the SAME key -> provider
                            replay, no second email.
  B  model re-plans          the model asks for step 1 again (new tool-call id,
                            same args) -> stored result from the ledger, the
                            provider is not called. Then again with a reworded
                            subject -> ArgsMismatch, no effect.
  C  crash mid-tool          worker w1 charges the card, then dies before it
                            records the result. Its lease stays.
  D  two workers race        w2 and w3 both resume the run. Both get 409 while
                            w1's lease is live. w2 takes over (fence 2), gets
                            the provider's replay, then stalls past its lease.
                            w3 takes over (fence 3) and completes. w2 wakes up
                            and is fenced out: it gets the stored result.
"""

import argparse
import sys

import sim
from actions import Action, ArgsMismatch, InFlight, Ledger, Worker, WorkerCrashed
from providers import FakeChargeProvider, FakeEmailProvider

RUN = "run-1042"
EMAIL_ARGS = sim.PLAN[0][2]
CHARGE_ARGS = sim.PLAN[1][2]


def _world(guarded, on_disk=False):
    clock = sim.FakeClock()
    pe, pc, pl = sim.db_paths(0, guarded, on_disk)
    email = FakeEmailProvider(pe, clock, faults={1: "lose_reply"},
                              honour_keys=guarded)
    charge = FakeChargeProvider(pc, clock, honour_keys=guarded)
    ledger = Ledger(pl, clock, lease_seconds=sim.LEASE)
    return clock, email, charge, ledger


def scripted_guarded(on_disk=False):
    clock, email, charge, ledger = _world(True, on_disk)
    tools = {"send_email": email, "charge_card": charge}
    log = []
    w1 = Worker("w1", ledger, tools, log=log,
                faults={(2, "crash_after_provider")})
    w2 = Worker("w2", ledger, tools, log=log)
    w3 = Worker("w3", ledger, tools, log=log)
    marks = []

    def mark(label):
        marks.append((len(log), label))

    def act(step, args, call):
        tool = "send_email" if step == 1 else "charge_card"
        return Action(RUN, step, tool, args, call)

    mark("A  timeout after the side effect committed")
    w1.run(act(1, EMAIL_ARGS, "call_01"))

    mark("B  model re-plans step 1 (same args, then changed args)")
    w1.run(act(1, EMAIL_ARGS, "call_02"))
    changed = dict(EMAIL_ARGS, subject="Order #1042 confirmed")
    try:
        w1.run(act(1, changed, "call_03"))
    except ArgsMismatch:
        # The scripted model's next move: it reads the tool error and asks
        # for step 1 with its original arguments -> stored result.
        log.append({"t": clock(), "worker": "w1", "step": 1, "tool": "send_email",
                    "call": "-", "event": "(scripted model) reads ArgsMismatch,"
                    " re-asks step 1 with the original args"})
        w1.run(act(1, EMAIL_ARGS, "call_03b"))

    mark("C  crash mid-tool (after the provider charged)")
    try:
        w1.run(act(2, CHARGE_ARGS, "call_04"))
    except WorkerCrashed:
        pass

    mark("D  two workers race to resume; a stale worker is fenced out")
    a2, a3 = act(2, CHARGE_ARGS, "call_05"), act(2, CHARGE_ARGS, "call_06")
    for w, a in ((w2, a2), (w3, a3)):
        try:
            w.claim(a)
        except InFlight as e:
            wait = e.retry_after
    clock.advance(wait)
    w2.claim(a2)                       # takeover, fence 2
    try:
        w3.claim(a3)                   # 409: w2 holds the lease now
    except InFlight:
        pass
    w2.execute(a2)                     # provider replay (same key)
    clock.advance(sim.LEASE + 1)       # w2 stalls past its lease
    a3 = act(2, CHARGE_ARGS, "call_07")
    w3.run(a3)                         # takeover fence 3, complete
    w2.commit(a2)                      # fenced out -> stored result

    return {"log": log, "marks": marks, "emails": email.count(),
            "charges": charge.count(), "email_calls": email.calls,
            "charge_calls": charge.calls,
            "same_result": a2.result == a3.result,
            "key_email": act(1, EMAIL_ARGS, None).key,
            "key_charge": act(2, CHARGE_ARGS, None).key}


def scripted_naive(on_disk=False):
    """The same script with no ledger and providers that take no key."""
    _clock, email, charge, _ledger = _world(False, on_disk)
    tools = {"send_email": email, "charge_card": charge}
    w1 = sim.NaiveWorker("w1", tools, faults={(2, "crash_after_provider")})
    w2 = sim.NaiveWorker("w2", tools)
    w3 = sim.NaiveWorker("w3", tools)
    w1.run(Action(RUN, 1, "send_email", EMAIL_ARGS, "call_01"))      # A
    w1.run(Action(RUN, 1, "send_email", EMAIL_ARGS, "call_02"))      # B
    w1.run(Action(RUN, 1, "send_email",
                  dict(EMAIL_ARGS, subject="Order #1042 confirmed"), "call_03"))
    try:                                                             # C
        w1.run(Action(RUN, 2, "charge_card", CHARGE_ARGS, "call_04"))
    except WorkerCrashed:
        pass
    w2.run(Action(RUN, 2, "charge_card", CHARGE_ARGS, "call_05"))    # D
    w3.run(Action(RUN, 2, "charge_card", CHARGE_ARGS, "call_06"))
    return {"emails": email.count(), "charges": charge.count()}


def print_trace(g):
    marks = dict(g["marks"])
    print("%-4s %-3s %-4s %-12s %-8s %s" % ("t+s", "wkr", "step", "tool", "call", "event"))
    t0 = g["log"][0]["t"] if g["log"] else 0
    for i, e in enumerate(g["log"]):
        if i in marks:
            print("-- %s" % marks[i])
        print("%-4d %-3s %-4d %-12s %-8s %s" % (e["t"] - t0, e["worker"], e["step"],
                                              e["tool"], e["call"], e["event"]))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--seeds", type=int, default=500)
    ap.add_argument("--quiet", action="store_true", help="no trace")
    a = ap.parse_args(argv)

    g = scripted_guarded()
    n = scripted_naive()
    if not a.quiet:
        print("Scripted run %s: send_email (step 1), charge_card (step 2)" % RUN)
        print("action keys: step 1 %s, step 2 %s" % (g["key_email"], g["key_charge"]))
        print("key = sha256(run, step, tool); args hash stored next to it\n")
        print_trace(g)
        print()

    rows, s = sim.sweep(a.seeds, guarded=True)
    _, ns = sim.sweep(a.seeds, guarded=False)

    ok_script = g["emails"] == 1 and g["charges"] == 1 and g["same_result"]
    ok_sweep = (s["exactly_one_each"] == a.seeds and s["duplicate_runs"] == 0
                and s["all_agree"])
    print("%-30s %8s %8s" % ("", "emails", "charges"))
    print("%-30s %8d %8d" % ("scripted, naive retries", n["emails"], n["charges"]))
    print("%-30s %8d %8d   %s" % ("scripted, action layer", g["emails"], g["charges"],
                                  "PASS" if ok_script else "FAIL"))
    print()
    print("Seeded sweep: %d runs (seeds 1-%d), 3 workers each, fake clock" % (a.seeds, a.seeds))
    print("  faults injected: %d worker crashes, %d replies lost after commit,"
          " %d requests lost" % (s["crashes"], s["lost_replies"], s["lost_requests"]))
    print("  re-plans with changed args refused: %d   lease takeovers: %d"
          % (s["mismatch"], s["takeovers"]))
    print("  stale workers fenced out: %d (%d got the stored result, %d found the"
          " new holder still working: 409)" % (s["fenced_out"], s["fenced_stored"],
                                              s["fenced_409"]))
    print("  answered from the ledger: %d   deduplicated by the provider: %d"
          % (s["ledger_replays"], s["provider_replays"]))
    print("  naive retries (same seeds, same fault rates): %d/%d runs duplicated (%d extra emails,"
          " %d extra charges)" % (ns["duplicate_runs"], a.seeds, ns["extra_emails"],
                                  ns["extra_charges"]))
    print("    note: naive schedules diverge from the guarded ones (fewer yields),"
          " so the extra counts are not a head-to-head measurement")
    print("  action layer: %d/%d runs ended with exactly 1 email and 1 charge   %s"
          % (s["exactly_one_each"], a.seeds, "PASS" if ok_sweep else "FAIL"))
    ok = ok_script and ok_sweep
    print("RESULT: %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
