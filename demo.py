"""exactly-once-checkout demo: one command, three scenarios.

    python3 demo.py            # exit 0 if all scenarios PASS, 1 otherwise

Starts the fake charge server on a free 127.0.0.1 port with a fresh SQLite DB
(synchronous=FULL, temp dir from $EOC_TMPDIR or the system temp dir) and
forced chaos via the X-Chaos-Plan header (demo affordance only), then:

  1. chaos purchase: chaos.FORCED_PLAN (21 forced failures, 9 drop-after-commit,
     every mode) -> exactly 1 charge, final answer is a replay
  2. double-click: two threads, same key; whichever wins Phase 1 is delayed
     while it holds the lease -> exactly 1 charge; one fresh 201, one replay; the loser
     saw 409 or a replay. Which thread wins is a race and is NOT asserted or
     printed; results are reported by role (winner/loser).
  3. key reuse: same key, different amount -> 422, charges unchanged

Volatile fields for a run-twice diff: port=, db=, elapsed=, "created".
"""

import argparse
import os
import sys
import tempfile
import threading
import time

import chaos
import client
from chaos import Chaos
from server import ChargeServer

CLIENT_SEED = 1
JITTER = {"base": 0.01, "cap": 0.05}   # demo knobs; production: 50 ms / 1 s


class Check(object):
    def __init__(self, name):
        self.name = name
        self.items = []      # (label, ok)
        self.numbers = {}

    def expect(self, label, ok):
        self.items.append((label, bool(ok)))
        return ok

    @property
    def passed(self):
        return all(ok for _, ok in self.items)


def start_server():
    base = os.environ.get("EOC_TMPDIR") or tempfile.gettempdir()
    os.makedirs(base, exist_ok=True)
    db = os.path.join(tempfile.mkdtemp(prefix="eoc-demo-", dir=base), "charges.db")
    chaos_obj = Chaos(allow_header=True, delay_seconds=chaos.PROOF_DELAY)
    srv = ChargeServer(db, port=0, lease_seconds=chaos.PROOF_LEASE, chaos=chaos_obj)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print("server port=%d db=%s lease=%.2fs sync=%s delay=%.2fs"
          % (srv.server_address[1], db, chaos.PROOF_LEASE, srv.store.synchronous,
             chaos.PROOF_DELAY))
    return srv, chaos_obj


def buy(srv, key, amount, plan=None, timeout=chaos.PROOF_TIMEOUT,
        max_failures=client.MAX_FAILURES):
    host, port = srv.server_address
    return client.charge(host, port, amount, "cus_demo", key=key, seed=CLIENT_SEED,
                         timeout=timeout, max_failures=max_failures,
                         extra_headers={"X-Chaos-Plan": ",".join(plan)} if plan else None,
                         **JITTER)


def body(r):
    return r.body.decode("utf-8") if r.body else "-"


def scenario_chaos(srv, chaos_obj, max_failures):
    c = Check("1 chaos purchase")
    key, plan = "demo-chaos", chaos.FORCED_PLAN
    print("\n== 1. chaos purchase (key=%s, %d plan slots) ==" % (key, len(plan)))
    t0 = time.monotonic()
    r = buy(srv, key, 1000, plan=plan, max_failures=max_failures)
    print("plan slot (server, per arrival) vs observed (client):")
    rows = chaos.plan_vs_observed(chaos_obj.log, r.attempts, key)
    for line in chaos.format_plan_vs_observed(rows):
        print(line)
    drops_after = sum(1 for _, slot, obs, _ in rows
                      if slot == "drop_after" and obs == "conn_error")
    charges = srv.store.charge_count(key)
    print("accounting: " + r.accounting())
    print("body: " + body(r))
    print("elapsed=%.2fs" % (time.monotonic() - t0))
    c.numbers = {"attempts": len(r.attempts), "failures": r.failures,
                 "conflicts": r.conflicts, "drop_after": drops_after,
                 "charges": charges}
    c.expect("charges == 1", charges == 1)
    c.expect("final 201", r.ok)
    c.expect("final is a replay", r.replayed)
    c.expect("forced failures >= 20", r.failures >= 20)
    c.expect("drop-after-commit >= 5", drops_after >= 5)
    return c


def scenario_double_click(srv, chaos_obj):
    c = Check("2 double-click")
    key = "demo-dbl"
    print("\n== 2. double-click (key=%s, 2 concurrent clicks, Phase 1 winner delayed) =="
          % key)
    barrier, results = threading.Barrier(2), []

    def click():
        barrier.wait()
        # timeout 2 s > delay, so the delayed winner gets its own 201
        # Both clicks carry "delay": the plan slot is taken at arrival, but the
        # delay only bites in the work step, i.e. for whichever request wins
        # Phase 1. The other gets 409 at Phase 1 (delay unused), then a replay.
        results.append(buy(srv, key, 1000, plan=["delay", "delay"], timeout=2.0))

    ts = [threading.Thread(target=click) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    fresh = [r for r in results if r.ok and not r.replayed]
    replays = [r for r in results if r.ok and r.replayed]
    charges = srv.store.charge_count(key)
    loser = replays[0] if replays else None
    loser_saw = [a.outcome for a in loser.attempts] if loser else []
    # Report by role, never by thread: which thread won is a race.
    if fresh:
        print("winner: " + " -> ".join(
            "%s %s" % (a.outcome, a.status) for a in fresh[0].attempts))
    if loser:
        print("loser:  " + " -> ".join(
            ("409 retry_after=%s" % a.retry_after) if a.outcome == "409"
            else "%s %s%s" % (a.outcome, a.status, " replay" if a.replayed else "")
            for a in loser.attempts))
    print("same body: %s" % (bool(fresh and loser) and fresh[0].body == loser.body))
    c.numbers = {"attempts": sum(len(r.attempts) for r in results),
                 "failures": sum(r.failures for r in results),
                 "conflicts": sum(r.conflicts for r in results),
                 "drop_after": 0, "charges": charges}
    c.expect("charges == 1", charges == 1)
    c.expect("one fresh 201", len(fresh) == 1)
    c.expect("one replay", len(replays) == 1)
    c.expect("loser saw 409 or replay",
             bool(loser_saw) and all(o in ("409", "ok") for o in loser_saw))
    c.expect("replay body == original", bool(fresh and loser)
             and fresh[0].body == loser.body)
    return c


def scenario_reuse(srv):
    c = Check("3 key reuse")
    key = "demo-reuse"
    print("\n== 3. key reuse with a different amount (key=%s) ==" % key)
    first = buy(srv, key, 1000)
    before = srv.store.charge_count()
    second = buy(srv, key, 2500)
    after = srv.store.charge_count()
    print("first:  %s %s" % (first.status, body(first)))
    print("second: %s %s (amount 2500, same key)" % (second.status, body(second)))
    print("charges in DB before/after: %d/%d" % (before, after))
    c.numbers = {"attempts": len(first.attempts) + len(second.attempts),
                 "failures": first.failures + second.failures,
                 "conflicts": first.conflicts + second.conflicts,
                 "drop_after": 0, "charges": srv.store.charge_count(key)}
    c.expect("first 201", first.status == 201)
    c.expect("second 422", second.status == 422)
    c.expect("no retry on 422", len(second.attempts) == 1)
    c.expect("charges unchanged", before == after)
    return c


def table(checks):
    cols = ("attempts", "failures", "conflicts", "drop_after", "charges")
    labels = {"charges": "charges (this key)"}
    widths = [max(10, len(labels.get(k, k))) for k in cols]
    print("\n%-18s %-6s %s" % ("scenario", "result", " ".join(
        "%*s" % (w, labels.get(k, k)) for k, w in zip(cols, widths))))
    for c in checks:
        print("%-18s %-6s %s" % (c.name, "PASS" if c.passed else "FAIL", " ".join(
            "%*s" % (w, c.numbers.get(k, "-")) for k, w in zip(cols, widths))))
    for c in checks:
        for label, ok in c.items:
            if not ok:
                print("  FAILED %s: %s" % (c.name, label))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--max-failures", type=int, default=client.MAX_FAILURES,
                    help="client failure budget (lower it to see a FAIL, exit 1)")
    args = ap.parse_args(argv)
    srv, chaos_obj = start_server()
    try:
        checks = [scenario_chaos(srv, chaos_obj, args.max_failures),
                  scenario_double_click(srv, chaos_obj),
                  scenario_reuse(srv)]
        total = srv.store.charge_count()
    finally:
        srv.shutdown()
        srv.server_close()
    table(checks)
    ok = all(c.passed for c in checks)
    print("total charges in DB: %d (one per scenario key)" % total)
    print("RESULT: %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
