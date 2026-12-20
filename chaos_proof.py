"""Phase 3 proof: seeded chaos schedules + retrying client, printed so two
runs can be diffed.

  python3 chaos_proof.py > run1.txt ; python3 chaos_proof.py > run2.txt
  sed -E -f proof_normalize.sed run1.txt > a ; same for run2 ; diff a b

Volatile fields are printed with fixed labels so the normalizer can drop
exactly them: port=, db=, elapsed=, and the charge body's "created" epoch.
Everything else (schedules, chaos log, attempt outcomes, Retry-After values,
seeded sleeps, accounting, charge count, charge id) must match run to run.
"""

import os
import tempfile
import threading
import time

import chaos
import client
from chaos import Chaos
from server import ChargeServer

SEED = 21
MAX_FAULTS = 12


def start(chaos_obj):
    base = os.environ.get("EOC_TMPDIR") or tempfile.gettempdir()
    os.makedirs(base, exist_ok=True)
    db = os.path.join(tempfile.mkdtemp(prefix="eoc-proof-", dir=base), "charges.db")
    srv = ChargeServer(db, port=0, lease_seconds=chaos.PROOF_LEASE, chaos=chaos_obj)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print("server port=%d db=%s lease=%.2fs sync=%s delay=%.2fs client_timeout=%.2fs"
          % (srv.server_address[1], db, chaos.PROOF_LEASE, srv.store.synchronous,
             chaos.PROOF_DELAY, chaos.PROOF_TIMEOUT))
    return srv


def purchase(title, chaos_obj, key, headers=None):
    print("\n== %s (key=%s) ==" % (title, key))
    srv = start(chaos_obj)
    t0 = time.monotonic()
    r = client.charge(srv.server_address[0], srv.server_address[1], 1000, "cus_demo",
                      key=key, seed=1, timeout=chaos.PROOF_TIMEOUT, base=0.01,
                      cap=0.05, extra_headers=headers)
    elapsed = time.monotonic() - t0
    print("plan slot (server, per arrival) vs observed (client):")
    for line in chaos.format_plan_vs_observed(
            chaos.plan_vs_observed(chaos_obj.log, r.attempts, key)):
        print(line)
    print("accounting: " + r.accounting())
    print("body: " + (r.body.decode("utf-8") if r.body else "-"))
    count = srv.store.charge_count()
    print("charges in DB: %d   elapsed=%.2fs" % (count, elapsed))
    srv.shutdown()
    srv.server_close()
    return r, count


def main():
    print("== 1. schedule proof: decide(seed, key, n) is pure ==")
    a = chaos.schedule(SEED, "proof-seeded", 30, max_faults=MAX_FAULTS)
    b = chaos.schedule(SEED, "proof-seeded", 30, max_faults=MAX_FAULTS)
    c = chaos.schedule(SEED + 1, "proof-seeded", 30, max_faults=MAX_FAULTS)
    print("seed %d: %s" % (SEED, ",".join(a)))
    print("seed %d: %s" % (SEED, ",".join(b)))
    print("seed %d: %s" % (SEED + 1, ",".join(c)))
    print("same seed identical: %s   other seed differs: %s" % (a == b, a != c))

    plan = chaos.FORCED_PLAN
    r1, n1 = purchase("2. forced plan via X-Chaos-Plan (%d slots, %d drop_after)"
                      % (len(plan), plan.count("drop_after")),
                      Chaos(allow_header=True, delay_seconds=chaos.PROOF_DELAY),
                      "proof-plan", {"X-Chaos-Plan": ",".join(plan)})
    r2, n2 = purchase("3. seeded chaos (seed %d, max_faults %d)" % (SEED, MAX_FAULTS),
                      Chaos(seed=SEED, delay_seconds=chaos.PROOF_DELAY,
                            max_faults=MAX_FAULTS),
                      "proof-seeded")
    ok = (a == b and a != c and r1.ok and r2.ok and n1 == 1 and n2 == 1
          and r1.failures >= 20)
    print("\nRESULT: %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
