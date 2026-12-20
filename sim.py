"""Seeded agent-loop simulator: many random failure schedules, one answer.

Each seed builds one run of a two-step agent plan
    step 1  send_email(to, subject, body)
    step 2  charge_card(customer, amount)
worked on by 3 agent workers at once, on a FAKE clock, with cooperative
scheduling (no threads), so the whole run is a pure function of the seed.

Random per seed:
  * which provider calls lose the request or lose the reply (after commit),
  * which worker crashes, at which step, before or after the provider call
    (a crashed worker restarts with no memory and re-plans from step 1),
  * the scheduling order and clock jumps between ticks (up to 45 s against a
    30 s lease, so stalls, takeovers and fenced-out workers happen),
  * whether the model re-plans a finished step (same args -> stored result;
    changed args -> ArgsMismatch, no effect).

guarded=True runs the action layer (actions.py); guarded=False is the naive
baseline: same schedule, plain retries, providers that take no key.
"""

import json
import os
import random
import tempfile

from actions import (Action, ArgsMismatch, InFlight, Ledger, OutcomeUnknown,
                     ProviderTimeout, Worker, WorkerCrashed)
from providers import FakeChargeProvider, FakeEmailProvider

LEASE = 30.0
PLAN = (
    (1, "send_email", {"to": "pat@example.com", "subject": "Your order #1042",
                       "body": "Thanks! Your order is confirmed."}),
    (2, "charge_card", {"customer": "cus_demo", "amount": 4200}),
)
CHANGED = {1: {"to": "pat@example.com", "subject": "Order #1042 confirmed",
               "body": "Thanks! Your order is confirmed."},
           2: {"customer": "cus_demo", "amount": 4300}}


class FakeClock(object):
    def __init__(self, start=1_800_000_000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, s):
        self.now += s


def tmpdir(prefix):
    base = os.environ.get("EOC_TMPDIR") or tempfile.gettempdir()
    os.makedirs(base, exist_ok=True)
    return tempfile.mkdtemp(prefix=prefix, dir=base)


def _fault_plan(rng, n=8, p=0.3):
    plan = {}
    for i in range(1, n + 1):
        if rng.random() < p:
            plan[i] = rng.choice(("lose_request", "lose_reply"))
    return plan


class NaiveWorker(object):
    """Baseline: no ledger, retry the tool on timeout. Same crash faults."""

    def __init__(self, name, tools, faults=(), provider_retries=3, log=None):
        self.name = name
        self.tools = tools
        self.faults = set(faults)
        self.provider_retries = provider_retries

    def run(self, action):
        if (action.step, "crash_before_provider") in self.faults:
            self.faults.discard((action.step, "crash_before_provider"))
            raise WorkerCrashed(self.name)
        for _ in range(self.provider_retries):
            try:
                res = self.tools[action.tool](action.key, action.args)
            except ProviderTimeout:
                continue
            if (action.step, "crash_after_provider") in self.faults:
                self.faults.discard((action.step, "crash_after_provider"))
                raise WorkerCrashed(self.name)
            action.result = res
            return res
        raise OutcomeUnknown(action.key)


def _agent_loop(worker, rng, ids, stats, guarded):
    """One worker's agent loop as a generator; each yield is a scheduling
    point. Returns the results it saw, or None if it crashed."""
    seen = {}
    for step, tool, args in PLAN:
        replans = 1 if rng.random() < 0.35 else 0
        changed = rng.random() < 0.15
        calls = [args] + [args] * replans + ([CHANGED[step]] if changed else [])
        for call_args in calls:
            while True:
                a = Action("run-%s" % stats["seed"], step, tool, call_args,
                           "call_%04d" % next(ids))
                try:
                    if guarded:
                        if worker.claim(a) == "proceed":
                            yield
                            worker.execute(a)
                            yield
                            worker.commit(a)
                    else:
                        worker.run(a)
                except ArgsMismatch:
                    stats["mismatch"] += 1
                    break                      # tool error to the model
                except InFlight:
                    stats["in_flight"] += 1
                    yield
                    continue
                except OutcomeUnknown:
                    stats["unknown"] += 1
                    yield
                    continue
                except WorkerCrashed:
                    stats["crashes"] += 1
                    return None
                if call_args is args:
                    seen.setdefault(step, a.result)
                    if guarded and seen[step] != a.result:
                        stats["result_disagree"] += 1
                if a.source == "ledger-replay":
                    stats["ledger_replays"] += 1
                break
            yield
    return seen


def db_paths(seed, guarded, on_disk):
    """In-memory SQLite by default (nothing touches a disk); on_disk=True
    puts the three databases in a fresh dir under $EOC_TMPDIR."""
    if on_disk:
        d = tmpdir("eoa-sim-%d-" % seed)
        return [os.path.join(d, n + ".db") for n in ("email", "charge", "ledger")]
    tag = "%d-%s-%d" % (seed, "g" if guarded else "n", next(_uniq))
    return ["file:eoa-%s-%s?mode=memory&cache=shared" % (n, tag)
            for n in ("email", "charge", "ledger")]


_uniq = iter(range(1, 10 ** 9))


def simulate(seed, guarded=True, workers=3, max_ticks=5000, on_disk=False):
    rng = random.Random(seed)
    clock = FakeClock()
    p_email, p_charge, p_ledger = db_paths(seed, guarded, on_disk)
    email = FakeEmailProvider(p_email, clock,
                              faults=_fault_plan(rng), honour_keys=guarded)
    charge = FakeChargeProvider(p_charge, clock,
                                faults=_fault_plan(rng), honour_keys=guarded)
    tools = {"send_email": email, "charge_card": charge}
    ledger = Ledger(p_ledger, clock, lease_seconds=LEASE)
    stats = {"seed": seed, "mismatch": 0, "in_flight": 0, "unknown": 0,
             "crashes": 0, "ledger_replays": 0, "result_disagree": 0,
             "max_emails_seen": 0, "max_charges_seen": 0}
    ids = iter(range(1, 10 ** 6))
    budget = [2]   # crash budget per run, so every run ends
    log = []

    def new_worker(name):
        faults = set()
        if budget[0] > 0 and rng.random() < 0.6:
            budget[0] -= 1
            faults.add((rng.choice((1, 2)), rng.choice(
                ("crash_before_provider", "crash_after_provider"))))
        if guarded:
            w = Worker(name, ledger, tools, faults=faults, log=log)
        else:
            w = NaiveWorker(name, tools, faults=faults)
        return w, _agent_loop(w, random.Random(rng.random()), ids, stats, guarded)

    live = {}
    for i in range(workers):
        name = "w%d" % (i + 1)
        live[name] = new_worker(name)
    finished = {}
    gen = 1
    ticks = 0
    while live and ticks < max_ticks:
        ticks += 1
        name = rng.choice(sorted(live))
        w, loop = live[name]
        try:
            next(loop)
        except StopIteration as stop:
            del live[name]
            if stop.value is None:            # crashed: restart, no memory
                gen += 1
                live[name + "'" * gen] = new_worker(name + "'" * gen)
            else:
                finished[name] = stop.value
        clock.advance(rng.choice((0, 0, 1, 5, 15, 45)))
        stats["max_emails_seen"] = max(stats["max_emails_seen"], email.count())
        stats["max_charges_seen"] = max(stats["max_charges_seen"], charge.count())
    stats.update({
        "ticks": ticks, "finished_workers": len(finished),
        "emails": email.count(), "charges": charge.count(),
        "email_calls": email.calls, "charge_calls": charge.calls,
        "provider_replays": email.replays + charge.replays,
        "lost_replies": email.lost_replies + charge.lost_replies,
        "lost_requests": email.lost_requests + charge.lost_requests,
        "takeovers": sum(1 for e in log if "takeover" in e["event"]),
        "fenced_out": sum(1 for e in log if "fenced out" in e["event"]),
        "fenced_stored": sum(1 for e in log if "stored result used" in e["event"]),
        "fenced_409": sum(1 for e in log if "new holder still working" in e["event"]),
        "all_agree": len({json.dumps(v, sort_keys=True)
                          for v in finished.values()}) <= 1,
    })
    for o in (email, charge.store, ledger.store):   # free in-memory DBs
        if o._keeper is not None:
            o._keeper.close()
    return stats


def sweep(n, guarded=True, start=1):
    """Run seeds start..start+n-1. Returns (rows, summary)."""
    rows = [simulate(s, guarded=guarded) for s in range(start, start + n)]
    keys = ("crashes", "lost_replies", "lost_requests", "mismatch",
            "in_flight", "ledger_replays", "provider_replays", "takeovers",
            "fenced_out", "fenced_stored", "fenced_409")
    summary = {k: sum(r[k] for r in rows) for k in keys}
    summary["runs"] = n
    summary["exactly_one_each"] = sum(
        1 for r in rows if r["emails"] == 1 and r["charges"] == 1
        and r["max_emails_seen"] <= 1 and r["max_charges_seen"] <= 1)
    summary["duplicate_runs"] = sum(
        1 for r in rows if r["emails"] > 1 or r["charges"] > 1)
    summary["extra_emails"] = sum(max(0, r["emails"] - 1) for r in rows)
    summary["extra_charges"] = sum(max(0, r["charges"] - 1) for r in rows)
    summary["all_agree"] = all(r["all_agree"] for r in rows)
    return rows, summary
