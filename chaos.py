"""Seeded, deterministic chaos for the fake charge server (phase 3).

Fills the three hook points of server.NoChaos. Each request that reaches the
server gets one MODE, decided by a pure function of (seed, key, n) where n is
the server-side attempt number for that key (1, 2, 3, ...). No wall clock, no
global random state: the same seed and the same request sequence give the
same faults every run.

Modes (failure modes from the Stripe post):
  drop_before  (a) close the socket before any work; the store never sees it
  fail_midway  (b) simulated CRASH after Phase 1: 500, lease NOT released,
                   the next attempt waits for lease expiry and takes over
  drop_after   (c) do everything (commit or replay), then lose the reply
  delay            sleep `delay_seconds` in the work step (past the client's
                   timeout); the request then finishes normally
  ok               no fault

Once a key is complete, a retry is answered from Phase 1 (replay) and never
reaches the work step, so fail_midway and delay are no-ops after the commit;
only drop_before and drop_after can still bite. A request that finds a live
lease answers 409 at Phase 1, so its plan slot is spent without a fault.

FORCED_PLAN (used by tests and the proof): 21 forced failures, every mode,
9 drop_after. Ordered so it is deterministic with lease 0.8 s, delay 0.5 s and
a 0.25 s client timeout; "ok" slots marked (409) land on a live lease.

Two ways to choose modes:
  * seeded: Chaos(seed=7) -> schedule(seed, key, n) with fixed weights
  * plan header (demo affordance ONLY, off unless allow_header=True):
      X-Chaos-Plan: drop_before,fail_midway,drop_after,delay,ok
    attempt n uses item n; after the plan runs out every attempt is ok.
    A real deployment would never accept failure instructions from a client.
"""

import hashlib
import random
import threading
import time

from server import DROP, NoChaos, SimulatedCrash

MODES = ("drop_before", "fail_midway", "drop_after", "delay", "ok")
DEFAULT_WEIGHTS = (("drop_before", 2), ("fail_midway", 1), ("drop_after", 3),
                   ("delay", 1), ("ok", 3))
PLAN_HEADER = "X-Chaos-Plan"

FORCED_PLAN = (["drop_before",      # (a) never reaches the store
                "fail_midway",      # (b) crash after Phase 1, lease kept
                "ok",               # (409) lease still live
                "fail_midway",      # takeover, fence 2, crash again
                "ok",               # (409)
                "delay",            # takeover, fence 3; commits at +0.5 s,
                                    #   client already timed out at +0.25 s
                "ok"]               # (409) delayed request still holds lease
               + ["drop_after", "drop_before"] * 8   # (c) replies lost
               + ["drop_after", "ok"])              # last loss, then replay
PROOF_LEASE, PROOF_DELAY, PROOF_TIMEOUT = 0.8, 0.5, 0.25


class ChaosPlanError(ValueError):
    pass


def decide(seed, key, n, weights=DEFAULT_WEIGHTS):
    """Pure: the mode for attempt n of key under seed."""
    digest = hashlib.sha256(("%s|%s|%d" % (seed, key, n)).encode("utf-8")).digest()
    rng = random.Random(int.from_bytes(digest[:8], "big"))
    names = [m for m, _ in weights]
    return rng.choices(names, weights=[w for _, w in weights], k=1)[0]


def schedule(seed, key, count, weights=DEFAULT_WEIGHTS, max_faults=None):
    """The first `count` modes for key under seed (what the server will do)."""
    out, faults = [], 0
    for n in range(1, count + 1):
        mode = decide(seed, key, n, weights)
        if max_faults is not None and mode != "ok" and faults >= max_faults:
            mode = "ok"
        faults += mode != "ok"
        out.append(mode)
    return out


def parse_plan(raw):
    items = [x.strip() for x in raw.split(",") if x.strip()]
    bad = [x for x in items if x not in MODES]
    if bad or not items:
        raise ChaosPlanError("unknown chaos mode(s): %s" % ", ".join(bad or ["<empty>"]))
    return items


class Chaos(NoChaos):
    def __init__(self, seed=None, allow_header=False, delay_seconds=1.0,
                 weights=DEFAULT_WEIGHTS, max_faults=None, sleep=time.sleep):
        self.seed = seed
        self.allow_header = allow_header
        self.delay_seconds = delay_seconds
        self.weights = weights
        self.max_faults = max_faults
        self.sleep = sleep
        self._lock = threading.Lock()
        self._attempts = {}   # key -> server-side attempt count
        self._faults = {}     # key -> faults injected so far
        self.log = []         # (key, n, mode) in arrival order
        self._local = threading.local()

    def _mode_for(self, key, headers):
        raw = headers.get(PLAN_HEADER) if self.allow_header else None
        plan = parse_plan(raw) if raw else None   # may raise ChaosPlanError
        with self._lock:
            n = self._attempts.get(key, 0) + 1
            self._attempts[key] = n
            if plan is not None:
                mode = plan[n - 1] if n <= len(plan) else "ok"
            elif self.seed is not None:
                mode = decide(self.seed, key, n, self.weights)
                if (self.max_faults is not None and mode != "ok"
                        and self._faults.get(key, 0) >= self.max_faults):
                    mode = "ok"
            else:
                mode = "ok"
            if mode != "ok":
                self._faults[key] = self._faults.get(key, 0) + 1
            self.log.append((key, n, mode))
        return mode

    # -- hook points ---------------------------------------------------------
    def before_processing(self, key, headers):
        mode = self._mode_for(key, headers)
        self._local.mode = mode
        return DROP if mode == "drop_before" else None

    def midway(self, key, headers):
        mode = getattr(self._local, "mode", "ok")
        if mode == "fail_midway":
            raise SimulatedCrash("chaos: crash after Phase 1")
        if mode == "delay":
            self.sleep(self.delay_seconds)

    def after_commit(self, key, headers):
        return DROP if getattr(self._local, "mode", "ok") == "drop_after" else None


def plan_vs_observed(log, attempts, key):
    """Rows (n, plan slot, observed client outcome) for ONE sequential client.

    Server arrival n and client attempt n line up 1:1 because the client sends
    one request at a time. The gaps are the lesson: a slot that says "ok" but
    is observed as 409 landed on a live lease; a "fail_midway" observed as a
    replay came after the commit (no work step left to crash)."""
    slots = [mode for k, _, mode in log if k == key]
    rows = []
    for i, att in enumerate(attempts):
        observed = att.outcome
        if att.status is not None and att.outcome not in ("409", "5xx"):
            observed = "%s %d%s" % (att.outcome, att.status,
                                    " replay" if att.replayed else "")
        elif att.retry_after is not None:
            observed = "409 retry_after=%s" % att.retry_after
        elif att.status is not None:
            observed = "5xx %d" % att.status
        rows.append((i + 1, slots[i] if i < len(slots) else "-", observed,
                     att.sleep))
    return rows


def format_plan_vs_observed(rows):
    out = ["   n  plan slot     observed               client sleep"]
    for n, slot, observed, sleep in rows:
        out.append("  %2d  %-12s  %-21s  %s" % (
            n, slot, observed, "-" if sleep is None else "%.4f" % sleep))
    return out
