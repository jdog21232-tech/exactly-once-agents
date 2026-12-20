"""Exactly-once actions for AI agent tool calls (Python 3.9 stdlib + SQLite).

The agent-side layer. Every side-effecting tool call is an ACTION with:

  * a stable key      action_key(run_id, step, tool). The model's tool-call id
                      is NOT part of it: when the model re-plans the same step
                      it makes a new call with a new id, but the same key.
  * an args hash      stored next to the key. Same key + different args is an
                      ArgsMismatch error and causes no effect (review decision:
                      args are deliberately not in the key, or a changed call
                      would silently become a new action).
  * a lease + fence   claiming the key takes a lease with a fencing token. A
                      worker that crashes keeps the lease until it expires; the
                      next worker takes over with fence + 1. A stale worker
                      that wakes up late is fenced out at commit.
  * a stored result   once the action is complete, every later call for the
                      same key gets the stored result back (a replay) and the
                      provider is not called again.

The same key is sent to the provider as its Idempotency-Key, so a reply lost
AFTER the provider committed is deduplicated by the provider (Stripe-style),
and the ledger is deduplicated by its own UNIQUE key. The ledger is the
2017-style store from the checkout demo (store.py), reused unchanged plus a
generic fenced complete().

Scope: exactly-once holds when the provider honours the key. If a provider
ignores keys, this layer narrows the window but cannot close it: the effect
and the record live in different systems.
"""

import hashlib
import json

from store import Store, canonical_json

KEY_PREFIX = "act_"
DEFAULT_LEASE_SECONDS = 30.0


def action_key(run_id, step, tool):
    """Stable identity of ONE logical action: (run, step, tool). No args."""
    raw = canonical_json(["eoa/v1", str(run_id), int(step), str(tool)])
    return KEY_PREFIX + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def args_hash(tool, args):
    raw = canonical_json({"tool": tool, "args": args})
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


# -- errors -----------------------------------------------------------------
class ActionError(Exception):
    """Base class. These go back to the agent loop, never to a provider."""


class ArgsMismatch(ActionError):
    """Same (run, step, tool), different arguments. No effect happened."""

    def __init__(self, key):
        ActionError.__init__(self, "action %s was already used with different"
                                   " arguments; no effect" % key)
        self.key = key


class InFlight(ActionError):
    """Another worker holds a live lease on this action. Wait and retry."""

    def __init__(self, key, retry_after):
        ActionError.__init__(self, "action %s in progress; retry in %ss"
                                   % (key, retry_after))
        self.key = key
        self.retry_after = retry_after


class OutcomeUnknown(ActionError):
    """The provider never answered within the retry budget. The effect may or
    may not have happened. The lease is NOT released: a later retry with the
    same key (after expiry) finds out from the provider."""


class ProviderRejected(Exception):
    """The provider ANSWERED with a definite refusal (e.g. card declined,
    4xx). Nothing happened, and retrying the same key cannot change that, so
    the refusal is stored as the action's result and replayed, as Stripe
    stores and replays a 4xx for a key. code is the provider's status."""

    def __init__(self, code, body):
        Exception.__init__(self, "provider refused: %s %s" % (code, body))
        self.code = code
        self.body = body


class ToolFailed(ActionError):
    """The action is complete with a stored provider refusal. Raised fresh
    and on every replay, so the model sees the same error each time."""

    def __init__(self, action):
        ActionError.__init__(self, "tool %s failed: %s %s" % (
            action.tool, action.code, action.result))
        self.action = action


class ProviderTimeout(Exception):
    """Raised by a provider adapter when no reply arrived (lost request OR
    lost reply: the caller cannot tell which)."""


class WorkerCrashed(Exception):
    """Simulated process death. Nothing is cleaned up; the lease stays."""


# -- the action -------------------------------------------------------------
class Action(object):
    __slots__ = ("run_id", "step", "tool", "args", "tool_call_id", "key",
                 "args_hash", "rowid", "fence", "result", "source", "worker",
                 "code")

    def __init__(self, run_id, step, tool, args, tool_call_id=None):
        self.run_id = run_id
        self.step = step
        self.tool = tool
        self.args = args
        self.tool_call_id = tool_call_id
        self.key = action_key(run_id, step, tool)
        self.args_hash = args_hash(tool, args)
        self.rowid = None
        self.fence = None
        self.result = None
        self.source = None   # "provider" | "provider-replay" | "ledger-replay"
        self.worker = None
        self.code = None     # 200, or the provider's refusal code


class Ledger(object):
    """Agent-side action ledger: one SQLite table (store.Store's `keys`)."""

    def __init__(self, path, clock, lease_seconds=DEFAULT_LEASE_SECONDS):
        self.store = Store(path, lease_seconds=lease_seconds, clock=clock)
        self.clock = clock

    def get(self, key):
        return self.store.get_key(key)


class Worker(object):
    """One agent worker process. Tools: name -> provider(key, args) -> dict.

    run(action) = claim -> execute -> commit. The three phases are public so a
    test or the demo can interleave workers deterministically.
    """

    def __init__(self, name, ledger, tools, provider_retries=3, log=None,
                 faults=None):
        self.name = name
        self.ledger = ledger
        self.tools = tools
        self.provider_retries = provider_retries
        self.log = log if log is not None else []
        # faults: set of (step, point) with point in
        #   "crash_before_provider" | "crash_after_provider"
        self.faults = set(faults or ())

    def _note(self, action, what, **extra):
        row = {"t": self.ledger.clock(), "worker": self.name, "step": action.step,
               "tool": action.tool, "call": action.tool_call_id, "event": what}
        row.update(extra)
        self.log.append(row)

    def _crash_if(self, action, point):
        if (action.step, point) in self.faults:
            self.faults.discard((action.step, point))
            self._note(action, "CRASH (%s)" % point)
            raise WorkerCrashed("%s crashed at %s" % (self.name, point))

    # phase 1
    def claim(self, action):
        """Returns "proceed" (we hold the lease) or "replay" (result set).
        Raises ArgsMismatch or InFlight."""
        action.worker = self.name
        o = self.ledger.store.begin(action.key, action.args_hash)
        if o.kind == "mismatch":
            self._note(action, "mismatch: changed args, no effect")
            raise ArgsMismatch(action.key)
        if o.kind == "in_flight":
            self._note(action, "in flight (409), retry in %ss" % o.retry_after)
            raise InFlight(action.key, o.retry_after)
        if o.kind == "replay":
            action.result = _load(o.body)
            action.code = o.code
            action.source = "ledger-replay"
            self._note(action, "ledger replay (no provider call)")
            return "replay"
        action.rowid, action.fence = o.rowid, o.fence
        self._note(action, "lease (fence %d, %s)" % (o.fence, o.reason))
        return "proceed"

    # phase 2
    def execute(self, action):
        """Call the provider with the action key. Retries a lost reply inside
        our own lease with the SAME key. Never releases the lease on doubt."""
        self._crash_if(action, "crash_before_provider")
        provider = self.tools[action.tool]
        for attempt in range(1, self.provider_retries + 1):
            try:
                res = provider(action.key, action.args)
            except ProviderRejected as e:
                action.result, action.code = dict(e.body), e.code
                action.source = "provider"
                self._note(action, "provider refused (%s), no effect" % e.code)
                return action.result
            except ProviderTimeout:
                self._note(action, "provider timeout (attempt %d)" % attempt)
                continue
            action.result, action.code = res, 200
            action.source = ("provider-replay" if res.get("replayed")
                             else "provider")
            self._note(action, "provider %s" % (
                "replayed (deduped by key)" if res.get("replayed")
                else "EFFECT committed"))
            self._crash_if(action, "crash_after_provider")
            return res
        self._note(action, "outcome unknown, lease kept")
        raise OutcomeUnknown("no reply for %s after %d attempts"
                             % (action.key, self.provider_retries))

    # phase 3
    def commit(self, action):
        stored = dict(action.result)
        stored.pop("replayed", None)
        o = self.ledger.store.complete(action.rowid, action.fence,
                                       action.code or 200, stored)
        if o.kind == "created":
            action.result = stored
            self._note(action, "ledger complete (fence %d)" % action.fence)
            return action.result
        if o.kind == "replay":
            action.result = _load(o.body)
            action.code = o.code
            action.source = "ledger-replay"
            self._note(action, "fenced out (fence %d); stored result used"
                       % action.fence)
            return action.result
        self._note(action, "fenced out (fence %d); new holder still working"
                   % action.fence)
        raise InFlight(action.key, o.retry_after)

    def run(self, action):
        """claim -> execute -> commit. Returns the result, or raises
        ToolFailed if the stored outcome is a provider refusal."""
        if self.claim(action) != "replay":
            self.execute(action)
            self.commit(action)
        if action.code not in (None, 200):
            raise ToolFailed(action)
        return action.result


def _load(body_json):
    return json.loads(body_json)
