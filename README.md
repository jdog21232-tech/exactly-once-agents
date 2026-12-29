# exactly-once-agents

![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue) ![stdlib only](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen) ![SQLite](https://img.shields.io/badge/storage-SQLite-lightgrey) ![License: MIT](https://img.shields.io/badge/license-MIT-green)

**When an AI agent retries a tool call, does the email go out twice?**

<picture>
  <source media="(prefers-color-scheme: light)" srcset="docs/agents-1-four-failure-modes-light.png">
  <img alt="Four failure modes (timeout after commit, model re-plan, crash mid-tool, two workers racing): one scripted run ends at 4 emails and 3 charges with naive retries, and 1 email and 1 charge with the action layer." src="docs/agents-1-four-failure-modes.png" width="540">
</picture>

Agents now send email, charge cards and file tickets. Their tool calls time out, workers crash,
the model re-plans a step it already did, and two workers pick up the same run. In the frameworks
I checked (December 2026), each of those can repeat the side effect. Every one of them documents
at-least-once and leaves deduplication to you:

- **LangGraph** docs: a retry "gives at-least-once semantics ... It does not make external side
  effects happen exactly once."
- **Temporal** docs: activities "may be executed more than once", so make them idempotent.
  Completed activities do not re-run on replay. Only an activity that never reported back is retried.
- **OpenAI Agents SDK**: an MCP retry after a lost reply ran a refund twice (issue #6366). It was
  closed with a docs change: keep retries at 0 for unsafe tools.
- **MCP**: `tools/call` has no retry or duplicate rule. The idempotency-key proposal (SEP-3182)
  was closed unmerged, and the clarification issue (#3394) is still open.

Sources, dates and exact quotes are in [RESEARCH-agent-gap.md](RESEARCH-agent-gap.md).

This repo is a small, readable **proof** of the fix, not a library and not a new idea. One agent
run meets four failure modes and ends at **exactly 1 email and exactly 1 charge**. Then 500
seeded random failure schedules do the same.

```
python3 agent_demo.py                 # about 2 s, exit 0 = PASS
python3 -m unittest -v                # 84 tests, about 40 s on local disk
```

Python 3.9 standard library and SQLite only. The email and charge providers are fake, and
nothing leaves the machine: no network, no API keys, no accounts.

## Foundation and prior art

The idea is Stripe's idempotency keys, from Brandur Leach's 2017 post
[Designing robust and predictable APIs with idempotency](https://stripe.com/blog/idempotency).
This repo started as a checkout demo of that post (still here: `demo.py`, `server.py`). The agent
layer reuses its store unchanged.

If you want a library for this, look at
[call4agents](https://github.com/salahmakboul/call4agents). It records each agent effect so a
crash, retry or resume returns the recorded result. Its own write-up measured duplicate payments
after a crash and resume in several frameworks. (Those numbers are theirs. I didn't rerun them.)

## The four failure modes, and what happens

```
-- A  timeout after the side effect committed
w1  send_email   call_01  lease (fence 1, new)
w1  send_email   call_01  provider timeout (attempt 1)
w1  send_email   call_01  provider replayed (deduped by key)
w1  send_email   call_01  ledger complete (fence 1)
-- B  model re-plans step 1 (same args, then changed args)
w1  send_email   call_02  ledger replay (no provider call)
w1  send_email   call_03  mismatch: changed args, no effect
w1  send_email   -        (scripted model) reads ArgsMismatch, re-asks step 1 with the original args
w1  send_email   call_03b ledger replay (no provider call)
-- C  crash mid-tool (after the provider charged)
w1  charge_card  call_04  lease (fence 1, new)
w1  charge_card  call_04  provider EFFECT committed
w1  charge_card  call_04  CRASH (crash_after_provider)
-- D  two workers race to resume; a stale worker is fenced out
w2  charge_card  call_05  in flight (409), retry in 30s
w3  charge_card  call_06  in flight (409), retry in 30s
w2  charge_card  call_05  lease (fence 2, takeover)
w3  charge_card  call_06  in flight (409), retry in 30s
w2  charge_card  call_05  provider replayed (deduped by key)
w3  charge_card  call_07  lease (fence 3, takeover)
w3  charge_card  call_07  provider replayed (deduped by key)
w3  charge_card  call_07  ledger complete (fence 3)
w2  charge_card  call_05  fenced out (fence 2); stored result used

                                 emails  charges
scripted, naive retries               4        3
scripted, action layer                1        1   PASS
```

(The trace is trimmed from the real `agent_demo.py` output. The time column is left out.)

The seeded sweep (3 workers per run, fake clock, random crashes, lost requests, lost replies and
re-plans) ends with:

```
Seeded sweep: 500 runs (seeds 1-500), 3 workers each, fake clock
  faults injected: 531 worker crashes, 533 replies lost after commit, 508 requests lost
  re-plans with changed args refused: 470   lease takeovers: 1700
  stale workers fenced out: 1103 (317 got the stored result, 786 found the new holder still working: 409)
  answered from the ledger: 3395   deduplicated by the provider: 1910
  naive retries (same seeds, same fault rates): 500/500 runs duplicated (3167 extra emails, 2422 extra charges)
    note: naive schedules diverge from the guarded ones (fewer yields), so the extra counts are not a head-to-head measurement
  action layer: 500/500 runs ended with exactly 1 email and 1 charge   PASS
RESULT: PASS
```

## How it works

Every side-effecting tool call is an **action**:

| Piece | What it is | Why |
|---|---|---|
| Stable key | `sha256(run_id, step, tool)`. The args and the model's tool-call id are not in it. | A model that re-plans a step makes a new call with a new id. The key stays the same. |
| Args hash | Stored next to the key. Same key with different args raises **`ArgsMismatch`**, and nothing happens. | If args were in the key, a changed call would silently become a second email. |
| Lease + fencing token | Claiming a key takes a lease (`fence` 1). A crashed worker keeps it until it expires. The next worker takes over with `fence + 1`. Commit is `UPDATE ... WHERE fence = mine`. | A stale worker that wakes up late can't overwrite anything. It gets the stored result, or a 409 if the new holder isn't done yet. |
| Stored result | Once complete, every later call for the key gets the stored result back (a **ledger replay**), and the provider is not called. | Re-plans and racing workers stop at the ledger. |
| Same key to the provider | The action key is sent as the provider's `Idempotency-Key`. | A reply lost *after* the provider committed, or a crash after it, is deduplicated by the provider. |

One action goes **claim → execute → commit**:

1. **claim** (`ledger.begin`): new key → lease. Expired lease → takeover (fence + 1). Live lease →
   `InFlight(retry_after)`. Complete → stored result. Different args → `ArgsMismatch`.
2. **execute**: call the provider with the action key. On a timeout, retry inside our own lease
   with the same key (3 tries). If every try is lost, raise `OutcomeUnknown` and **keep the lease**:
   the effect may have happened.
3. **commit** (`store.complete`, fenced): store the result. If fenced out, return the stored
   result, or a 409 if the new holder is still working.

**Provider errors.** A *definite* refusal (the provider answered, for example 402
`card_declined`) is stored with its code and replayed as `ToolFailed`, the same way Stripe stores
and replays a 4xx for a key. The model gets the same error every time, and the provider is not
called again. An *ambiguous* failure (no reply) is never stored as a result.

## Scope and limits

- **Step identity is on you.** The guarantee needs a stable `(run_id, step)` from the caller. If
  your framework regenerates the run id or renumbers steps on resume, the key changes and the
  protection is gone.
- **The provider must honour the key.** The ledger alone stops re-plans, racing workers and stale
  workers from calling the provider again. Only the provider's own deduplication stops a lost
  reply or a crash after commit from causing a second effect. With a provider that ignores keys,
  this layer narrows the window but can't close it.
- **Changed args are an error, not a new action.** If an agent really needs a second, different
  email, the plan has to give it its own step.
- **Giving up is not the same as not sent.** `OutcomeUnknown` keeps the lease. A later retry with
  the same key finds out from the provider.
- **One SQLite ledger on one machine.** It is not a distributed system. Leases trust one clock.
  The ledger keeps the store's 24-hour key window: after that, a reused key is a new action.
- **The simulator is cooperative, not a network.** It runs on a fake clock with in-memory SQLite.
  Real threads (`test_real_threads_race_same_action_on_disk`) and the real loopback HTTP checkout
  server with lost replies (`test_agent_charge_through_checkout_server_lost_replies`) are tested
  separately.

## Failure modes → tests

| Failure mode | Tests (`tests/test_actions.py`) |
|---|---|
| Timeout after the side effect committed | `test_timeout_after_commit_retries_same_key_one_email`, `test_every_reply_lost_is_outcome_unknown_and_keeps_lease` |
| Lost request | `test_lost_request_then_success_one_email` |
| Crash mid-tool | `test_crash_before_provider_no_effect_takeover_charges_once`, `test_crash_after_provider_takeover_gets_provider_replay` |
| Model re-plans the same step | `test_replan_same_args_is_ledger_replay_without_provider_call`, `test_replan_changed_args_after_complete_is_mismatch_no_effect`, `test_replan_changed_args_while_in_flight_is_mismatch` |
| Two workers race | `test_two_workers_claim_one_wins_other_gets_stored_result`, `test_real_threads_race_same_action_on_disk` |
| Stale worker wakes up | `test_stale_worker_fenced_out_after_new_holder_completed`, `test_stale_worker_fenced_out_before_new_holder_completes` |
| Provider refusal | `test_refusal_is_stored_and_replayed_without_new_provider_call`, `test_lost_reply_is_not_stored_as_a_failure` |
| Key shape | `test_key_is_run_step_tool_only`, `test_key_is_stable_across_processes` |
| Real HTTP provider | `test_agent_charge_through_checkout_server_lost_replies` |

`tests/test_agent_sim.py` runs the 500-seed sweep, checks determinism (same seed, same result, on
disk and in memory), and checks the demo's exit code. The 60 checkout tests from the original
demo still run.

## Repo

```
actions.py        the agent layer: action_key, args_hash, Ledger, Worker (claim/execute/commit)
providers.py      fake email + charge providers that honour Idempotency-Key; fault plans
sim.py            seeded 3-worker simulator on a fake clock; naive baseline
agent_demo.py     the scripted four-mode run + the seeded sweep; exit code
store.py          the SQLite idempotency store (from the checkout demo) + a fenced complete()
server.py, client.py, chaos.py, demo.py, chaos_proof.py
                  the original checkout demo: a fake charge API over loopback HTTP, chaos-tested
tests/            84 unittest tests
docs/             the two infographics (dark and light)
RESEARCH-agent-gap.md   what the frameworks and MCP do today, with sources and dates
scripts/scan_public_repo.py
                  fails if the tree contains local paths, private hosts, secrets, or similar
```

Run the public-tree scan with `python3 scripts/scan_public_repo.py`.

On a slow, fsync-bound drive the checkout demo's exact-sequence checks skip with a message (their
invariants still run). The agent tests don't depend on timing.

## Authorship

The code in this repository was written with AI. Claude (Anthropic) was the coding partner that wrote the implementation. The first commit records that with the trailer `Co-Authored-By: Claude Opus 5.5`. A second AI reviewed each checkpoint.

Built by Jonny at JustGreen Technology.

Reviewed by Grok, December 28, 2026.
