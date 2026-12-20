# Research: duplicate side effects when AI agents retry tool calls

Checked 2026-12-19. Every claim below was read from the primary source on that date (docs page, GitHub issue/PR via `gh`, or source code at a named tag). Blog posts were used only to find leads; none is cited as evidence.

## Question

When an agent's tool call times out, crashes midway, is re-planned by the model, or is picked up by a second worker, does the framework or protocol stop the side effect (an email, a charge) from happening twice?

## Short answer

**No mainstream agent framework or protocol gives exactly-once side effects for tool calls as of 2026-12-19.** Each documents at-least-once and leaves deduplication to the application or the downstream provider. The *pattern* that fixes it (a stable key per logical action, a stored result, replay) is well known, from Stripe's 2017 idempotency keys onward, and at least one small third-party library already packages it for agents (see "Prior art" below). So the gap is in the frameworks and the spec, not in the world's knowledge.

## Findings by system

| System | What it guarantees for tool side effects | Source (date) |
|---|---|---|
| **MCP spec** | No normative retry or duplicate-effect rule for `tools/call`. A retry must use a fresh JSON-RPC id, so the request id is not a stable identity for the action. `idempotentHint` is a tool description, not a guarantee. | Issue [#3394](https://github.com/modelcontextprotocol/modelcontextprotocol/issues/3394), opened 2026-09-27, **still open** 2026-12-19, 97 comments, independent reproductions with `mcp==2.2.0` (effect count 2 after a lost reply). |
| **MCP SEP-3182** (proposed `idempotencyKey` on `tools/call`) | Proposal only. The PR says the gap is "acknowledged" and that SEP-1686 (Tasks) deferred idempotency to "a dedicated proposal". | PR [#3182](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/3182), opened 2026-08-01, **closed without merge** 2026-08-23. A reviewer comment (localden) objected to it being AI-generated without disclosure. |
| **OpenAI Agents SDK** | With `max_retry_attempts` on an MCP server, a lost reply re-sends `call_tool`, so a write tool (a refund in the repro) runs twice. Resolved as **documentation**: keep retries at 0 for unsafe tools and check with the service before retrying. | Issue [#6366](https://github.com/openai/openai-agents-python/issues/6366) (closed 2026-12-05) and docs PR [#6404](https://github.com/openai/openai-agents-python/pull/6404) (merged 2026-12-04). |
| OpenAI Agents SDK, approvals | An approved tool runs again if the process stops after it ran but before the run state was saved. Closed as documented behaviour. | Issue [#5409](https://github.com/openai/openai-agents-python/issues/5409) (closed 2026-10-26). Open feature request for per-call execution records: [#6735](https://github.com/openai/openai-agents-python/issues/6735) (opened 2026-12-14). |
| **LangGraph** | Docs: a retry "gives **at-least-once** semantics for node execution ... It does not make external side effects happen exactly once." Side effects "are outside that boundary. Application code must make those effects idempotent." Recommends sending a stable idempotency key so "the provider can deduplicate retries". | [Fault tolerance docs](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#protect-side-effects-with-an-idempotency-key), read 2026-12-19. Open issues: [#9622](https://github.com/langchain-ai/langgraph/issues/9622) (default retry re-runs a ToolNode after the server committed, opened 2026-11-07), [#9240](https://github.com/langchain-ai/langgraph/issues/9240) (asks docs to say durability ≠ exactly-once, opened 2026-10-08). |
| **Temporal** | "Temporal recommends that Activities be idempotent ... Because Activities may be retried, these functions may be executed more than once." Completed activities do not re-run on replay, but an activity that never reported back is retried. | [Activity Definition docs](https://docs.temporal.io/activity-definition) (`last-updated: 2026-11-11`), section "Idempotency". |
| **Claude Agent SDK (Python)** | An approved deferred tool runs again on resume if the process dies after the tool ran and before its result was saved. | Issue [anthropics/claude-agent-sdk-python#1549](https://github.com/anthropics/claude-agent-sdk-python/issues/1549), opened 2026-11-17, **open**. |
| **Pydantic AI** | Same class of report (approved tool runs again after a crash before history was saved). | Issue [pydantic/pydantic-ai#10926](https://github.com/pydantic/pydantic-ai/issues/10926), opened 2026-10-21, closed. |
| **Stripe agent toolkit** | `stripe-agent-toolkit` / `@stripe/agent-toolkit` are **deprecated** (final release 0.7.1, 2026-11-04); Stripe points to its hosted MCP server. In the final source (tag `ai-packages-final`, commit a3196df), 47 non-test Python/TS source files contain "idempot" only twice, both about closing a client connection, never about a tool call. The hosted-MCP docs page has no mention of idempotency. The Stripe **API** itself has supported idempotency keys since 2017. | [stripe/ai tools/README.md](https://github.com/stripe/ai/blob/main/tools/README.md); [PyPI stripe-agent-toolkit](https://pypi.org/project/stripe-agent-toolkit/); [docs.stripe.com/mcp](https://docs.stripe.com/mcp), all read 2026-12-19. I could not verify whether the hosted MCP server adds keys server-side; I make no claim about it. |

## The gap, stated narrowly

1. **No standard identity for "the same action".** Frameworks give each tool call an id, but a model that re-plans the same step makes a new call with a new id, and MCP requires a fresh request id on every retry. Nothing in the frameworks above derives a stable key from (run, step, tool, arguments).
2. **At-least-once is the documented answer.** LangGraph, Temporal and the OpenAI Agents SDK each say so in docs; the OpenAI and LangGraph issues show the default retry paths re-running a committed write.
3. **The spec fix stalled.** MCP's only dedicated proposal (SEP-3182) was closed unmerged; the clarification issue (#3394) is open.
4. **Deduplication only reaches as far as the store that holds the key.** If the downstream service ignores keys, the agent-side ledger can narrow the window but cannot close it: the effect and the record are in different systems. (This is the same limit Brandur's 2017 post names, and #3394's comments repeat it.)

## Prior art (so we do not overclaim)

- **Stripe idempotency keys** (Brandur Leach, 2017): https://stripe.com/blog/idempotency. The foundation of all of this.
- **call4agents** (https://github.com/salahmakboul/call4agents, created 2026-10-16, updated 2026-12-16, Apache-2.0, stdlib only, 5 stars): a library that records each agent effect so a crash/retry/resume returns the recorded result; binds approvals to exact arguments; passes stable keys to outside APIs. Its write-up measured 2 payments after a crash+resume in LangGraph, Pydantic AI, the OpenAI Agents SDK, Google ADK and Microsoft Agent Framework. **This overlaps this repo substantially.** Only its README was read; its code was not read or run here.
- Independent MCP reproductions linked from #3394 (e.g. `arjun2075/mcp-b1-lost-response-repro`).
- Many 2026 blog posts on "your agent sent the email twice"; none cited here as evidence.

## What this project can honestly add

Not a new idea and not a library. A small, readable, deterministic **proof** that runs all four agent failure modes in one seeded run and counts the effects:

- (a) timeout after the side effect committed (lost reply),
- (b) crash mid-tool (lease left behind, taken over with fencing token + 1),
- (c) the model re-planning the same step (new tool-call id, same stable key → replay; changed arguments → mismatch error, not a silent second email),
- (d) two workers racing on the same step (one wins the lease, the other gets the stored result; a stale worker is fenced out),

ending at exactly 1 email and 1 charge, with the scope stated plainly (one SQLite database, fake providers that honour keys). It reuses the tested 2017-style store from `exactly-once-checkout`. The post should point readers at the open MCP issue and, fairly, at call4agents as a library option.

## Not verified / left out

- Google ADK, Microsoft Agent Framework, CrewAI: only via call4agents' write-up; not checked first-hand, so not claimed.
- Whether Stripe's hosted MCP server sets idempotency keys internally.
- A third-party blog's claim that the 2026-07-28 MCP revision is "stateless": not checked against the spec, not used.
