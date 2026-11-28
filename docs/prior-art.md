# Prior art

What exists for getting events to agents, and where Jonesy sits. Surveyed on
2026-11-15; details may have moved since.

**The short version.** Getting events in is a solved, commodity problem.
Nothing surveyed routes an event to the agent session whose own action caused
it, delivers it according to whether that session is idle, busy or gone, and
treats the event's content as untrusted by design. Those three are what Jonesy
is for.

## The survey

| Project | What it is | Routes to the causing agent | Delivery that knows the session's state | Trust model | Status when surveyed |
| --- | --- | --- | --- | --- | --- |
| [Claude Code channels](https://code.claude.com/docs/en/channels-reference) | An MCP server pushes notifications into a running session | No: the server picks the session | Partly: a busy session gets events batched into its next turn; events sent while no session is open are dropped | A sender allowlist per channel; the docs call an ungated channel "a prompt injection vector" | Research preview; a flag and an organisation opt-in |
| [MCP Events (SEP-3415)](https://hookdeck.com/webhooks/guides/what-are-mcp-events) | Proposed `events/list`, `poll`, `stream`, `subscribe`; signed webhooks; expiring subscriptions | No | No: a per-server protocol, not a hub | Standard Webhooks signatures; content not addressed | Draft, not voted on; no official SDK support |
| [MCP Tasks and Events working group](https://modelcontextprotocol.io/community/working-groups/triggers-events) | Chartered to define server-to-client push with ordering guarantees | No | No | Not addressed | Active; `subscriptions/listen` shipped in the 2026-07-28 specification, for list changes only |
| [OpenClaw hooks](https://docs.openclaw.ai/automation/cron-jobs/gmail) | Gateway endpoints (for example mail via Pub/Sub) start an agent turn | No: each event gets an isolated session | No: always a fresh turn | A per-message sandbox option; tools not restricted | Shipping, inside one agent product |
| [AgentBus](https://github.com/Kanevry/agentbus) | Self-hosted bus: webhooks in, glob-routed handlers out | No | No | Not documented; replay, dedupe and rate limits listed as paid features | Very early: a handful of commits, no release |
| [EventPort](https://github.com/tudou527/eventport) | A hosted webhook inbox that local agents poll | No | No: pull, consume on read, at most once | Signature checks for eight sources; a `custom` source accepts unsigned events | Very early |
| [Trigger.dev](https://trigger.dev/), Inngest AgentKit | Durable task runtimes; a verified webhook starts a task or agent | No | No: a webhook starts a new run | Signature verification | Mature runtimes; agent-facing webhooks recent |
| [Composio triggers](https://composio.dev/blog/build-reactive-integrations-with-webhook-triggers) | SaaS events forwarded to your webhook, per connected account | No | No | Hosted; content passed through | Commercial, hosted |
| Hookdeck, Svix, Outpost, Convoy | Webhook gateways for receiving and sending | No | No | Signatures, retries, dead-letter queues | Mature; [licences vary](https://www.svix.com/webhooks/best-open-source-webhook-tools/) |
| [LangGraph ambient agents](https://blog.langchain.com/introducing-ambient-agents) | Scheduled runs plus an "agent inbox" for human review | No | No | Human approval in the inbox | Webhooks left to user code |

The closest match on delivery is Claude Code channels: they handle idle and
busy sessions. They do not keep an event for a session that is not open,
correlate an event with what caused it, or apply policy. That makes a channel
a delivery target for Jonesy, not an alternative to it.

## What is new in Jonesy

- **Claims.** An event reaches the agent whose own action created the thing
  the event is about. Every system above routes by event type or to a fixed
  handler.
- **Delivery that knows the session.** Idle, busy, not running or gone decides
  wake, queue, hold or fall back, with batching, loop guards and caps.
- **Untrusted content by construction.** Verified facts and third-party text
  are separate fields all the way to the agent.
- **Durable and local-first** (designed, not built yet). A log with cursors,
  so an event that arrives while a session is closed is not lost, and content
  stays on the machine by default.

## What Jonesy reuses

- [CloudEvents](https://cloudevents.io/) for the envelope's base attributes.
- [Standard Webhooks](https://www.standardwebhooks.com/) for signing outbound
  webhooks, and verifying inbound ones where a source supports it.
- MCP Events as a source protocol (ingest from any MCP server that offers
  events) and as a sink (offer events to any MCP client).
- Agent runtimes' own push channels as sinks.
- A webhook gateway or a tunnel for public ingress, not a rebuilt one.

## Risks to the position

- **MCP Events could grow claims and policy.** Its working group's charter
  lists general pub/sub infrastructure as out of scope, so a hub above it is
  complementary. Jonesy should speak it as soon as it settles.
- **An agent runtime could grow its push channel into a full hub.** The
  answer is to stay runtime-neutral and treat each channel as one sink.
- **Integration breadth is where hosted products win.** Jonesy should not
  compete on the number of sources. It should make writing one trivial and
  ship a few good ones.

## How far to trust this page

- The MCP Events details come from a vendor's guide to the proposal
  (Hookdeck, dated 2026-10-26), not from the proposal's own text.
- The licence notes for webhook gateways come from vendors' comparison pages,
  which disagree with each other in places.
- For AgentBus and EventPort only the README was read. Maturity was judged
  from stars, commits and releases on the day.
- Dates and "recent" claims for Trigger.dev's agent webhooks come from search
  summaries, not primary sources.
