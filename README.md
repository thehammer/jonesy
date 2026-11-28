# Jonesy

An event plane for agents.

An agent is fast once it knows something. The slow part is the gap between a
thing happening (a check failed, a job finished, a monitor fired, a review
arrived) and the agent hearing about it. Today a person fills that gap: they
notice, copy the link, paste the log and tell the agent. Jonesy fills it with
software, so the person spends their attention on decisions.

**An event is a late tool result.** A tool call tells an agent what happened
now; an event tells it what happened later, as the continuation of the call
that caused it.

## Status

Early. What exists today is `jonesy-core`, the delivery engine, extracted from
a system that has run it in production for job notices. Sources, the durable
log, claims and the plugin protocol are designed but not built yet.

## Ideas

- **Actor**: a durable agent identity that can be told things. A **session**
  is one live run of an actor.
- **Subject**: the thing an event is about (a pull request, a job, a thread).
- **Claim**: "this actor cares about this subject", usually created by the
  actor's own action. An event goes to whoever holds a claim on its subject.
- **Source** and **sink**: plugins. A source turns native events into
  envelopes; a sink delivers them into an agent runtime and reports what the
  session is doing.
- **Facts and content**: every event keeps verified, typed facts apart from
  text a third party wrote. Text from outside can inform an agent; it cannot
  give it orders, and it cannot wake one.

## The delivery engine (`jonesy-core`)

Decides when an actor hears about a change, given what its session is doing:

| The session is | The engine |
| --- | --- |
| idle | wakes it with one message when the batch window closes |
| busy | queues one message behind the turn, merging later news into it |
| in a turn an event began | waits for that turn to end |
| not running | holds until its next turn starts; never starts a session |

On top of that: batch windows (30 s quiet, 2 min maximum), a `wake` / `quiet`
/ `off` level per actor and per subject, an hourly cap on event-started turns,
a loop guard for agents that react to events by causing more events, a 24-hour
expiry, and exactly-once accounting across restarts.

The engine is a pure state machine: no I/O, no threads, and no clock but the
one passed in. The host supplies the item type, the message text and the
per-subject record through two small traits (`Item`, `Host`), and runs the
`Effect`s the engine returns. See `crates/jonesy-core/tests/delivery.rs` for
each rule as a test.

## Building

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

## Licence

Apache-2.0.
