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

## Documents

- [docs/vision.md](docs/vision.md): why. The operator as the integration bus,
  the sources worth having, and a day on the event plane.
- [docs/design.md](docs/design.md): how, with what is built and what is only
  designed.
- [docs/prior-art.md](docs/prior-art.md): what else exists and where Jonesy
  sits.

## Status

Early. What exists today:

- `jonesy-core`: the envelope, claims, the hub that routes events from any
  number of sources to the actors that claimed them, and the delivery engine
  underneath. Extracted from a system that has run the delivery engine in
  production for job notices.
- `jonesy-github`: a first source. Pull request outcomes as events.

Not built yet: the durable event log (claims are held in memory and sources
assert them again on every look), rules for events nobody claimed, sinks, and
the out-of-process plugin protocol. Today a source is a Rust type in the
host's process.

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

## Writing a source

A source watches something and says what it means. It implements one trait:

```rust
impl Source for Pulls {
    type Input<'a> = PullOutcome<'a>;

    fn id(&self) -> &str {
        "github"
    }

    fn ingest(&mut self, outcome: PullOutcome<'_>, now: i64) -> Vec<Signal> {
        vec![Signal::Event(Event {
            id: Some("the source's id for it".into()),
            waking: true,
            ..Event::new("github", "kind", "subject", now)
        })]
    }
}
```

`Input` is whatever the source is fed: a webhook body, a poll result, a list
read from a feed. It answers with signals: events, the claims it knows about
(`Signal::Claim`), and what it learned about actors. A source does its own
change detection. It never decides who hears an event or when: the hub sends
each event to every actor whose claim covers its subject, and events from
every source share that actor's batch window, cap and loop guard and arrive
in one message.

Three details that keep sources simple:

- **Staged outcomes.** A source may report the same outcome twice (a webhook
  and a poll both see a merge). It marks the event with a `stage`; a claim
  hears a staged event only if the stage is higher than the last it heard.
- **Ids.** An event may carry the id the source gives the occurrence. The hub
  tells a repeated `(source, id)` on a subject once, to no observer and no
  claim; no id, no dedupe. The hub remembers the newest 4096 in memory only. A
  claim made after the first report does not hear a repeat, so a source that
  re-reports a standing state for late claimers leaves the id empty. A host that routes an event by hand asks `Hub::first_report`, and must not also `publish` or `apply` the same event.
- **Claims about another subject.** An actor that follows a pull request
  because its job opened it claims the pull request *about* the job, and the
  merge is told as a change of the job, in the job's element.

## The delivery engine (`jonesy-core`)

Decides when an actor hears about a change, given what its session is doing:

| The session is | The engine |
| --- | --- |
| idle | wakes it with one message when the batch window closes |
| busy | queues one message behind the turn, merging later news into it |
| in a turn an event began | waits for that turn to end |
| not running | holds until its next turn starts, or until the host reports the session started with `session_started`. A start sends what is held only if something due would itself wake the actor: when the actor is quiet, or everything due is quiet for its subject, it still waits for a turn, and a quiet item rides along with one that wakes. A start never lifts a cap, loop-guard or busy hold; never starts a session |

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
