# Jonesy — project notes for Claude Code

Jonesy is an event plane for agents. See `README.md`.

## Layout

```
crates/jonesy-core/     The core. Pure: no I/O, threads or wall clock.
  src/event.rs          Event (the envelope), EventItem, the generic message
  src/claims.rs         Claims: which actor hears about which subject
  src/hub.rs            Source, Signal, Hub: sources in, deliveries out; observers; lanes
  src/delivery.rs       Delivery<I>: routing, holds, turns, timers, switches; Policy
  src/batch.rs          Bucket<I>: what waits for an actor, windows, in-flight items
  src/limits.rs         The hourly cap and the loop guard
  src/clock.rs          The Clock port, SystemClock, ManualClock
  tests/delivery.rs     Every delivery rule as a test, through the public API
  tests/hub.rs          Sources, claims, observers and the message, with two toy sources
  tests/lanes.rs        One actor, several lanes, each on its own terms
  tests/logs.rs         Subjects that are a log; taking back what waits for one
crates/jonesy-github/   Source: pull request outcomes as events. Stateless.
```

## Rules

- **`jonesy-core` stays pure.** No file, network, thread, async runtime or
  `now()` call. Every method takes `now`. Hosts hold one lock around the
  engine and run the returned `Effect`s after releasing it.
- **Generic vocabulary only.** Actor, session, subject, event, claim, source,
  sink. No host's own words for these (its product names, what it calls an
  actor or a subject) in code, comments or docs. A host maps its names on at
  its edge. Everyday examples (a job, a pull request) are fine.
- **Stored shapes are a contract.** `ActorRecord`, `Bucket`, `Limits` and the
  serde names of `Level`, `HoldReason`, `Status`, `Reason` and `EventItem` are
  read back from disk by hosts. Changes are additive, with `#[serde(default)]`;
  `what_is_kept_has_a_stable_shape` pins the shape.
- **Behaviour changes come with a test** in `tests/delivery.rs`,
  `tests/hub.rs`, `tests/lanes.rs` or `tests/logs.rs`, named as a sentence stating the rule.
- **A source never names who hears an event.** It reports events and claims;
  the hub routes. It does its own change detection and keeps its own state.
- **Facts and content stay apart.** Routing and policy read `facts` only.
  Anything a third party could have typed is `content`, and the renderer
  escapes it so it cannot close an element or open another.
- **Nothing private in this repository.** It is public: no organisation,
  host, repository or person names from any deployment.

## Checks

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
