# Jonesy — project notes for Claude Code

Jonesy is an event plane for agents. See `README.md`.

## Layout

```
crates/jonesy-core/     The delivery engine. Pure: no I/O, threads or wall clock.
  src/delivery.rs       Delivery<I>: routing, holds, turns, timers, switches
  src/batch.rs          Bucket<I>: what waits for an actor, windows, in-flight items
  src/limits.rs         The hourly cap and the loop guard
  src/clock.rs          The Clock port, SystemClock, ManualClock
  tests/delivery.rs     Every rule as a test, through the public API
```

## Rules

- **`jonesy-core` stays pure.** No file, network, thread, async runtime or
  `now()` call. Every method takes `now`. Hosts hold one lock around the
  engine and run the returned `Effect`s after releasing it.
- **Generic vocabulary only.** Actor, session, subject, event, claim, source,
  sink. No host's words (no product names, no "job", no "focus") in code,
  comments or docs. A host maps its own names on at its edge.
- **Stored shapes are a contract.** `ActorRecord`, `Bucket`, `Limits` and the
  serde names of `Level`, `HoldReason`, `Status` and `Reason` are read back
  from disk by hosts. Changes are additive, with `#[serde(default)]`;
  `what_is_kept_has_a_stable_shape` pins the shape.
- **Behaviour changes come with a test** in `tests/delivery.rs`, named as a
  sentence stating the rule.
- **Nothing private in this repository.** It is public: no organisation,
  host, repository or person names from any deployment.

## Checks

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
