//! The delivery engine: decides when what waits for an actor is handed to its
//! session, and keeps track of what happened to it.
//!
//! [`Delivery`] is a pure state machine. It never touches a session, a file,
//! a log or a clock: every method takes `now`, records what happened (through
//! the [`Host`], in [`Delivery::take_audits`], and in the dirty and changed
//! flags) and returns [`Effect`]s for the caller to run afterwards. That lets
//! a caller hold one lock around the engine and release it before it talks to
//! a session.
//!
//! # The rules
//!
//! * A change for an actor is routed with a [`Level`]: `Wake` changes open a
//!   batch window ([`crate::batch`]) and are delivered when it closes; `Quiet`
//!   ones wait for the actor's next turn to start; `Off` ones are dropped.
//! * A delivery is handed over as one message per actor. If the session was
//!   idle the message starts a turn ([`Outcome::Woke`]); if it was busy the
//!   message waits behind the turn ([`Outcome::Queued`]), and a later delivery
//!   replaces it with a merged one ([`Outcome::Replaced`]).
//! * A message the session has taken is never handed to it again, unless the
//!   engine has positive reason to believe it was lost (a newer message's
//!   event turn started while it was still untold). Only the newest message
//!   handed over can be waiting in the session's queue: the outcome of each
//!   hand-over settles that (an earlier message was written, replaced or lost).
//!   So the merged text of a hand-over holds what waits (the previous
//!   generation's untold items) plus the fresh items, never what was written
//!   and whose turn has not started yet. When the previous outcome is not
//!   applied yet, nothing is known to wait and the merged text is the fresh one.
//! * An actor in a turn that one of these messages began (an *event turn*)
//!   gets nothing more until the turn ends.
//! * At most [`crate::limits::MAX_EVENT_TURNS_PER_HOUR`] event turns per
//!   actor per hour, and at most [`crate::limits::CHAIN_LIMIT`] event turns in
//!   a row that each caused more event-born work. Past either, deliveries wait
//!   (the user's next message releases them).
//! * Nothing is started to deliver: an actor without a running session holds
//!   its items until its next turn starts.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::batch::{self, Bucket, Hold, HoldReason, Item, Pending};
use crate::limits::{self, DayCount, Limits, HOUR_MS};

/// An actor's mode is forgotten when the actor has not been seen this long.
pub const ACTOR_UNSEEN_MAX_MS: i64 = 90 * limits::DAY_MS;

// ── vocabulary ───────────────────────────────────────────────────────────────

/// The timing and limits one delivery engine runs under. The default is what
/// suits news an agent may act on (a job finished, a pull request merged). A
/// lane for something else (a followed terminal, whose digester has already
/// waited for output to settle) brings its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    /// A batch window closes this long after its last change. Zero delivers
    /// at the next look at the timers.
    pub window_quiet_ms: i64,
    /// A window never stays open longer than this after its first change.
    pub window_max_ms: i64,
    /// Event turns allowed per actor per rolling hour.
    pub max_turns_per_hour: usize,
    /// Event turns in a row that each caused more event-born work before
    /// deliveries wait for the user. `u32::MAX` turns the loop guard off.
    pub chain_limit: u32,
    /// Held items older than this are dropped.
    pub hold_max_ms: i64,
    /// Quiet changes kept without a delivery due: the newest this many
    /// subjects.
    pub max_ride_along: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            window_quiet_ms: batch::WINDOW_QUIET_MS,
            window_max_ms: batch::WINDOW_MAX_MS,
            max_turns_per_hour: limits::MAX_EVENT_TURNS_PER_HOUR,
            chain_limit: limits::CHAIN_LIMIT,
            hold_max_ms: batch::HOLD_MAX_MS,
            max_ride_along: batch::MAX_RIDE_ALONG,
        }
    }
}

/// How an actor is told about a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// Delivered when its batch window closes, waking an idle session.
    Wake,
    /// Never wakes: delivered after the actor's next turn starts.
    Quiet,
    /// Not delivered.
    Off,
}

/// What became of a subject's latest change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Delivered: written to an idle session, or the queued message written.
    Told,
    /// Waiting (see the reason).
    Held,
    /// Thrown away by a switch, or expired.
    Dropped,
    /// Its actor is closed.
    NotSent,
    /// Nothing to say (yet).
    #[default]
    None,
}

/// Why a subject's change waits, was dropped or was not sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    Batching,
    Busy,
    Cap,
    LoopGuard,
    SessionNotRunning,
    Quiet,
    ActorOff,
    GlobalOff,
    ActorClosed,
}

impl From<HoldReason> for Reason {
    fn from(r: HoldReason) -> Self {
        match r {
            HoldReason::Quiet => Self::Quiet,
            HoldReason::SessionNotRunning => Self::SessionNotRunning,
            HoldReason::Busy => Self::Busy,
            HoldReason::Cap => Self::Cap,
            HoldReason::LoopGuard => Self::LoopGuard,
        }
    }
}

/// Why everything waiting for an actor was thrown away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropWhy {
    ActorOff,
    GlobalOff,
    ActorClosed,
    /// Held longer than [`batch::HOLD_MAX_MS`].
    Expired,
}

/// Something worth an audit line. Ids, enums and counts only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Audit {
    /// A message reached an actor's agent: written to an idle session
    /// (`wake`), or the queued message was written after a turn.
    Delivered {
        subjects: Vec<String>,
        actor: String,
        wake: bool,
    },
    /// A due delivery for an actor waits. Emitted when the reason changes.
    Held { actor: String, reason: HoldReason },
    /// What waited for an actor was thrown away.
    Dropped { actor: String, why: DropWhy },
    /// An actor's mode was set.
    ActorModeSet { actor: String, mode: Level },
    /// The global switch was set.
    EnabledSet { enabled: bool },
}

/// One entry for a subject's record: see [`Host::record`].
#[derive(Debug, Clone, Copy)]
pub struct Record<'a, S> {
    pub status: Status,
    pub reason: Option<Reason>,
    /// The states the entry is about, oldest first.
    pub states: &'a [S],
    /// It was told by waking an idle session.
    pub wake: bool,
    /// It earns a history entry (as opposed to only updating the status).
    pub history: bool,
    pub at_ms: i64,
}

/// What the engine needs from its host: the per-subject record (which the
/// host stores and shows) and the message text.
pub trait Host<I: Item> {
    /// The status and reason last recorded for `subject`; `None` when the
    /// host does not know the subject.
    fn status(&self, subject: &str) -> Option<(Status, Option<Reason>)>;
    /// Record `rec` for `subject`. Returns whether anything was recorded: an
    /// unknown subject, or an entry without `history` that repeats the status
    /// and reason already there, records nothing.
    fn record(&mut self, subject: &str, rec: Record<'_, I::State>) -> bool;
    /// The message that tells an agent about `items`, in the order given.
    fn render(&self, items: &[I]) -> String;
}

/// Who wrote the message a turn answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Author {
    /// The user (or a client acting for them).
    User,
    /// This engine: the message of generation `gen` (see [`Effect::Deliver`]).
    Event { gen: u64 },
    /// Anything else (another injected message, the runtime itself).
    Other,
}

/// A turn event from an actor's session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turn {
    /// A turn started.
    Started { author: Author },
    /// The turn ended (completed or failed).
    Completed,
    /// The session's process went away.
    Exited,
    /// The turn that last started was not a real turn. No `Completed` follows
    /// it; the real turn's `Started` comes next.
    Discarded,
}

/// What the session did with a message handed to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The session was idle: the message was written now and starts a turn.
    Woke,
    /// The session was busy: the message waits behind the current turn.
    Queued,
    /// A message was already waiting: its text was replaced by the merged one.
    Replaced,
}

/// Something to do once the caller's lock is released.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Hand the actor's session a message. `fresh` tells what this delivery
    /// adds; `merged` also tells what the *waiting* message said, and replaces
    /// that message if it is still waiting. It never tells what was already
    /// written, and equals `fresh` when nothing is known to wait. Report what
    /// happened with [`Delivery::delivered`].
    Deliver {
        actor: String,
        gen: u64,
        merged: String,
        fresh: String,
    },
    /// Take back the actor's queued, unwritten message.
    Withdraw { actor: String },
}

// ── what is kept ─────────────────────────────────────────────────────────────

/// One actor, as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "I: Serialize",
    deserialize = "I: serde::de::DeserializeOwned"
))]
pub struct ActorRecord<I> {
    /// The actor's switch; `None` is the default (Wake).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<Level>,
    /// When the actor was last present (or touched by a delivery).
    #[serde(default)]
    pub last_seen_ms: i64,
    #[serde(default)]
    pub bucket: Bucket<I>,
    #[serde(default)]
    pub limits: Limits,
}

impl<I> Default for ActorRecord<I> {
    fn default() -> Self {
        Self {
            mode: None,
            last_seen_ms: 0,
            bucket: Bucket::default(),
            limits: Limits::default(),
        }
    }
}

impl<I> ActorRecord<I> {
    /// The same record with every item turned into another type.
    pub fn map_items<J>(self, f: impl Fn(I) -> J) -> ActorRecord<J> {
        ActorRecord {
            mode: self.mode,
            last_seen_ms: self.last_seen_ms,
            bucket: self.bucket.map_items(f),
            limits: self.limits,
        }
    }

    /// Nothing worth keeping beyond its last-seen time.
    pub fn is_trivial(&self) -> bool {
        self.mode.is_none() && self.bucket.is_empty() && self.limits.is_empty()
    }
}

/// How many due items wait for an actor, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldSummary {
    pub count: usize,
    pub reason: Reason,
}

/// One actor, as a user interface shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorState {
    pub actor: String,
    pub mode: Level,
    pub held: Option<HeldSummary>,
    pub chain_held: bool,
    pub wakes_by_day: Vec<DayCount>,
}

/// What triggered a delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trigger {
    /// A batch window closed.
    Window,
    /// A turn started or ended (Quiet, session not running, busy).
    AfterTurn,
    /// The hour rolled under a cap hold.
    CapRolled,
    /// The user started a turn: releases every hold, cap and loop guard too.
    UserTurn,
    /// An event turn started: Quiet / session-not-running items queue behind
    /// it, but only when the delivery cannot become a turn past the cap or the
    /// loop guard whatever this turn does.
    DuringEventTurn,
}

/// An event turn in progress.
struct EventTurn {
    started_ms: i64,
    /// It caused an event-born subject (loop guard).
    born: bool,
}

/// The newest event turn of an actor, after it ended, until another turn
/// starts: a subject the host learns of late is still matched against it.
struct EndedTurn {
    started_ms: i64,
    ended_ms: i64,
    born: bool,
    /// The chain before the turn ended (its end reset it unless `born`).
    chain_before: u32,
}

/// The effective level of a change: the lowest of the global switch, the
/// actor's mode and the subject's own level. `Err` names why it is off.
pub fn effective(
    global: bool,
    mode: Option<Level>,
    subject: Option<Level>,
) -> Result<Level, Reason> {
    if !global {
        return Err(Reason::GlobalOff);
    }
    let rank = |l: Level| match l {
        Level::Off => 0,
        Level::Quiet => 1,
        Level::Wake => 2,
    };
    let actor = mode.unwrap_or(Level::Wake);
    let subject = subject.unwrap_or(Level::Wake);
    let level = if rank(subject) < rank(actor) {
        subject
    } else {
        actor
    };
    if level == Level::Off {
        Err(Reason::ActorOff)
    } else {
        Ok(level)
    }
}

/// The delivery engine. See the module docs.
pub struct Delivery<I: Item> {
    policy: Policy,
    /// The global switch.
    enabled: bool,
    actors: BTreeMap<String, ActorRecord<I>>,
    /// Actors reported closed (and not seen again).
    closed: HashSet<String>,
    /// Actors in an event turn now.
    turns: HashMap<String, EventTurn>,
    /// Each actor's last event turn, once over.
    ended_turns: HashMap<String, EndedTurn>,
    /// Deliveries handed to the caller whose outcome is not applied yet:
    /// `(actor, generation)`, with the generation whose items that delivery's
    /// merged text included (`None`: the merged text was the fresh one). A
    /// `Replaced` outcome folds exactly that generation into this one.
    unsettled: HashMap<(String, u64), Option<u64>>,
    /// Of those, the ones whose event turn started before the outcome came.
    early_started: HashSet<(String, u64)>,
    /// What is kept needs writing.
    dirty: bool,
    /// Something a user interface shows changed.
    changed: bool,
    audits: Vec<Audit>,
}

// ── construction and hand-off to the caller ─────────────────────────────────

impl<I: Item> Delivery<I> {
    /// An engine over what was kept: the global switch and each actor's
    /// record. Messages in flight died with the previous process's queue:
    /// they wait for the session's next turn.
    pub fn new(enabled: bool, actors: BTreeMap<String, ActorRecord<I>>, now: i64) -> Self {
        Self::with_policy(enabled, actors, Policy::default(), now)
    }

    /// [`new`](Self::new), under `policy` instead of the default.
    pub fn with_policy(
        enabled: bool,
        mut actors: BTreeMap<String, ActorRecord<I>>,
        policy: Policy,
        now: i64,
    ) -> Self {
        for actor in actors.values_mut() {
            let bucket = &mut actor.bucket;
            let lost = bucket.take_back(|f| !f.told);
            bucket.inflight.clear();
            if lost {
                bucket.hold_at_least(HoldReason::SessionNotRunning, now);
            }
        }
        Self {
            policy,
            enabled,
            actors,
            closed: HashSet::new(),
            turns: HashMap::new(),
            ended_turns: HashMap::new(),
            unsettled: HashMap::new(),
            early_started: HashSet::new(),
            dirty: false,
            changed: false,
            audits: Vec::new(),
        }
    }

    /// The timing and limits this engine runs under.
    pub fn policy(&self) -> Policy {
        self.policy
    }

    /// The global switch.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Every actor's record, to be kept.
    pub fn actors(&self) -> &BTreeMap<String, ActorRecord<I>> {
        &self.actors
    }

    /// The actor's own switch (`None`: the default, or an unknown actor).
    pub fn mode_of(&self, actor: &str) -> Option<Level> {
        self.actors.get(actor).and_then(|a| a.mode)
    }

    /// Was the actor reported closed (and not seen since)?
    pub fn is_closed(&self, actor: &str) -> bool {
        self.closed.contains(actor)
    }

    /// Does what is kept need writing? Clears the flag.
    pub fn take_dirty(&mut self) -> bool {
        std::mem::take(&mut self.dirty)
    }

    /// Did something a user interface shows change? Clears the flag.
    pub fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    /// The audit events recorded since the last call.
    pub fn take_audits(&mut self) -> Vec<Audit> {
        std::mem::take(&mut self.audits)
    }

    /// `actor` just caused a new subject, created at `created_ms` when known.
    /// It is event-born (loop guard) if `actor` is in an event turn, or if it
    /// was created inside the turn that just ended and the host learned of it
    /// late.
    pub fn note_origin(&mut self, actor: &str, created_ms: Option<i64>) {
        if let Some(turn) = self.turns.get_mut(actor) {
            turn.born = true;
            return;
        }
        let Some(ended) = self.ended_turns.get_mut(actor) else {
            return;
        };
        let inside = created_ms.is_some_and(|c| c >= ended.started_ms && c <= ended.ended_ms);
        if inside && !ended.born {
            ended.born = true;
            // The turn's end reset the chain: count it as the growth it was.
            let chain = ended.chain_before.saturating_add(1);
            self.actor(actor).limits.chain = chain;
            self.touch();
        }
    }

    /// What is kept needs writing and a user interface should hear of it.
    fn touch(&mut self) {
        self.dirty = true;
        self.changed = true;
    }

    fn audit_dropped(&mut self, actor: &str, why: DropWhy) {
        self.audits.push(Audit::Dropped {
            actor: actor.to_owned(),
            why,
        });
    }

    fn actor(&mut self, actor: &str) -> &mut ActorRecord<I> {
        self.actors.entry(actor.to_owned()).or_default()
    }
}

// ── records ─────────────────────────────────────────────────────────────────

impl<I: Item> Delivery<I> {
    /// Record a status change for `subject`. `history` adds an entry.
    #[allow(clippy::too_many_arguments)]
    fn record<H: Host<I>>(
        &mut self,
        host: &mut H,
        subject: &str,
        status: Status,
        reason: Option<Reason>,
        states: &[I::State],
        wake: bool,
        history: bool,
        now: i64,
    ) {
        let recorded = host.record(
            subject,
            Record {
                status,
                reason,
                states,
                wake,
                history,
                at_ms: now,
            },
        );
        if recorded {
            self.touch();
        }
    }

    /// Mark each due item of `actor`'s bucket held for `reason` (history only
    /// when its reason changes).
    fn record_held<H: Host<I>>(&mut self, host: &mut H, actor: &str, reason: Reason, now: i64) {
        let items: Vec<(String, Vec<I::State>)> = self
            .actors
            .get(actor)
            .map(|a| {
                a.bucket
                    .items
                    .iter()
                    .filter(|p| p.due)
                    .map(|p| (p.item.subject().to_owned(), p.item.states().to_vec()))
                    .collect()
            })
            .unwrap_or_default();
        for (subject, states) in items {
            let changed = host
                .status(&subject)
                .is_some_and(|(s, r)| s != Status::Held || r != Some(reason));
            if changed {
                self.record(
                    host,
                    &subject,
                    Status::Held,
                    Some(reason),
                    &states,
                    false,
                    true,
                    now,
                );
            }
        }
    }

    /// Hold `actor`'s due delivery for `reason` (audited when the reason is new).
    fn hold<H: Host<I>>(&mut self, host: &mut H, actor: &str, reason: HoldReason, now: i64) {
        let bucket = &mut self.actor(actor).bucket;
        let before = bucket.hold.map(|h| h.reason);
        bucket.hold_with(reason, now);
        if before != Some(reason) {
            self.audits.push(Audit::Held {
                actor: actor.to_owned(),
                reason,
            });
            self.touch();
        }
        self.record_held(host, actor, reason.into(), now);
    }

    /// Drop everything waiting for `actor` with `status`/`reason`.
    fn drop_all<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        status: Status,
        reason: Reason,
        audit: Option<DropWhy>,
        now: i64,
    ) -> bool {
        let Some(record) = self.actors.get_mut(actor) else {
            return false;
        };
        let gone = record.bucket.clear();
        if gone.is_empty() {
            return false;
        }
        for item in &gone {
            self.record(
                host,
                item.subject(),
                status,
                Some(reason),
                item.states(),
                false,
                true,
                now,
            );
        }
        if let Some(why) = audit {
            self.audit_dropped(actor, why);
        }
        self.touch();
        true
    }
}

// ── routing and delivery ────────────────────────────────────────────────────

impl<I: Item> Delivery<I> {
    /// The host learned that `actor` is closed without a registry push saying
    /// so (see [`Delivery::on_registry`]): what waits for it is not sent.
    pub fn close_actor<H: Host<I>>(&mut self, host: &mut H, actor: &str, now: i64) {
        if self.closed.insert(actor.to_owned()) {
            self.drop_all(
                host,
                actor,
                Status::NotSent,
                Reason::ActorClosed,
                Some(DropWhy::ActorClosed),
                now,
            );
        }
    }

    /// Send one change of `subject` to `actor`, where it belongs: `snapshot`
    /// is what a message says about the subject now, `state` the change,
    /// `level` the subject's own level (it only ever lowers the actor's), and
    /// `due` whether the change must be delivered (a waking change) or only
    /// rides along with the next delivery.
    #[allow(clippy::too_many_arguments)]
    pub fn route<H: Host<I>>(
        &mut self,
        host: &mut H,
        subject: &str,
        actor: &str,
        level: Option<Level>,
        snapshot: I,
        state: I::State,
        due: bool,
        now: i64,
    ) {
        if self.closed.contains(actor) {
            self.record(
                host,
                subject,
                Status::NotSent,
                Some(Reason::ActorClosed),
                std::slice::from_ref(&state),
                false,
                true,
                now,
            );
            return;
        }
        let global = self.enabled;
        let record = self.actor(actor);
        record.last_seen_ms = now;
        let mode = record.mode;
        let level = match effective(global, mode, level) {
            Ok(level) => level,
            Err(reason) => {
                self.record(
                    host,
                    subject,
                    Status::Dropped,
                    Some(reason),
                    std::slice::from_ref(&state),
                    false,
                    true,
                    now,
                );
                if due {
                    self.audit_dropped(
                        actor,
                        if reason == Reason::GlobalOff {
                            DropWhy::GlobalOff
                        } else {
                            DropWhy::ActorOff
                        },
                    );
                }
                return;
            }
        };
        let max_ride_along = self.policy.max_ride_along;
        let bucket = &mut self.actor(actor).bucket;
        let quiet = level == Level::Quiet;
        if !bucket.add_at_level(snapshot, state, due, quiet, now, max_ride_along) {
            // Already waiting with this state (a restart's re-check): it keeps
            // its window or hold, and no window opens for it again.
            return;
        }
        let states = bucket
            .items
            .iter()
            .find(|p| p.item.subject() == subject)
            .map(|p| p.item.states().to_vec())
            .unwrap_or_default();
        let held = wait_for_window(bucket, level, due, now);
        self.touch();
        if let Some((reason, history)) = held {
            self.record(
                host,
                subject,
                Status::Held,
                Some(reason),
                &states,
                false,
                history,
                now,
            );
        }
    }

    /// Try to deliver what is due for `actor`.
    fn attempt<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        trigger: Trigger,
        now: i64,
    ) -> Option<Effect> {
        self.clear_to_deliver(host, actor, trigger, now)
            .then(|| self.hand_over(host, actor, now))
    }

    /// May what is due for `actor` go now? When not, says why (a hold) or
    /// drops it (a closed actor).
    fn clear_to_deliver<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        trigger: Trigger,
        now: i64,
    ) -> bool {
        let Some(record) = self.actors.get(actor) else {
            return false;
        };
        let (has_due, chain, chain_held, capped) = (
            record.bucket.has_due(),
            record.limits.chain,
            record.limits.chain >= self.policy.chain_limit,
            record.limits.turns_in_hour(now) >= self.policy.max_turns_per_hour,
        );
        if !has_due {
            return false;
        }
        if self.closed.contains(actor) {
            self.drop_all(host, actor, Status::NotSent, Reason::ActorClosed, None, now);
            return false;
        }
        if trigger == Trigger::DuringEventTurn {
            // Queued behind the event turn now running, this delivery is the
            // next event turn: send it only if that one stays within the cap
            // (this turn already counted) and the loop guard even if this turn
            // causes more work. Otherwise it waits for a later turn's start.
            return chain.saturating_add(1) < self.policy.chain_limit && !capped;
        }
        if trigger != Trigger::UserTurn {
            if chain_held {
                self.hold(host, actor, HoldReason::LoopGuard, now);
                return false;
            }
            if capped {
                self.hold(host, actor, HoldReason::Cap, now);
                return false;
            }
        }
        if self.turns.contains_key(actor) {
            self.hold(host, actor, HoldReason::Busy, now);
            return false;
        }
        true
    }

    /// Turn what is due for `actor` into the next generation's message.
    fn hand_over<H: Host<I>>(&mut self, host: &mut H, actor: &str, now: i64) -> Effect {
        // Only the previous generation can be waiting in the session's queue.
        // If its outcome is not applied yet, whether it waits is not known.
        let prev = self.actor(actor).bucket.gen;
        let prev_settled = !self.unsettled.contains_key(&(actor.to_owned(), prev));
        let bucket = &mut self.actor(actor).bucket;
        bucket.gen += 1;
        let gen = bucket.gen;
        let items = bucket.take_items();
        let fresh_items: Vec<I> = items.iter().map(|p| p.item.clone()).collect();
        let covers = (prev > 0 && prev_settled).then_some(prev);
        let merged_items = match covers {
            Some(prev) => bucket.merged_with(prev, &items),
            None => fresh_items.clone(),
        };
        bucket.put_in_flight(items, gen, now);
        let merged = host.render(&merged_items);
        let fresh = host.render(&fresh_items);
        bucket.hold = None;
        bucket.window = None;
        self.unsettled.insert((actor.to_owned(), gen), covers);
        for item in &fresh_items {
            self.record(
                host,
                item.subject(),
                Status::Held,
                Some(Reason::Busy),
                item.states(),
                false,
                false,
                now,
            );
        }
        self.touch();
        Effect::Deliver {
            actor: actor.to_owned(),
            gen,
            merged,
            fresh,
        }
    }

    /// The outcome of handing generation `gen` to `actor`'s session (`None`:
    /// no live session).
    pub fn delivered<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        gen: u64,
        outcome: Option<Outcome>,
        now: i64,
    ) {
        let key = (actor.to_owned(), gen);
        // The generation whose items this delivery's merged text included.
        let covered = self.unsettled.remove(&key).flatten();
        // The turn that message began may have started before this outcome
        // was applied: it left the items for this call to tell.
        let started = self.early_started.remove(&key);
        // A message whose turn started found older untold items lost with a
        // cleared queue (their own turns would have started first), unless
        // this outcome folded them in; the start left them for this call
        // (`event_turn_started`).
        let sweep_older = started && outcome.is_some();
        let Some(record) = self.actors.get_mut(actor) else {
            return;
        };
        match outcome {
            Some(Outcome::Woke) => {
                let told: Vec<I> = record
                    .bucket
                    .inflight
                    .iter_mut()
                    .filter(|f| f.gen == gen && !f.told)
                    .map(|f| {
                        f.told = true;
                        f.item.clone()
                    })
                    .collect();
                if started {
                    record.bucket.drain_inflight(|f| f.gen == gen);
                }
                self.told(host, actor, &told, true, now);
            }
            Some(outcome @ (Outcome::Queued | Outcome::Replaced)) => {
                if let (Outcome::Replaced, Some(prev)) = (outcome, covered) {
                    // The waiting message now holds the merged text: what it
                    // carried is carried by this generation.
                    record.bucket.fold_into(prev, gen);
                }
                if started {
                    let told: Vec<I> = record
                        .bucket
                        .drain_inflight(|f| f.gen == gen)
                        .into_iter()
                        .filter(|f| !f.told)
                        .map(|f| f.item)
                        .collect();
                    self.told(host, actor, &told, false, now);
                }
            }
            None => {
                record.bucket.take_back(|f| f.gen == gen && !f.told);
                self.hold(host, actor, HoldReason::SessionNotRunning, now);
            }
        }
        if sweep_older {
            self.take_back_lost_older(host, actor, gen, now);
        }
        self.touch();
    }

    /// Items of generations older than `gen` that are still untold when
    /// `gen`'s event turn has started were lost with a cleared queue: they
    /// wait again, and go when that turn ends. Returns whether any did.
    fn take_back_lost_older<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        gen: u64,
        now: i64,
    ) -> bool {
        let bucket = &mut self.actor(actor).bucket;
        let lost = bucket.take_back(|f| f.gen < gen && !f.told);
        bucket.inflight.retain(|f| f.gen >= gen);
        if lost {
            // The turn may be over by the time a late outcome is applied: its
            // end found nothing to wait for, so the next turn start releases.
            let reason = if self.turns.contains_key(actor) {
                HoldReason::Busy
            } else {
                HoldReason::SessionNotRunning
            };
            self.hold(host, actor, reason, now);
        }
        lost
    }

    /// `items` reached `actor`'s agent.
    fn told<H: Host<I>>(&mut self, host: &mut H, actor: &str, items: &[I], wake: bool, now: i64) {
        if items.is_empty() {
            return;
        }
        for item in items {
            self.record(
                host,
                item.subject(),
                Status::Told,
                None,
                item.states(),
                wake,
                true,
                now,
            );
        }
        self.audits.push(Audit::Delivered {
            subjects: items.iter().map(|i| i.subject().to_owned()).collect(),
            actor: actor.to_owned(),
            wake,
        });
    }
}

// ── turns ───────────────────────────────────────────────────────────────────

impl<I: Item> Delivery<I> {
    /// `actor`'s session started. What was held because the session was not
    /// running goes now if something due would itself wake the actor. If the
    /// actor is Quiet, or everything due is Quiet for its subject, it waits
    /// for a turn, as Quiet always does; Quiet items ride along with a
    /// delivery that does go. Any other hold is left as it is.
    pub fn session_started<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        now: i64,
    ) -> Vec<Effect> {
        let Some(record) = self.actors.get(actor) else {
            return Vec::new();
        };
        if record.bucket.hold.map(|h| h.reason) != Some(HoldReason::SessionNotRunning) {
            return Vec::new();
        }
        // Nothing due that would itself wake: the actor is Quiet, or every due
        // item is Quiet for its subject. Those wait for a turn, as always.
        if record.bucket.has_due()
            && (record.mode == Some(Level::Quiet) || !record.bucket.has_waking())
        {
            self.hold(host, actor, HoldReason::Quiet, now);
            return Vec::new();
        }
        self.attempt(host, actor, Trigger::Window, now)
            .into_iter()
            .collect()
    }

    /// A turn event from `actor`'s session.
    pub fn on_turn<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        event: Turn,
        now: i64,
    ) -> Vec<Effect> {
        match event {
            Turn::Started {
                author: Author::Event { gen },
            } => self.event_turn_started(host, actor, gen, now),
            Turn::Started { author } => {
                // A turn of any other author: an event turn before it is over.
                self.end_event_turn(actor, now);
                self.other_turn_started(host, actor, author == Author::User, now)
            }
            Turn::Discarded => {
                // The event turn that "started" was a phantom: the real turn's
                // Started follows. Undo its count; its items stay told.
                if self.turns.remove(actor).is_some() {
                    let limits = &mut self.actor(actor).limits;
                    limits.wakes.pop();
                    self.touch();
                }
                Vec::new()
            }
            Turn::Completed | Turn::Exited => {
                let was_event = self.end_event_turn(actor, now);
                // Only what was due to wake and waited for this event turn
                // goes now (the session is idle, so it wakes). Quiet and
                // not-running holds never wake: they wait for a turn to start.
                let busy = was_event
                    && self
                        .actors
                        .get(actor)
                        .and_then(|a| a.bucket.hold.map(|h| h.reason))
                        == Some(HoldReason::Busy);
                if event == Turn::Exited {
                    self.session_exited(host, actor, busy, now);
                    return Vec::new();
                }
                if !busy {
                    return Vec::new();
                }
                self.attempt(host, actor, Trigger::AfterTurn, now)
                    .into_iter()
                    .collect()
            }
        }
    }

    /// The session exited: nothing is running to wait for, and no turn of the
    /// user's is needed to move it on. What was handed to its queue and not
    /// written died with it, whichever turn was running. `busy`: the event
    /// turn that just ended had due items waiting behind it.
    fn session_exited<H: Host<I>>(&mut self, host: &mut H, actor: &str, busy: bool, now: i64) {
        let bucket = &mut self.actor(actor).bucket;
        let lost = bucket.take_back(|f| !f.told);
        let stronger = matches!(
            bucket.hold.map(|h| h.reason),
            Some(HoldReason::Cap | HoldReason::LoopGuard)
        );
        if (lost || busy) && !stronger {
            self.hold(host, actor, HoldReason::SessionNotRunning, now);
        } else if lost {
            // A cap or loop-guard hold stays; the lost items are recorded under it.
            let reason = bucket.hold.map(|h| h.reason.into());
            if let Some(reason) = reason {
                self.record_held(host, actor, reason, now);
            }
        }
        if lost {
            self.touch();
        }
    }

    /// Generation `gen`'s event turn started: its items are told, older
    /// untold ones were lost with a cleared queue.
    fn event_turn_started<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        gen: u64,
        now: i64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.turns.insert(
            actor.to_owned(),
            EventTurn {
                started_ms: now,
                born: false,
            },
        );
        self.ended_turns.remove(actor);
        // The outcome of the delivery that began this turn is not applied
        // yet: leave its items for that call, which knows if it woke.
        let early = self.unsettled.contains_key(&(actor.to_owned(), gen));
        if early {
            self.early_started.insert((actor.to_owned(), gen));
        }
        let record = self.actor(actor);
        record.limits.note_event_turn(now);
        let bucket = &mut record.bucket;
        let told: Vec<I> = if early {
            Vec::new()
        } else {
            bucket
                .drain_inflight(|f| f.gen == gen)
                .into_iter()
                .filter(|f| !f.told)
                .map(|f| f.item)
                .collect()
        };
        // While the outcome is pending, older untold items may belong to the
        // message that replaced them: `delivered` settles them.
        let after_turn = matches!(
            bucket.hold.map(|h| h.reason),
            Some(HoldReason::Quiet | HoldReason::SessionNotRunning)
        );
        self.told(host, actor, &told, false, now);
        // Lost from a cleared queue: they go when this turn ends.
        let lost_any = !early && self.take_back_lost_older(host, actor, gen, now);
        if !lost_any && after_turn {
            // Quiet and not-running holds go behind any turn that starts, this
            // one included, when that is safe.
            effects.extend(self.attempt(host, actor, Trigger::DuringEventTurn, now));
        }
        self.touch();
        effects
    }

    /// A turn started that no event message began (`user`: the user's own).
    fn other_turn_started<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        user: bool,
        now: i64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        let Some(record) = self.actors.get_mut(actor) else {
            return effects;
        };
        if user && record.limits.chain > 0 {
            record.limits.user_turn();
            self.dirty = true;
            self.changed = true;
        }
        if user {
            self.ended_turns.remove(actor);
        }
        // A message still in flight is left alone: turn events reach the
        // engine after the fact, so it may already be written. One lost to a
        // cleared queue is found at the next event turn's start (its
        // generation is older) and sent again then.
        let release = match record.bucket.hold.map(|h| h.reason) {
            None => false,
            Some(_) if user => true,
            Some(r) => matches!(r, HoldReason::Quiet | HoldReason::SessionNotRunning),
        };
        if release {
            let trigger = if user {
                Trigger::UserTurn
            } else {
                Trigger::AfterTurn
            };
            effects.extend(self.attempt(host, actor, trigger, now));
        }
        effects
    }

    /// End `actor`'s event turn, if it is in one: grow or end the chain.
    fn end_event_turn(&mut self, actor: &str, now: i64) -> bool {
        let Some(turn) = self.turns.remove(actor) else {
            return false;
        };
        let limits = &mut self.actor(actor).limits;
        let before = limits.chain;
        limits.event_turn_ended(turn.born);
        if limits.chain != before {
            self.touch();
        }
        self.ended_turns.insert(
            actor.to_owned(),
            EndedTurn {
                started_ms: turn.started_ms,
                ended_ms: now,
                born: turn.born,
                chain_before: before,
            },
        );
        true
    }
}

// ── registry, timers and settings ───────────────────────────────────────────

impl<I: Item> Delivery<I> {
    /// The set of actors was pushed: `present` exist, `departed` are now gone
    /// for good. Records only: nothing is delivered here.
    pub fn on_registry<H: Host<I>>(
        &mut self,
        host: &mut H,
        present: &[String],
        departed: &[String],
        now: i64,
    ) {
        for actor in present {
            self.closed.remove(actor);
            if let Some(record) = self.actors.get_mut(actor) {
                if now - record.last_seen_ms > HOUR_MS {
                    record.last_seen_ms = now;
                    self.dirty = true;
                }
            }
        }
        for actor in departed {
            self.closed.insert(actor.clone());
            self.turns.remove(actor);
            self.ended_turns.remove(actor);
            self.drop_all(
                host,
                actor,
                Status::NotSent,
                Reason::ActorClosed,
                Some(DropWhy::ActorClosed),
                now,
            );
        }
        // Modes of actors unseen for 90 days go; departed ones keep theirs
        // until then (a recreated actor gets its name back).
        let before = self.actors.len();
        self.actors
            .retain(|_, a| !(now - a.last_seen_ms > ACTOR_UNSEEN_MAX_MS && a.bucket.is_empty()));
        if self.actors.len() != before {
            self.touch();
        }
    }

    /// Take back what waits for `actor` about `subject`: the subject is no
    /// longer the actor's to hear about (it stopped following it). What waits
    /// is forgotten, in every message not yet told (an older one may be lost,
    /// and is not to be sent again). If the newest message handed to the
    /// session carried it, that message is taken back ([`Effect::Withdraw`])
    /// and whatever else it carried is delivered again without it. An older
    /// message is never taken back: only the newest can be waiting.
    ///
    /// Turn events reach the engine after the fact, so the newest message may
    /// already be written when this is called. The withdrawal then finds
    /// nothing, and what else it carried is told a second time.
    pub fn retract<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        subject: &str,
        now: i64,
    ) -> Vec<Effect> {
        let Some(record) = self.actors.get_mut(actor) else {
            return Vec::new();
        };
        let bucket = &mut record.bucket;
        let (waiting, kept): (Vec<Pending<I>>, Vec<Pending<I>>) = std::mem::take(&mut bucket.items)
            .into_iter()
            .partition(|p| p.item.subject() == subject);
        bucket.items = kept;
        let newest = bucket.gen;
        let flying = bucket.drain_inflight(|f| !f.told && f.item.subject() == subject);
        let was_in_flight = flying.iter().any(|f| f.gen == newest);
        let mut gone: Vec<I> = waiting.into_iter().map(|p| p.item).collect();
        gone.extend(flying.into_iter().map(|f| f.item));
        if gone.is_empty() {
            return Vec::new();
        }
        if was_in_flight {
            // Whatever else the newest message carried waits again.
            bucket.take_back(|f| !f.told && f.gen == newest);
        }
        if !bucket.has_due() && bucket.window.is_none() {
            bucket.hold = None;
        }
        for item in &gone {
            self.record(
                host,
                item.subject(),
                Status::Dropped,
                None,
                item.states(),
                false,
                true,
                now,
            );
        }
        self.touch();
        let mut effects = Vec::new();
        if was_in_flight {
            effects.push(Effect::Withdraw {
                actor: actor.to_owned(),
            });
            effects.extend(self.attempt(host, actor, Trigger::Window, now));
        }
        effects
    }

    /// Look at the timers: windows that closed, cap holds whose hour rolled,
    /// holds older than [`batch::HOLD_MAX_MS`].
    pub fn tick<H: Host<I>>(&mut self, host: &mut H, now: i64) -> Vec<Effect> {
        let mut effects = Vec::new();
        let policy = self.policy;
        let actors: Vec<String> = self.actors.keys().cloned().collect();
        for actor in actors {
            self.expire(host, &actor, now);
            let Some(record) = self.actors.get_mut(&actor) else {
                continue;
            };
            if record.bucket.window.is_some_and(|w| {
                now >= w.closes_at_under(policy.window_quiet_ms, policy.window_max_ms)
            }) {
                record.bucket.window = None;
                effects.extend(self.attempt(host, &actor, Trigger::Window, now));
                continue;
            }
            let rolled = record.bucket.hold.map(|h| h.reason) == Some(HoldReason::Cap)
                && record.limits.turns_in_hour(now) < policy.max_turns_per_hour;
            if rolled {
                if record.mode == Some(Level::Quiet) {
                    // A Quiet actor is never woken: back to "after a turn".
                    self.hold(host, &actor, HoldReason::Quiet, now);
                } else {
                    effects.extend(self.attempt(host, &actor, Trigger::CapRolled, now));
                }
            }
        }
        effects
    }

    /// Drop `actor`'s items (waiting or in flight) older than
    /// [`batch::HOLD_MAX_MS`].
    fn expire<H: Host<I>>(&mut self, host: &mut H, actor: &str, now: i64) {
        let Some(record) = self.actors.get_mut(actor) else {
            return;
        };
        let hold_max_ms = self.policy.hold_max_ms;
        let old = |t: i64| now - t > hold_max_ms;
        let (expired, kept): (Vec<Pending<I>>, Vec<Pending<I>>) =
            std::mem::take(&mut record.bucket.items)
                .into_iter()
                .partition(|p| old(p.updated_ms));
        record.bucket.items = kept;
        let gone: Vec<I> = expired.into_iter().map(|p| p.item).collect();
        // An untold item in flight is already in the session's queue and can
        // still run: it is not ours to drop (a cleared queue is found at the
        // next event turn's start). Told ones are only bookkeeping.
        record
            .bucket
            .drain_inflight(|f| f.told && now - f.at_ms > HOUR_MS);
        if !record.bucket.has_due() && record.bucket.window.is_none() {
            record.bucket.hold = None;
        }
        if gone.is_empty() {
            return;
        }
        for item in &gone {
            self.record(
                host,
                item.subject(),
                Status::Dropped,
                None,
                item.states(),
                false,
                true,
                now,
            );
        }
        self.audit_dropped(actor, DropWhy::Expired);
        self.touch();
    }

    /// Set `actor`'s own switch.
    pub fn set_actor_mode<H: Host<I>>(
        &mut self,
        host: &mut H,
        actor: &str,
        mode: Level,
        now: i64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        let record = self.actor(actor);
        record.mode = (mode != Level::Wake).then_some(mode);
        record.last_seen_ms = now;
        match mode {
            Level::Off => {
                self.drop_all(
                    host,
                    actor,
                    Status::Dropped,
                    Reason::ActorOff,
                    Some(DropWhy::ActorOff),
                    now,
                );
                effects.push(Effect::Withdraw {
                    actor: actor.to_owned(),
                });
            }
            Level::Quiet => {
                let bucket = &mut self.actor(actor).bucket;
                if bucket.window.take().is_some() && bucket.has_due() {
                    self.hold(host, actor, HoldReason::Quiet, now);
                }
            }
            // Quiet to Wake does not wake for what is held: it goes after the
            // next turn, as it would have.
            Level::Wake => {}
        }
        self.audits.push(Audit::ActorModeSet {
            actor: actor.to_owned(),
            mode,
        });
        self.touch();
        effects
    }

    /// Set the global switch.
    pub fn set_enabled<H: Host<I>>(
        &mut self,
        host: &mut H,
        enabled: bool,
        now: i64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.enabled = enabled;
        if !enabled {
            let actors: Vec<String> = self.actors.keys().cloned().collect();
            for actor in actors {
                if self.drop_all(
                    host,
                    &actor,
                    Status::Dropped,
                    Reason::GlobalOff,
                    Some(DropWhy::GlobalOff),
                    now,
                ) {
                    effects.push(Effect::Withdraw { actor });
                }
            }
        }
        self.audits.push(Audit::EnabledSet { enabled });
        self.touch();
        effects
    }
}

// ── what a user interface sees ──────────────────────────────────────────────

impl<I: Item> Delivery<I> {
    /// Every actor with something to show.
    pub fn actor_states(&self, now: i64) -> Vec<ActorState> {
        self.actors
            .iter()
            .filter(|(_, a)| !a.is_trivial())
            .map(|(actor, a)| {
                let b = &a.bucket;
                let waiting =
                    b.items.iter().filter(|p| p.due).count() + b.untold_inflight().count();
                let reason = match (b.hold, b.window, b.untold_inflight().next()) {
                    (Some(Hold { reason, .. }), _, _) => Some(reason.into()),
                    (None, Some(_), _) => Some(Reason::Batching),
                    (None, None, Some(_)) => Some(Reason::Busy),
                    _ => None,
                };
                ActorState {
                    actor: actor.clone(),
                    mode: a.mode.unwrap_or(Level::Wake),
                    held: reason.filter(|_| waiting > 0).map(|reason| HeldSummary {
                        count: waiting,
                        reason,
                    }),
                    chain_held: a.limits.chain >= self.policy.chain_limit,
                    wakes_by_day: a.limits.wakes_by_day(now),
                }
            })
            .collect()
    }
}

/// Open or join the window for a change at `level`, or hold it. Returns the
/// reason the subject now waits and whether it earns a history entry.
fn wait_for_window<I>(
    bucket: &mut Bucket<I>,
    level: Level,
    due: bool,
    now: i64,
) -> Option<(Reason, bool)> {
    match level {
        Level::Wake => {
            if due || bucket.window.is_some() {
                bucket.touch_window(now);
            }
            due.then(|| {
                let reason = match bucket.hold.map(|h| h.reason) {
                    Some(r @ (HoldReason::Cap | HoldReason::LoopGuard)) => r.into(),
                    _ => Reason::Batching,
                };
                (reason, false)
            })
        }
        Level::Quiet => {
            // It joins an open window (moving its end) but never opens one.
            if bucket.window.is_some() {
                bucket.touch_window(now);
            }
            due.then(|| {
                bucket.hold_at_least(HoldReason::Quiet, now);
                let reason = bucket
                    .hold
                    .map(|h| h.reason.into())
                    .unwrap_or(Reason::Quiet);
                (reason, true)
            })
        }
        Level::Off => None,
    }
}
