//! The hub: sources in, deliveries out.
//!
//! A [`Source`] turns whatever it watches into [`Signal`]s: events, the
//! claims it knows about, and what it learned about actors. The [`Hub`]
//! applies them: it keeps the [`Claims`], and hands each event to the
//! [`Delivery`] engine once for every claim that covers its subject. Events
//! from every source for one actor share that actor's batch window, cap and
//! loop guard, and arrive in one message.
//!
//! A source never names who should hear an event; claims do. An event nobody
//! claimed reaches no actor.
//!
//! # Lanes
//!
//! One actor can be told about different kinds of thing on different terms.
//! News it may act on is batched for half a minute and capped at a few turns
//! an hour; the output of a terminal it follows has already been settled by
//! its digester and wants neither. A **lane** is a delivery engine of its own
//! for the subjects under one prefix: its own [`Policy`], switches, cap, loop
//! guard and message. Everything else goes to the main lane. Lanes share what
//! is true of the actor whatever the lane: its turns, and whether it is
//! closed.
//!
//! Not everything that wants events is an agent. A view the operator looks at
//! (a review queue, a list of open pull requests) is an *observer*: it asks
//! for every event under a subject prefix, whoever claimed it, and gets no
//! batching, holds or caps. Agents and the operator's views are then fed from
//! the same plane.
//!
//! # Repeats
//!
//! An event that carries an [`Event::id`] is told once. The hub remembers the
//! `(subject, source, id)` of what it has been given; a second report with the
//! same key is a repeat. A repeat is shown to no observer and routed to no
//! claim, so it changes nothing: no state, no entry, no window, no wake. The
//! first report is remembered whether or not anyone claimed it, so an actor
//! that claims a subject after an occurrence was first reported is not told it
//! when it is reported again with the same id. A source that re-reports a
//! standing state so that late claimers hear it should leave `id` as `None`
//! for those reports, or give each its own id. An event without an id is never
//! a repeat. A host that routes an event itself asks [`Hub::first_report`]
//! first.
//!
//! The memory holds at most [`MAX_SEEN_IDS`] keys and forgets the oldest
//! first. It has no clock, and like claims it lives in process only: after a
//! restart, a redelivery is told again.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::claims::{Claim, Claims};
use crate::delivery::{ActorRecord, Author, Delivery, Effect, Host, Outcome, Policy, Turn};
use crate::event::{Entry, Event, EventItem};

/// One thing a source reports.
#[derive(Debug, Clone, PartialEq)]
pub enum Signal {
    /// Something happened.
    Event(Event),
    /// An actor cares about a subject. Asserted again on every look.
    Claim(Claim),
    /// The actor's claim on `subject` is over (about `about`, when given).
    Release {
        actor: String,
        subject: String,
        about: Option<String>,
    },
    /// The subject is gone: nobody follows it any more.
    Forget { subject: String },
    /// `actor` caused a new subject by its own action, at `at_ms` when known
    /// (it queued the job, it opened the pull request). If it did so while
    /// reacting to an event, that counts toward the loop guard.
    Caused { actor: String, at_ms: Option<i64> },
    /// The source learned that `actor` is closed.
    ActorClosed { actor: String },
    /// The source may have missed events (its connection dropped and came
    /// back, its cursor was lost). It cannot say which. Observers reconcile
    /// against the system of record; actors are told nothing.
    Gap { source: String },
}

/// Names an observer: see [`Hub::observe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObserverId(pub u64);

/// What an observer is shown.
#[derive(Debug, Clone, PartialEq)]
pub enum Observed {
    /// An event under the prefix it asked for.
    Event(Event),
    /// A source may have missed events: reconcile.
    Gap { source: String },
}

/// Something that watches the world and reports it. `Input` is whatever the
/// source is fed: a webhook body, a poll result, a list read from a feed.
///
/// A source does its own change detection and keeps its own state. It never
/// decides who hears an event or when.
pub trait Source {
    type Input<'a>
    where
        Self: 'a;

    /// The source's name, as [`Event::source`] carries it.
    fn id(&self) -> &str;

    /// Take `input` and say what it means.
    fn ingest(&mut self, input: Self::Input<'_>, now: i64) -> Vec<Signal>;
}

/// The lane for every subject no other lane was added for.
pub const MAIN_LANE: &str = "main";

/// How many `(subject, source, id)` keys the hub remembers for telling a
/// repeat. Past this, the oldest is forgotten first.
pub const MAX_SEEN_IDS: usize = 4096;

type SeenKey = (String, String, String);

/// An [`Effect`], and the lane whose message it is about. Report the outcome
/// of a `Deliver` with that lane ([`Hub::delivered`]), and say which lane's
/// message began a turn ([`Hub::on_turn`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneEffect {
    pub lane: String,
    pub effect: Effect,
}

struct Lane {
    name: String,
    /// Subjects that start with this are delivered in this lane.
    prefix: String,
    delivery: Delivery<EventItem>,
}

/// Claims and delivery, together.
pub struct Hub {
    claims: Claims,
    /// The main lane.
    delivery: Delivery<EventItem>,
    lanes: Vec<Lane>,
    /// Each observer and the subject prefix it watches.
    observers: Vec<(ObserverId, String)>,
    next_observer: u64,
    /// Keys of events already given, oldest first, and the same keys for
    /// lookup.
    seen_order: VecDeque<SeenKey>,
    seen: BTreeSet<SeenKey>,
}

impl Hub {
    /// A hub over what was kept (see [`Delivery::new`]). It holds no claims
    /// yet: sources assert them.
    pub fn new(enabled: bool, actors: BTreeMap<String, ActorRecord<EventItem>>, now: i64) -> Self {
        Self {
            claims: Claims::default(),
            delivery: Delivery::new(enabled, actors, now),
            lanes: Vec::new(),
            observers: Vec::new(),
            next_observer: 0,
            seen_order: VecDeque::new(),
            seen: BTreeSet::new(),
        }
    }

    /// Watch every event whose subject starts with `prefix` (`github://`, or
    /// an empty string for all of them). The hub holds no channel: each call
    /// that takes signals returns what each observer is to be shown, for the
    /// host to hand over once it has released its lock.
    pub fn observe(&mut self, prefix: impl Into<String>) -> ObserverId {
        let id = ObserverId(self.next_observer);
        self.next_observer += 1;
        self.observers.push((id, prefix.into()));
        id
    }

    /// Stop watching.
    pub fn unobserve(&mut self, id: ObserverId) {
        self.observers.retain(|(o, _)| *o != id);
    }

    /// What `event` is shown to: every observer whose prefix covers its
    /// subject. Routing to claims is separate ([`Hub::publish`]).
    pub fn observed(&self, event: &Event) -> Vec<(ObserverId, Observed)> {
        self.observers
            .iter()
            .filter(|(_, prefix)| event.subject.starts_with(prefix.as_str()))
            .map(|(id, _)| (*id, Observed::Event(event.clone())))
            .collect()
    }

    /// A gap in `source`, shown to every observer.
    pub fn observed_gap(&self, source: &str) -> Vec<(ObserverId, Observed)> {
        self.observers
            .iter()
            .map(|(id, _)| {
                (
                    *id,
                    Observed::Gap {
                        source: source.to_owned(),
                    },
                )
            })
            .collect()
    }

    pub fn claims(&self) -> &Claims {
        &self.claims
    }

    /// The main lane's delivery engine.
    pub fn delivery(&self) -> &Delivery<EventItem> {
        &self.delivery
    }

    /// The main lane's delivery engine. A host with no other lane can send
    /// turns, outcomes, timers and switches straight to it; one with lanes
    /// uses [`Hub::on_turn`], [`Hub::delivered`], [`Hub::tick`] and
    /// [`Hub::on_registry`], and this (or [`Hub::lane_mut`]) for a lane's own
    /// switches.
    pub fn delivery_mut(&mut self) -> &mut Delivery<EventItem> {
        &mut self.delivery
    }

    /// Deliver the subjects under `subject_prefix` in a lane of their own,
    /// called `name`, under `policy`, over what was kept for it (see
    /// [`Delivery::new`]). Where prefixes overlap, the longest wins. Adding a
    /// lane named like an existing one replaces it.
    pub fn add_lane(
        &mut self,
        name: impl Into<String>,
        subject_prefix: impl Into<String>,
        enabled: bool,
        actors: BTreeMap<String, ActorRecord<EventItem>>,
        policy: Policy,
        now: i64,
    ) {
        let name = name.into();
        self.lanes.retain(|l| l.name != name);
        self.lanes.push(Lane {
            name,
            prefix: subject_prefix.into(),
            delivery: Delivery::with_policy(enabled, actors, policy, now),
        });
    }

    /// Every lane's name, the main lane first.
    pub fn lane_names(&self) -> Vec<&str> {
        std::iter::once(MAIN_LANE)
            .chain(self.lanes.iter().map(|l| l.name.as_str()))
            .collect()
    }

    /// The lane `subject` is delivered in.
    pub fn lane_of(&self, subject: &str) -> &str {
        self.lanes
            .iter()
            .filter(|l| subject.starts_with(l.prefix.as_str()))
            .max_by_key(|l| l.prefix.len())
            .map_or(MAIN_LANE, |l| l.name.as_str())
    }

    /// A lane's delivery engine; `None` for a name no lane has.
    pub fn lane(&self, name: &str) -> Option<&Delivery<EventItem>> {
        if name == MAIN_LANE {
            return Some(&self.delivery);
        }
        self.lanes
            .iter()
            .find(|l| l.name == name)
            .map(|l| &l.delivery)
    }

    /// A lane's delivery engine, for its own switches.
    pub fn lane_mut(&mut self, name: &str) -> Option<&mut Delivery<EventItem>> {
        if name == MAIN_LANE {
            return Some(&mut self.delivery);
        }
        self.lanes
            .iter_mut()
            .find(|l| l.name == name)
            .map(|l| &mut l.delivery)
    }

    /// Every lane's engine with its name, the main lane first.
    fn each_lane(&mut self) -> impl Iterator<Item = (&str, &mut Delivery<EventItem>)> {
        std::iter::once((MAIN_LANE, &mut self.delivery)).chain(
            self.lanes
                .iter_mut()
                .map(|l| (l.name.as_str(), &mut l.delivery)),
        )
    }

    /// A turn event from `actor`'s session. `began_by` names the lane whose
    /// message began the turn, for a `Started` whose author is
    /// [`Author::Event`]: that lane sees its own event turn, and every other
    /// lane sees a turn somebody else began (which releases what it held for
    /// the next turn). Every other event goes to every lane as it is.
    pub fn on_turn<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        actor: &str,
        began_by: Option<&str>,
        turn: Turn,
        now: i64,
    ) -> Vec<LaneEffect> {
        let mut out = Vec::new();
        for (name, delivery) in self.each_lane() {
            let seen = match turn {
                Turn::Started {
                    author: Author::Event { .. },
                } if began_by != Some(name) => Turn::Started {
                    author: Author::Other,
                },
                other => other,
            };
            for effect in delivery.on_turn(host, actor, seen, now) {
                out.push(LaneEffect {
                    lane: name.to_owned(),
                    effect,
                });
            }
        }
        out
    }

    /// The outcome of handing `lane`'s generation `gen` to `actor`'s session
    /// (see [`Delivery::delivered`]). An unknown lane is ignored.
    pub fn delivered<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        actor: &str,
        lane: &str,
        gen: u64,
        outcome: Option<Outcome>,
        now: i64,
    ) {
        if let Some(delivery) = self.lane_mut(lane) {
            delivery.delivered(host, actor, gen, outcome, now);
        }
    }

    /// Take back what waits for `actor` about `subject`, in the lane the
    /// subject is delivered in (see [`Delivery::retract`]).
    pub fn retract<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        actor: &str,
        subject: &str,
        now: i64,
    ) -> Vec<LaneEffect> {
        let lane = self.lane_of(subject).to_owned();
        let Some(delivery) = self.lane_mut(&lane) else {
            return Vec::new();
        };
        delivery
            .retract(host, actor, subject, now)
            .into_iter()
            .map(|effect| LaneEffect {
                lane: lane.clone(),
                effect,
            })
            .collect()
    }

    /// Look at every lane's timers.
    pub fn tick<H: Host<EventItem>>(&mut self, host: &mut H, now: i64) -> Vec<LaneEffect> {
        let mut out = Vec::new();
        for (name, delivery) in self.each_lane() {
            for effect in delivery.tick(host, now) {
                out.push(LaneEffect {
                    lane: name.to_owned(),
                    effect,
                });
            }
        }
        out
    }

    /// `actor`'s session started (see [`Delivery::session_started`]), in every
    /// lane.
    pub fn session_started<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        actor: &str,
        now: i64,
    ) -> Vec<LaneEffect> {
        let mut out = Vec::new();
        for (name, delivery) in self.each_lane() {
            for effect in delivery.session_started(host, actor, now) {
                out.push(LaneEffect {
                    lane: name.to_owned(),
                    effect,
                });
            }
        }
        out
    }

    /// The set of actors was pushed (see [`Delivery::on_registry`]): true of
    /// an actor in every lane.
    pub fn on_registry<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        present: &[String],
        departed: &[String],
        now: i64,
    ) {
        for (_, delivery) in self.each_lane() {
            delivery.on_registry(host, present, departed, now);
        }
    }

    /// Feed `input` to `source` and apply what it reports. Returns what each
    /// observer is to be shown.
    pub fn ingest<S: Source, H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        source: &mut S,
        input: S::Input<'_>,
        now: i64,
    ) -> Vec<(ObserverId, Observed)> {
        let signals = source.ingest(input, now);
        self.apply(host, signals, now)
    }

    /// Apply `signals`, in order. Returns what each observer is to be shown,
    /// in the same order.
    pub fn apply<H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        signals: Vec<Signal>,
        now: i64,
    ) -> Vec<(ObserverId, Observed)> {
        let mut shown = Vec::new();
        for signal in signals {
            match signal {
                Signal::Event(event) => {
                    if self.first_report(&event) {
                        shown.extend(self.observed(&event));
                        self.route(host, &event, now);
                    }
                }
                Signal::Gap { source } => shown.extend(self.observed_gap(&source)),
                Signal::Claim(claim) => {
                    self.claims.assert(claim);
                }
                Signal::Release {
                    actor,
                    subject,
                    about,
                } => {
                    self.claims.release(&actor, &subject, about.as_deref());
                }
                Signal::Forget { subject } => {
                    self.claims.forget(&subject);
                }
                Signal::Caused { actor, at_ms } => {
                    // It counts in whichever lane's event turn the actor is in.
                    for (_, delivery) in self.each_lane() {
                        delivery.note_origin(&actor, at_ms);
                    }
                }
                Signal::ActorClosed { actor } => {
                    for (_, delivery) in self.each_lane() {
                        delivery.close_actor(host, &actor, now);
                    }
                }
            }
        }
        shown
    }

    /// Route `event` to every claim that covers its subject. Returns how many
    /// claims it went to (a staged event a claim already heard does not
    /// count; zero means nobody claimed it). A repeat (see the module doc)
    /// goes to nobody and returns zero.
    pub fn publish<H: Host<EventItem>>(&mut self, host: &mut H, event: &Event, now: i64) -> usize {
        if !self.first_report(event) {
            return 0;
        }
        self.route(host, event, now)
    }

    /// Is this the first report of `event`? An event with an `id` is remembered
    /// by `(subject, source, id)` (see Repeats in the module doc); a second
    /// report with the same key returns `false`. An event without an id is
    /// always a first report and nothing is remembered. For a host that shows
    /// an event to its own observers and routes it itself. `apply`, `ingest`
    /// and `publish` already do this: calling this and then `publish` (or
    /// `apply`) for the same event makes that call treat it as a repeat
    /// (`publish` returns 0, `apply` shows and routes nothing). Call one or
    /// the other, never both, for an event with an id.
    pub fn first_report(&mut self, event: &Event) -> bool {
        let Some(id) = &event.id else {
            return true;
        };
        let key = (event.subject.clone(), event.source.clone(), id.clone());
        if self.seen.contains(&key) {
            return false;
        }
        self.seen.insert(key.clone());
        self.seen_order.push_back(key);
        if self.seen_order.len() > MAX_SEEN_IDS {
            if let Some(oldest) = self.seen_order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        true
    }

    fn route<H: Host<EventItem>>(&mut self, host: &mut H, event: &Event, now: i64) -> usize {
        let mut to: Vec<Claim> = Vec::new();
        for claim in self.claims.matching_mut(&event.subject) {
            if let Some(stage) = event.stage {
                if claim.heard >= Some(stage) {
                    continue;
                }
                claim.heard = Some(stage);
            }
            to.push(claim.clone());
        }
        for claim in &to {
            let item = match &claim.about {
                Some(about) => EventItem {
                    facts: about.facts.clone(),
                    ..EventItem::new(about.subject.clone())
                },
                None => EventItem {
                    facts: event.facts.clone(),
                    content: event.content.clone(),
                    // One more entry of a log, kept beside what already waits.
                    entries: if event.append {
                        vec![Entry::of(event)]
                    } else {
                        Vec::new()
                    },
                    ..EventItem::new(event.subject.clone())
                },
            };
            let subject = item.subject.clone();
            let lane = self.lane_of(&subject).to_owned();
            let Some(delivery) = self.lane_mut(&lane) else {
                continue;
            };
            delivery.route(
                host,
                &subject,
                &claim.actor,
                claim.level,
                item,
                event.kind.clone(),
                event.waking,
                now,
            );
        }
        to.len()
    }
}
