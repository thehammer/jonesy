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
//! Not everything that wants events is an agent. A view the operator looks at
//! (a review queue, a list of open pull requests) is an *observer*: it asks
//! for every event under a subject prefix, whoever claimed it, and gets no
//! batching, holds or caps. Agents and the operator's views are then fed from
//! the same plane.

use std::collections::BTreeMap;

use crate::claims::{Claim, Claims};
use crate::delivery::{ActorRecord, Delivery, Host};
use crate::event::{Event, EventItem};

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

/// Claims and delivery, together.
pub struct Hub {
    claims: Claims,
    delivery: Delivery<EventItem>,
    /// Each observer and the subject prefix it watches.
    observers: Vec<(ObserverId, String)>,
    next_observer: u64,
}

impl Hub {
    /// A hub over what was kept (see [`Delivery::new`]). It holds no claims
    /// yet: sources assert them.
    pub fn new(enabled: bool, actors: BTreeMap<String, ActorRecord<EventItem>>, now: i64) -> Self {
        Self {
            claims: Claims::default(),
            delivery: Delivery::new(enabled, actors, now),
            observers: Vec::new(),
            next_observer: 0,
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

    pub fn delivery(&self) -> &Delivery<EventItem> {
        &self.delivery
    }

    /// The delivery engine: turns, outcomes, timers and switches go straight
    /// to it.
    pub fn delivery_mut(&mut self) -> &mut Delivery<EventItem> {
        &mut self.delivery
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
                    shown.extend(self.observed(&event));
                    self.publish(host, &event, now);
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
                Signal::Caused { actor, at_ms } => self.delivery.note_origin(&actor, at_ms),
                Signal::ActorClosed { actor } => self.delivery.close_actor(host, &actor, now),
            }
        }
        shown
    }

    /// Route `event` to every claim that covers its subject. Returns how many
    /// claims it went to (a staged event a claim already heard does not
    /// count; zero means nobody claimed it).
    pub fn publish<H: Host<EventItem>>(&mut self, host: &mut H, event: &Event, now: i64) -> usize {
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
                    subject: about.subject.clone(),
                    states: Vec::new(),
                    facts: about.facts.clone(),
                    content: None,
                },
                None => EventItem {
                    subject: event.subject.clone(),
                    states: Vec::new(),
                    facts: event.facts.clone(),
                    content: event.content.clone(),
                },
            };
            let subject = item.subject.clone();
            self.delivery.route(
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
