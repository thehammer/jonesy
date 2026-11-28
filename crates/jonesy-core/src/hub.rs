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
//! claimed goes nowhere.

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
}

impl Hub {
    /// A hub over what was kept (see [`Delivery::new`]). It holds no claims
    /// yet: sources assert them.
    pub fn new(enabled: bool, actors: BTreeMap<String, ActorRecord<EventItem>>, now: i64) -> Self {
        Self {
            claims: Claims::default(),
            delivery: Delivery::new(enabled, actors, now),
        }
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

    /// Feed `input` to `source` and apply what it reports.
    pub fn ingest<S: Source, H: Host<EventItem>>(
        &mut self,
        host: &mut H,
        source: &mut S,
        input: S::Input<'_>,
        now: i64,
    ) {
        let signals = source.ingest(input, now);
        self.apply(host, signals, now);
    }

    /// Apply `signals`, in order.
    pub fn apply<H: Host<EventItem>>(&mut self, host: &mut H, signals: Vec<Signal>, now: i64) {
        for signal in signals {
            match signal {
                Signal::Event(event) => {
                    self.publish(host, &event, now);
                }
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
