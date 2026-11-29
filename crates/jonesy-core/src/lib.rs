//! Jonesy's core: the delivery engine that decides when an agent hears about
//! an event.
//!
//! Jonesy is an event plane for agents. Sources turn things that happen (a
//! pull request merged, a job finished, a monitor fired) into events; this
//! crate decides when the actor that cares about each one is told, so that an
//! idle session is woken, a busy one gets the news behind its turn, a stopped
//! one gets it after its next turn, and nobody is told twice or told too
//! often.
//!
//! Everything here is pure: no I/O, no threads, and no clock but the one the
//! caller passes in.
//!
//! * [`event`]: the envelope ([`event::Event`]), what waits for an actor
//!   ([`event::EventItem`]) and the message that tells an agent about it.
//! * [`claims`]: which actor hears about which subject.
//! * [`hub`]: sources in, deliveries out ([`hub::Source`], [`hub::Hub`]).
//! * [`delivery`]: the engine ([`delivery::Delivery`]).
//! * [`batch`]: what waits for an actor, batch windows and holds.
//! * [`limits`]: the hourly cap and the loop guard.
//! * [`clock`]: the clock port.

pub mod batch;
pub mod claims;
pub mod clock;
pub mod delivery;
pub mod event;
pub mod hub;
pub mod limits;

pub use batch::{Bucket, HoldReason, Item};
pub use claims::{About, Claim, Claims};
pub use clock::{Clock, ManualClock, SystemClock};
pub use delivery::{
    effective, ActorRecord, ActorState, Audit, Author, Delivery, DropWhy, Effect, HeldSummary,
    Host, Level, Outcome, Policy, Reason, Record, Status, Turn,
};
pub use event::{Content, Entry, Event, EventItem, Facts, Trust};
pub use hub::{Hub, LaneEffect, Observed, ObserverId, Signal, Source, MAIN_LANE, MAX_SEEN_IDS};
pub use limits::{DayCount, Limits};
