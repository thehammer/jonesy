//! Per-actor batching: what waits to be told, the batch window, and why a due
//! delivery is held.
//!
//! * The first waking change opens a window. Every change for the actor while
//!   it is open joins it (quiet ones too) and moves its end: it closes
//!   [`WINDOW_QUIET_MS`] after the last change or [`WINDOW_MAX_MS`] after the
//!   first, whichever is first.
//! * Changes are kept latest per subject: a subject's item gathers its states
//!   oldest first, consecutive repeats collapsed.
//! * An item may instead be a log ([`Item::appends`]): each addition is kept,
//!   in order, and a repeat of the same state is still a change.
//! * A quiet change with no window open is kept (the newest
//!   [`MAX_RIDE_ALONG`] subjects) and rides along in the next delivery.
//! * Items handed to the session but not yet written are "in flight", tagged
//!   with the generation of the message that carries them. One subject may have
//!   two entries: one in a message the session already wrote and whose turn has
//!   not started (its echo is pending), and one in the message that waits.

use serde::{Deserialize, Serialize};

/// A window closes this long after its last change.
pub const WINDOW_QUIET_MS: i64 = 30_000;
/// A window never stays open longer than this after its first change.
pub const WINDOW_MAX_MS: i64 = 120_000;
/// Quiet changes kept without a delivery due: the newest this many subjects.
pub const MAX_RIDE_ALONG: usize = 20;
/// Held items older than this are dropped (`expired`).
pub const HOLD_MAX_MS: i64 = 24 * 60 * 60 * 1000;

/// What one delivery says about one subject (a job, a pull request, a
/// thread): the host's own type. The engine only needs to know which subject
/// it is about and the states it has gathered; everything else (a title, a
/// link, a cost) is the host's, and is replaced whole by a newer snapshot.
pub trait Item: Clone {
    /// One state or change of the subject, as the host names it.
    type State: Clone + PartialEq;

    /// The subject this item is about. Stable for the item's life.
    fn subject(&self) -> &str;
    /// The states this delivery reports, oldest first.
    fn states(&self) -> &[Self::State];
    fn states_mut(&mut self) -> &mut Vec<Self::State>;
    /// Take everything but the states from `newer`, a later snapshot of the
    /// same subject. An item that is a log adds `newer`'s entries after its
    /// own instead of replacing them.
    fn refresh(&mut self, newer: Self);
    /// This snapshot adds to what waits for its subject (one more entry of a
    /// log) instead of replacing it. It is then a change even when its state
    /// repeats the subject's newest one.
    fn appends(&self) -> bool {
        false
    }
    /// `older` was handed over before this item and comes back unwritten:
    /// keep what it alone holds. A log puts `older`'s entries before its own;
    /// an item that is replaced whole has nothing to keep.
    fn keep_older(&mut self, _older: Self) {}
}

/// Why a delivery that is due waits. The order is precedence: a stronger hold
/// is never replaced by a weaker one when a change is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldReason {
    /// The actor (or the subject) is Quiet: delivered after the next turn starts.
    Quiet,
    /// No session to deliver to: delivered after its next turn starts.
    SessionNotRunning,
    /// The actor is in an event turn: delivered when it ends.
    Busy,
    /// The hourly cap: delivered when the hour rolls or the user speaks.
    Cap,
    /// The loop guard: delivered when the user speaks.
    LoopGuard,
}

/// A batch window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub first_ms: i64,
    pub last_ms: i64,
}

impl Window {
    /// When the window closes, under the default timing.
    pub fn closes_at(&self) -> i64 {
        self.closes_at_under(WINDOW_QUIET_MS, WINDOW_MAX_MS)
    }

    /// When the window closes: `quiet_ms` after its last change or `max_ms`
    /// after its first, whichever is first.
    pub fn closes_at_under(&self, quiet_ms: i64, max_ms: i64) -> i64 {
        (self.last_ms + quiet_ms).min(self.first_ms + max_ms)
    }
}

/// One subject waiting to be told.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Pending<I> {
    pub item: I,
    /// It holds a change that must be delivered (a waking change), as opposed
    /// to quiet changes that only ride along.
    pub due: bool,
    /// When its latest change arrived.
    pub updated_ms: i64,
    /// It is due, but only at a level that never wakes (the subject is
    /// Quiet, or the actor was): it goes behind a turn, or rides along with a
    /// delivery that does wake. Kept so that a hold that no longer says
    /// "Quiet" does not forget it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub quiet: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Whether two merged changes of one subject, each `(due, quiet)`, leave it
/// due only at a level that never wakes.
fn merged_quiet(a: (bool, bool), b: (bool, bool)) -> bool {
    let wakes = |(due, quiet): (bool, bool)| due && !quiet;
    (a.0 || b.0) && !wakes(a) && !wakes(b)
}

/// Items in a message handed to the session and not yet written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InFlight<I> {
    pub gen: u64,
    pub item: I,
    pub due: bool,
    pub at_ms: i64,
    /// As [`Pending::quiet`].
    #[serde(default, skip_serializing_if = "is_false")]
    pub quiet: bool,
    /// Already counted as told (the message woke an idle session at once).
    #[serde(default)]
    pub told: bool,
}

impl<I> From<InFlight<I>> for Pending<I> {
    /// An item taken back from the session's queue waits again, as it did.
    fn from(f: InFlight<I>) -> Self {
        Self {
            item: f.item,
            due: f.due,
            updated_ms: f.at_ms,
            quiet: f.quiet,
        }
    }
}

/// A due delivery's hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    pub reason: HoldReason,
    pub since_ms: i64,
}

/// Everything waiting for one actor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "I: Serialize",
    deserialize = "I: serde::de::DeserializeOwned"
))]
pub struct Bucket<I> {
    #[serde(default = "Vec::new")]
    pub items: Vec<Pending<I>>,
    #[serde(default)]
    pub window: Option<Window>,
    #[serde(default)]
    pub hold: Option<Hold>,
    #[serde(default = "Vec::new")]
    pub inflight: Vec<InFlight<I>>,
    /// The generation of the newest message handed to the session.
    #[serde(default)]
    pub gen: u64,
}

impl<I> Default for Bucket<I> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            window: None,
            hold: None,
            inflight: Vec::new(),
            gen: 0,
        }
    }
}

/// Append `states` to `onto`, skipping a state equal to the one before it.
fn append_states<S: Clone + PartialEq>(onto: &mut Vec<S>, states: &[S]) {
    for s in states {
        if onto.last() != Some(s) {
            onto.push(s.clone());
        }
    }
}

/// `newer`, a later snapshot of the same subject, joins `onto`: its states
/// follow, and everything else is taken from it.
fn absorb<I: Item>(onto: &mut I, newer: I) {
    append_states(onto.states_mut(), newer.states());
    onto.refresh(newer);
}

impl<I> Bucket<I> {
    /// The same bucket with every item turned into another type (a host
    /// reading a shape it used to keep).
    pub fn map_items<J>(self, f: impl Fn(I) -> J) -> Bucket<J> {
        Bucket {
            items: self
                .items
                .into_iter()
                .map(|p| Pending {
                    item: f(p.item),
                    due: p.due,
                    updated_ms: p.updated_ms,
                    quiet: p.quiet,
                })
                .collect(),
            window: self.window,
            hold: self.hold,
            inflight: self
                .inflight
                .into_iter()
                .map(|x| InFlight {
                    gen: x.gen,
                    item: f(x.item),
                    due: x.due,
                    at_ms: x.at_ms,
                    quiet: x.quiet,
                    told: x.told,
                })
                .collect(),
            gen: self.gen,
        }
    }

    /// Open the window at `now`, or move its end.
    pub fn touch_window(&mut self, now: i64) {
        match &mut self.window {
            Some(w) => w.last_ms = now,
            None => {
                self.window = Some(Window {
                    first_ms: now,
                    last_ms: now,
                })
            }
        }
    }

    /// Hold with `reason` unless a stronger hold is already set.
    pub fn hold_at_least(&mut self, reason: HoldReason, now: i64) {
        if self.hold.is_none_or(|h| h.reason < reason) {
            self.hold = Some(Hold {
                reason,
                since_ms: now,
            });
        }
    }

    /// Hold with exactly `reason` (the outcome of a delivery attempt).
    pub fn hold_with(&mut self, reason: HoldReason, now: i64) {
        if self.hold.map(|h| h.reason) != Some(reason) {
            self.hold = Some(Hold {
                reason,
                since_ms: now,
            });
        }
    }

    /// Is any item due?
    pub fn has_due(&self) -> bool {
        self.items.iter().any(|p| p.due)
    }

    /// Is any item due at a level that wakes (not Quiet)?
    pub fn has_waking(&self) -> bool {
        self.items.iter().any(|p| p.due && !p.quiet)
    }

    /// Items in flight that were not yet told.
    pub fn untold_inflight(&self) -> impl Iterator<Item = &InFlight<I>> {
        self.inflight.iter().filter(|f| !f.told)
    }

    /// Take every waiting item for a delivery: due items first, otherwise in
    /// the order they arrived.
    pub fn take_items(&mut self) -> Vec<Pending<I>> {
        let mut items = std::mem::take(&mut self.items);
        items.sort_by_key(|p| !p.due);
        items
    }

    /// Remove and return the in-flight entries `pick` selects.
    pub fn drain_inflight(&mut self, pick: impl Fn(&InFlight<I>) -> bool) -> Vec<InFlight<I>> {
        let (taken, kept): (Vec<InFlight<I>>, Vec<InFlight<I>>) =
            std::mem::take(&mut self.inflight)
                .into_iter()
                .partition(|f| pick(f));
        self.inflight = kept;
        taken
    }

    /// Nothing waiting, nothing in flight.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty() && self.inflight.is_empty() && self.window.is_none()
    }

    /// Keep at most [`MAX_RIDE_ALONG`] items: the oldest that are not due go
    /// first. A due item is never dropped here.
    fn trim_ride_alongs(&mut self, max: usize) {
        while self.items.len() > max {
            let oldest = self
                .items
                .iter()
                .enumerate()
                .filter(|(_, p)| !p.due)
                .min_by_key(|(_, p)| p.updated_ms)
                .map(|(i, _)| i);
            match oldest {
                Some(i) => {
                    self.items.remove(i);
                }
                None => break,
            }
        }
    }
}

impl<I: Item> Bucket<I> {
    /// Add `state` for the subject `snapshot` describes. `due` marks a change
    /// that must be delivered. Returns whether it changed anything (a repeat
    /// of the subject's newest state does not).
    pub fn add(&mut self, snapshot: I, state: I::State, due: bool, now: i64) -> bool {
        self.add_keeping(snapshot, state, due, now, MAX_RIDE_ALONG)
    }

    /// [`add`](Self::add), keeping at most `max_ride_along` items that are
    /// not due.
    pub fn add_keeping(
        &mut self,
        snapshot: I,
        state: I::State,
        due: bool,
        now: i64,
        max_ride_along: usize,
    ) -> bool {
        self.add_at_level(snapshot, state, due, false, now, max_ride_along)
    }

    /// [`add_keeping`](Self::add_keeping), where `quiet` says the change is
    /// due only at a level that never wakes.
    pub fn add_at_level(
        &mut self,
        snapshot: I,
        state: I::State,
        due: bool,
        quiet: bool,
        now: i64,
        max_ride_along: usize,
    ) -> bool {
        let changed = match self
            .items
            .iter_mut()
            .find(|p| p.item.subject() == snapshot.subject())
        {
            Some(p) => {
                let repeat = p.item.states().last() == Some(&state);
                let appends = snapshot.appends();
                if !repeat {
                    p.item.states_mut().push(state);
                }
                p.item.refresh(snapshot);
                p.quiet = merged_quiet((p.due, p.quiet), (due, quiet));
                p.due |= due;
                p.updated_ms = now;
                !repeat || appends
            }
            None => {
                let mut item = snapshot;
                *item.states_mut() = vec![state];
                self.items.push(Pending {
                    item,
                    due,
                    updated_ms: now,
                    quiet: due && quiet,
                });
                true
            }
        };
        self.trim_ride_alongs(max_ride_along);
        changed
    }

    /// Hand `items` to the session as generation `gen`: one in-flight entry per
    /// item. An entry is never merged into an earlier one, even for the same
    /// subject: the earlier one may be in a message the session already wrote.
    /// What a replacing message holds is worked out by
    /// [`merged_with`](Self::merged_with) and settled by
    /// [`fold_into`](Self::fold_into) once the session says it replaced one.
    pub fn put_in_flight(&mut self, items: Vec<Pending<I>>, gen: u64, now: i64) {
        for p in items {
            self.inflight.push(InFlight {
                gen,
                item: p.item,
                due: p.due,
                at_ms: now,
                quiet: p.quiet,
                told: false,
            });
        }
    }

    /// What a message replacing the waiting one says: the untold entries of
    /// generation `gen` (the message believed to wait) with `fresh` merged in,
    /// per subject, as clones for rendering. The entries come first, in order;
    /// a fresh item of a subject already there joins it; the rest follow. With
    /// no such entries this is exactly `fresh`.
    pub fn merged_with(&self, gen: u64, fresh: &[Pending<I>]) -> Vec<I> {
        let mut merged: Vec<I> = self
            .inflight
            .iter()
            .filter(|f| !f.told && f.gen == gen)
            .map(|f| f.item.clone())
            .collect();
        for p in fresh {
            match merged.iter_mut().find(|m| m.subject() == p.item.subject()) {
                Some(m) => absorb(m, p.item.clone()),
                None => merged.push(p.item.clone()),
            }
        }
        merged
    }

    /// A message of generation `gen` replaced the one of generation `from`:
    /// the untold entries of `from` take `gen`, and absorb the entry of `gen`
    /// for the same subject, if there is one (it keeps its place). Other
    /// generations are left alone.
    pub fn fold_into(&mut self, from: u64, gen: u64) {
        if from == gen {
            return;
        }
        let mut newer = self.drain_inflight(|f| !f.told && f.gen == gen);
        for older in self
            .inflight
            .iter_mut()
            .filter(|f| !f.told && f.gen == from)
        {
            older.gen = gen;
            if let Some(at) = newer
                .iter()
                .position(|n| n.item.subject() == older.item.subject())
            {
                let n = newer.remove(at);
                absorb(&mut older.item, n.item);
                older.quiet = merged_quiet((older.due, older.quiet), (n.due, n.quiet));
                older.due |= n.due;
                older.at_ms = n.at_ms;
            }
        }
        self.inflight.extend(newer);
    }

    /// Move the in-flight entries `pick` selects back to the waiting items.
    /// Returns whether any moved.
    pub fn take_back(&mut self, pick: impl Fn(&InFlight<I>) -> bool) -> bool {
        let back = self.drain_inflight(pick);
        if back.is_empty() {
            return false;
        }
        self.restore(back.into_iter().map(Pending::from).collect());
        true
    }

    /// Put items back (a delivery that could not be made), merging with
    /// whatever arrived meanwhile.
    pub fn restore(&mut self, items: Vec<Pending<I>>) {
        for back in items.into_iter().rev() {
            match self
                .items
                .iter_mut()
                .find(|p| p.item.subject() == back.item.subject())
            {
                Some(p) => {
                    let mut states = back.item.states().to_vec();
                    append_states(&mut states, p.item.states());
                    *p.item.states_mut() = states;
                    p.quiet = merged_quiet((p.due, p.quiet), (back.due, back.quiet));
                    p.due |= back.due;
                    p.item.keep_older(back.item);
                }
                None => self.items.insert(0, back),
            }
        }
    }

    /// Forget everything waiting and in flight; returns what was dropped.
    pub fn clear(&mut self) -> Vec<I> {
        let mut gone: Vec<I> = self.items.drain(..).map(|p| p.item).collect();
        gone.extend(self.inflight.drain(..).filter(|f| !f.told).map(|f| f.item));
        self.window = None;
        self.hold = None;
        gone
    }
}
