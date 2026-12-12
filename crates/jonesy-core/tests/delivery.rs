//! The delivery engine's rules, driven through its public API with a toy
//! item, a recording host and a hand-moved clock.

use std::collections::BTreeMap;

use jonesy_core::batch::{HOLD_MAX_MS, WINDOW_MAX_MS, WINDOW_QUIET_MS};
use jonesy_core::limits::{CHAIN_LIMIT, HOUR_MS, MAX_EVENT_TURNS_PER_HOUR};
use jonesy_core::{
    ActorRecord, Audit, Author, Delivery, DropWhy, Effect, HoldReason, Host, Item, Level, Outcome,
    Reason, Record, Status, Turn,
};
use serde::{Deserialize, Serialize};

const SEC: i64 = 1000;
const MIN: i64 = 60 * SEC;
const A: &str = "actor-a";
const B: &str = "actor-b";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Note {
    subject: String,
    states: Vec<String>,
    title: String,
}

impl Item for Note {
    type State = String;

    fn subject(&self) -> &str {
        &self.subject
    }
    fn states(&self) -> &[String] {
        &self.states
    }
    fn states_mut(&mut self) -> &mut Vec<String> {
        &mut self.states
    }
    fn refresh(&mut self, newer: Self) {
        self.title = newer.title;
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Entry {
    status: Status,
    reason: Option<Reason>,
    states: Vec<String>,
    wake: bool,
}

/// The host: keeps each known subject's status and history.
#[derive(Default)]
struct Ledger {
    now: BTreeMap<String, (Status, Option<Reason>)>,
    history: BTreeMap<String, Vec<Entry>>,
}

impl Host<Note> for Ledger {
    fn status(&self, subject: &str) -> Option<(Status, Option<Reason>)> {
        self.now.get(subject).copied()
    }

    fn record(&mut self, subject: &str, rec: Record<'_, String>) -> bool {
        let Some(current) = self.now.get_mut(subject) else {
            return false;
        };
        if *current == (rec.status, rec.reason) && !rec.history {
            return false;
        }
        *current = (rec.status, rec.reason);
        if rec.history {
            self.history
                .entry(subject.to_owned())
                .or_default()
                .push(Entry {
                    status: rec.status,
                    reason: rec.reason,
                    states: rec.states.to_vec(),
                    wake: rec.wake,
                });
        }
        true
    }

    fn render(&self, items: &[Note]) -> String {
        items
            .iter()
            .map(|i| format!("{}={}", i.subject, i.states.join(">")))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Sent {
    actor: String,
    gen: u64,
    merged: String,
    fresh: String,
}

/// What the rig's pretend session does with a message.
#[derive(Clone, Copy, PartialEq)]
enum Session {
    Idle,
    Busy,
    Gone,
}

struct Rig {
    d: Delivery<Note>,
    host: Ledger,
    now: i64,
    sent: Vec<Sent>,
    withdrawn: Vec<String>,
    session: Session,
    /// The message in the session's queue: its generation and text.
    waiting: Option<(u64, String)>,
    /// What the session wrote to its agent, in order.
    written: Vec<(u64, String)>,
}

impl Rig {
    fn new() -> Self {
        Self::over(true, BTreeMap::new(), 1_000_000)
    }

    fn over(enabled: bool, actors: BTreeMap<String, ActorRecord<Note>>, now: i64) -> Self {
        Self {
            d: Delivery::new(enabled, actors, now),
            host: Ledger::default(),
            now,
            sent: Vec::new(),
            withdrawn: Vec::new(),
            session: Session::Idle,
            waiting: None,
            written: Vec::new(),
        }
    }

    fn run(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Withdraw { actor } => {
                    self.waiting = None;
                    self.withdrawn.push(actor);
                }
                Effect::Deliver {
                    actor,
                    gen,
                    merged,
                    fresh,
                } => {
                    let outcome = match self.session {
                        Session::Gone => None,
                        Session::Idle => {
                            self.written.push((gen, fresh.clone()));
                            Some(Outcome::Woke)
                        }
                        Session::Busy if self.waiting.is_some() => {
                            self.waiting = Some((gen, merged.clone()));
                            Some(Outcome::Replaced)
                        }
                        Session::Busy => {
                            self.waiting = Some((gen, fresh.clone()));
                            Some(Outcome::Queued)
                        }
                    };
                    if outcome.is_some() {
                        self.sent.push(Sent {
                            actor: actor.clone(),
                            gen,
                            merged,
                            fresh,
                        });
                    }
                    self.d
                        .delivered(&mut self.host, &actor, gen, outcome, self.now);
                }
            }
        }
    }

    /// A change of `subject` for `actor`: `waking` states are due.
    fn change(&mut self, actor: &str, subject: &str, state: &str, waking: bool) {
        self.change_at(actor, subject, state, waking, None);
    }

    fn change_at(
        &mut self,
        actor: &str,
        subject: &str,
        state: &str,
        waking: bool,
        level: Option<Level>,
    ) {
        self.host
            .now
            .entry(subject.to_owned())
            .or_insert((Status::None, None));
        let snapshot = Note {
            subject: subject.to_owned(),
            states: Vec::new(),
            title: format!("{subject} title"),
        };
        self.d.route(
            &mut self.host,
            subject,
            actor,
            level,
            snapshot,
            state.to_owned(),
            waking,
            self.now,
        );
    }

    fn tick(&mut self) {
        let effects = self.d.tick(&mut self.host, self.now);
        self.run(effects);
    }

    /// Move the clock and look at the timers.
    fn after(&mut self, ms: i64) {
        self.now += ms;
        self.tick();
    }

    fn turn(&mut self, actor: &str, event: Turn) {
        let effects = self.d.on_turn(&mut self.host, actor, event, self.now);
        self.run(effects);
    }

    /// Run the newest message for `actor` as a whole event turn.
    fn event_turn(&mut self, actor: &str) {
        let gen = self
            .sent
            .iter()
            .rev()
            .find(|s| s.actor == actor)
            .map(|s| s.gen)
            .expect("a message was sent");
        self.waiting = None;
        self.turn(
            actor,
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        self.turn(actor, Turn::Completed);
    }

    /// The current turn ended and the session wrote the waiting message to its
    /// agent; the agent has not echoed it yet. Returns its generation.
    fn session_writes(&mut self) -> u64 {
        let (gen, text) = self.waiting.take().expect("a message waits");
        self.written.push((gen, text));
        gen
    }

    /// The agent's turn for message `gen` starts.
    fn echo(&mut self, actor: &str, gen: u64) {
        self.turn(
            actor,
            Turn::Started {
                author: Author::Event { gen },
            },
        );
    }

    /// How often `needle` appears in what the session wrote.
    fn written_count(&self, needle: &str) -> usize {
        self.written
            .iter()
            .map(|(_, text)| text.matches(needle).count())
            .sum()
    }

    fn user_turn(&mut self, actor: &str) {
        self.turn(
            actor,
            Turn::Started {
                author: Author::User,
            },
        );
    }

    fn status(&self, subject: &str) -> (Status, Option<Reason>) {
        self.host.now[subject]
    }

    fn fresh(&self) -> Vec<&str> {
        self.sent.iter().map(|s| s.fresh.as_str()).collect()
    }
}

// ── windows ──────────────────────────────────────────────────────────────────

#[test]
fn a_waking_change_reaches_an_idle_actor_once_when_its_window_closes() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    assert_eq!(r.status("s1"), (Status::Held, Some(Reason::Batching)));
    r.after(WINDOW_QUIET_MS - 1);
    assert!(r.sent.is_empty(), "not before the window closes");
    r.after(1);
    assert_eq!(r.fresh(), ["s1=done"]);
    assert_eq!(r.status("s1"), (Status::Told, None));
    assert!(r.host.history["s1"].last().unwrap().wake);
    assert!(r.d.take_audits().contains(&Audit::Delivered {
        subjects: vec!["s1".into()],
        actor: A.into(),
        wake: true,
    }));
    r.after(10 * MIN);
    assert_eq!(r.sent.len(), 1, "told once");
}

#[test]
fn a_change_while_the_window_is_open_moves_its_end_up_to_the_maximum() {
    let mut r = Rig::new();
    r.change(A, "s0", "done", true);
    let mut k = 1;
    // A change every 20 s keeps the window open until two minutes are up.
    while r.sent.is_empty() && k < 20 {
        r.after(20 * SEC);
        if r.sent.is_empty() {
            r.change(A, &format!("s{k}"), "done", true);
        }
        k += 1;
    }
    assert_eq!(r.now - 1_000_000, WINDOW_MAX_MS);
    assert_eq!(r.sent.len(), 1, "one message for all of them");
}

#[test]
fn each_actor_has_its_own_window_and_gets_only_its_own_subjects() {
    let mut r = Rig::new();
    r.change(A, "a1", "done", true);
    r.after(10 * SEC);
    r.change(B, "b1", "done", true);
    r.after(20 * SEC);
    assert_eq!(r.fresh(), ["a1=done"]);
    r.after(10 * SEC);
    assert_eq!(r.fresh(), ["a1=done", "b1=done"]);
    assert_eq!(r.sent[1].actor, B);
}

#[test]
fn quiet_changes_never_deliver_alone_and_ride_along_as_earlier_states() {
    let mut r = Rig::new();
    r.change(A, "s1", "queued", false);
    r.change(A, "s1", "running", false);
    r.after(10 * MIN);
    assert!(r.sent.is_empty());
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.fresh(), ["s1=queued>running>done"]);
}

#[test]
fn a_repeat_of_the_newest_state_changes_nothing() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    r.after(20 * SEC);
    r.change(A, "s1", "done", true);
    r.after(10 * SEC);
    assert_eq!(r.fresh(), ["s1=done"], "the repeat did not move the window");
}

// ── levels and switches ──────────────────────────────────────────────────────

#[test]
fn a_quiet_actor_is_never_woken_and_hears_after_its_next_turn_starts() {
    let mut r = Rig::new();
    let effects = r.d.set_actor_mode(&mut r.host, A, Level::Quiet, r.now);
    r.run(effects);
    r.change(A, "s1", "done", true);
    assert_eq!(r.status("s1"), (Status::Held, Some(Reason::Quiet)));
    r.after(10 * MIN);
    assert!(r.sent.is_empty(), "never woken");
    r.session = Session::Busy;
    r.turn(
        A,
        Turn::Started {
            author: Author::Other,
        },
    );
    assert_eq!(r.fresh(), ["s1=done"], "queued behind a turn of any author");
}

#[test]
fn a_subjects_own_level_only_lowers_the_actors() {
    let mut r = Rig::new();
    r.change_at(A, "quiet", "done", true, Some(Level::Quiet));
    r.change_at(A, "off", "done", true, Some(Level::Off));
    r.after(10 * MIN);
    assert!(r.sent.is_empty());
    assert_eq!(r.status("quiet"), (Status::Held, Some(Reason::Quiet)));
    assert_eq!(r.status("off"), (Status::Dropped, Some(Reason::ActorOff)));
}

#[test]
fn setting_an_actor_off_drops_what_waits_and_takes_back_a_queued_message() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    let effects = r.d.set_actor_mode(&mut r.host, A, Level::Off, r.now);
    r.run(effects);
    assert_eq!(r.withdrawn, [A]);
    assert_eq!(r.status("s1"), (Status::Dropped, Some(Reason::ActorOff)));
    r.change(A, "s2", "done", true);
    r.after(10 * MIN);
    assert!(r.sent.is_empty());
    let audits = r.d.take_audits();
    assert!(audits.contains(&Audit::Dropped {
        actor: A.into(),
        why: DropWhy::ActorOff,
    }));
    assert!(audits.contains(&Audit::ActorModeSet {
        actor: A.into(),
        mode: Level::Off,
    }));
}

#[test]
fn the_global_switch_off_means_no_delivery_until_it_is_back_on() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    let effects = r.d.set_enabled(&mut r.host, false, r.now);
    r.run(effects);
    assert_eq!(r.status("s1"), (Status::Dropped, Some(Reason::GlobalOff)));
    r.change(A, "s2", "done", true);
    assert_eq!(r.status("s2"), (Status::Dropped, Some(Reason::GlobalOff)));
    let effects = r.d.set_enabled(&mut r.host, true, r.now);
    r.run(effects);
    r.after(10 * MIN);
    assert!(r.sent.is_empty(), "what was dropped is not announced later");
    r.change(A, "s3", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.fresh(), ["s3=done"]);
}

// ── session state ────────────────────────────────────────────────────────────

#[test]
fn an_actor_without_a_session_holds_until_its_next_turn_starts() {
    let mut r = Rig::new();
    r.session = Session::Gone;
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert!(r.sent.is_empty());
    assert_eq!(
        r.status("s1"),
        (Status::Held, Some(Reason::SessionNotRunning))
    );
    r.after(HOUR_MS);
    assert!(r.sent.is_empty(), "nothing is started to deliver");
    r.session = Session::Busy;
    r.user_turn(A);
    assert_eq!(r.fresh(), ["s1=done"]);
}

impl Rig {
    fn session_started(&mut self, actor: &str) {
        let effects = self.d.session_started(&mut self.host, actor, self.now);
        self.run(effects);
    }

    /// A due item held because the session is not running.
    fn held_for_a_missing_session(&mut self, subject: &str) {
        self.session = Session::Gone;
        self.change(A, subject, "done", true);
        self.after(WINDOW_QUIET_MS);
        assert_eq!(
            self.status(subject),
            (Status::Held, Some(Reason::SessionNotRunning))
        );
    }
}

#[test]
fn an_actor_held_because_its_session_was_not_running_receives_its_items_when_the_session_starts() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    r.session = Session::Idle;
    r.session_started(A);
    assert_eq!(r.fresh(), ["s1=done"]);
    assert_eq!(r.status("s1"), (Status::Told, None));
}

#[test]
fn a_quiet_actor_held_because_its_session_was_not_running_still_waits_for_a_turn() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    r.d.set_actor_mode(&mut r.host, A, Level::Quiet, r.now);
    r.session = Session::Idle;
    r.session_started(A);
    assert!(r.sent.is_empty());
    assert_eq!(r.status("s1"), (Status::Held, Some(Reason::Quiet)));
    r.user_turn(A);
    assert_eq!(r.fresh(), ["s1=done"]);
}

#[test]
fn a_session_start_does_not_lift_a_cap_or_loop_guard_hold() {
    let mut r = Rig::new();
    for k in 0..MAX_EVENT_TURNS_PER_HOUR {
        r.change(A, &format!("c{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        r.event_turn(A);
    }
    r.change(A, "over", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.status("over"), (Status::Held, Some(Reason::Cap)));
    let sent = r.sent.len();
    r.session_started(A);
    assert_eq!(r.sent.len(), sent);
    assert_eq!(r.status("over"), (Status::Held, Some(Reason::Cap)));

    let mut r = Rig::new();
    for k in 0..CHAIN_LIMIT {
        r.change(A, &format!("l{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        let gen = r.sent.last().unwrap().gen;
        r.turn(
            A,
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        r.d.note_origin(A, None);
        r.turn(A, Turn::Completed);
    }
    r.change(A, "next", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.status("next"), (Status::Held, Some(Reason::LoopGuard)));
    let sent = r.sent.len();
    r.session_started(A);
    assert_eq!(r.sent.len(), sent);
    assert_eq!(r.status("next"), (Status::Held, Some(Reason::LoopGuard)));
}

#[test]
fn a_session_start_with_nothing_held_does_nothing() {
    let mut r = Rig::new();
    r.session_started(A);
    assert!(r.sent.is_empty());
    r.change(A, "s1", "done", true);
    r.session_started(A);
    assert!(r.sent.is_empty(), "a window still open is left to close");
    r.session_started("nobody");
    assert!(r.sent.is_empty());
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.fresh(), ["s1=done"]);
}

/// A Quiet subject's item queued behind a turn, then lost with the session.
fn quiet_subject_lost_with_its_session(r: &mut Rig) {
    r.session = Session::Busy;
    r.user_turn(A);
    r.change_at(A, "q", "done", true, Some(Level::Quiet));
    r.user_turn(A);
    assert_eq!(r.fresh(), ["q=done"], "queued behind the turn");
}

#[test]
fn a_quiet_subject_lost_with_an_exited_session_does_not_wake_on_start() {
    let mut r = Rig::new();
    quiet_subject_lost_with_its_session(&mut r);
    r.waiting = None;
    r.turn(A, Turn::Exited);
    assert_eq!(
        r.status("q"),
        (Status::Held, Some(Reason::SessionNotRunning))
    );
    r.session = Session::Idle;
    r.session_started(A);
    assert_eq!(r.sent.len(), 1, "nothing new was sent");
    assert_eq!(r.status("q"), (Status::Held, Some(Reason::Quiet)));
    r.user_turn(A);
    assert_eq!(r.fresh(), ["q=done", "q=done"], "it goes behind a turn");
}

#[test]
fn a_quiet_subject_in_flight_at_a_restart_does_not_wake_on_start() {
    let mut r = Rig::new();
    quiet_subject_lost_with_its_session(&mut r);
    let kept = r.d.actors().clone();
    let mut r = Rig::over(true, kept, r.now);
    r.host.now.insert("q".into(), (Status::Held, None));
    r.session = Session::Idle;
    r.session_started(A);
    assert!(r.sent.is_empty());
    r.user_turn(A);
    assert_eq!(r.fresh(), ["q=done"]);
}

#[test]
fn a_session_start_delivers_a_waking_item_and_a_quiet_one_together_once() {
    let mut r = Rig::new();
    r.session = Session::Gone;
    r.change(A, "w", "done", true);
    r.change_at(A, "q", "done", true, Some(Level::Quiet));
    r.after(WINDOW_QUIET_MS);
    r.session = Session::Idle;
    r.session_started(A);
    r.session_started(A);
    assert_eq!(r.sent.len(), 1);
    assert_eq!(r.sent[0].fresh, "w=done q=done");
}

#[test]
fn a_capped_actor_held_for_a_missing_session_is_held_by_the_cap_on_start() {
    let mut r = Rig::new();
    for k in 0..MAX_EVENT_TURNS_PER_HOUR - 1 {
        r.change(A, &format!("c{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        r.event_turn(A);
    }
    r.held_for_a_missing_session("over");
    // An event turn that nothing here sent brings the hour to its cap.
    r.turn(
        A,
        Turn::Started {
            author: Author::Event { gen: 999 },
        },
    );
    r.turn(A, Turn::Completed);
    let sent = r.sent.len();
    r.session = Session::Idle;
    r.session_started(A);
    assert_eq!(r.sent.len(), sent, "the cap stands");
    assert_eq!(r.status("over"), (Status::Held, Some(Reason::Cap)));
}

#[test]
fn a_busy_actor_gets_nothing_on_start_until_its_turn_ends() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    // An event turn starts; the delivery it triggers still finds no session.
    r.turn(
        A,
        Turn::Started {
            author: Author::Event { gen: 999 },
        },
    );
    assert_eq!(
        r.status("s1"),
        (Status::Held, Some(Reason::SessionNotRunning))
    );
    assert!(r.sent.is_empty());
    r.session = Session::Idle;
    r.session_started(A);
    assert!(r.sent.is_empty(), "the event turn is still running");
    assert_eq!(r.status("s1"), (Status::Held, Some(Reason::Busy)));
    r.turn(A, Turn::Completed);
    assert_eq!(r.fresh(), ["s1=done"]);
}

#[test]
fn a_session_start_that_changes_nothing_leaves_the_state_clean() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    r.d.take_dirty();
    r.session = Session::Idle;
    r.session_started("nobody");
    r.session_started(B);
    r.change(B, "b1", "done", false);
    r.d.take_dirty();
    r.session_started(B);
    assert!(!r.d.take_dirty(), "nothing changed, nothing to write");
}

#[test]
fn starting_twice_delivers_once() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    r.session = Session::Idle;
    r.session_started(A);
    r.session_started(A);
    assert_eq!(r.fresh(), ["s1=done"]);
}

#[test]
fn a_closed_actor_is_not_delivered_to_on_start() {
    let mut r = Rig::new();
    r.held_for_a_missing_session("s1");
    r.d.on_registry(&mut r.host, &[], &[A.to_owned()], r.now);
    r.session = Session::Idle;
    r.session_started(A);
    assert!(r.sent.is_empty());
    assert_eq!(r.status("s1"), (Status::NotSent, Some(Reason::ActorClosed)));
}

#[test]
fn deliveries_wait_while_the_actor_runs_an_event_turn_and_go_when_it_ends() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    let gen = r.sent[0].gen;
    r.turn(
        A,
        Turn::Started {
            author: Author::Event { gen },
        },
    );
    r.change(A, "s2", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), 1, "waits for the event turn");
    assert_eq!(r.status("s2"), (Status::Held, Some(Reason::Busy)));
    r.turn(A, Turn::Completed);
    assert_eq!(r.fresh(), ["s1=done", "s2=done"]);
}

#[test]
fn messages_behind_a_running_turn_merge_into_one() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    r.change(A, "s2", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), 2);
    assert_eq!(r.sent[1].fresh, "s2=done");
    assert_eq!(r.sent[1].merged, "s1=done s2=done", "replaces the first");
    assert_eq!(r.status("s1").0, Status::Held, "not told until written");
    let gen = r.sent[1].gen;
    r.turn(
        A,
        Turn::Started {
            author: Author::Event { gen },
        },
    );
    assert_eq!(r.status("s1"), (Status::Told, None));
    assert_eq!(r.status("s2"), (Status::Told, None));
}

#[test]
fn a_message_lost_when_the_session_exits_waits_for_the_next_turn() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), 1);
    r.waiting = None;
    r.turn(A, Turn::Exited);
    assert_eq!(
        r.status("s1"),
        (Status::Held, Some(Reason::SessionNotRunning))
    );
    r.user_turn(A);
    assert_eq!(r.sent.len(), 2, "sent again");
    assert_eq!(r.sent[1].fresh, "s1=done");
}

// ── cap and loop guard ───────────────────────────────────────────────────────

#[test]
fn the_cap_holds_the_next_event_turn_until_the_hour_rolls() {
    let mut r = Rig::new();
    let mut first = None;
    for k in 0..MAX_EVENT_TURNS_PER_HOUR {
        r.change(A, &format!("c{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        first.get_or_insert(r.now);
        r.event_turn(A);
        r.after(MIN);
    }
    r.change(A, "over", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), MAX_EVENT_TURNS_PER_HOUR);
    assert_eq!(r.status("over"), (Status::Held, Some(Reason::Cap)));
    assert!(r.d.take_audits().contains(&Audit::Held {
        actor: A.into(),
        reason: HoldReason::Cap,
    }));
    r.now = first.unwrap() + HOUR_MS - 1;
    r.tick();
    assert_eq!(r.sent.len(), MAX_EVENT_TURNS_PER_HOUR);
    r.after(1);
    assert_eq!(r.sent.last().unwrap().fresh, "over=done");
}

#[test]
fn the_users_own_turn_releases_a_cap_hold() {
    let mut r = Rig::new();
    for k in 0..MAX_EVENT_TURNS_PER_HOUR {
        r.change(A, &format!("c{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        r.event_turn(A);
    }
    r.change(A, "over", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.status("over"), (Status::Held, Some(Reason::Cap)));
    r.session = Session::Busy;
    r.user_turn(A);
    assert_eq!(r.sent.last().unwrap().fresh, "over=done");
}

#[test]
fn event_turns_that_each_cause_more_work_stop_at_the_loop_guard() {
    let mut r = Rig::new();
    for k in 0..CHAIN_LIMIT {
        r.change(A, &format!("l{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        let gen = r.sent.last().unwrap().gen;
        r.turn(
            A,
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        r.d.note_origin(A, None);
        r.turn(A, Turn::Completed);
    }
    r.change(A, "next", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), CHAIN_LIMIT as usize);
    assert_eq!(r.status("next"), (Status::Held, Some(Reason::LoopGuard)));
    r.after(2 * HOUR_MS);
    assert_eq!(
        r.sent.len(),
        CHAIN_LIMIT as usize,
        "time does not release it"
    );
    r.session = Session::Busy;
    r.user_turn(A);
    assert_eq!(r.sent.last().unwrap().fresh, "next=done");
}

#[test]
fn an_event_turn_that_causes_nothing_ends_the_chain() {
    let mut r = Rig::new();
    for k in 0..(CHAIN_LIMIT + 2) {
        r.change(A, &format!("l{k}"), "done", true);
        r.after(WINDOW_QUIET_MS);
        let gen = r.sent.last().unwrap().gen;
        r.turn(
            A,
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        if k % 2 == 0 {
            r.d.note_origin(A, None);
        }
        r.turn(A, Turn::Completed);
    }
    assert_eq!(r.sent.len(), (CHAIN_LIMIT + 2) as usize, "never held");
}

// ── closing, expiry, restart ─────────────────────────────────────────────────

#[test]
fn a_closed_actor_gets_nothing_and_its_subjects_say_not_sent() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    r.d.on_registry(&mut r.host, &[], &[A.to_owned()], r.now);
    assert_eq!(r.status("s1"), (Status::NotSent, Some(Reason::ActorClosed)));
    r.change(A, "s2", "done", true);
    assert_eq!(r.status("s2"), (Status::NotSent, Some(Reason::ActorClosed)));
    r.after(10 * MIN);
    assert!(r.sent.is_empty());
    // Seen again: it hears news from then on.
    r.d.on_registry(&mut r.host, &[A.to_owned()], &[], r.now);
    r.change(A, "s3", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.fresh(), ["s3=done"]);
}

#[test]
fn a_hold_older_than_a_day_is_dropped_and_audited_as_expired() {
    let mut r = Rig::new();
    r.session = Session::Gone;
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    r.d.take_audits();
    r.after(HOLD_MAX_MS);
    assert_eq!(r.status("s1").0, Status::Held);
    r.after(SEC);
    assert_eq!(r.status("s1"), (Status::Dropped, None));
    assert!(r.d.take_audits().contains(&Audit::Dropped {
        actor: A.into(),
        why: DropWhy::Expired,
    }));
}

#[test]
fn what_was_queued_but_unwritten_survives_a_restart_and_is_delivered_once() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    r.change(A, "s1", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent.len(), 1, "queued behind a turn, not yet written");

    // Keep what the engine keeps, as JSON, and start again from it.
    let kept = serde_json::to_string(r.d.actors()).unwrap();
    let actors: BTreeMap<String, ActorRecord<Note>> = serde_json::from_str(&kept).unwrap();
    let ledger = std::mem::take(&mut r.host);
    let mut r2 = Rig::over(true, actors, r.now + MIN);
    r2.host = ledger;
    r2.after(10 * MIN);
    assert!(r2.sent.is_empty(), "waits for the session's next turn");
    r2.session = Session::Busy;
    r2.user_turn(A);
    assert_eq!(r2.fresh(), ["s1=done"]);
    let gen = r2.sent[0].gen;
    r2.waiting = None;
    r2.turn(
        A,
        Turn::Started {
            author: Author::Event { gen },
        },
    );
    r2.turn(A, Turn::Completed);
    r2.after(HOUR_MS);
    assert_eq!(r2.sent.len(), 1, "exactly once");
    assert_eq!(r2.status("s1"), (Status::Told, None));
}

// ── what waits, and what was written ─────────────────────────────────────────

/// A waking change of `subject`, delivered when its window closes.
fn hand(r: &mut Rig, subject: &str, state: &str) {
    r.change(A, subject, state, true);
    r.after(WINDOW_QUIET_MS);
}

/// The states each `Told` record of `subject` carried, in order.
fn told_states(r: &Rig, subject: &str) -> Vec<Vec<String>> {
    r.host.history[subject]
        .iter()
        .filter(|e| e.status == Status::Told)
        .map(|e| e.states.clone())
        .collect()
}

#[test]
fn a_hand_over_never_rewrites_one_the_session_already_wrote_while_its_echo_is_pending() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "done");
    let g1 = r.session_writes();
    hand(&mut r, "s2", "done");
    assert_eq!(r.waiting, Some((2, "s2=done".into())), "queued: only s2");
    hand(&mut r, "s3", "done");
    let merged = &r.sent[2].merged;
    assert_eq!(
        merged, "s2=done s3=done",
        "what waits, not what was written"
    );
    assert_eq!(r.sent[2].fresh, "s3=done");

    r.echo(A, g1);
    assert_eq!(r.status("s1"), (Status::Told, None));
    assert_eq!(r.status("s2").0, Status::Held);
    r.turn(A, Turn::Completed);
    let g3 = r.session_writes();
    r.echo(A, g3);
    r.turn(A, Turn::Completed);
    for s in ["s1", "s2", "s3"] {
        assert_eq!(r.written_count(&format!("{s}=")), 1, "{s} written once");
        assert_eq!(r.status(s), (Status::Told, None));
    }
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 3, "nothing more is sent");
    assert!(r.waiting.is_none());
}

#[test]
fn one_subject_in_a_written_message_and_in_the_waiting_one_is_told_each_state_once_in_order() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "first");
    let g1 = r.session_writes();
    hand(&mut r, "s1", "second");
    r.change(A, "s1", "third", true);
    r.change(A, "s2", "done", true);
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.sent[2].merged, "s1=second>third s2=done");

    r.echo(A, g1);
    r.turn(A, Turn::Completed);
    let g3 = r.session_writes();
    r.echo(A, g3);
    r.turn(A, Turn::Completed);
    assert_eq!(
        told_states(&r, "s1"),
        vec![
            vec!["first".to_string()],
            vec!["second".into(), "third".into()]
        ]
    );
    for state in ["first", "second", "third"] {
        assert_eq!(r.written_count(state), 1, "{state} written once");
    }
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 3);
}

#[test]
fn a_turn_of_another_author_in_the_gap_changes_nothing_about_what_is_told() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "done");
    let g1 = r.session_writes();
    let other = |r: &mut Rig| {
        r.turn(
            A,
            Turn::Started {
                author: Author::Other,
            },
        );
        r.turn(A, Turn::Completed);
    };
    other(&mut r);
    hand(&mut r, "s2", "done");
    other(&mut r);
    hand(&mut r, "s3", "done");
    r.echo(A, g1);
    r.turn(A, Turn::Completed);
    let g3 = r.session_writes();
    r.echo(A, g3);
    r.turn(A, Turn::Completed);
    for s in ["s1", "s2", "s3"] {
        assert_eq!(r.written_count(&format!("{s}=")), 1, "{s} written once");
        assert_eq!(r.status(s), (Status::Told, None));
    }
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 3);
}

#[test]
fn a_message_lost_with_a_cleared_queue_is_sent_again_when_a_newer_ones_turn_starts() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "done");
    r.waiting = None; // the queue was cleared without writing
    hand(&mut r, "s2", "done");
    assert_eq!(r.sent[1].fresh, "s2=done");
    let g2 = r.session_writes();
    r.echo(A, g2);
    assert_eq!(r.status("s1"), (Status::Held, Some(Reason::Busy)));
    assert_eq!(r.status("s2"), (Status::Told, None));
    r.turn(A, Turn::Completed);
    assert_eq!(r.sent.len(), 3, "sent again once the turn is over");
    assert_eq!(r.sent[2].fresh, "s1=done");
    let g3 = r.session_writes();
    r.echo(A, g3);
    r.turn(A, Turn::Completed);
    assert_eq!(r.status("s1"), (Status::Told, None));
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 3);
    assert_eq!(r.written_count("s1="), 1);
}

/// Hand `subject` over without waiting for its outcome.
fn hand_unsettled(r: &mut Rig, subject: &str, state: &str) -> Effect {
    r.change(A, subject, state, true);
    r.now += WINDOW_QUIET_MS;
    let mut effects = r.d.tick(&mut r.host, r.now);
    assert_eq!(effects.len(), 1);
    effects.remove(0)
}

#[test]
fn a_replacement_the_engine_did_not_expect_repeats_nothing_and_loses_nothing() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    let Effect::Deliver { gen: g1, .. } = hand_unsettled(&mut r, "s1", "done") else {
        panic!("a delivery")
    };
    let Effect::Deliver {
        gen: g2,
        merged,
        fresh,
        ..
    } = hand_unsettled(&mut r, "s2", "done")
    else {
        panic!("a delivery")
    };
    assert_eq!(merged, fresh, "whether g1 waits is not known yet");
    assert_eq!(merged, "s2=done");

    // g1 was queued, and g2 replaced it: the session holds only g2's text.
    r.d.delivered(&mut r.host, A, g1, Some(Outcome::Queued), r.now);
    r.d.delivered(&mut r.host, A, g2, Some(Outcome::Replaced), r.now);
    r.waiting = Some((g2, merged));
    let g = r.session_writes();
    r.echo(A, g);
    assert_eq!(r.status("s2"), (Status::Told, None));
    assert_eq!(
        r.status("s1").0,
        Status::Held,
        "lost with the replaced message"
    );
    r.turn(A, Turn::Completed);
    assert_eq!(r.sent.len(), 1, "run() was not used for the first two");
    let g3 = r.session_writes();
    r.echo(A, g3);
    r.turn(A, Turn::Completed);
    assert_eq!(r.written_count("s1="), 1, "sent once, after the turn");
    assert_eq!(r.written_count("s2="), 1);
    assert_eq!(r.status("s1"), (Status::Told, None));
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 1);
}

#[test]
fn a_message_the_engine_thought_was_waiting_but_was_written_is_told_once_by_its_own_turn() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "done");
    let g1 = r.session_writes();
    hand(&mut r, "s2", "done");
    assert!(
        r.sent[1].merged.contains("s1=done"),
        "the engine believed g1 waited"
    );
    assert_eq!(
        r.waiting,
        Some((2, "s2=done".into())),
        "the session queued it"
    );
    r.echo(A, g1);
    r.turn(A, Turn::Completed);
    let g2 = r.session_writes();
    r.echo(A, g2);
    r.turn(A, Turn::Completed);
    assert_eq!(r.written_count("s1="), 1);
    assert_eq!(r.written_count("s2="), 1);
    assert_eq!(r.status("s1"), (Status::Told, None));
    assert_eq!(r.status("s2"), (Status::Told, None));
    r.after(HOUR_MS);
    assert_eq!(r.sent.len(), 2, "nothing re-sent");
}

#[test]
fn merged_is_fresh_when_nothing_is_known_to_wait() {
    let mut r = Rig::new();
    hand(&mut r, "s1", "done");
    assert_eq!(
        r.written.len(),
        1,
        "woke the session; its turn has not started"
    );
    r.session = Session::Busy;
    hand(&mut r, "s2", "done");
    assert_eq!(r.sent[1].merged, r.sent[1].fresh);
    assert_eq!(r.sent[1].merged, "s2=done");
}

#[test]
fn two_messages_for_one_subject_in_flight_come_back_once_and_in_order_after_a_restart() {
    let mut r = Rig::new();
    r.session = Session::Busy;
    hand(&mut r, "s1", "one");
    r.session_writes();
    hand(&mut r, "s1", "two");
    assert_eq!(r.d.actors()[A].bucket.inflight.len(), 2);

    let kept = serde_json::to_string(r.d.actors()).unwrap();
    let actors: BTreeMap<String, ActorRecord<Note>> = serde_json::from_str(&kept).unwrap();
    let ledger = std::mem::take(&mut r.host);
    let mut r2 = Rig::over(true, actors, r.now + MIN);
    r2.host = ledger;
    let bucket = &r2.d.actors()[A].bucket;
    assert_eq!(bucket.items.len(), 1, "one element for the subject");
    assert_eq!(bucket.items[0].item.states, ["one", "two"]);
    assert_eq!(bucket.hold.unwrap().reason, HoldReason::SessionNotRunning);
    assert!(bucket.inflight.is_empty());

    r2.after(10 * MIN);
    assert!(r2.sent.is_empty());
    r2.session = Session::Busy;
    r2.user_turn(A);
    assert_eq!(r2.fresh(), ["s1=one>two"]);
    let g = r2.session_writes();
    r2.echo(A, g);
    r2.turn(A, Turn::Completed);
    r2.after(HOUR_MS);
    assert_eq!(r2.sent.len(), 1, "sent once");
    assert_eq!(r2.status("s1"), (Status::Told, None));
}

#[test]
fn what_is_kept_has_a_stable_shape() {
    let mut r = Rig::new();
    let effects = r.d.set_actor_mode(&mut r.host, A, Level::Quiet, 5);
    r.run(effects);
    r.change(A, "s1", "done", true);
    let kept = serde_json::to_value(r.d.actors()).unwrap();
    assert_eq!(
        kept,
        serde_json::json!({
            "actor-a": {
                "mode": "quiet",
                "last_seen_ms": 1_000_000,
                "bucket": {
                    "items": [{
                        "item": {"subject": "s1", "states": ["done"], "title": "s1 title"},
                        "due": true,
                        "updated_ms": 1_000_000,
                        "quiet": true,
                    }],
                    "window": null,
                    "hold": {"reason": "quiet", "since_ms": 1_000_000},
                    "inflight": [],
                    "gen": 0,
                },
                "limits": {"wakes": [], "chain": 0},
            }
        })
    );
}

#[test]
fn an_item_that_is_not_quiet_keeps_the_stored_shape_it_always_had() {
    let mut r = Rig::new();
    r.change(A, "s1", "done", true);
    let kept = serde_json::to_value(r.d.actors()).unwrap();
    assert_eq!(
        kept["actor-a"]["bucket"]["items"][0],
        serde_json::json!({
            "item": {"subject": "s1", "states": ["done"], "title": "s1 title"},
            "due": true,
            "updated_ms": 1_000_000,
        })
    );
    // Read back from a state written before the field existed.
    let old: ActorRecord<Note> = serde_json::from_value(kept["actor-a"].clone()).unwrap();
    assert!(!old.bucket.items[0].quiet);
}
