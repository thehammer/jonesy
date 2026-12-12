//! Lanes: one actor told about different kinds of thing on different terms.

use std::collections::BTreeMap;

use jonesy_core::batch::WINDOW_QUIET_MS;
use jonesy_core::event::render;
use jonesy_core::limits::{HOUR_MS, MAX_EVENT_TURNS_PER_HOUR};
use jonesy_core::{
    ActorRecord, Author, Claim, Effect, Event, EventItem, Facts, Host, Hub, LaneEffect, Level,
    Outcome, Policy, Reason, Record, Signal, Status, Turn, MAIN_LANE,
};

const A: &str = "actor-a";
const TERM: &str = "terminal";
const SEC: i64 = 1000;

/// A followed surface's lane: its digester already waited for output to
/// settle, so no window; sixty turns an hour; no loop guard.
fn surface() -> Policy {
    Policy {
        window_quiet_ms: 0,
        window_max_ms: 0,
        max_turns_per_hour: 60,
        chain_limit: u32::MAX,
        ..Policy::default()
    }
}

#[derive(Default)]
struct Ledger(BTreeMap<String, (Status, Option<Reason>)>);

impl Host<EventItem> for Ledger {
    fn status(&self, subject: &str) -> Option<(Status, Option<Reason>)> {
        Some(self.0.get(subject).copied().unwrap_or((Status::None, None)))
    }
    fn record(&mut self, subject: &str, rec: Record<'_, String>) -> bool {
        self.0.insert(subject.to_owned(), (rec.status, rec.reason));
        true
    }
    fn render(&self, items: &[EventItem]) -> String {
        render(items)
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Sent {
    lane: String,
    gen: u64,
    fresh: String,
}

struct Rig {
    hub: Hub,
    host: Ledger,
    now: i64,
    sent: Vec<Sent>,
    /// What the pretend session does with a message: wake, or queue it.
    busy: bool,
    /// No session is running: every delivery comes back unplaced.
    gone: bool,
}

impl Rig {
    fn new() -> Self {
        let mut hub = Hub::new(true, BTreeMap::new(), 0);
        hub.add_lane(TERM, "terminal://", true, BTreeMap::new(), surface(), 0);
        let mut r = Self {
            hub,
            host: Ledger::default(),
            now: 0,
            sent: Vec::new(),
            busy: false,
            gone: false,
        };
        r.hub.apply(
            &mut r.host,
            vec![
                Signal::Claim(Claim::new(A, "jobs://*")),
                Signal::Claim(Claim::new(A, "terminal://*")),
            ],
            0,
        );
        r
    }

    fn run(&mut self, effects: Vec<LaneEffect>) {
        for LaneEffect { lane, effect } in effects {
            if let Effect::Deliver {
                actor, gen, fresh, ..
            } = effect
            {
                self.sent.push(Sent {
                    lane: lane.clone(),
                    gen,
                    fresh,
                });
                let outcome = if self.gone {
                    None
                } else if self.busy {
                    Some(Outcome::Queued)
                } else {
                    Some(Outcome::Woke)
                };
                self.hub
                    .delivered(&mut self.host, &actor, &lane, gen, outcome, self.now);
            }
        }
    }

    fn event(&mut self, subject: &str, kind: &str) {
        let event = Event {
            source: "test".into(),
            id: None,
            kind: kind.into(),
            subject: subject.into(),
            time_ms: self.now,
            facts: Facts::new(),
            content: None,
            waking: true,
            stage: None,
            append: false,
        };
        self.hub.publish(&mut self.host, &event, self.now);
    }

    fn after(&mut self, ms: i64) {
        self.now += ms;
        let effects = self.hub.tick(&mut self.host, self.now);
        self.run(effects);
    }

    fn turn(&mut self, began_by: Option<&str>, turn: Turn) {
        let effects = self
            .hub
            .on_turn(&mut self.host, A, began_by, turn, self.now);
        self.run(effects);
    }

    /// Run the newest message of `lane` as a whole event turn.
    fn event_turn(&mut self, lane: &str) {
        let gen = self.sent.iter().rev().find(|s| s.lane == lane).unwrap().gen;
        self.turn(
            Some(lane),
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        self.turn(None, Turn::Completed);
    }

    fn in_lane(&self, lane: &str) -> Vec<&str> {
        self.sent
            .iter()
            .filter(|s| s.lane == lane)
            .map(|s| s.fresh.as_str())
            .collect()
    }
}

#[test]
fn a_subject_is_delivered_in_the_lane_added_for_its_prefix_and_otherwise_in_the_main_one() {
    let mut r = Rig::new();
    r.hub.add_lane(
        "deep",
        "terminal://remote/",
        true,
        BTreeMap::new(),
        surface(),
        0,
    );
    assert_eq!(r.hub.lane_of("jobs://j1"), MAIN_LANE);
    assert_eq!(r.hub.lane_of("terminal://t1"), TERM);
    assert_eq!(
        r.hub.lane_of("terminal://remote/t2"),
        "deep",
        "longest prefix"
    );
    assert_eq!(r.hub.lane_names(), [MAIN_LANE, TERM, "deep"]);
    assert!(r.hub.lane("nope").is_none());
}

#[test]
fn each_lane_runs_on_its_own_timing_and_sends_its_own_message() {
    let mut r = Rig::new();
    r.event("jobs://j1", "done");
    r.event("terminal://t1", "output");
    r.after(SEC);
    assert_eq!(r.in_lane(TERM).len(), 1, "no window: at the next look");
    assert!(
        r.in_lane(MAIN_LANE).is_empty(),
        "the main lane still batches"
    );
    assert!(r.in_lane(TERM)[0].contains("terminal://t1"));
    assert!(!r.in_lane(TERM)[0].contains("jobs://"));
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.in_lane(MAIN_LANE).len(), 1);
    assert!(!r.in_lane(MAIN_LANE)[0].contains("terminal://"));
}

#[test]
fn a_lane_has_its_own_hourly_budget() {
    let mut r = Rig::new();
    // The main lane reaches its cap.
    for k in 0..MAX_EVENT_TURNS_PER_HOUR {
        r.event(&format!("jobs://j{k}"), "done");
        r.after(WINDOW_QUIET_MS);
        r.event_turn(MAIN_LANE);
    }
    r.event("jobs://over", "done");
    r.after(WINDOW_QUIET_MS);
    assert_eq!(r.in_lane(MAIN_LANE).len(), MAX_EVENT_TURNS_PER_HOUR);
    assert_eq!(r.host.0["jobs://over"], (Status::Held, Some(Reason::Cap)));

    // The terminal lane is not held by it, and runs to its own.
    for k in 0..60 {
        r.event("terminal://t1", &format!("output-{k}"));
        r.after(SEC);
        r.event_turn(TERM);
    }
    assert_eq!(r.in_lane(TERM).len(), 60);
    r.event("terminal://t1", "one-more");
    r.after(SEC);
    assert_eq!(r.in_lane(TERM).len(), 60, "its own cap");
    assert_eq!(r.host.0["terminal://t1"], (Status::Held, Some(Reason::Cap)));
}

#[test]
fn a_lane_without_a_loop_guard_is_never_held_by_one() {
    let mut r = Rig::new();
    for k in 0..10 {
        r.event("terminal://t1", &format!("output-{k}"));
        r.after(SEC);
        let gen = r.sent.last().unwrap().gen;
        r.turn(
            Some(TERM),
            Turn::Started {
                author: Author::Event { gen },
            },
        );
        r.hub.apply(
            &mut r.host,
            vec![Signal::Caused {
                actor: A.into(),
                at_ms: None,
            }],
            r.now,
        );
        r.turn(None, Turn::Completed);
    }
    assert_eq!(r.in_lane(TERM).len(), 10);
}

#[test]
fn an_event_turn_in_one_lane_is_somebody_elses_turn_to_the_others() {
    let mut r = Rig::new();
    // The terminal lane holds a quiet-level item for the actor's next turn.
    r.hub
        .lane_mut(TERM)
        .unwrap()
        .set_actor_mode(&mut r.host, A, Level::Quiet, 0);
    r.event("terminal://t1", "output");
    r.after(HOUR_MS);
    assert!(r.in_lane(TERM).is_empty(), "quiet: never woken");

    // A main-lane message begins a turn: the terminal lane's item goes
    // behind it, and the terminal lane does not think it is in a turn of its
    // own.
    r.event("jobs://j1", "done");
    r.after(WINDOW_QUIET_MS);
    let gen = r.sent.last().unwrap().gen;
    r.busy = true;
    r.turn(
        Some(MAIN_LANE),
        Turn::Started {
            author: Author::Event { gen },
        },
    );
    assert_eq!(r.in_lane(TERM).len(), 1, "released by a turn of any author");
    assert_eq!(r.in_lane(MAIN_LANE).len(), 1);
}

#[test]
fn a_lanes_switch_is_its_own_and_a_closed_actor_is_closed_in_every_lane() {
    let mut r = Rig::new();
    r.hub.delivery_mut().set_enabled(&mut r.host, false, 0);
    r.event("jobs://j1", "done");
    r.event("terminal://t1", "output");
    r.after(WINDOW_QUIET_MS);
    assert!(r.in_lane(MAIN_LANE).is_empty(), "the main lane is off");
    assert_eq!(r.in_lane(TERM).len(), 1, "the terminal lane is not");

    r.hub.delivery_mut().set_enabled(&mut r.host, true, r.now);
    r.hub.on_registry(&mut r.host, &[], &[A.to_owned()], r.now);
    r.event("jobs://j2", "done");
    r.event("terminal://t1", "more");
    r.after(WINDOW_QUIET_MS);
    assert!(r.in_lane(MAIN_LANE).is_empty());
    assert_eq!(r.in_lane(TERM).len(), 1);
    assert_eq!(
        r.host.0["terminal://t1"],
        (Status::NotSent, Some(Reason::ActorClosed))
    );
}

#[test]
fn what_a_lane_keeps_is_its_own_and_comes_back_into_that_lane() {
    let mut r = Rig::new();
    r.busy = true;
    r.event("terminal://t1", "output");
    r.after(SEC);
    assert_eq!(r.in_lane(TERM).len(), 1, "queued, not yet written");
    assert!(
        r.hub.delivery().actors().is_empty(),
        "nothing in the main lane"
    );

    let kept = serde_json::to_string(r.hub.lane(TERM).unwrap().actors()).unwrap();
    let actors: BTreeMap<String, ActorRecord<EventItem>> = serde_json::from_str(&kept).unwrap();
    let mut hub = Hub::new(true, BTreeMap::new(), r.now);
    hub.add_lane(TERM, "terminal://", true, actors, surface(), r.now);
    let mut r2 = Rig {
        hub,
        host: Ledger::default(),
        now: r.now,
        sent: Vec::new(),
        busy: true,
        gone: false,
    };
    r2.turn(
        None,
        Turn::Started {
            author: Author::User,
        },
    );
    assert_eq!(r2.in_lane(TERM).len(), 1, "sent again after the restart");
    assert!(r2.in_lane(TERM)[0].contains("terminal://t1"));
}

#[test]
fn a_policy_changes_the_window_and_the_default_is_the_documented_one() {
    let p = Policy::default();
    assert_eq!((p.window_quiet_ms, p.window_max_ms), (30_000, 120_000));
    assert_eq!((p.max_turns_per_hour, p.chain_limit), (6, 3));
    let mut hub = Hub::new(true, BTreeMap::new(), 0);
    let slow = Policy {
        window_quiet_ms: 5 * SEC,
        window_max_ms: 5 * SEC,
        ..Policy::default()
    };
    hub.add_lane("slow", "slow://", true, BTreeMap::new(), slow, 0);
    assert_eq!(hub.lane("slow").unwrap().policy(), slow);
    let mut r = Rig {
        hub,
        host: Ledger::default(),
        now: 0,
        sent: Vec::new(),
        busy: false,
        gone: false,
    };
    r.hub.apply(
        &mut r.host,
        vec![Signal::Claim(Claim::new(A, "slow://*"))],
        0,
    );
    r.event("slow://s1", "done");
    r.after(4 * SEC);
    assert!(r.sent.is_empty());
    r.after(SEC);
    assert_eq!(r.sent.len(), 1);
}

#[test]
fn a_session_start_releases_every_lane_held_for_that_actor() {
    let mut r = Rig::new();
    r.hub.apply(
        &mut r.host,
        vec![Signal::Claim(Claim::new("actor-b", "other://*"))],
        0,
    );
    r.gone = true;
    r.event("jobs://j1", "done");
    r.event("terminal://t1", "output");
    r.event("other://o1", "done");
    r.after(WINDOW_QUIET_MS);
    let held = r.sent.len();
    assert_eq!(held, 3, "each lane tried once and came back");
    for s in ["jobs://j1", "terminal://t1", "other://o1"] {
        assert_eq!(
            r.host.0[s],
            (Status::Held, Some(Reason::SessionNotRunning)),
            "{s}"
        );
    }

    r.gone = false;
    let effects = r.hub.session_started(&mut r.host, A, r.now);
    r.run(effects);
    assert_eq!(r.in_lane(MAIN_LANE).len(), 3, "one more in the main lane");
    assert_eq!(r.in_lane(TERM).len(), 2, "and one in the terminal lane");
    assert_eq!(r.host.0["jobs://j1"], (Status::Told, None));
    assert_eq!(r.host.0["terminal://t1"], (Status::Told, None));
    assert_eq!(
        r.host.0["other://o1"],
        (Status::Held, Some(Reason::SessionNotRunning)),
        "another actor's item is untouched"
    );
}
