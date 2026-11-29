//! Jonesy's GitHub vocabulary and its pull request source.
//!
//! Whatever feeds GitHub activity into Jonesy (a webhook relay, a poll, the
//! API) should report it in the terms defined here, so every consumer sees
//! the same events: the kinds, the subjects, the fact names and the stages.
//!
//! [`Pulls`] is the smallest source built on them: it is fed pull request
//! outcomes and turns each into an event on the pull request's subject. It
//! keeps no state: outcomes are staged (`closed` is 1, `merged` is 2), so the
//! hub tells each claim an outcome once however often it is reported, and
//! never says `closed` after `merged`. When the feed knows when the pull
//! request closed, the outcome also carries an id from that time
//! ([`outcome_id`]), so any repeat is told once, staged or not.

use jonesy_core::{Event, Facts, Signal, Source};

/// [`Event::source`] of everything GitHub.
pub const SOURCE: &str = "github";

// ── kinds ────────────────────────────────────────────────────────────────────

/// A pull request was opened.
pub const PULL_OPENED: &str = "pull_request.opened";
/// A closed pull request was reopened.
pub const PULL_REOPENED: &str = "pull_request.reopened";
/// New commits were pushed to a pull request.
pub const PULL_SYNCHRONIZED: &str = "pull_request.synchronized";
/// A pull request was merged. Waking.
pub const PULL_MERGED: &str = "pull_request.merged";
/// A pull request was closed without merging. Quiet.
pub const PULL_CLOSED: &str = "pull_request.closed";
/// A review was requested from someone.
pub const REVIEW_REQUESTED: &str = "pull_request.review_requested";
/// A review request was withdrawn.
pub const REVIEW_REQUEST_REMOVED: &str = "pull_request.review_request_removed";
/// A review was submitted.
pub const REVIEW_SUBMITTED: &str = "pull_request.review_submitted";
/// A check or suite finished on a commit.
pub const CI_COMPLETED: &str = "ci.completed";

/// [`Event::stage`] of [`PULL_CLOSED`].
pub const STAGE_CLOSED: u8 = 1;
/// [`Event::stage`] of [`PULL_MERGED`].
pub const STAGE_MERGED: u8 = 2;

/// The names of the facts GitHub events carry. A fact is present only when
/// the feed knew it.
pub mod fact {
    /// `owner/name`, as GitHub spells it.
    pub const REPO: &str = "repo";
    /// The pull request's number.
    pub const NUMBER: &str = "number";
    /// The commit the event is about.
    pub const HEAD_SHA: &str = "head_sha";
    /// `open`, `closed` or `merged`.
    pub const STATE: &str = "state";
    pub const MERGED: &str = "merged";
    pub const DRAFT: &str = "draft";
    /// The pull request author's login.
    pub const AUTHOR: &str = "author";
    pub const IS_BOT: &str = "is_bot";
    /// The requested or submitting reviewer's login.
    pub const REVIEWER: &str = "reviewer";
    /// `approved`, `changes_requested` or `commented`.
    pub const REVIEW_STATE: &str = "review_state";
    /// `pending`, `success` or `failure`.
    pub const CI_STATE: &str = "ci_state";
    /// The check or suite's name.
    pub const CHECK: &str = "check";
    pub const URL: &str = "url";
}

fn safe_segment(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// The subject of pull request `number` in `owner/repo`:
/// `github://owner/repo/pull/12`. GitHub names are case-insensitive, so the
/// owner and repository are lowercased: one pull request, one subject.
pub fn pull_subject(owner: &str, repo: &str, number: u64) -> String {
    format!(
        "github://{}/{}/pull/{number}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase()
    )
}

/// The subject of commit `sha` in `owner/repo`: `github://owner/repo/commit/<sha>`.
pub fn commit_subject(owner: &str, repo: &str, sha: &str) -> String {
    format!(
        "github://{}/{}/commit/{}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase(),
        sha.to_ascii_lowercase()
    )
}

/// The subject of the repository `owner/repo` itself: `github://owner/repo`.
pub fn repo_subject(owner: &str, repo: &str) -> String {
    format!(
        "github://{}/{}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase()
    )
}

/// `owner/name` split into its two safe segments; `None` for anything else.
pub fn split_repo(full: &str) -> Option<(&str, &str)> {
    let (owner, name) = full.split_once('/')?;
    (safe_segment(owner) && safe_segment(name)).then_some((owner, name))
}

/// The subject of the pull request at `url`
/// (`https://github.com/owner/repo/pull/12`, with nothing after the number
/// but an optional `/`, query or fragment). `None` for anything else.
pub fn pull_subject_from_url(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://github.com/")?;
    let rest = rest.split(['?', '#']).next()?;
    let mut parts = rest.trim_end_matches('/').split('/');
    let (owner, repo, pull, number) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || pull != "pull" || !safe_segment(owner) || !safe_segment(repo) {
        return None;
    }
    let number: u64 = number.parse().ok().filter(|n| *n > 0)?;
    Some(pull_subject(owner, repo, number))
}

/// A pull request reached an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PullOutcome<'a> {
    /// The pull request's subject (see [`pull_subject`]).
    pub subject: &'a str,
    /// Merged (`true`) or closed without merging (`false`).
    pub merged: bool,
    /// When GitHub says the pull request closed, as it writes it
    /// (`2026-01-26T19:01:12Z`); every feed (webhook, poll, API) sees the same
    /// value, so it names the outcome whichever feed reports it.
    pub closed_at: Option<&'a str>,
}

/// The [`Event::id`] of a pull request outcome: unique with source `github`
/// across all repositories, because the subject is in it. Any feed reporting
/// the same outcome in GitHub vocabulary can give it the same id.
pub fn outcome_id(subject: &str, merged: bool, closed_at: &str) -> String {
    let state = if merged { "merged" } else { "closed" };
    format!("{subject}#{state}@{closed_at}")
}

/// The pull request source.
#[derive(Debug, Clone, Copy, Default)]
pub struct Pulls;

impl Source for Pulls {
    type Input<'a> = PullOutcome<'a>;

    fn id(&self) -> &str {
        SOURCE
    }

    fn ingest(&mut self, outcome: PullOutcome<'_>, now: i64) -> Vec<Signal> {
        let (kind, state, stage) = if outcome.merged {
            (PULL_MERGED, "merged", STAGE_MERGED)
        } else {
            (PULL_CLOSED, "closed", STAGE_CLOSED)
        };
        let mut facts = Facts::new();
        facts.insert("state".to_owned(), state.into());
        vec![Signal::Event(Event {
            source: SOURCE.to_owned(),
            id: outcome
                .closed_at
                .map(|at| outcome_id(outcome.subject, outcome.merged, at)),
            kind: kind.to_owned(),
            subject: outcome.subject.to_owned(),
            time_ms: now,
            facts,
            content: None,
            waking: outcome.merged,
            stage: Some(stage),
            append: false,
        })]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pull_request_url_gives_its_subject() {
        assert_eq!(
            pull_subject_from_url("https://github.com/acme/repo/pull/9").as_deref(),
            Some("github://acme/repo/pull/9")
        );
        assert_eq!(
            pull_subject_from_url("https://github.com/acme/repo.rs/pull/9/?x=1#top").as_deref(),
            Some("github://acme/repo.rs/pull/9")
        );
    }

    #[test]
    fn one_pull_request_has_one_subject_however_its_owner_is_capitalised() {
        assert_eq!(pull_subject("Acme", "Repo", 9), "github://acme/repo/pull/9");
        assert_eq!(
            pull_subject_from_url("https://github.com/ACME/repo/pull/9").as_deref(),
            Some("github://acme/repo/pull/9")
        );
        assert_eq!(
            commit_subject("Acme", "Repo", "ABC123"),
            "github://acme/repo/commit/abc123"
        );
        assert!(pull_subject("acme", "repo", 9).starts_with(&repo_subject("Acme", "REPO")));
        assert_eq!(split_repo("Acme/Repo"), Some(("Acme", "Repo")));
        assert_eq!(split_repo("acme"), None);
        assert_eq!(split_repo("acme/re po"), None);
    }

    #[test]
    fn anything_else_is_not_a_pull_request() {
        for url in [
            "http://github.com/acme/repo/pull/9",
            "https://example.com/acme/repo/pull/9",
            "https://github.com/acme/repo/issues/9",
            "https://github.com/acme/repo/pull/0",
            "https://github.com/acme/repo/pull/nine",
            "https://github.com/acme/repo/pull/9/files",
            "https://github.com/acme/../pull/9",
            "https://github.com/ac me/repo/pull/9",
            "https://github.com/acme/repo/pull",
        ] {
            assert_eq!(pull_subject_from_url(url), None, "{url}");
        }
    }

    #[test]
    fn a_merge_is_a_waking_event_at_the_last_stage_and_a_close_a_quiet_one_before_it() {
        let subject = pull_subject("acme", "repo", 9);
        let merged = Pulls.ingest(
            PullOutcome {
                subject: &subject,
                merged: true,
                closed_at: None,
            },
            7,
        );
        let [Signal::Event(e)] = merged.as_slice() else {
            panic!("one event");
        };
        assert_eq!((e.source.as_str(), e.kind.as_str()), (SOURCE, PULL_MERGED));
        assert_eq!((e.subject.as_str(), e.time_ms), (subject.as_str(), 7));
        assert!(e.waking);
        assert_eq!(e.stage, Some(STAGE_MERGED));

        let closed = Pulls.ingest(
            PullOutcome {
                subject: &subject,
                merged: false,
                closed_at: None,
            },
            8,
        );
        let [Signal::Event(e)] = closed.as_slice() else {
            panic!("one event");
        };
        assert_eq!(e.kind, PULL_CLOSED);
        assert!(!e.waking);
        assert!(e.stage < Some(STAGE_MERGED));
    }

    #[test]
    fn an_outcome_with_its_closing_time_carries_the_id_any_feed_would_give_it() {
        let subject = pull_subject("acme", "repo", 9);
        let at = "2026-01-26T19:01:12Z";
        let id_of = |subject: &str, merged: bool| {
            let signals = Pulls.ingest(
                PullOutcome {
                    subject,
                    merged,
                    closed_at: Some(at),
                },
                1,
            );
            let [Signal::Event(e)] = signals.as_slice() else {
                panic!("one event");
            };
            e.id.clone()
        };
        let merged = id_of(&subject, true);
        assert_eq!(merged, Some(outcome_id(&subject, true, at)));
        assert_eq!(merged, id_of(&subject, true));
        assert_ne!(merged, id_of(&subject, false));
        assert_ne!(merged, id_of(&pull_subject("acme", "repo", 10), true));
    }

    #[test]
    fn an_outcome_without_its_closing_time_has_no_id() {
        let subject = pull_subject("acme", "repo", 9);
        let signals = Pulls.ingest(
            PullOutcome {
                subject: &subject,
                merged: true,
                closed_at: None,
            },
            1,
        );
        let [Signal::Event(e)] = signals.as_slice() else {
            panic!("one event");
        };
        assert_eq!(e.id, None);
    }
}
