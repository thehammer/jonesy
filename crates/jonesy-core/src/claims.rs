//! Claims: which actor hears about which subject.
//!
//! A claim says "this actor cares about this subject". It is usually made by
//! the actor's own action (it opened the pull request, it queued the job), and
//! it is what routes an event: an event goes to every actor holding a claim
//! that matches its subject, and to nobody else.
//!
//! Claims here are kept in memory. A source asserts the claims it knows about
//! again whenever it looks (asserting is idempotent), so they are rebuilt
//! after a restart.

use serde::{Deserialize, Serialize};

use crate::delivery::Level;
use crate::event::Facts;

/// "Tell it as a change of that other subject": see [`Claim::about`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct About {
    /// The subject the actor is told about.
    pub subject: String,
    /// What a message says about that subject now.
    #[serde(default)]
    pub facts: Facts,
}

/// One actor's interest in one subject.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Claim {
    pub actor: String,
    /// The subject claimed. A trailing `*` claims every subject that starts
    /// with what precedes it (`github://owner/repo/pull/*`).
    pub subject: String,
    /// How this claim's events are delivered; it only ever lowers what the
    /// actor's own switch allows. `None` is the default (wake).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<Level>,
    /// The actor follows this subject because of another one (the pull
    /// request a job opened): its events are told as changes of that other
    /// subject, in the same element, with these facts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub about: Option<About>,
    /// The highest [`crate::event::Event::stage`] this claim has heard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heard: Option<u8>,
}

impl Claim {
    /// A plain claim: `actor` hears about `subject`.
    pub fn new(actor: impl Into<String>, subject: impl Into<String>) -> Self {
        Self {
            actor: actor.into(),
            subject: subject.into(),
            level: None,
            about: None,
            heard: None,
        }
    }

    /// Does this claim cover `subject`?
    pub fn matches(&self, subject: &str) -> bool {
        match self.subject.strip_suffix('*') {
            Some(prefix) => subject.starts_with(prefix),
            None => self.subject == subject,
        }
    }

    fn about_subject(&self) -> Option<&str> {
        self.about.as_ref().map(|a| a.subject.as_str())
    }

    /// The same claim as `other`: actor, subject and what it is about.
    fn same(&self, other: &Claim) -> bool {
        self.actor == other.actor
            && self.subject == other.subject
            && self.about_subject() == other.about_subject()
    }
}

/// Every claim held.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Claims {
    claims: Vec<Claim>,
}

impl Claims {
    /// Make `claim`, or bring the one already held up to date (its level and
    /// facts; what it has heard is never lowered). Returns whether it is new.
    pub fn assert(&mut self, claim: Claim) -> bool {
        match self.claims.iter_mut().find(|c| c.same(&claim)) {
            Some(held) => {
                held.level = claim.level;
                held.about = claim.about;
                held.heard = held.heard.max(claim.heard);
                false
            }
            None => {
                self.claims.push(claim);
                true
            }
        }
    }

    /// Drop `actor`'s claim on `subject` (the one about `about`, when given;
    /// every one otherwise). Returns how many went.
    pub fn release(&mut self, actor: &str, subject: &str, about: Option<&str>) -> usize {
        let before = self.claims.len();
        self.claims.retain(|c| {
            !(c.actor == actor
                && c.subject == subject
                && (about.is_none() || c.about_subject() == about))
        });
        before - self.claims.len()
    }

    /// Drop every claim on `subject` and every claim about it, whoever holds
    /// it (the subject is gone). Returns how many went.
    pub fn forget(&mut self, subject: &str) -> usize {
        let before = self.claims.len();
        self.claims
            .retain(|c| c.subject != subject && c.about_subject() != Some(subject));
        before - self.claims.len()
    }

    /// The claims that cover `subject`.
    pub fn matching<'a>(&'a self, subject: &'a str) -> impl Iterator<Item = &'a Claim> {
        self.claims.iter().filter(move |c| c.matches(subject))
    }

    pub(crate) fn matching_mut<'a>(
        &'a mut self,
        subject: &'a str,
    ) -> impl Iterator<Item = &'a mut Claim> {
        self.claims.iter_mut().filter(move |c| c.matches(subject))
    }

    /// Every claim.
    pub fn iter(&self) -> impl Iterator<Item = &Claim> {
        self.claims.iter()
    }

    pub fn len(&self) -> usize {
        self.claims.len()
    }

    pub fn is_empty(&self) -> bool {
        self.claims.is_empty()
    }
}
