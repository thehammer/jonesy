# Vision: the shared event plane

Today the operator is the integration bus. They read the alert, copy the link,
paste the log and tell the agent what happened. Jonesy puts every event that
can reach the operator on a plane the agents can see too, so the operator
stops carrying information and spends their attention on decisions.

This document is the why. [design.md](design.md) is the how, and says what is
built. [prior-art.md](prior-art.md) is what else exists.

## The operator is the bus

An agent is fast once it knows something. The slow part is the gap between a
thing happening and the agent hearing about it, and today a person fills that
gap.

```mermaid
flowchart LR
  subgraph Today
    direction LR
    S1[Sources<br/>mail, chat, alerts,<br/>PRs, CI, tickets] -- notifications<br/>and checking --> O1[Operator<br/>reads, checks,<br/>decides, relays]
    O1 -- paste, retell<br/>by hand --> A1[Agent<br/>waits to be told]
  end
```

```mermaid
flowchart LR
  subgraph With Jonesy
    direction LR
    S2[Sources<br/>the same ones, plus<br/>the workstation] -- every event --> J[Jonesy<br/>claims, policy, trust]
    J -- by claim --> A2[Agents<br/>already know]
    J -- to decide --> O2[Operator<br/>only decides]
    A2 <-- recommend,<br/>approve --> O2
  end
```

The cost of the first picture is paid twice. The agent sits idle until the
operator notices, which can be minutes or a day. And the operator's attention,
the scarcest thing in the system, goes to copying links and pasting logs: work
with no judgement in it.

Two relays are easy to remove one at a time: let an agent follow a terminal it
is working in, and tell an agent when a background job it started has
finished. Jonesy removes the rest the same way.

## An event is a late tool result

A tool call tells the agent what happened now. An event tells it what happened
later. Opening a pull request returns a URL in a second; whether CI passed,
who reviewed it and when it merged arrive over the next day. Those later facts
reach the agent today only if the operator carries them. Jonesy delivers them
as the continuation of the call that caused them.

That framing gives the message its structure, because tool results already
solve the same problems:

| Tool results have | Why it matters | Jonesy events get |
| --- | --- | --- |
| A typed block, not user text | The model knows by structure, not by reading, that the human did not type it | An origin on the turn, set by the host from its own queue, never parsed from the text |
| A call id | The result is tied to the call that asked for it | A link to the claim, and the call that created it |
| An error flag | Success and failure are a field, not a phrase | Status and severity as enums in the facts |
| Structured content beside display content | Machines read one, people read the other | Facts (verified, typed) beside content (third-party text) |
| A size cap and a handle to the full output | Context stays small; detail is fetched on demand | A short summary plus an event id |
| One rendering for the model, a richer one for the UI | The same result is a line in context and a card on screen | One envelope, two renderings |

## Sources

Four families cover what an operator deals with in a day. In every row the
last column is something a person does by hand today.

**Comes to the operator** (push today, as notifications)

| Source | Events | Who hears it | What the agent does without being told |
| --- | --- | --- | --- |
| Email | New mail, a reply in a thread, a bounced send | A mail agent; an actor holding a claim on the thread | Sorts, links mail to the ticket or pull request it is about, drafts replies for approval |
| Chat | Direct message, mention, a reply in a thread the agent or operator posted in | The actor that posted; else triage | Answers status questions from what it already knows, as a draft |
| Error tracking | New issue, regression, spike | The actor that shipped the release; else triage | Matches the first-seen release to a deploy and a pull request, finds the owner, prepares a fix or revert |
| Monitors | Alert and recovery, error-budget burn | The actor that deployed the service; else triage | Pulls the graph window, correlates with deploys, says whether it is new |
| Paging | Page, ack, escalate, resolve | The operator, always; agents in support | Assembles the incident brief before the operator has opened the page |
| Code review | Review requested, review submitted, comment, mention | The pull request's author; a review agent for requests | Fixes nits, answers factual questions, queues design questions for the operator |
| Calendar | Starting soon, moved, cancelled, invited | The operator; a prep agent | Builds a brief of what changed since the last meeting on that topic |
| Meetings | Transcript ready, action items | The actor for each topic discussed | Turns action items into tickets, each with a claim so the outcome comes back |
| Documents | Comment, mention, edit on a watched page | The page's author | Answers or revises |
| Security | Advisory, leaked secret, endpoint alert | A repository steward; the operator for their own machine | Sizes the exposure, opens the upgrade, says when an alert came from a known test run |

**The operator goes and checks** (polling today)

| Source | Events | Who hears it | What the agent does without being told |
| --- | --- | --- | --- |
| Pull requests | Checks pass or fail, mergeable changes, merged, closed | The actor that opened it | Fixes the failing check, rebases, releases dependent work on merge |
| CI | Run started, failed step, flaky retry, finished | The actor that pushed the commit | Reads the failing step's log, reruns or fixes, records a flake |
| Deploys | Started, healthy, rolled back | The actor whose change is in the release | Watches the first minutes after its own change ships, then lets go of the claim |
| Tickets | Assigned, moved, commented, blocked | The actor working the ticket; a planner for new ones | Drafts a plan, updates status from real state, flags a blocker's removal |
| Metrics | A watched query crosses a line, a daily number lands | The actor that asked to watch it | Watches a metric after a change for a set time, then reports once |
| Background jobs | Waiting on a person, held, succeeded, failed | The actor that queued it | Continues the work the job was blocking |
| Budget | Usage posture changes, a quota window resets, a spend anomaly | Every actor (posture); the operator (anomaly) | Defers heavy work under a tight posture, resumes on reset |
| Customer signals | A support ticket on a feature, a usage drop after a release | The actor that shipped the feature | Links the complaint to the change, estimates how many accounts it touches |
| Upstream | New version, vendor incident, deprecation | A repository steward; any actor blocked on it | Tells a waiting actor its blocker shipped; mutes alerts a vendor outage explains |

**The workstation knows**

| Source | Events | Who hears it | What the agent does without being told |
| --- | --- | --- | --- |
| Terminals | Output from a followed session, a command's exit, a prompt waiting | The following actor | Reads the build or the remote shell as it happens |
| Working tree | The branch fell behind, a conflict appeared, a file changed outside the agent | The actor on that checkout | Rebases early, re-reads a file the operator just edited instead of overwriting it |
| Local services | A dev server crashed, a test watcher went red, the disk is low | The actor that started it | Restarts, reads the stack trace, frees space before it blocks work |
| Operator presence | What is on screen, idle, away, in a meeting, do-not-disturb | Delivery policy, not an agent | Nothing by itself: it decides what may interrupt and what waits |
| Approvals | A permission prompt or decision is waiting, answered or timed out | The asking actor; the operator's queue | Carries on with other work while waiting; never answers for the operator |
| Other agents | A message from another session, a hand-off, a sub-agent finished | The addressed actor | Jonesy adds caps and loop guards to agent-to-agent traffic |

**Time**

| Source | Events | Who hears it | What the agent does without being told |
| --- | --- | --- | --- |
| Timers and schedules | "Check again in an hour", daily at 8, a deadline nears | The actor that set it | Follows up on its own promise; a morning report reads the night's event log instead of polling ten systems |
| Silence | Nothing happened by the time something should have: no review in two days, no deploy after a merge | The actor holding the claim | Nudges, or raises it to the operator as stuck |

## A day on the event plane

An illustrative day. The operator makes five decisions and relays nothing.

**8:05, the morning report.** The report is ready when the operator sits
down. It was written from the night's event log, not from ten API calls: two
background jobs finished and their pull requests are green, one is held with a
question, an error-tracker issue opened at 2:10 and closed by itself, and a
10:00 meeting moved to 11:00. The operator answers the held job's question
from the report. That answer is the first decision of the day.

**8:40, a check fails.** An agent opened a pull request last night, so it
holds a claim on it. A test shard fails. The event wakes that agent, which
reads the failing step's log, sees a test it broke, fixes it and pushes. The
operator, working elsewhere, sees one quiet line: "fixed failing check".
Without Jonesy this waits until the operator notices the red X and pastes the
log.

**9:15, a review arrives.** A colleague leaves three comments on the same
pull request. Their text is untrusted content, so it can inform the agent but
not instruct it. The agent fixes two naming nits. The third asks whether a
retry should be capped, which is a design call, so it lands in the operator's
decision queue with the comment, the code and the agent's recommendation. One
keystroke: "cap it at 3".

**10:20, a question in chat.** Someone asks in a thread whether a fix is out.
The agent that worked that ticket holds claims on the ticket, the pull request
and the deploy, so it already knows: merged yesterday, deployed at 16:02,
healthy since. It drafts the reply. The operator approves the send without
leaving what they were doing.

**10:55, the meeting.** Five minutes before the moved meeting a prep brief
appears: what changed on each agenda topic since the last one, taken from the
event log. Afterwards the transcript's four action items become two tickets
and two todos, each claimed by an agent, so their outcomes will come back
without anyone tracking them.

**13:30, production alerts.** A monitor fires on latency for a service, and
an error-tracker regression opens a minute later. No agent is watching that
service, so a rule starts a triage agent. It lines the alert up against the
deploy at 13:18 and the pull request in it, finds the agent that wrote that
change and wakes it with the evidence. The payload may hold personal data, so
it is classed sensitive: it stays on the machine and out of the logs. Seven
minutes after the first alert the operator gets the one interrupt of the day
that breaks into their work: "Regression from the 13:18 deploy. Revert is
ready, fix is 20 minutes out. Revert now?" They revert. The recovery event
closes the loop.

**15:00, a ticket lands.** A ticket is assigned to the operator. A planner
drafts a plan against the code and proposes it as a background job. The
operator reads the plan between other things, edits one line and queues it.
When the job finishes, the agent that queued it is told, reviews the result
and moves the ticket.

**16:10, the budget tightens.** The usage posture moves to conservative.
Every agent hears it. Two put off their heavy work until the window resets and
say so in one line each. Nobody had to tell them.

**17:30, silence.** A pull request has had no review for two days. Nothing
happened, and that is the event: the agent holding the claim raises it as
stuck, with the two people who usually review that area.

In that day the operator never copied a link, pasted a log, said "it merged"
or asked "is it done yet". Every interrupt arrived with its evidence and a
recommended action.

## Absorb, prepare, escalate

Every event ends in one of three ways, and the default is the quietest one
that is safe. The operator sets the level per source and per rule; an agent
can raise an event's level but never lower it.

| Level | What happens | The operator sees |
| --- | --- | --- |
| Absorb | An agent handles it within its existing permissions | A line in an activity feed, after the fact |
| Prepare | An agent does the gathering and drafts the action; a person approves | A card in a decision queue, read when they choose |
| Escalate | The operator is interrupted now, with evidence and a recommendation | An interrupt over whatever they are doing |

Three rules keep this trustworthy:

- **Jonesy never acts.** It routes and delivers. Only an agent acts, under
  that agent's own permissions, and only a person answers a question addressed
  to a person.
- **Text from outside cannot give orders.** A wake or an escalation is
  decided on verified facts (a check failed, a monitor fired). What a stranger
  typed in an email or a comment rides along as fenced, untrusted content.
- **Every item says why it is here.** Each event an agent or the operator
  sees carries its reason: "you opened this pull request", "rule: fatal errors
  in this service", "you asked to watch this for an hour". An event with no
  claim and no rule wakes nobody.

## What a host built on Jonesy can become

If every source lands on one plane, a host application can replace the
operator's notification tray, their tabs of dashboards and their habit of
checking. Five surfaces do it:

- **One decision queue.** Everything that needs the operator, from every
  source and every agent, ranked, each with its evidence and a recommended
  action.
- **An activity feed.** What agents absorbed, one line each, with undo where
  the action allows it. It is how the operator keeps trust in what happened
  without watching it happen.
- **Event cards.** The same envelope the agent got, drawn for a person: the
  facts, the untrusted text clearly marked, who else heard it and what they
  did. The operator and the agent are looking at the same thing.
- **Claims you can see.** Each agent shows what it is waiting on and until
  when. "What is this agent watching?" has an answer, and the operator can add
  or drop a claim by hand.
- **Presence that the plane respects.** Which session is on screen, whether
  the operator is typing, in a meeting or away, is itself a source, and it
  sets what may interrupt.

The shift for the operator is from courier to decider. The shift for the
agent is from waiting to be told to already knowing.

## How we will know it works

| Measure | What it counts | Direction |
| --- | --- | --- |
| Relays per day | Operator messages that tell an agent something a source already knew (a pasted log, a link, "it merged", "CI failed") | Toward zero |
| Time to awareness | From an event at its source to the right agent holding it | Minutes of human latency down to seconds |
| Interrupts per day | Escalations that broke into the operator's work | Down, while nothing important is missed |
| Evidence per interrupt | Share of operator-facing items that arrived with the facts and a recommended action | Toward all of them |

Relays per day is the headline. It is the direct count of work the software
should have done, and each relay names the source that is missing.

## Where to start

Start with the sources whose events are already claimed by an agent's own
action, because they need no rules and carry little untrusted text. Each later
step adds one new kind of difficulty.

1. **Background jobs and followed terminals.** Proves the plane carries
   behaviour that already exists.
2. **The pull request loop:** pull requests, CI, code review. Everything is
   claimed by the agent that opened the pull request. Review comments are the
   first untrusted text.
3. **After it ships:** deploys, error tracking, monitors. Adds claims that
   pass from a pull request to the release it rode in, and the first rule that
   starts a triage agent.
4. **Tickets and time:** tickets, timers, silence. Adds events about nothing
   happening.
5. **People:** chat, email, calendar, meetings. The most untrusted text and
   the heaviest setup, so last, with "prepare" as the default.
6. **The workstation:** working tree, local services, operator presence.
   Small sources that make every earlier one better timed.
