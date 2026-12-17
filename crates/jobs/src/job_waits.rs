//! What a job under way waits for, as one kind and its facts (docs/api.md, 「assignments and jobs」 and
//! 「item states」). The readings that tell a wait apart — the hold written on a job's row, the resting mark,
//! the question a call was seen standing on — are gathered here into the one answer every read of a job and every
//! read of where an item stands gives, so a job's read, an item's place and the screen that shows them cannot say
//! different things about what one job stands on.
//!
//! The answer is never a sentence. A hold's `heldFor` stays what it always was, the line the job's log and its
//! orderer's notice carry, and the kind and the facts are written beside it by the reader that opened the hold,
//! each naming its own wait. Each kind's value stands under the key that names the thing it names, as an item's
//! wait parts do, and nothing beside it: a seat names the agent or the role behind it, a checkout names the
//! repository, a card names its service. The resting mark is read of agency's watches, so a wait held of a place
//! standing on a node, or of a mark no watch of agency's names, is told as holding no facts rather than as holding
//! no wait.

use std::collections::BTreeMap;

use bmo_agency_client::RunWait;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use store::all;

use crate::agency;
use agency_server::job_hold::ANSWER;
use agency_server::job_hold::BACKGROUND_WORK;
use agency_server::job_hold::CARD;
use agency_server::job_hold::CHECKOUT;
use agency_server::job_hold::COMMAND;
use agency_server::job_hold::KINDS;
use agency_server::job_hold::REVIEW;
use agency_server::job_hold::SEAT;

/// What a hold on a row says, read back off it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
  pub kind: String,
  pub of: Option<String>,
  pub since: Option<i64>,
}

/// One thing a job's send or its round stands on, as the record of the program that made it says: what was run,
/// the words its program gave it for what it is, how far it has come and when it last wrote anything. The last
/// three are told where the run says them and null where it says nothing: a runner that prints no counts is no
/// run with nothing failing, and a command whose log this machine cannot see is no command that has written
/// nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Wait {
  pub id: Option<String>,
  pub kind: String,
  pub description: Option<String>,
  pub command: Option<String>,
  pub since: i64,
  pub wrote_at: Option<i64>,
  pub passed: Option<i64>,
  pub failed: Option<i64>,
}

impl Wait {
  fn carried(&self) -> Value {
    json!({
      "id": self.id,
      "kind": self.kind,
      "description": self.description,
      "command": self.command,
      "since": self.since,
      "lastWroteAt": self.wrote_at,
      "passed": self.passed,
      "failed": self.failed,
    })
  }
}

/// What a job under way waits on: its kind, from when it has stood there, and the facts of that kind.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Waiting {
  pub kind: &'static str,
  pub since: Option<i64>,
  /// Whether its round rests on work its program left in its own background (`true`) or its send holds the
  /// commands open itself (`false`). Told for the two kinds resting holds, and null for the rest.
  pub resting: Option<bool>,
  /// The agent, or the role where none was named, whose seat holds a `seat` wait.
  pub seat: Option<String>,
  /// The queue whose seat of that role a `seat` wait waits for; null where it waits for a named agent.
  pub place: Option<String>,
  /// The repository whose checkout holds a `checkout` wait.
  pub checkout: Option<String>,
  /// The card service a `card` wait waits on.
  pub service: Option<String>,
  /// The question an `answer` wait waits on.
  pub question: Option<i64>,
  /// Whether the job gave its checkout up while that question or that review waits.
  pub parked: Option<bool>,
  /// The check a `review` wait stands at: the report is before its orderer for it.
  pub check: Option<String>,
  /// The supervisor that ordered the item, whose word a `review` wait at a check waits for.
  pub orderer: Option<String>,
  /// The send a `review` wait with no check owes of its own: `close` or `live`.
  pub owes: Option<String>,
  /// What it stands on, item by item; empty where the kind names no items, or where none of them could be read.
  pub waits: Vec<Wait>,
}

impl Waiting {
  /// The answer as a read carries it: every key present, each null where the kind names nothing beside it, so a
  /// consumer reads one shape of every wait. Each wait sets its kind's value under the key that names it and
  /// under no other, as an item's wait parts do.
  pub fn carried(&self) -> Value {
    json!({
      "for": self.kind,
      "since": self.since,
      "resting": self.resting,
      "seat": self.seat,
      "place": self.place,
      "checkout": self.checkout,
      "service": self.service,
      "question": self.question,
      "parked": self.parked,
      "check": self.check,
      "orderer": self.orderer,
      "owes": self.owes,
      "waits": self.waits.iter().map(Wait::carried).collect::<Vec<_>>(),
    })
  }
}

/// What one reading holds of a job under way before its wait is judged: the row's own marks, and the run and the
/// agent whose place this server reads its background work in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Job {
  pub state: String,
  pub run: Option<String>,
  pub agent: Option<String>,
  /// The queue whose seats the job's stages take, as its stage seats keep it.
  pub place: Option<String>,
  pub held: Option<Held>,
  /// Whether the job gave its checkout up while the owner's question waits, and that question.
  pub parked: bool,
  pub question: Option<i64>,
  /// What the review under way stands at: the check its report is before its orderer for, the send it owes of
  /// its own (`close` or `live`), the send it asked for that is going out, the supervisor that ordered the item,
  /// and the moment the present review wait began.
  pub check: Option<String>,
  pub owes: Option<String>,
  pub step: Option<String>,
  pub orderer: Option<String>,
  pub review_since: Option<i64>,
  /// What agency's watches read its run's send waiting on; none where they read nothing of it.
  pub run_wait: Option<RunWait>,
}

/// Where the job `job` stands waiting, and on what; none where nothing holds it back. A job whose send goes out on
/// the model, one under review with nothing owed it, and one whose commands are all younger than the span a
/// command must stand for before it is called a wait all answer none. Where more than one wait stands, the answer
/// is the one that holds its send back most: a hold written before a send goes out, then the answer a person
/// owes, then a review's own wait, then resting.
pub fn read(job: &Job) -> Option<Waiting> {
  if let Some(held) = &job.held {
    return held_wait(job, held);
  }

  if let Some(answer) = answer_wait(job) {
    return Some(answer);
  }

  if let Some(review) = review_wait(job) {
    return Some(review);
  }

  let wait = job.run_wait.as_ref()?;

  if wait.parked {
    let waits = rests(wait);
    // A round whose record names no command it rests on (a subagent, a workflow) still began resting at a
    // moment, the one agency first read it resting.
    let since = waits.iter().map(|wait| wait.since).min().or(wait.resting_since);

    return Some(Waiting {
      kind: BACKGROUND_WORK,
      since,
      resting: Some(true),
      waits,
      ..Waiting::default()
    });
  }

  if wait.in_command { command_wait(wait) } else { None }
}

/// A hold's wait: its kind, from when it began, and the one thing it names under the key of its kind. A hold whose
/// kind the answer has no code for answers no wait, as an unknown place code says no state.
fn held_wait(job: &Job, held: &Held) -> Option<Waiting> {
  let kind = KINDS.into_iter().find(|kind| *kind == held.kind)?;
  let named = held.of.clone();
  let mut waiting = Waiting {
    kind,
    since: held.since,
    ..Waiting::default()
  };

  match kind {
    // A hold naming anything but the job's own agent names the role a seat of its queue is waited for.
    SEAT => {
      waiting.place = job.place.clone().filter(|_| named != job.agent);
      waiting.seat = named;
    }
    CHECKOUT => waiting.checkout = named,
    CARD => waiting.service = named,
    _ => {}
  }

  Some(waiting)
}

/// A wait on an answer: the question the owner's word is owed to, read off the row where a job stands under
/// review with one out, whether or not it gave its checkout up for it, and off the call clock where a send's own
/// command is seen standing there. The clock reads its questions of the job service, so a question the clock never
/// reached is no answer this tells; the moment it tells is where agency first read the call waiting there.
fn answer_wait(job: &Job) -> Option<Waiting> {
  if let Some(question) = job.question.filter(|_| job.state == "reviewing") {
    return Some(Waiting {
      kind: ANSWER,
      since: job.review_since,
      question: Some(question),
      parked: Some(job.parked),
      ..Waiting::default()
    });
  }

  if job.state != "running" {
    return None;
  }

  let answer = job.run_wait.as_ref()?.answer?;

  Some(Waiting {
    kind: ANSWER,
    since: Some(answer.since),
    question: Some(answer.question),
    parked: Some(false),
    ..Waiting::default()
  })
}

/// The wait of a review that stands before its orderer or owes a send of its own: a report at its check, or the
/// close's send or the live system's stage the review has yet to hand over. A review with a send going out, or
/// with nothing owed it, waits on nothing of its own.
fn review_wait(job: &Job) -> Option<Waiting> {
  if job.state != "reviewing" || job.step.is_some() {
    return None;
  }

  let owes = job.owes.clone().filter(|send| matches!(send.as_str(), "close" | "live"));

  if job.check.is_none() && owes.is_none() {
    return None;
  }

  Some(Waiting {
    kind: REVIEW,
    since: job.review_since,
    parked: Some(job.parked),
    orderer: job.orderer.clone().filter(|name| !name.is_empty()),
    check: job.check.clone(),
    owes: owes.filter(|_| job.check.is_none()),
    ..Waiting::default()
  })
}

/// What a resting send rests on, out of the shell commands the rest's own watch read off its record: each one by
/// the task its program named it, beside what that watch last read of its log. A command whose log the watch has
/// not read yet stands here with its own words and no counts.
fn rests(wait: &RunWait) -> Vec<Wait> {
  wait
    .rests
    .iter()
    .map(|task| {
      let read = wait.logs.get(&task.task);

      Wait {
        id: Some(task.task.clone()),
        kind: "shell".to_owned(),
        description: task.description.clone().filter(|said| !said.trim().is_empty()),
        command: Some(task.command.clone()),
        since: task.at,
        wrote_at: read.map(|log| log.wrote_at),
        passed: read.and_then(|log| log.passed),
        failed: read.and_then(|log| log.failed),
      }
    })
    .collect()
}

/// A run standing in shell commands: the oldest of them is where the wait began, and one younger than the span
/// a command must stand for before it is called a wait is a step of the work going on and is told as no wait at
/// all. A mark whose commands agency cannot name answers no wait either, since its span cannot be counted.
fn command_wait(wait: &RunWait) -> Option<Waiting> {
  let command = wait.command_run.as_ref()?;
  let span = policy::resting::RESTING.command_wait_seconds as i64 * 1000;

  if agency_server::now_ms() - command.since < span {
    return None;
  }

  let waits: Vec<Wait> = command
    .commands
    .iter()
    .map(|command| Wait {
      kind: "shell".to_owned(),
      description: command.description.clone(),
      command: Some(command.command.clone()),
      since: command.at,
      ..Wait::default()
    })
    .collect();

  Some(Waiting {
    kind: COMMAND,
    since: Some(command.since),
    resting: Some(false),
    waits,
    ..Waiting::default()
  })
}

/// The marks of every job named, as the wait's reading wants them. A read that failed answers none, which leaves
/// every one of them saying nothing of its wait rather than standing as waiting on nothing.
pub async fn marks(db: &DatabaseConnection, ids: &[i64]) -> Option<BTreeMap<i64, Job>> {
  if ids.is_empty() {
    return Some(BTreeMap::new());
  }

  let asked = ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");

  let rows = match all(
    db,
    r#"SELECT "id", "state", "run_name", "item_agent", "stage_seats"::jsonb ->> 'place' AS "place", "held_kind", "held_of", "wait_since",
              "review_parked", "review_question", "review_check", "review_waits", "review_step", "review_since",
              COALESCE(NULLIF("ordered_by", ''), "holder_name") AS "orderer"
       FROM "jobs" WHERE "id" IN (SELECT jsonb_array_elements($1::jsonb)::bigint)"#,
    vec![format!("[{asked}]").into()],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("the waits of {} jobs were not read: {why}", ids.len());
      return None;
    }
  };

  let run_waits = agency::waits_told().await;

  Some(
    rows
      .iter()
      .filter_map(|row| {
        let kind: Option<String> = row.try_get("", "held_kind").ok().flatten();
        let held = kind.map(|kind| Held {
          kind,
          of: row.try_get("", "held_of").ok().flatten(),
          since: row.try_get("", "wait_since").ok().flatten(),
        });

        let run: Option<String> = row.try_get("", "run_name").ok().flatten();

        Some((
          row.try_get::<i64>("", "id").ok()?,
          Job {
            state: row.try_get("", "state").ok()?,
            run_wait: run.as_deref().and_then(|run| run_waits.run(run)).cloned(),
            run,
            agent: row.try_get("", "item_agent").ok().flatten(),
            place: row.try_get("", "place").ok().flatten(),
            held,
            parked: row.try_get("", "review_parked").ok().unwrap_or(false),
            question: row.try_get("", "review_question").ok().flatten(),
            check: row.try_get("", "review_check").ok().flatten(),
            owes: row.try_get("", "review_waits").ok().flatten(),
            step: row.try_get("", "review_step").ok().flatten(),
            orderer: row.try_get("", "orderer").ok().flatten(),
            review_since: row.try_get("", "review_since").ok().flatten(),
          },
        ))
      })
      .collect(),
  )
}

/// What each of `members` waits on, filled in as `jobWaiting` beside the `heldFor` sentence it has always
/// carried: null where the job waits on nothing, or where its row was not read at all. The marks come from
/// [`marks`], one query for the whole page.
pub fn carry(marks: &BTreeMap<i64, Job>, members: &mut [Value]) {
  for member in members.iter_mut() {
    let id = member["id"].as_i64().unwrap_or_default();
    let waiting = marks.get(&id).map(read);

    member["jobWaiting"] = waiting.flatten().map(|waiting| waiting.carried()).unwrap_or(Value::Null);
  }
}
