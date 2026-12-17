//! What an item's orderer is told of a change in the queue (docs/agent-control.md, 「An item's change is told to
//! its orderer」): each an order under the sort `job` in the orderer's room, with a kind and an event of its row
//! and the item's or the question's number, owed in agency's outbox (`agency_server::outbox`), which tells the receiver.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use serde_json::{Value, json};

use crate::watches::closes::Close;
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::one_line;
use agency_server::outbox::tagged;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::{JobService, Orderer};

/// The twelve first characters of a commit.
pub fn short(commit: &str) -> &str {
  commit.get(..12).unwrap_or(commit)
}

fn id_of(item: &Value) -> i64 {
  item["id"].as_i64().unwrap_or_default()
}

/// An open item in a queue that gives no lease.
pub fn paused(item: i64, queue: &str, orderer: &Orderer) -> Value {
  let number = item.to_string();
  let order = fill_marks(&JOB_NOTICES.paused_order, &[("item", &number), ("queue", queue)]);

  instruction(
    "item-queue-paused",
    item,
    orderer,
    format!("Job#{item} waits on its paused queue"),
    order,
  )
}

/// An open item whose assignee no checkout agency holds is of.
pub fn unlaunchable(item: i64, assignee: &str, orderer: &Orderer) -> Value {
  let number = item.to_string();
  let order = fill_marks(&JOB_NOTICES.unlaunchable_order, &[("item", &number), ("assignee", assignee)]);

  instruction("item-unlaunchable", item, orderer, format!("Job#{item} names no repository"), order)
}

/// An item whose `agent` label no launch takes: none named, one the agency does not register, one switched off,
/// or one no job can run on.
pub fn agent_refused(item: i64, label: &str, why: &str, orderer: &Orderer) -> Value {
  let number = item.to_string();
  let order = fill_marks(&JOB_NOTICES.agent_order, &[("item", &number), ("label", label), ("why", why)]);

  instruction(
    "item-agent-refused",
    item,
    orderer,
    format!("Job#{item} names no agent a job can run on"),
    order,
  )
}

/// An open item whose `role` label names no role agency holds, with the roles it holds.
pub fn role_unknown(item: i64, label: &str, roles: &[String], orderer: &Orderer) -> Value {
  let number = item.to_string();
  let roles = roles.join(", ");
  let order =
    fill_marks(&JOB_NOTICES.role_order, &[("item", &number), ("label", label), ("roles", &roles)]);

  instruction(
    "item-role-unknown",
    item,
    orderer,
    format!("Job#{item} names no role agency holds"),
    order,
  )
}

/// An open item no launch takes for its model (docs/repositories.md, 「An agent an item names」): its role, its
/// model and the role's agents with their roads, and `untaken`, the agents of the role on that model that its
/// launch may not take, a line each with why, empty where no agent of the role runs the model at all.
pub fn no_candidate(
  item: i64,
  role: &str,
  model: &str,
  agents: &str,
  untaken: &str,
  orderer: &Orderer,
) -> Value {
  let number = item.to_string();
  let (wording, heading) = if untaken.is_empty() {
    (
      &JOB_NOTICES.no_candidate_order,
      format!("Job#{item} names a model no {role} agent runs"),
    )
  } else {
    (
      &JOB_NOTICES.no_candidate_untaken_order,
      format!("Job#{item} names a model whose {role} agents its launch may not take"),
    )
  };
  let order = fill_marks(
    wording,
    &[
      ("item", &number),
      ("model", model),
      ("role", role),
      ("agents", agents),
      ("untaken", untaken),
    ],
  );

  instruction("item-no-candidate", item, orderer, heading, order)
}

/// An item moved while a job of agency's still runs on it: held, dropped, merged or leased by another holder.
pub fn moved(item: &Value, job: i64, worker: &str, orderer: &Orderer) -> Value {
  let id = id_of(item);
  let number = id.to_string();
  let job = job.to_string();
  let state = moved_state(item);
  let merged = item["mergedInto"].as_i64().map(|into| format!(" into Job#{into}")).unwrap_or_default();
  let order = fill_marks(
    &JOB_NOTICES.moved_order,
    &[
      ("item", &number),
      ("state", &state),
      ("merged", &merged),
      ("job", &job),
      ("worker", worker),
    ],
  );

  instruction(
    "item-moved-under-job",
    id,
    orderer,
    format!("Job#{id} moved under its running job"),
    order,
  )
}

/// The state a moved item is told in: its own, or leased by another holder where a lease of another stands.
pub fn moved_state(item: &Value) -> String {
  match item["state"].as_str().unwrap_or("gone") {
    "leased" | "open" => "leased by another holder".to_owned(),
    state => state.to_owned(),
  }
}

/// An item moved to done by a caller other than its orderer.
pub fn closed(item: &Value, by: &str, orderer: &Orderer) -> Value {
  let id = id_of(item);
  let number = id.to_string();
  let order = fill_marks(&JOB_NOTICES.closed_order, &[("item", &number)]);

  instruction("item-closed", id, orderer, format!("Job#{id} was closed by {by}"), order)
}

/// An item opened, or its lease moved, by somebody other than its orderer (docs/agent-control.md, 「An item opened,
/// or its lease moved, by somebody else is told to its orderer」): `event` the kind, `was` the state it left and `by`
/// who moved it.
pub fn item_moved(item: &Value, event: &str, was: &str, by: &str, orderer: &Orderer) -> Value {
  let id = id_of(item);
  let words = match (event, item["state"].as_str()) {
    ("item-opened", _) => &JOB_NOTICES.opened_order,
    ("item-lease-expired", _) => &JOB_NOTICES.lease_expired_order,
    (_, Some("leased")) => &JOB_NOTICES.lease_taken_order,
    _ => &JOB_NOTICES.lease_given_order,
  };
  let verb = match was {
    "draft" => &JOB_NOTICES.opened_from_draft,
    _ => &JOB_NOTICES.opened_other,
  };
  let order = fill_marks(words, &[("item", &id.to_string()), ("by", by), ("verb", verb)]);

  instruction(event, id, orderer, format!("Job#{id} moved from {was}"), order)
}

/// The moments a held item's hold waits for, each as `waited_moment` gives it, joined by a semicolon; empty where
/// its hold names none (the job service's `docs/api.md`, Items, 「What a hold waits for」).
pub fn waited_moments(item: &Value) -> String {
  item["hold"]["waitsFor"]
    .as_array()
    .into_iter()
    .flatten()
    .map(|wait| {
      let until = wait["until"].as_str().unwrap_or_default();
      let outcome = wait["outcome"].as_str().unwrap_or("waiting");

      fill_marks(
        &JOB_NOTICES.waited_moment,
        &[
          ("item", &wait["item"].as_i64().unwrap_or_default().to_string()),
          ("until", JOB_NOTICES.wait_until.get(until).map_or(until, String::as_str)),
          ("outcome", JOB_NOTICES.wait_outcome.get(outcome).map_or(outcome, String::as_str)),
        ],
      )
    })
    .collect::<Vec<_>>()
    .join("; ")
}

/// A held item every moment its hold waits for has ended for, as the job service's `item.wait-ended` event carries
/// it (docs/agent-control.md, 「An item's change is told to its orderer」).
pub fn wait_ended(item: &Value, orderer: &Orderer) -> Value {
  let id = id_of(item);
  let order = fill_marks(
    &JOB_NOTICES.wait_ended_order,
    &[
      ("item", &id.to_string()),
      ("reason", item["hold"]["reason"].as_str().unwrap_or_default()),
      ("waited", &waited_moments(item)),
    ],
  );

  instruction("item-wait-ended", id, orderer, format!("Job#{id} waits on nothing more"), order)
}

/// The commits an item's closes merged, each waiting for its repository's batch deployment, `waiting` the closes
/// that wait (docs/agent-control.md, 「An item's change is told to its orderer」). A close that names no repository
/// is of the item's own.
pub fn awaits_deploy(item: &Value, waiting: &[Close], orderer: &Orderer) -> Value {
  let id = id_of(item);
  let number = id.to_string();
  let commits: Vec<&str> = waiting.iter().filter_map(Close::waiting).collect();
  let merged = waiting
    .iter()
    .filter_map(|close| {
      let repository = close
        .repository
        .as_deref()
        .or_else(|| item["assigneeName"].as_str())
        .unwrap_or("the host");

      Some(fill_marks(
        &JOB_NOTICES.merged_commit,
        &[("commit", short(close.waiting()?)), ("repository", repository)],
      ))
    })
    .collect::<Vec<_>>()
    .join("; ");
  let order = fill_marks(&JOB_NOTICES.deploy_order, &[("item", &number), ("merged", &merged)]);

  instruction(
    "item-awaits-deploy",
    id,
    orderer,
    format!("Job#{id} waits to go live: {}", commits.join(", ")),
    order,
  )
}

/// The waiting items a deployment carries, as its line lists them: each as `deploy_failed_item` gives it, joined by
/// a comma, or the words for none.
fn listed(items: &[Value]) -> String {
  match items.is_empty() {
    true => JOB_NOTICES.deploy_failed_no_items.clone(),
    false => items
      .iter()
      .map(|item| fill_marks(&JOB_NOTICES.deploy_failed_item, &[("item", &id_of(item).to_string())]))
      .collect::<Vec<_>>()
      .join(", "),
  }
}

/// A deployment that ended without going live (docs/agent-control.md, 「A deployment that did not go live is
/// told」), for the orderer of the waiting `items` it carries: an order under the sort `job` of its own kind for the
/// run's unit, an event for each item it carries, or one naming none.
pub fn deploy_failed(
  failure: &crate::watches::deploy_failures::Failure,
  items: &[Value],
  orderer: &Orderer,
) -> Value {
  let event = crate::watches::deploy_failures::FAILED_EVENT;
  let commit = short(&failure.commit);
  let order = fill_marks(
    &JOB_NOTICES.deploy_failed_order,
    &[
      ("repository", &failure.repository),
      ("commit", commit),
      ("stage", failure.stage.as_deref().unwrap_or(&JOB_NOTICES.deploy_no_stage)),
      ("reason", failure.reason.as_deref().unwrap_or(&JOB_NOTICES.deploy_no_reason)),
      ("items", &listed(items)),
    ],
  );
  let events: Vec<String> = match items.is_empty() {
    true => vec![event.to_owned()],
    false => items.iter().map(|item| format!("{event}:#{}", id_of(item))).collect(),
  };

  tagged(json!({
    "room": orderer.room,
    "said": { "order": one_line(order) },
    "agentName": Value::Null,
    "sort": "job",
    "kind": format!("{event}:{}", failure.unit),
    "summary": format!("The deployment of {} at {commit} did not go live", failure.repository),
    "events": events,
    "run": Value::Null,
  }))
}

/// How a deployment told by `deploy_moved` stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moved<'a> {
  /// It was first seen running.
  Started,
  /// It put its commit live.
  Live,
  /// It laid nothing down, since the commit live, named here, already contains its own.
  Unchanged(&'a str),
}

/// A deployment that started, went live or laid nothing down (docs/agent-control.md, 「A deployment's start and its
/// end are told」), for the orderer of the waiting `items` it carries, none for the owner's private room: an order
/// under the sort `job` of its own kind for the run's unit, an event for each item it carries, or one of its kind
/// where it carries none. One that laid nothing down is told under the event of one that went live, its commit
/// being served, in words of its own.
pub fn deploy_moved(
  repository: &str,
  commit: &str,
  unit: &str,
  moved: Moved<'_>,
  items: &[Value],
  orderer: &Orderer,
) -> Value {
  let (event, words) = match moved {
    Moved::Live => ("deploy-live", &JOB_NOTICES.deploy_live_order),
    Moved::Unchanged(_) => ("deploy-live", &JOB_NOTICES.deploy_unchanged_order),
    Moved::Started => ("deploy-started", &JOB_NOTICES.deploy_started_order),
  };
  let commit = short(commit);
  let live = match moved {
    Moved::Unchanged(live) => short(live),
    Moved::Live | Moved::Started => "",
  };
  let order = fill_marks(
    words,
    &[
      ("repository", repository),
      ("commit", commit),
      ("live", live),
      ("items", &listed(items)),
    ],
  );
  let events: Vec<String> = match items.is_empty() {
    true => vec![event.to_owned()],
    false => items.iter().map(|item| format!("{event}:#{}", id_of(item))).collect(),
  };
  let summary = match moved {
    Moved::Live => format!("{repository} went live at {commit}"),
    Moved::Unchanged(_) => {
      format!("{repository} unchanged: {live}, the commit live, already contains {commit}")
    }
    Moved::Started => format!("A deployment of {repository} at {commit} started"),
  };

  tagged(json!({
    "room": orderer.room,
    "said": { "order": one_line(order) },
    "agentName": Value::Null,
    "sort": "job",
    "kind": format!("{event}:{unit}"),
    "summary": summary,
    "events": events,
    "run": Value::Null,
  }))
}

/// Commits waiting for `repository`'s batch deployment that are not going live (docs/agent-control.md, 「The deploy
/// queue is flushed every hour」), for the orderer in `room` of the waiting `items`: an order under the sort `job` of
/// the kind `event` for the repository, an event for each item, its summary `summary`.
pub fn deploy_stalled(
  event: &str,
  repository: &str,
  summary: &str,
  order: &str,
  items: &[i64],
  room: Option<i64>,
) -> Value {
  tagged(json!({
    "room": room,
    "said": { "order": one_line(order.to_owned()) },
    "agentName": Value::Null,
    "sort": "job",
    "kind": format!("{event}:{repository}"),
    "summary": summary,
    "events": items.iter().map(|item| format!("{event}:#{item}")).collect::<Vec<_>>(),
    "run": Value::Null,
  }))
}

/// A run's question, for the orderer to put to the owner.
pub fn question(question: &Value, orderer: &Orderer) -> Value {
  let id = id_of(question);
  let item = item_of(question);
  let order = fill_marks(&JOB_NOTICES.question_order, &[("question", &id.to_string()), ("item", &item)]);

  instruction("question-awaits-answer", id, orderer, format!("Question #{id} awaits the owner"), order)
}

// The item a question was asked on, as its line names it, or `none`.
fn item_of(question: &Value) -> String {
  question["itemId"].as_i64().map_or_else(|| "none".to_owned(), |item| item.to_string())
}

/// A job waiting for a road or a slot, with why.
pub fn waiting(item: i64, why: &str, orderer: &Orderer) -> Value {
  let number = item.to_string();
  let order = fill_marks(&JOB_NOTICES.waiting_order, &[("item", &number), ("why", why)]);

  instruction("job-waiting", item, orderer, format!("The job of Job#{item} waits"), order)
}

/// An ended job's item still leased, not closed.
pub fn awaits_close(item: i64, lease: i64, orderer: &Orderer) -> Value {
  let number = item.to_string();
  let lease = lease.to_string();
  let order = fill_marks(&JOB_NOTICES.close_order, &[("item", &number), ("lease", &lease)]);

  instruction("job-awaits-close", item, orderer, format!("Job#{item} awaits its close"), order)
}

/// A person's question still open past its due time, told to the orderer of the item it was asked on.
pub fn question_due(question: &Value, orderer: &Orderer) -> Value {
  let id = id_of(question);
  // The supervisor's own wait passed once: it is told so; a person's question is put to him again.
  let held = question["addressee"] == "supervisor";
  let order = fill_marks(
    if held {
      &JOB_NOTICES.question_due_supervisor_order
    } else {
      &JOB_NOTICES.question_due_order
    },
    &[("question", &id.to_string()), ("item", &item_of(question))],
  );
  let kind = if held { "job-question-due-supervisor" } else { "job-question-due" };

  instruction(kind, id, orderer, format!("Question #{id} is past its due time"), order)
}

/// A question its due time passed on with no answer, settled on its recommendation, told to the orderer of the
/// item it was asked on: the settling reply's answer, its `choice` where it named one of the choices and its
/// `text` otherwise.
pub fn question_settled(reply: &Value, orderer: &Orderer) -> Value {
  let id = reply["questionId"].as_i64().unwrap_or_default();
  let answer = match reply["choice"].as_str() {
    Some(choice) if !choice.is_empty() => choice.to_owned(),
    _ => reply["text"].as_str().unwrap_or_default().to_owned(),
  };
  let order = fill_marks(
    &JOB_NOTICES.question_settled_order,
    &[("question", &id.to_string()), ("answer", &answer)],
  );

  instruction(
    "job-question-settled",
    id,
    orderer,
    format!("Question #{id} was settled on its recommendation"),
    order,
  )
}

/// Whether a job's end is a failure the owning account's private room is told of as well: its outcome `failed` or
/// `blocked`, its orderer a room of its own.
pub fn owner_hears_failure(member: &Value, orderer: &Orderer) -> bool {
  orderer.room.is_some() && matches!(member["outcome"].as_str(), Some("failed" | "blocked"))
}

/// A job that failed in a room other than the owner's, told in `owner_room`, the private room of the account it
/// belongs to, or where the receiver places it where that is none.
pub fn failed(member: &Value, owner_room: Option<i64>) -> Value {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let order = fill_marks(
    &JOB_NOTICES.failed_order,
    &[("item", &item.to_string()), ("outcome", member["outcome"].as_str().unwrap_or_default())],
  );

  instruction(
    "job-failed",
    item,
    &Orderer {
      room: owner_room,
      ..Orderer::default()
    },
    format!("The job of Job#{item} failed"),
    order,
  )
}

/// A job's wait owed to its item's orderer as it begins (「A job's wait is told as it begins」), the orderer read as
/// a job's end reads it, so a job service that does not answer sends it to the room the job was launched for; a
/// deployment naming no job service or no receiver tells nothing, and a notice the store would not take is said
/// and fails nothing.
pub async fn tell_waiting(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  why: &str,
) {
  let (Some(_), Some(_)) = (JobService::of(vars), outbox::Receiver::of(vars)) else {
    return;
  };
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;

  match outbox::owe(db, vars, Notice::instruction(waiting(item, why, &orderer), Keep::Once)).await {
    Ok(()) => {
      println!("job of item #{item}: its wait owed to its orderer");

      if let Err(why) = store::run(
        db,
        r#"UPDATE "jobs" SET "wait_unowed_at" = NULL WHERE "id" = $1"#,
        vec![member["id"].as_i64().unwrap_or_default().into()],
      )
      .await
      {
        eprintln!("job of item #{item}: its wait was not marked owed: {}", why.detail);
      }
    }
    Err(why) => eprintln!("job of item #{item}: its wait was not owed: {why}"),
  }
}

/// A job standing `starting` past the policy's span, with what it waits for as it stands now.
pub fn starting_long(item: i64, minutes: i64, why: &str, orderer: &Orderer) -> Value {
  let order = fill_marks(
    &JOB_NOTICES.starting_order,
    &[("item", &item.to_string()), ("minutes", &minutes.to_string()), ("why", why)],
  );

  instruction(
    "job-starting-long",
    item,
    orderer,
    format!("The job of Job#{item} stays starting"),
    order,
  )
}

/// Every job of an item standing `starting` past `starting_seconds` whose orderer was not told so yet, told once
/// (docs/agent-control.md, 「A job that stays starting is told once more」). Answers how many were told.
pub async fn long_starts(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  if JobService::of(vars).is_none() || outbox::Receiver::of(vars).is_none() {
    return Ok(0);
  }

  let now = agency_server::now_ms();
  let span = agency_server::notice_settings::STARTING_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    r#"SELECT "id", "started_at", "held_for" FROM "jobs" WHERE "state" = 'starting' AND "item_id" > 0
         AND "start_told_at" IS NULL AND "started_at" <= $1 ORDER BY "id""#,
    vec![(now - span).into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut told = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let started: i64 = row.try_get("", "started_at").map_err(|why| why.to_string())?;
    let held: Option<String> = row.try_get("", "held_for").map_err(|why| why.to_string())?;
    let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;
    let item = member["itemId"].as_i64().unwrap_or_default();
    let why = held.unwrap_or_else(|| JOB_NOTICES.starting_unsaid.clone());
    let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
    let notice = starting_long(item, (now - started) / 60_000, &why, &orderer);

    match outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await {
      Ok(()) => {
        store::run(
          db,
          r#"UPDATE "jobs" SET "start_told_at" = $1 WHERE "id" = $2"#,
          vec![now.into(), id.into()],
        )
        .await
        .map_err(|why| why.detail)?;
        println!("job of item #{item}: its long start owed to its orderer");
        told += 1;
      }
      Err(why) => eprintln!("job of item #{item}: its long start was not owed: {why}"),
    }
  }

  Ok(told)
}

/// The waits no notice is owed for yet, owed (docs/agent-control.md, 「An item's change is told to its orderer」):
/// each job still waiting, of an item, whose wait began at least `owe_grace_seconds` ago and was not owed — a stop
/// of agency's cut it off, or the store refused it. Answers how many were owed.
pub async fn unowed_waits(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  if JobService::of(vars).is_none() || outbox::Receiver::of(vars).is_none() {
    return Ok(0);
  }

  let grace = agency_server::notice_settings::NOTICE_OWE_GRACE_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    r#"SELECT "id", "held_for" FROM "jobs" WHERE "held_for" IS NOT NULL AND "wait_unowed_at" <= $1
         AND "item_id" > 0 AND "state" IN ('starting', 'running', 'reviewing')
       ORDER BY "id""#,
    vec![(agency_server::now_ms() - grace).into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut owed = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let why: String = row.try_get("", "held_for").map_err(|why| why.to_string())?;
    let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;

    tell_waiting(db, vars, &member, &why).await;
    println!("job {id}: its wait owed, no notice of it having been written");
    owed += 1;
  }

  Ok(owed)
}

/// The job `id` stamped `now` under `column`.
async fn stamped(
  db: &sea_orm::DatabaseConnection,
  column: &'static str,
  now: i64,
  id: i64,
) -> Result<(), String> {
  let sql = format!(r#"UPDATE "jobs" SET "{column}" = $1 WHERE "id" = $2"#);

  store::run(db, &sql, vec![now.into(), id.into()]).await.map_err(|why| why.detail)?;

  Ok(())
}

/// Every job's long wait told again and raised (docs/agent-control.md, 「A long wait is told again and raised」): the
/// moment each present wait began marked as its `heldFor` is first seen and cleared once it is cleared; each job
/// still waiting `wait_retell_seconds` after its wait was last told told to its orderer again, and each that has
/// waited `wait_raise_seconds` told once to the owner's private room. Answers how many were told.
pub async fn long_waits(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  if JobService::of(vars).is_none() || outbox::Receiver::of(vars).is_none() {
    return Ok(0);
  }

  let now = agency_server::now_ms();
  let fault = |why: store::Fault| why.detail;

  store::run(
    db,
    r#"UPDATE "jobs" SET "wait_since" = $1 WHERE "held_for" IS NOT NULL AND "wait_since" IS NULL
         AND "state" IN ('starting', 'running', 'reviewing')"#,
    vec![now.into()],
  )
  .await
  .map_err(fault)?;
  store::run(
    db,
    r#"UPDATE "jobs" SET "wait_since" = NULL, "wait_told_at" = NULL, "wait_raised_at" = NULL
       WHERE "wait_since" IS NOT NULL
         AND ("held_for" IS NULL OR "state" NOT IN ('starting', 'running', 'reviewing'))"#,
    vec![],
  )
  .await
  .map_err(fault)?;

  let retell = now - agency_server::notice_settings::WAIT_RETELL_SECONDS.millis(db).await;
  let raise = now - agency_server::notice_settings::WAIT_RAISE_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    r#"SELECT "id", "held_for", "wait_since", "wait_told_at", "wait_raised_at" FROM "jobs"
       WHERE "wait_since" IS NOT NULL AND "item_id" > 0 AND "wait_unowed_at" IS NULL
         AND (COALESCE("wait_told_at", "wait_since") <= $1 OR ("wait_raised_at" IS NULL AND "wait_since" <= $2))
       ORDER BY "id""#,
    vec![retell.into(), raise.into()],
  )
  .await
  .map_err(fault)?;
  let mut told = 0;

  for row in rows {
    let read = |why: sea_orm::DbErr| why.to_string();
    let id: i64 = row.try_get("", "id").map_err(read)?;
    let why: String = row.try_get("", "held_for").map_err(read)?;
    let since: i64 = row.try_get("", "wait_since").map_err(read)?;
    let last: Option<i64> = row.try_get("", "wait_told_at").map_err(read)?;
    let raised: Option<i64> = row.try_get("", "wait_raised_at").map_err(read)?;
    let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;
    let item = member["itemId"].as_i64().unwrap_or_default();
    let minutes = ((now - since) / 60_000).to_string();
    let marks = [("item", item.to_string()), ("minutes", minutes), ("why", why)];
    let marks: Vec<(&str, &str)> = marks.iter().map(|(key, value)| (*key, value.as_str())).collect();

    if last.unwrap_or(since) <= retell {
      let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
      let order = fill_marks(&JOB_NOTICES.waiting_again_order, &marks);
      let notice =
        instruction("job-waiting", item, &orderer, format!("The job of Job#{item} still waits"), order);

      outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
      stamped(db, "wait_told_at", now, id).await?;
      println!("job of item #{item}: its long wait owed to its orderer again");
      told += 1;
    }

    if raised.is_none() && since <= raise {
      let order = fill_marks(&JOB_NOTICES.waiting_long_order, &marks);
      let notice = instruction(
        "job-waiting-long",
        item,
        &Orderer::default(),
        format!("The job of Job#{item} has waited long"),
        order,
      );

      outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
      stamped(db, "wait_raised_at", now, id).await?;
      println!("job of item #{item}: its long wait raised to the owner");
      told += 1;
    }
  }

  Ok(told)
}

/// Every job's review long waited told again, raised, and past its park span given up (docs/job-review.md,
/// 「The checks」): the moment each present review wait began with no send running marked and cleared once the
/// review moves, each job still so waiting `review_retell_seconds` after its wait was last told told to its
/// orderer again, each that has waited `review_raise_seconds` told once to the owner's private room as well, and
/// each that has waited `review_park_seconds` gives its checkout up, its review parked so it holds no seat, and
/// its orderer told `job-review-held` to hand the send it waits on. Answers how many were told.
pub async fn long_reviews(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  let can_tell = JobService::of(vars).is_some() && outbox::Receiver::of(vars).is_some();

  if !can_tell {
    eprintln!("queue: a review's long wait is not told: no job service or no receiver is named");
  }

  let now = agency_server::now_ms();
  let fault = |why: store::Fault| why.detail;
  // The review waits for a send agency itself owes: the close's, the stage on the live system's, or the check due
  // to its orderer. A send going out is no wait of this clock; an owner's question and a review parked on one are
  // a wait that keeps its moment but is told to nobody again.
  const STANDING: &str = r#""state" = 'reviewing' AND "review_step" IS NULL
         AND ("review_check" IS NOT NULL OR COALESCE("review_waits" IN ('close', 'live'), false)
              OR "review_question" IS NOT NULL)"#;
  const TOLD: &str = r#""review_question" IS NULL AND "review_parked" = false"#;

  store::run(
    db,
    &format!(r#"UPDATE "jobs" SET "review_since" = $1 WHERE {STANDING} AND "review_since" IS NULL"#),
    vec![now.into()],
  )
  .await
  .map_err(fault)?;
  store::run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_since" = NULL, "review_told_at" = NULL, "review_wait_raised_at" = NULL
         WHERE "review_since" IS NOT NULL AND NOT ({STANDING})"#
    ),
    vec![],
  )
  .await
  .map_err(fault)?;
  store::run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_told_at" = NULL, "review_wait_raised_at" = NULL
         WHERE ("review_told_at" IS NOT NULL OR "review_wait_raised_at" IS NOT NULL) AND NOT ({TOLD})"#
    ),
    vec![],
  )
  .await
  .map_err(fault)?;

  let retell = now - agency_server::notice_settings::REVIEW_RETELL_SECONDS.millis(db).await;
  let raise = now - agency_server::notice_settings::REVIEW_RAISE_SECONDS.millis(db).await;
  let park = now - agency_server::notice_settings::REVIEW_PARK_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    r#"SELECT "id", "item_id", "worker_name", "assignment_id", "review_since", "review_told_at",
              "review_wait_raised_at", "review_check", "review_waits", "review_stage", "review_round"
       FROM "jobs"
       WHERE "review_since" IS NOT NULL AND "item_id" > 0 AND "state" = 'reviewing'
         AND "review_question" IS NULL AND "review_parked" = false
         AND (COALESCE("review_told_at", "review_since") <= $1
              OR ("review_wait_raised_at" IS NULL AND "review_since" <= $2)
              OR "review_since" <= $3)
       ORDER BY "id""#,
    vec![retell.into(), raise.into(), park.into()],
  )
  .await
  .map_err(fault)?;
  let mut told = 0;

  for row in rows {
    let read = |why: sea_orm::DbErr| why.to_string();
    let id: i64 = row.try_get("", "id").map_err(read)?;
    let item: i64 = row.try_get("", "item_id").map_err(read)?;
    let worker: String = row.try_get("", "worker_name").map_err(read)?;
    let assignment: Option<i64> = row.try_get("", "assignment_id").map_err(read)?;
    let since: i64 = row.try_get("", "review_since").map_err(read)?;
    let last: Option<i64> = row.try_get("", "review_told_at").map_err(read)?;
    let raised: Option<i64> = row.try_get("", "review_wait_raised_at").map_err(read)?;
    let check: Option<String> = row.try_get("", "review_check").map_err(read)?;
    let waits: Option<String> = row.try_get("", "review_waits").map_err(read)?;
    let stage: Option<i64> = row.try_get("", "review_stage").map_err(read)?;
    let round: i64 = row.try_get("", "review_round").map_err(read)?;
    let why = match waits.as_deref() {
      Some("close") => JOB_NOTICES.review_why_close.clone(),
      Some("live") => JOB_NOTICES.review_why_live.clone(),
      _ if check.is_some() => JOB_NOTICES.review_why_check.clone(),
      _ => JOB_NOTICES.review_why_unsaid.clone(),
    };
    let minutes = (now - since) / 60_000;
    let marks = [
      ("job", id.to_string()),
      ("item", item.to_string()),
      ("minutes", minutes.to_string()),
      ("why", why),
    ];
    let marks: Vec<(&str, &str)> = marks.iter().map(|(key, value)| (*key, value.as_str())).collect();

    // A review that never moves past its park span holds no seat: its checkout is given up and its review parked,
    // so the next send it is handed takes them again (docs/job-review.md, 「The checks」). The seat is given back
    // where a job waits for that agent, and the orderer is told so the send the review waits on can be handed.
    if since <= park {
      if let Some(assignment) = assignment
        && let Err(why) = store::run(
          db,
          r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1
             WHERE "id" = $2 AND "state" IN ('held', 'running')"#,
          vec![now.into(), assignment.into()],
        )
        .await
      {
        eprintln!("job {id}: its checkout {worker} was not given up: {}", why.detail);
        continue;
      }

      store::run(db, r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = $1"#, vec![id.into()])
        .await
        .map_err(fault)?;
      crate::job_review_moves::moved(db, id, crate::job_review_moves::GAVE_UP, "agency", stage, round)
        .await;
      println!("job {id}: gave its checkout {worker} up while its review waited {minutes} minutes");
      told += 1;

      if can_tell {
        let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;
        let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
        let order = fill_marks(&JOB_NOTICES.review_held_order, &marks);
        let notice = instruction(
          "job-review-held",
          item,
          &orderer,
          format!("The job of Job#{item} gave its checkout up"),
          order,
        );

        match outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await {
          Ok(()) => println!("job of item #{item}: its checkout given up owed to its orderer"),
          Err(why) => eprintln!("job of item #{item}: its checkout given up was not owed: {why}"),
        }
      }

      continue;
    }

    if !can_tell {
      continue;
    }

    let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;

    if last.unwrap_or(since) <= retell {
      let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
      let order = fill_marks(&JOB_NOTICES.review_waiting_order, &marks);
      let notice = instruction(
        "job-review-waiting",
        item,
        &orderer,
        format!("The job of Job#{item} stands under review with no send running"),
        order,
      );

      match outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await {
        Ok(()) => {
          stamped(db, "review_told_at", now, id).await?;
          crate::job_review_moves::moved(db, id, crate::job_review_moves::RETOLD, "agency", stage, round)
            .await;
          println!("job of item #{item}: its long review owed to its orderer again");
          told += 1;
        }
        Err(why) => eprintln!("job of item #{item}: its long review was not owed: {why}"),
      }
    }

    if raised.is_none() && since <= raise {
      let order = fill_marks(&JOB_NOTICES.review_waiting_long_order, &marks);
      let notice = instruction(
        "job-review-waiting-long",
        item,
        &Orderer::default(),
        format!("The job of Job#{item} has stood under review long"),
        order,
      );

      outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await?;
      stamped(db, "review_wait_raised_at", now, id).await?;
      crate::job_review_moves::moved(db, id, crate::job_review_moves::RAISED, "agency", stage, round).await;
      println!("job of item #{item}: its long review raised to the owner");
      told += 1;
    }
  }

  Ok(told)
}

/// A job whose first send went out on the model `model` told to its orderer (docs/agent-control.md, 「A job's start is told to
/// its orderer」); a deployment naming no job service or no receiver tells nothing, and a notice the store would not
/// take is said and fails nothing.
pub async fn tell_started(
  db: &sea_orm::DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  model: &str,
) {
  let (Some(_), Some(_)) = (JobService::of(vars), outbox::Receiver::of(vars)) else {
    return;
  };
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  let order = fill_marks(
    &JOB_NOTICES.started_order,
    &[
      ("item", &item.to_string()),
      (
        "agent",
        member["agentName"]
          .as_str()
          .unwrap_or_else(|| member["workerName"].as_str().unwrap_or_default()),
      ),
      ("model", model),
    ],
  );
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let notice = instruction("job-started", item, &orderer, format!("The job of Job#{item} started"), order);

  match outbox::owe(db, vars, Notice::instruction(notice, Keep::Once)).await {
    Ok(()) => println!("job of item #{item}: its start owed to its orderer"),
    Err(why) => eprintln!("job of item #{item}: its start was not owed: {why}"),
  }
}
