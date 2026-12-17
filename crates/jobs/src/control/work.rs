//! The work a harness hands the agency (docs/api.md, 「Assignments and jobs」): a worker held for an item,
//! the item handed over with its lease and run on that worker, and what a worker's session carries of the
//! item and its documents.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use agent_session::{
  Apart, FaultKind, JobMark, RoadParts, Scope, Send as SessionSend, SendContext, SendEnd, SessionId,
  Sessions, Start, WorkParts,
};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use policy::job_handoff::JOB_HANDOFF;
use policy::job_review::{JOB_REVIEW, Node, NodeKind, Pipeline};
use policy::resident_run::RESIDENT_RUN;
use sea_orm::{ConnectionTrait, QueryResult, TransactionTrait, Value as DbValue};
use serde_json::{Value, json};

use crate::agency::RunStops;
use crate::job_waits;
use crate::pipeline_graph;
use crate::queue::stage_waits::{self, StageWait};
use crate::seats;
use crate::sessions::{self, JobSessions};
use agency_server::control::session_ops::{WorkAsk, work_of};
use agency_server::control::{Call, Refused, Route, answer, bad, query_flag, query_number, query_text};
use agency_server::events::Named;
use agency_server::herdr_backend::send_spent;
use agency_server::now_ms;
use agency_server::order::Entry;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::Request;
use agency_server::places::{AgentRow, Ground};
use agency_server::program::Asked;
use agency_server::queue::holds::{is_free, release_ended};
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::repositories::{AGENT_LABEL, MODEL_LABEL, Pin, ROLE_LABEL, StageSeat};
use agency_server::road;
use agency_server::road::{Closed, Road, continued};
use agency_server::role_agents::{ItemSeats, Taker};
use agency_server::run_ledger;
use agency_server::run_ledger::{Closing, NotClosed, Opening, Spent};
use agency_server::run_log::lines::Line;
use agency_server::run_log::{AgentKind, RunLog, Target};
use store::{all, one, run};

fn missing(what: impl std::fmt::Display) -> Refused {
  Refused::new(StatusCode::NOT_FOUND, format!("no {what} stands"))
}

async fn body(call: &mut Call) -> Result<Value, Refused> {
  call.body().await
}

fn text<'a>(body: &'a Value, field: &str) -> Result<&'a str, Refused> {
  body
    .get(field)
    .and_then(Value::as_str)
    .filter(|value| !value.trim().is_empty())
    .ok_or_else(|| bad(format!("{field} (a string) is required")))
}

fn number(body: &Value, field: &str) -> Option<i64> {
  body.get(field).and_then(Value::as_i64)
}

fn page(items: Vec<Value>, more: bool) -> Value {
  json!({ "items": items, "more": more })
}

fn limit(call: &Call) -> usize {
  call
    .query("limit")
    .and_then(|limit| limit.parse::<usize>().ok())
    .unwrap_or(50)
    .clamp(1, 500)
}

/// Told to the streams: one event of the agency's own, its body the member as its route answers it.
pub fn publish(ground: &Ground, kind: &str, member: Value) {
  if let Some(over) = crate::events::over() {
    return over.publish(kind, member);
  }

  ground.events.publish_named(Named {
    id: 0,
    at: 0,
    name: Cow::Owned(kind.to_owned()),
    body: member,
  });
}

// ---- assignments ----

/// One assignment as its routes answer it.
fn assignment_value(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  Ok(json!({
    "id": row.try_get::<i64>("", "id")?,
    "itemId": row.try_get::<i64>("", "item_id")?,
    "holderName": row.try_get::<String>("", "holder_name")?,
    "workerName": row.try_get::<String>("", "worker_name")?,
    "roleName": row.try_get::<String>("", "role")?,
    "state": row.try_get::<String>("", "state")?,
    "createdAt": row.try_get::<i64>("", "created_at")?,
    "changedAt": row.try_get::<i64>("", "changed_at")?,
  }))
}

const ASSIGNMENT_COLUMNS: &str =
  r#""id", "item_id", "holder_name", "worker_name", "role", "state", "created_at", "changed_at""#;

async fn assignment(db: &sea_orm::DatabaseConnection, id: i64) -> Result<Value, Refused> {
  let sql = format!(r#"SELECT {ASSIGNMENT_COLUMNS} FROM "assignments" WHERE "id" = $1"#);
  let row = one(db, &sql, vec![id.into()]).await?;

  match row {
    Some(row) => {
      let mut value = assignment_value(&row)?;

      name_repositories(db, std::slice::from_mut(&mut value)).await?;
      Ok(value)
    }
    None => Err(missing(format!("assignment {id}"))),
  }
}

/// Each assignment's or job's `repositoryName` beside its `workerName`: the repository its checkout is of, or
/// null for a checkout no repository holds any longer (docs/api.md, 「assignments and jobs」).
async fn name_repositories(db: &sea_orm::DatabaseConnection, members: &mut [Value]) -> Result<(), Refused> {
  let repositories = agency_server::queue::workers::repositories_by_checkout(db).await?;

  for member in members {
    let repository = member["workerName"].as_str().and_then(|checkout| repositories.get(checkout)).cloned();

    member["repositoryName"] = json!(repository);
  }

  Ok(())
}

/// The checkouts of the repository a list is narrowed to, as the list's query parameter, or none where it is
/// narrowed to none; a name the repository stood under before a rename narrows to it as well.
async fn checkouts_named(
  db: &sea_orm::DatabaseConnection,
  repository: Option<&str>,
) -> Result<Option<String>, Refused> {
  let Some(repository) = repository else { return Ok(None) };
  let standing = agency_server::queue::workers::workers(db).await?;
  let repository = agency_server::queue::workers::standing_name(&standing, repository);
  let checkouts: Vec<String> = standing
    .into_iter()
    .filter(|checkout| checkout.repository() == repository)
    .map(|checkout| checkout.name)
    .collect();

  Ok(Some(serde_json::to_string(&checkouts).unwrap_or_else(|_| "[]".to_owned())))
}

/// The checkout a list is narrowed to, as the list's query parameter, by the name it stands under now where it
/// was given one it stood under before a rename; empty where it is narrowed to none.
async fn standing_checkout(db: &sea_orm::DatabaseConnection, checkout: String) -> Result<String, Refused> {
  if checkout.is_empty() {
    return Ok(checkout);
  }

  let standing = agency_server::queue::workers::workers(db).await?;

  Ok(agency_server::queue::workers::standing_name(&standing, &checkout))
}

/// That an assignment's job has ended: the worker it held is free, whichever state the hold stood in and
/// however the job ended (docs/api.md, 「assignments and jobs」).
async fn release(db: &sea_orm::DatabaseConnection, assignment_id: i64) -> Result<(), Refused> {
  run(
    db,
    r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2 AND "state" IN ('held', 'running')"#,
    vec![now_ms().into(), assignment_id.into()],
  )
  .await?;

  Ok(())
}

/// The newest hold an ask already stands in: a `held` assignment for the same item and holder, as its
/// routes answer it (docs/api.md, 「assignments and jobs」).
async fn standing_hold(
  db: &sea_orm::DatabaseConnection,
  item_id: i64,
  holder: &str,
) -> Result<Option<Value>, Refused> {
  let row = one(
    db,
    r#"SELECT "id" FROM "assignments"
       WHERE "item_id" = $1 AND "holder_name" = $2 AND "state" = 'held'
       ORDER BY "id" DESC LIMIT 1"#,
    vec![item_id.into(), holder.into()],
  )
  .await?;

  match row {
    Some(row) => {
      let id: i64 = row.try_get("", "id")?;
      Ok(Some(assignment(db, id).await?))
    }
    None => Ok(None),
  }
}

// The most repository names a refusal lists before it points at `GET /repositories` instead.
const NAMES_LISTED: usize = 12;

/// The refusal of an assignee no repository holds a checkout by: the name it gave, and the repositories' names
/// where they are few enough to list.
async fn unknown_repository(db: &sea_orm::DatabaseConnection, assignee: &str) -> Result<Refused, Refused> {
  let names: Vec<String> = agency_server::repositories::every(db)
    .await?
    .into_iter()
    .map(|repository| repository.name)
    .collect();
  let which = if names.len() <= NAMES_LISTED {
    format!("a repository is named exactly as GET /repositories lists it: {}", names.join(", "))
  } else {
    "a repository is named exactly as GET /repositories lists it".to_owned()
  };

  Ok(
    Refused::new(
      StatusCode::UNPROCESSABLE_ENTITY,
      format!("no repository holds a checkout named {assignee}; {which}"),
    )
    .with_code("unknown-repository"),
  )
}

/// Where an assignment's item goes (docs/api.md, 「assignments and jobs」): the `assigneeName` the ask names,
/// else the one of the item it hands over, else the item's own as the job service answers it, and the repository
/// marked to take host work, added under the holder's account where none is, for an item naming no repository, so
/// an ask never takes a checkout of another repository than its item's.
async fn item_destination(
  ground: &Ground,
  asked: &Value,
  item_id: i64,
  account: Option<i64>,
) -> Result<String, Refused> {
  let named = |value: &Value| {
    value["assigneeName"]
      .as_str()
      .map(str::trim)
      .filter(|name| !name.is_empty())
      .map(str::to_owned)
  };

  if let Some(assignee) = named(asked).or_else(|| named(&asked["item"])) {
    return Ok(assignee);
  }

  let held = match agency_server::queue::orderer::JobService::of(ground.vars()) {
    Some(service) => service.item(item_id).await.map_err(|why| {
      Refused::new(StatusCode::BAD_GATEWAY, format!("item #{item_id} could not be read: {why}"))
        .with_code("upstream-failed")
    })?,
    None => None,
  };

  if let Some(assignee) = held.as_ref().and_then(named) {
    return Ok(assignee);
  }

  // An item naming no repository goes to an empty workbench of the repository marked for host work, which is
  // added under the holder's account where none is; work of no account adds none (docs/worker-slots.md, 「Host
  // work」).
  if let Some(host) = agency_server::repositories::host(&ground.db).await? {
    return Ok(host.name);
  }

  let Some(account) = account else {
    return Err(no_host_of_no_account(item_id));
  };

  match agency_server::repositories::host_or_added(&ground.db, &ground.roots.data, account).await? {
    Some(host) => Ok(host.name),
    None => Err(no_host(item_id)),
  }
}

// Why an item naming no repository goes nowhere for work of no account: no repository is marked to take host work,
// and the one added for it is filed under the account whose work needs it (docs/worker-slots.md, 「Host work」).
fn no_host_of_no_account(item_id: i64) -> Refused {
  Refused::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    format!(
      "item #{item_id} names no repository, no repository is marked to take host work, and work of no account \
       adds none"
    ),
  )
  .with_code("no-host-repository")
  .with_recourse(
    None,
    Some("name the item's repository, or hold it as a supervisor or a seat of an account".to_owned()),
  )
}

// Why an item naming no repository goes nowhere: the name host work is added under stands on a repository of
// somebody's own that is not marked, and the change that gives it a place (docs/worker-slots.md, 「Host work」).
fn no_host(item_id: i64) -> Refused {
  let name = &policy::workers::WORKERS.host_repository;

  Refused::new(
    StatusCode::UNPROCESSABLE_ENTITY,
    format!(
      "item #{item_id} names no repository, no repository is marked to take host work, and {name} is a \
       repository of its own"
    ),
  )
  .with_code("no-host-repository")
  .with_recourse(
    None,
    Some(
      "name the item's repository, or mark one with bmo repository set <name> --set host=true".to_owned(),
    ),
  )
}

/// A worker held for an item for the harness that asked.
pub struct CreateAssignment;

impl Route for CreateAssignment {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/assignments";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let asked = body(&mut call).await?;
    let item_id = number(&asked, "itemId").ok_or_else(|| bad("itemId (a number) is required"))?;
    let holder = text(&asked, "holderName")?.trim().to_owned();
    if asked.get("item").is_none_or(Value::is_null) {
      return Err(bad("item is required"));
    }
    let account = agency_server::supply::account_of(call.ground(), &holder).await?;
    let assignee = item_destination(call.ground(), &asked, item_id, account).await?;
    let assignee = assignee.as_str();
    let db = &call.ground().db;
    // The role the item's job runs as, `worker` where it names none; any role the store holds, and an unknown
    // one is refused (docs/repositories.md, 「A job」).
    let named = asked
      .get("roleName")
      .and_then(Value::as_str)
      .map(str::trim)
      .filter(|name| !name.is_empty());

    if let Some(role) = named
      && !agency_server::agent_roles::holds(db, role).await?
    {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no role is named {role}"))
          .with_code("unknown-role"),
      );
    }

    let role = named.unwrap_or_else(|| agency_server::agent_roles::job_role()).to_owned();

    release_ended(db).await?;

    // A checkout no assignment or job holds now, of the repository or the checkout the item goes to.
    let mut picked = None;
    let checkouts = agency_server::queue::workers::workers(db).await?;
    let assignee = agency_server::queue::workers::standing_name(&checkouts, assignee);
    let assignee = assignee.as_str();

    if !checkouts.iter().any(|checkout| checkout.name == assignee) {
      return Err(unknown_repository(db, assignee).await?);
    }

    holder_works_on(call.ground(), &holder, assignee, &[]).await?;

    agency_server::queue::holds::release_others(db, item_id, &holder).await?;

    // An ask for the same item by the same holder answers the hold it already stands in, so a lost answer
    // read again is no busy worker; an ask naming another worker or role replaces that hold (docs/api.md,
    // 「assignments and jobs」).
    if let Some(standing) = standing_hold(db, item_id, &holder).await? {
      let worker = standing["workerName"].as_str().unwrap_or_default();
      let repository = standing["repositoryName"].as_str().unwrap_or(worker);
      let same_worker = agency_server::queue::workers::answers_to(worker, repository, assignee);
      let same_role = named.is_none_or(|role| standing["roleName"].as_str() == Some(role));

      if same_worker && same_role {
        return Ok(answer(StatusCode::OK, standing));
      }

      let standing_id = standing["id"].as_i64().unwrap_or_default();

      if let Err(why) = release(db, standing_id).await {
        eprintln!("assignment {standing_id} was not released before its replacement: {}", why.error);
      }
    }

    // A repository on this machine holds a support checkout of its own for every launch (docs/worker-slots.md,
    // 「A checkout for every launch」); a launch naming one checkout, and a repository on a node, take a free
    // checkout of those named.
    if let Some(repository) = agency_server::repositories::named(db, assignee).await?
      && repository.name == assignee
      && repository.grows()
    {
      let holding = crate::control::support_growth::Holding {
        item_id,
        holder: &holder,
        role: &role,
        seats_a_job: true,
      };

      if let crate::control::support_growth::Growth::Grown(grown) =
        crate::control::support_growth::grow(call.ground(), &repository, holding).await?
      {
        return Ok(answer(StatusCode::CREATED, grown.assignment));
      }
    }

    let naming: Vec<&agency_server::queue::workers::Worker> = checkouts
      .iter()
      .filter(|checkout| checkout.answers_to(assignee) && checkout.takes_jobs())
      .collect();

    for checkout in &naming {
      if is_free(db, &checkout.name).await? {
        picked = Some((*checkout).clone());
        break;
      }
    }

    let Some(picked) = picked else {
      let names: Vec<&str> = naming.iter().map(|checkout| checkout.name.as_str()).collect();
      let error = format!(
        "every checkout {assignee} names is at work ({}), and none is made for it on this machine",
        names.join(", ")
      );

      eprintln!("{assignee}: item #{item_id} not held: checkout-held: {error}");

      return Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, error).with_code("checkout-held"));
    };
    let member = hold(call.ground(), item_id, &holder, &picked.name, &role).await?;

    Ok(answer(StatusCode::CREATED, member))
  }
}

/// A checkout held for an item in a holder's name as the role given, answered as the assignment and published
/// as created.
pub(crate) async fn hold(
  ground: &Ground,
  item_id: i64,
  holder: &str,
  worker: &str,
  role: &str,
) -> Result<Value, Refused> {
  let id = write_hold(&ground.db, item_id, holder, worker, role).await?;

  held(ground, id).await
}

/// A hold written in whatever connection a caller holds, by its assignment's id, neither answered nor
/// published yet.
pub(crate) async fn write_hold<C: sea_orm::ConnectionTrait>(
  db: &C,
  item_id: i64,
  holder: &str,
  worker: &str,
  role: &str,
) -> Result<i64, Refused> {
  let now = now_ms();
  let row = one(
    db,
    r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "role", "state", "created_at",
            "changed_at")
       VALUES ($1, $2, $3, $5, 'held', $4, $4) RETURNING "id""#,
    vec![item_id.into(), holder.into(), worker.into(), now.into(), role.into()],
  )
  .await?
  .ok_or_else(|| Refused::failed("the assignment was written but not answered"))?;

  Ok(row.try_get("", "id")?)
}

/// A hold written, answered as the assignment and published as created.
pub(crate) async fn held(ground: &Ground, id: i64) -> Result<Value, Refused> {
  let member = assignment(&ground.db, id).await?;

  publish(ground, "assignment.created", member.clone());

  Ok(member)
}

agency_server::moved!(CreateAssignment);

/// The assignments, by holder, worker or state.
pub struct ListAssignments;

impl Route for ListAssignments {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/assignments";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let db = &call.ground().db;
    release_ended(db).await?;

    let after = call.query("after").and_then(|after| after.parse::<i64>().ok()).unwrap_or(0);
    let limit = limit(&call);
    let holder = call.query("holderName").unwrap_or_default();
    let worker = standing_checkout(db, call.query("workerName").unwrap_or_default()).await?;
    let state = call.query("state").unwrap_or_default();
    let repository = call
      .query("repositoryName")
      .map(|name| name.trim().to_owned())
      .filter(|name| !name.is_empty());
    let checkouts = checkouts_named(db, repository.as_deref()).await?;
    let sql = format!(
      r#"SELECT {ASSIGNMENT_COLUMNS} FROM "assignments"
         WHERE "id" > $1 AND ($2 = '' OR "holder_name" = $2) AND ($3 = '' OR "worker_name" = $3)
           AND ($4 = '' OR "state" = $4)
           AND ($6::jsonb IS NULL OR "worker_name" IN (SELECT jsonb_array_elements_text($6::jsonb)))
         ORDER BY "id" LIMIT $5"#
    );
    let rows = all(
      db,
      &sql,
      vec![
        after.into(),
        holder.into(),
        worker.into(),
        state.into(),
        ((limit + 1) as i64).into(),
        checkouts.into(),
      ],
    )
    .await?;
    let mut items: Vec<Value> = rows.iter().map(assignment_value).collect::<Result<_, _>>()?;
    let more = items.len() > limit;
    items.truncate(limit);
    name_repositories(db, &mut items).await?;

    Ok(answer(StatusCode::OK, page(items, more)))
  }
}

agency_server::moved!(ListAssignments);

/// One assignment.
pub struct ReadAssignment;

impl Route for ReadAssignment {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/assignments/{assignmentId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("assignmentId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("assignmentId is a number"))?;
    release_ended(&call.ground().db).await?;

    Ok(answer(StatusCode::OK, assignment(&call.ground().db, id).await?))
  }
}

agency_server::moved!(ReadAssignment);

/// Release an assignment.
pub struct ChangeAssignment;

impl Route for ChangeAssignment {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/assignments/{assignmentId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("assignmentId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("assignmentId is a number"))?;
    let asked = body(&mut call).await?;
    let db = &call.ground().db;
    let now = now_ms();
    let current = assignment(db, id).await?;
    let state = current["state"].as_str().unwrap_or_default();

    if state != "held" && state != "running" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("assignment {id} is {state}")));
    }

    match asked.get("state").and_then(Value::as_str) {
      Some("released") => {
        run(
          db,
          r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2"#,
          vec![now.into(), id.into()],
        )
        .await?;
      }
      Some(other) => return Err(bad(format!("an assignment is released, not {other}"))),
      None => {}
    }

    let member = assignment(db, id).await?;
    publish(call.ground(), "assignment.changed", member.clone());

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ChangeAssignment);

// ---- jobs ----

const JOB_COLUMNS: &str = r#""id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "role",
  "session_id", "run_id", "run_name", "room_id", "state", "outcome", "report", "token_count",
  "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "instruction",
  "started_at", "ended_at", "prompt", "prompt_english", "roads", "held_for", "chosen_by", "review_stages",
  "review_parts", "review_stage", "review_round", "review_check", "rejections", "review_question",
  "review_parked", "review_waits", "review_nodes", "item_agent", "item_provider", "item_model", "stage_taken",
  "end_cause", "resumed_from""#;

/// What a job's sends spent, apart, each kind none where no send reported it; none until a send ends
/// and where its road reported no figures.
fn usage_of(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  let figure = |column: &str| row.try_get::<Option<i64>>("", column);
  let (input, output, read, write) = (
    figure("input_tokens")?,
    figure("output_tokens")?,
    figure("cache_read_tokens")?,
    figure("cache_write_tokens")?,
  );

  Ok(if [input, output, read, write].iter().any(Option::is_some) {
    json!({
      "inputTokens": input,
      "outputTokens": output,
      "cacheReadTokens": read,
      "cacheWriteTokens": write,
    })
  } else {
    Value::Null
  })
}

/// One job as its routes answer it.
fn job_value(row: &QueryResult) -> Result<Value, sea_orm::DbErr> {
  Ok(json!({
    "id": row.try_get::<i64>("", "id")?,
    "itemId": row.try_get::<i64>("", "item_id")?,
    "leaseId": row.try_get::<i64>("", "lease_id")?,
    "holderName": row.try_get::<String>("", "holder_name")?,
    "assignmentId": row.try_get::<i64>("", "assignment_id")?,
    "workerName": row.try_get::<String>("", "worker_name")?,
    "roleName": row.try_get::<String>("", "role")?,
    "agentName": row.try_get::<Option<String>>("", "item_agent")?,
    "sessionId": row.try_get::<Option<String>>("", "session_id")?,
    "runId": row.try_get::<Option<i64>>("", "run_id")?,
    "runName": row.try_get::<Option<String>>("", "run_name")?,
    "roomId": row.try_get::<Option<i64>>("", "room_id")?,
    "state": row.try_get::<String>("", "state")?,
    "outcome": row.try_get::<Option<String>>("", "outcome")?,
    "report": row.try_get::<Option<String>>("", "report")?,
    "tokenCount": row.try_get::<i64>("", "token_count")?,
    "usage": usage_of(row)?,
    "instruction": row
      .try_get::<Option<String>>("", "instruction")?
      .and_then(|text| serde_json::from_str::<Value>(&text).ok()),
    "roads": row
      .try_get::<Option<String>>("", "roads")?
      .and_then(|text| serde_json::from_str::<Value>(&text).ok())
      .unwrap_or_else(|| json!([])),
    "heldFor": row.try_get::<Option<String>>("", "held_for")?,
    "endCause": row.try_get::<Option<String>>("", "end_cause")?,
    "resumedFrom": row.try_get::<Option<i64>>("", "resumed_from")?,
    "chosenBy": row.try_get::<Option<String>>("", "chosen_by")?,
    "review": crate::job_review::value(row)?,
    "startedAt": row.try_get::<i64>("", "started_at")?,
    "endedAt": row.try_get::<Option<i64>>("", "ended_at")?,
  }))
}

pub(crate) async fn job(db: &sea_orm::DatabaseConnection, id: i64) -> Result<(Value, String), Refused> {
  let sql = format!(r#"SELECT {JOB_COLUMNS} FROM "jobs" WHERE "id" = $1"#);
  let row = one(db, &sql, vec![id.into()]).await?;

  match row {
    Some(row) => {
      let mut value = job_value(&row)?;

      name_repositories(db, std::slice::from_mut(&mut value)).await?;
      Ok((value, row.try_get("", "prompt")?))
    }
    None => Err(missing(format!("job {id}"))),
  }
}

// The four fields of a small-model instruction, in the order a prompt and a step say them.
const INSTRUCTION_LISTS: [&str; 3] = ["documents", "sentences", "checks"];

/// A small-model instruction as a caller names it (docs/worker-bench.md, 「A small-model instruction」):
/// its repository and its documents, sentences and checks, every one present and none empty; none where
/// it names none.
pub fn instruction_of(named: Option<&Value>) -> Result<Option<Value>, Refused> {
  let Some(named) = named.filter(|named| !named.is_null()) else {
    return Ok(None);
  };
  let repository = named
    .get("repository")
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|repository| !repository.is_empty())
    .ok_or_else(|| bad("instruction.repository (a string) is required"))?;
  let mut instruction = json!({ "repository": repository });

  for field in INSTRUCTION_LISTS {
    let entries = named
      .get(field)
      .and_then(Value::as_array)
      .filter(|entries| !entries.is_empty())
      .ok_or_else(|| bad(format!("instruction.{field} (a list that is not empty) is required")))?;
    let mut kept = Vec::with_capacity(entries.len());

    for entry in entries {
      match entry.as_str().map(str::trim).filter(|entry| !entry.is_empty()) {
        Some(entry) => kept.push(Value::from(entry)),
        None => return Err(bad(format!("instruction.{field}: every entry is a string that is not empty"))),
      }
    }

    instruction[field] = Value::Array(kept);
  }

  Ok(Some(instruction))
}

fn entries<'a>(instruction: &'a Value, field: &str) -> Vec<&'a str> {
  instruction[field]
    .as_array()
    .map(|entries| entries.iter().filter_map(Value::as_str).collect())
    .unwrap_or_default()
}

/// An instruction as a job's prompt renders it, ahead of the item's brief.
pub fn instruction_prompt(instruction: &Value) -> String {
  let mut text = format!(
    "## Instruction\n\nRepository: `{}`\n",
    instruction["repository"].as_str().unwrap_or_default()
  );
  let headings = [
    ("documents", "Read first, the canonical documents the change answers to:"),
    ("sentences", "The change must make or keep each of these true:"),
    ("checks", "It is done when each of these passes:"),
  ];

  for (field, heading) in headings {
    text.push_str(&format!("\n{heading}\n\n"));

    for entry in entries(instruction, field) {
      if field == "checks" {
        text.push_str(&format!("- `{entry}`\n"));
      } else {
        text.push_str(&format!("- {entry}\n"));
      }
    }
  }

  text
}

/// An instruction's lines as the gate's reference road reads them: its repository and each document,
/// sentence and check, one a line.
fn instruction_lines(instruction: &Value) -> Vec<String> {
  let mut lines = Vec::new();

  if let Some(repository) = instruction["repository"].as_str() {
    lines.push(repository.to_owned());
  }

  for field in INSTRUCTION_LISTS {
    lines.extend(entries(instruction, field).into_iter().map(str::to_owned));
  }

  lines
}

/// A prompt with the entries the gate's reading attaches under a heading of their own, each
/// named by its path and source; the prompt stands alone where no entry came.
fn with_reference(prompt: &str, entries: &[bmo_gate_client::Entry]) -> String {
  agency_server::peers::gate::attach(prompt, entries)
}

/// Whether the gate's reading reaches a job working for `supervisor`: it must name one, and that supervisor must
/// stand with both the reference and the brain switch on, the two a chat round
/// asks before it hands the gate an envelope (docs/supervisors.md, 「Its settings」). Settings agency
/// cannot read stand on, as they do on the chat road, so a broken settings read closes nothing.
pub async fn reading_reaches(ground: &Ground, supervisor: &str) -> bool {
  if supervisor.is_empty() {
    return false;
  }

  match agency_server::control::supervisor_settings::Settings::of(&ground.db, supervisor).await {
    Ok(settings) => settings.reference_on && settings.brain_on,
    Err(why) => {
      eprintln!("job: the reading switches of {supervisor} were not read: {}", why.error);

      true
    }
  }
}

/// The prompt a job's worker is given, with the entries the gate's reading attaches to a send ahead of
/// the run, read from the brain of the supervisor the job works for: the one that ordered its item, whose account
/// the item is filed under. The road reads a named agent's brain whole, with no room, no situation and no
/// line to say what to pick, so a job with no instruction takes what attaches just as a lineless round
/// does: the org sheet, and the sheet of the rows the services of the deployment left in that brain.
/// A job working for nobody stands as it was.
pub async fn referenced(
  gate: &dyn agency_server::peers::gate::Gate,
  supervisor: &str,
  job: &Value,
  prompt: &str,
) -> String {
  if supervisor.is_empty() {
    return prompt.to_owned();
  }
  let lines = job
    .get("instruction")
    .filter(|instruction| !instruction.is_null())
    .map(instruction_lines)
    .unwrap_or_default();

  match gate.reference(supervisor, lines).await {
    Ok(entries) => with_reference(prompt, &entries),
    Err(why) => {
      eprintln!("job: the gate's reading was not handed: {why}");

      prompt.to_owned()
    }
  }
}

/// The prompt every stage of a job opens on: the item as the launch read it — its title and what its work is to
/// reach — with its instruction first where it carries one. The item's background and the words it was asked in
/// are added to the investigation's send alone, and its notes and the rewrites a further instruction left behind
/// are no part of a launch (docs/api.md, 「assignments and jobs」).
pub fn prompt_of(item: &Value, instruction: Option<&Value>) -> String {
  let title = item.get("title").and_then(Value::as_str).unwrap_or("the item");
  let mut prompt = format!("# {title}\n\n");

  // The item's number, which every verb of the job naming its item takes (docs/api.md, 「assignments and jobs」).
  if let Some(id) = item.get("id").and_then(Value::as_i64) {
    prompt.push_str(&policy::job_prompt::JOB_PROMPT.item.replace("{item}", &id.to_string()));
    prompt.push_str("\n\n");
  }

  if let Some(instruction) = instruction {
    prompt.push_str(&instruction_prompt(instruction));
    prompt.push('\n');
  }

  let texts = &policy::job_prompt::JOB_PROMPT.texts;

  let goal = agency_server::item_words::goal(item);

  if !goal.trim().is_empty() {
    prompt.push_str(&format!("{}\n\n{}\n", texts.goal, goal.trim()));
  }

  prompt
}

/// A job's prompt with its title, its first line that opens a heading of the first level, in the worker's language
/// (docs/worker-language.md, 「What agency writes for a worker」); the prompt as it stands where it has no title.
pub async fn title_in_english(gate: &dyn agency_server::peers::gate::Gate, prompt: &str) -> String {
  let mut at = 0;

  for line in prompt.split_inclusive('\n') {
    if let Some(title) = line.trim_end_matches('\n').strip_prefix("# ") {
      let english = agency_server::worker_english::english_titles(gate, vec![title.to_owned()])
        .await
        .pop()
        .unwrap_or_default();
      let rest = &prompt[at + line.len()..];
      let ending = if line.ends_with('\n') { "\n" } else { "" };

      return format!("{}# {english}{ending}{rest}", &prompt[..at]);
    }

    at += line.len();
  }

  prompt.to_owned()
}

/// A job's prompt with a section under its title, the title being its first line that opens a heading of the
/// first level; the section stands first where it has none, and the prompt stands as it is where the section is
/// empty.
pub fn under_title(prompt: &str, section: &str) -> String {
  if section.is_empty() {
    return prompt.to_owned();
  }

  let mut at = 0;

  for line in prompt.split_inclusive('\n') {
    at += line.len();

    if line.starts_with("# ") {
      let rest = &prompt[at..];
      let blank = if rest.starts_with('\n') { 1 } else { 0 };
      let (head, tail) = prompt.split_at(at + blank);

      return format!("{head}{}{section}\n{tail}", if blank == 0 { "\n" } else { "" });
    }
  }

  format!("{section}\n{prompt}")
}

/// The job of an item a resume takes up, and the stage it goes on from: the newest job that ended short past its first
/// stage, or that is past its verification without its close, which keeps no stage and goes on from the last one,
/// with no job that ended with an answer after it (docs/job-review.md, 「A stopped job resumed」). Refused 409
/// `nothing-to-resume` where the item has none, since a job launched from the first stage is no resume.
async fn resumable(
  db: &sea_orm::DatabaseConnection,
  item_id: i64,
) -> Result<(i64, i64, usize, Arc<Pipeline>), Refused> {
  let row = one(
    db,
    r#"SELECT "id", "review_stage", "review_stages", "review_nodes" FROM "jobs"
       WHERE "item_id" = $1 AND "state" IN ('stopped', 'ended')
         AND (("review_stage" > 1 AND ("state" = 'stopped' OR "outcome" IS NOT NULL))
           OR ("review_stage" IS NULL AND "review_stages" IS NOT NULL))
         AND "id" >= COALESCE(
           (SELECT MAX("id") FROM "jobs" WHERE "item_id" = $1 AND "state" = 'ended' AND "outcome" IS NULL), 0)
       ORDER BY "id" DESC LIMIT 1"#,
    vec![item_id.into()],
  )
  .await?;

  if let Some(row) = row {
    // The plan's length, so the stage resumed reads its seat as that plan lays its stages out
    // (docs/job-review.md, 「Parts」).
    let count = row
      .try_get::<Option<String>>("", "review_stages")?
      .and_then(|text| serde_json::from_str::<Vec<String>>(&text).ok())
      .map_or(0, |stages| stages.len());
    let stage = row.try_get::<Option<i64>>("", "review_stage")?.unwrap_or(count as i64);

    if stage > 1 {
      let id: i64 = row.try_get("", "id")?;
      let pipeline = crate::job_review::pipeline_kept(row.try_get("", "review_nodes")?)
        .map_err(|why| Refused::failed(format!("job {id}: {why}")))?;

      return Ok((id, stage, count, pipeline));
    }
  }

  Err(
    Refused::new(
      StatusCode::CONFLICT,
      format!("item #{item_id} has no job past its first stage to resume; run it without `resume`"),
    )
    .with_code("nothing-to-resume"),
  )
}

/// The label that names the pipeline an item's job runs.
pub const PIPELINE_LABEL: &str = "pipeline";

/// The line a new job runs: the pipeline the item's `pipeline` label names, else the default one, at its latest
/// version. Refused 409 `no-pipeline` where it is removed or was never written, and never replaced by another.
async fn launched_pipeline(
  db: &sea_orm::DatabaseConnection,
  item: &Value,
) -> Result<Arc<Pipeline>, Refused> {
  let label = item["labels"][PIPELINE_LABEL].as_str();
  let found = crate::pipeline_store::chosen(db, label).await.map_err(|why| match why {
    crate::pipeline_store::Failure::Invalid(why) => {
      Refused::new(StatusCode::CONFLICT, why).with_code("pipeline-invalid")
    }
    crate::pipeline_store::Failure::Store(why) => Refused::failed(why),
  })?;
  let Some(pipeline) = found else {
    let named = match label.map(str::trim).filter(|label| !label.is_empty()) {
      Some(label) => format!("the pipeline {label}, which {PIPELINE_LABEL} names,"),
      None => "the default pipeline".to_owned(),
    };

    return Err(
      Refused::new(StatusCode::CONFLICT, format!("{named} is not defined or was removed"))
        .with_code("no-pipeline"),
    );
  };

  Ok(pipeline_graph::of(Some(&pipeline_graph::Progress {
    pipeline: pipeline.name,
    version: pipeline.version,
    nodes: Default::default(),
  })))
}

/// Run an item on its assigned worker.
pub struct CreateJob;

impl Route for CreateJob {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/jobs";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let asked = body(&mut call).await?;
    let assignment_id =
      number(&asked, "assignmentId").ok_or_else(|| bad("assignmentId (a number) is required"))?;
    let item_id = number(&asked, "itemId").ok_or_else(|| bad("itemId (a number) is required"))?;
    let lease_id = number(&asked, "leaseId").ok_or_else(|| bad("leaseId (a number) is required"))?;
    let holder = text(&asked, "holderName")?.trim().to_owned();
    let item = asked.get("item").cloned().ok_or_else(|| bad("item is required"))?;
    let instruction = instruction_of(asked.get("instruction").or_else(|| item.get("instruction")))?;
    let resume = asked.get("resume").and_then(Value::as_bool).unwrap_or(false);
    let db = &call.ground().db;
    let now = now_ms();

    release_ended(db).await?;
    let held = assignment(db, assignment_id).await?;
    let state = held["state"].as_str().unwrap_or_default();
    if state != "held" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("assignment {assignment_id} is {state}")));
    }
    if held["itemId"].as_i64() != Some(item_id) || held["holderName"].as_str() != Some(holder.as_str()) {
      return Err(Refused::new(
        StatusCode::CONFLICT,
        "the assignment holds another item or another holder",
      ));
    }
    let worker_name: String = held["workerName"].as_str().unwrap_or_default().to_owned();
    let lent_named = to_lend(call.ground(), &item, &worker_name).await?;

    holder_works_on(call.ground(), &holder, &worker_name, &lent_named).await?;
    // The item's own `role` label is still read and checked, though the plan's stage roles choose the run's role
    // (docs/repositories.md, 「An agent an item names」).
    let _ = item_role(&call.shared_ground(), item_id, &item).await?;
    // The launch is its holder's account's: a supervisor's owner's, or, for the queue's own take, which names the seat
    // it launches on as the holder, that seat's owner's, the account of the item it offered the seat to.
    let account = match agency_server::supervisors::named(db, &holder).await? {
      Some(supervisor) => supervisor.owner_account,
      None => agency_server::role_agents::named(db, &holder)
        .await?
        .and_then(|seat| seat.owner_account),
    };
    // What every stage of the plan names for its seat, kept on the job as this launch read the item: the first
    // stage's seat is taken now, and each later stage's is taken as its send goes out
    // (docs/repositories.md, 「An agent an item names」).
    let resumed = if resume { Some(resumable(db, item_id).await?) } else { None };
    let pipeline = match &resumed {
      Some((.., pipeline)) => pipeline.clone(),
      None => launched_pipeline(db, &item).await?,
    };
    // The job keeps the name and version of the pipeline it begins on, so an edit of the pipeline made while it
    // runs never reaches it (docs/api.md, 「Pipelines」).
    let pinned = crate::job_review::written_nodes(&pipeline_graph::Progress {
      pipeline: pipeline.name.clone(),
      version: pipeline.version,
      nodes: Default::default(),
    });
    let node_seats = node_seats_of(call.ground(), &pipeline, account)
      .await
      .map_err(|why| Refused::new(StatusCode::BAD_GATEWAY, why))?;
    let stage_seats = StageSeats::of(&pipeline, &item, account, &node_seats);
    let first_stage = resumed.as_ref().map_or(1, |&(_, stage, ..)| stage);
    let fallback_role = crate::job_review::first_stage_role(&pipeline);
    let stage_seat = resumed
      .as_ref()
      .and_then(|&(_, stage, count, _)| stage_seats.at(&pipeline, stage, count))
      .map(|(_, seat)| seat.clone());
    let first_role = stage_seat.as_ref().and_then(|seat| seat.role.clone()).unwrap_or(fallback_role);
    let first_seat = stage_seat.unwrap_or_else(|| stage_seats.first(&pipeline, &item, &first_role));
    let orderer = agency_server::queue::orderer::ordered_by_of(&item);
    let follow = orderer_has_road(&call.shared_ground(), orderer.as_deref()).await?
      || orderer_has_road(&call.shared_ground(), Some(holder.as_str())).await?;
    let seat =
      item_seat(&call.shared_ground(), item_id, &item, &first_seat, &first_role, account, follow).await?;
    // A launch of the item opens where the last session that worked on it left off (docs/sessions.md, 「The
    // handoff a job's session leaves」).
    let prompt = match crate::job_handoff::of_item(&call.shared_ground(), item_id).await {
      Some(handoff) => crate::job_handoff::ahead(&handoff, &prompt_of(&item, instruction.as_ref())),
      None => prompt_of(&item, instruction.as_ref()),
    };
    let room_id = number(&asked, "roomId")
      .or_else(|| number(&item, "roomId"))
      .or_else(|| item.get("scope").and_then(Value::as_str).and_then(|scope| scope.trim().parse().ok()))
      .or_else(|| number(&item, "scope"));
    // Agency starts no job by itself (docs/role-agents.md, 「Which agent a run takes」): a launch onto an agent
    // that carries a run is refused now rather than queued to start once the agent frees. The agent is chosen
    // and the job written in one transaction holding every candidate's row, so two launches never take one
    // free agent.
    let written = db.begin().await.map_err(|why| Refused::failed(why.to_string()))?;
    let item_agent = seat.take(&written, item_id).await?;
    let role = item_agent.role.clone();
    let item_model = item_agent.entry().map(|entry| Pin {
      provider: entry.provider,
      model: entry.model,
    });
    // The first stage runs on the seat this launch took, so its number is kept with it from the first read of
    // the job; each later stage's seat is kept as its send settles it (`stage_taken_of`).
    let taken = crate::job_review::TakenSeats::from([(
      first_stage,
      crate::job_review::TakenSeat {
        role: Some(role.clone()),
        agent: Some(item_agent.name.clone()),
        provider: item_model.as_ref().map(|named| named.provider.clone()),
        model: item_model.as_ref().map(|named| named.model.clone()),
      },
    )]);
    let taken = serde_json::to_string(&taken).ok();
    // A job is never refused for quota (docs/api.md, 「assignments and jobs」): where nothing in its walk can
    // answer now, it is taken and waits `starting`, held with the reason, until a road can. The walk read
    // here only says which chose the job's road: its agent's road is always one to follow.
    let taker = Taker {
      account: account.map(|owner| owner.to_string()),
      node: worker_node(call.ground(), &worker_name)
        .await
        .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why))?,
      place: stage_seats.place.clone(),
    };
    let resolution = road::for_job(
      call.ground(),
      Some(&role),
      Some(&worker_name),
      item_model.as_ref(),
      &[],
      orderer.as_deref().filter(|name| !name.is_empty()).or(Some(holder.as_str())),
      carrying_or_holder(call.ground(), item_agent.carrying(), &holder).await,
      &taker,
    )
    .await
    .map_err(|why| Refused::new(StatusCode::SERVICE_UNAVAILABLE, why))?;

    let row = one(
      &written,
      r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
              "room_id", "state", "token_count", "started_at", "prompt", "instruction", "role", "item_provider",
              "item_model", "chosen_by", "item_agent", "notes_through", "named_repositories", "ordered_by",
              "stage_seats", "stage_taken", "resumed_from", "review_nodes")
         VALUES ($1, $2, $3, $4, $5, $6, 'starting', 0, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18,
                 $19, $20, $21)
         RETURNING "id""#,
      vec![
        item_id.into(),
        lease_id.into(),
        holder.clone().into(),
        assignment_id.into(),
        worker_name.clone().into(),
        room_id.map(Into::into).unwrap_or(DbValue::BigInt(None)),
        now.into(),
        prompt.clone().into(),
        instruction.as_ref().map(Value::to_string).into(),
        role.into(),
        item_model.as_ref().map(|named| named.provider.clone()).into(),
        item_model.as_ref().map(|named| named.model.clone()).into(),
        resolution.chosen_by.map(|chosen| chosen.word().to_owned()).into(),
        Some(item_agent.name.clone()).into(),
        crate::job_words::notes_through(&item).into(),
        Some(lent_named.join(",")).filter(|named| !named.is_empty()).into(),
        // The launch keeps the supervisor the item names as the one that ordered it, which is who the job works
        // for from here: the seat the queue launched it on names itself as the holder and ordered nothing.
        orderer.into(),
        serde_json::to_string(&stage_seats).ok().into(),
        taken.into(),
        resumed.as_ref().map(|&(from, ..)| from).into(),
        pinned.into(),
      ],
    )
    .await?
    .ok_or_else(|| Refused::failed("the job was written but not answered"))?;
    let id: i64 = row.try_get("", "id")?;

    // A job that will wait is written waiting (docs/api.md, 「assignments and jobs」), so no answer or event
    // reads it as going out before its first send has asked. Its kind and the seat or road it waits behind are
    // written with the sentence, in the same write.
    if let Some(waits) =
      first_wait(call.ground(), id, &resolution, &item_agent.role, &item_agent.name, &worker_name).await
    {
      run(
        &written,
        r#"UPDATE "jobs" SET "held_for" = $1, "held_kind" = $2, "held_of" = $3 WHERE "id" = $4"#,
        vec![waits.why.into(), waits.kind.into(), waits.of.into(), id.into()],
      )
      .await?;
    }

    written.commit().await.map_err(|why| Refused::failed(why.to_string()))?;
    crate::watches::queue_idle::agent_told_let_go(db, item_id).await;
    crate::watches::queue_idle::no_candidate_told_let_go(db, item_id).await;

    // A new job of the item ends every job of it still live (docs/api.md, 「assignments and jobs」): one
    // job of an item works at a time, so a loop or a stalled job is never left running beside its
    // replacement, and its item and checkout move to the job that launched.
    let earlier = all(
      db,
      r#"SELECT "id" FROM "jobs"
         WHERE "item_id" = $1 AND "id" <> $2 AND "state" IN ('starting', 'running', 'reviewing')"#,
      vec![item_id.into(), id.into()],
    )
    .await?;

    for row in earlier {
      let Ok(old) = row.try_get::<i64>("", "id") else { continue };
      let why = policy::fill_marks(
        &policy::queue_words::QUEUE_WORDS.stops.superseded,
        &[("item", &item_id.to_string())],
      );

      if let Err(refused) = stop_job(call.ground(), &RunStops::of_call(&call), old, &why).await {
        eprintln!(
          "job of item #{item_id}: the job {old} it launched over was not stopped: {}",
          refused.error
        );
      }
    }

    run(
      db,
      r#"UPDATE "assignments" SET "state" = 'running', "changed_at" = $1 WHERE "id" = $2"#,
      vec![now.into(), assignment_id.into()],
    )
    .await?;
    let (mut member, _) = job(db, id).await?;

    carry_waiting(call.ground(), std::slice::from_mut(&mut member)).await;
    publish(call.ground(), "job.created", member.clone());

    // What the launch read of the item stands fixed while the job runs (docs/repositories.md, 「An agent an item
    // names」).
    let fixing = call.shared_ground();
    let agent = item_agent.name.clone();
    tokio::spawn(async move {
      crate::job_leases::hold_launch(fixing.vars(), id, lease_id, Some(&agent), &pipeline).await
    });

    let ground = call.shared_ground();
    let sessions = sessions::of_call(&call);
    tokio::spawn(async move { launch(ground, sessions, id).await });

    Ok(answer(StatusCode::CREATED, member))
  }
}

agency_server::moved!(CreateJob);

/// Whether a holder's work may stand on the repository of a checkout and on each repository lent beside it
/// (docs/api.md, 「assignments and jobs」): the holder's account, the supervisor's or the seat's it is, against each
/// repository's owner, refused 403 `foreign-repository` where they stand on different sides.
async fn holder_works_on(
  ground: &Ground,
  holder: &str,
  worker: &str,
  lent: &[String],
) -> Result<(), Refused> {
  let account = agency_server::supply::account_of(ground, holder).await?;
  let known = agency_server::queue::workers::workers(&ground.db).await?;
  let own = known
    .iter()
    .find(|checkout| checkout.name == worker)
    .map_or(worker, |checkout| checkout.repository());

  for name in std::iter::once(own).chain(lent.iter().map(String::as_str)) {
    agency_server::access::works_on(ground, account, name).await?;
  }

  Ok(())
}

/// The repositories an item's label names to be lent to its job, the job's own left out, each judged
/// (docs/api.md, 「assignments and jobs」): a repository the store holds, with a checkout on the machine the job's
/// own checkout stands on, and no more than the bound of checkouts one job holds, its own among them.
async fn to_lend(ground: &Ground, item: &Value, worker: &str) -> Result<Vec<String>, Refused> {
  let named = agency_server::repositories::named_repositories(&item["labels"]);

  if named.is_empty() {
    return Ok(named);
  }

  let known = agency_server::queue::workers::workers(&ground.db).await?;
  let own = known.iter().find(|checkout| checkout.name == worker);
  let own_repository = own.map_or(worker, |checkout| checkout.repository());
  let node = own.and_then(|checkout| checkout.node.as_deref());
  let mut lent: Vec<String> = vec![];

  // Each by the name its row holds now, so a name it stood under before a rename lends it as well.
  for asked in named {
    let Some(repository) = agency_server::repositories::named(&ground.db, &asked).await? else {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no repository is named {asked}"))
          .with_code("unknown-repository"),
      );
    };
    let makes_here = node.is_none() && repository.grows();
    let name = repository.name;

    if name == own_repository || lent.contains(&name) {
      continue;
    }

    // A repository whose base stands here makes a support checkout for the loan (docs/worker-slots.md, 「A
    // checkout for every launch」); any other lends one it keeps on the job's machine.
    if !makes_here && crate::control::loans::candidates(&known, &name, node).is_empty() {
      return Err(
        Refused::new(
          StatusCode::UNPROCESSABLE_ENTITY,
          format!("{name} is no repository with a checkout on this job's machine"),
        )
        .with_code("no-checkout-here"),
      );
    }

    lent.push(name);
  }

  if lent.len() + 1 > policy::workers::WORKERS.job_checkouts_most {
    return Err(crate::control::loans::too_many(policy::workers::WORKERS.job_checkouts_most));
  }

  Ok(lent)
}

/// The wait a job's first send will begin with, judged as the job is written (docs/api.md, 「assignments and
/// jobs」): the closed road's sentence where no road of its walk answers, as its send will wait for a road, else
/// the seat it waits for where the line would not let its first ask in. None where it would go straight out, or
/// where the line could not be read, its send then telling the wait as it begins.
async fn first_wait(
  ground: &Ground,
  id: i64,
  resolution: &road::Resolution,
  role: &str,
  agent: &str,
  worker: &str,
) -> Option<agency_server::job_hold::Hold> {
  let Some((taken, entry)) = resolution.going() else {
    return Some(agency_server::job_hold::Hold::bare(agency_server::job_hold::ROAD, resolution.brief()));
  };
  // The ask its first send makes (`OnSession::slot`), judged without being made: the same owner, road, agent
  // and checkout, and the same account: that of the agent its item named.
  let agent_account = match named_agent_account(&ground.db, agent).await {
    Ok(account) => account,
    Err(why) => {
      eprintln!("job {id}: whether its first ask would wait was not judged: {why}");
      return None;
    }
  };
  let asked = dispatch::Asked {
    request_key: format!("job-{id}-first"),
    owner: format!("{}{id}", dispatch::JOB_OWNER),
    wanted: dispatch::Wanted {
      role,
      path: None,
      fixed: Some(agency_server::order::Entry {
        provider: taken.provider.clone(),
        account: taken.account.clone(),
        model: taken.model.clone(),
        effort: entry.effort.clone(),
        thinking: None,
        thinking_budget: None,
        answer_tokens: None,
        advisor: None,
      }),
      agent: Some(agent),
    },
    place_key: Some(worker),
    account: agent_account.as_deref(),
    ..dispatch::Asked::default()
  };

  match seats::of(ground).first_waits(&asked).await {
    Ok(waits) => waits.then(|| {
      agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, agent, format!("{role} slot"))
    }),
    Err(why) => {
      eprintln!("job {id}: whether its first ask would wait was not judged: {why}");
      None
    }
  }
}

// The seat a job's send asks for, as its wait and its log name it.
fn seat_words(role: &str, agent: Option<&str>) -> String {
  match agent {
    Some(agent) => format!("the agent {agent} of the {role} role"),
    None => format!("a slot of the {role} role"),
  }
}

/// The work parts a run of `role` at a checkout is carried with on a road: its provider and model, and the
/// effort and answer ceiling the road's entry names for it. `orderer` is the supervisor the job works for, the one
/// that ordered its item, whose own variables the run holds, so it acts as that supervisor's account
/// (docs/agent-ownership.md, 「What the supervisor's row carries」).
#[allow(clippy::too_many_arguments)]
pub async fn role_work_parts(
  ground: &Ground,
  role: &str,
  worker_name: &str,
  orderer: &str,
  room: i64,
  name: &str,
  title: &str,
  entry: &Entry,
) -> Result<WorkParts, String> {
  let row = AgentRow::checkout_named(&ground.db, worker_name)
    .await
    .map_err(|why| why.detail)?
    .ok_or_else(|| format!("no worker is named {worker_name}"))?;
  let cwd = row.cwd.ok_or_else(|| format!("worker {worker_name} names no checkout directory"))?;
  let apart = Apart {
    provider: entry.provider.clone(),
    model: entry.model.clone(),
    effort: entry.effort.clone(),
    cwd,
    role: Some(role.to_owned()),
    road: Some(road_parts(entry)),
    ..Apart::default()
  };
  let asked = WorkAsk {
    name: Some(name.to_owned()),
    title: Some(title.to_owned()),
    chat: Some(room),
    unit: Some(name.to_owned()),
    orderer: Some(orderer.to_owned()),
    ..WorkAsk::default()
  };

  work_of(&ground.db, &ground.roots.data, worker_name, &apart, asked)
    .await
    .map_err(|why| why.detail)
}

// The road of a send's parts, carried on its session's start so a route lays the same parts on the send.
fn parts_road(parts: &WorkParts) -> RoadParts {
  RoadParts {
    answer_tokens: parts.mapping.answer_tokens,
    thinking: parts.mapping.thinking,
    thinking_budget: parts.mapping.thinking_budget,
    accounts: parts.accounts.clone(),
  }
}

/// The parts of a road entry a role's session goes out on: its answer ceiling, whether it thinks, its thinking's
/// cap, and the account it names.
pub(crate) fn road_parts(entry: &Entry) -> RoadParts {
  RoadParts {
    answer_tokens: entry.answer_tokens.and_then(|tokens| u64::try_from(tokens).ok()),
    thinking: entry.thinks(),
    thinking_budget: entry.thinking_budget,
    accounts: entry.account.iter().cloned().collect(),
  }
}

// The jobs this process carries now, from their launch until their end is written: one waiting for a road, or
// between one road and the next, has no live execution behind it and is still no job the process lost. Each job
// counts the marks held on it, since a send its end hands to the review may mark it again before the mark of the
// send that ended is let go.
static CARRYING: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<i64, usize>>> =
  std::sync::LazyLock::new(Default::default);

/// Whether this process carries a send of the job now, its own line's or a branch's.
pub fn is_carrying(id: i64) -> bool {
  carrying().contains_key(&id) || crate::job_branches::carries(id)
}

fn carrying() -> std::sync::MutexGuard<'static, std::collections::HashMap<i64, usize>> {
  CARRYING.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

// A mark that this process carries a send of a job, let go as it drops.
struct Carrying(i64);

impl Carrying {
  fn of(id: i64) -> Self {
    *carrying().entry(id).or_default() += 1;

    Self(id)
  }
}

impl Drop for Carrying {
  fn drop(&mut self) {
    let mut held = carrying();

    if let Some(marks) = held.get_mut(&self.0) {
      *marks -= 1;

      if *marks == 0 {
        held.remove(&self.0);
      }
    }
  }
}

// The run of one job: the worker's session started, the item's sends carried across its roads, and the
// job's end written, its assignment released, and an end that is no answer noted in the job's log. A job
// ended from outside while it waited for a road keeps the end written for it. The job stays carried until its
// end is written, so no pass that ends a job left running takes it in between.
async fn launch<S: Sessions + 'static>(ground: Arc<Ground>, sessions: Option<Arc<S>>, id: i64) {
  carry(ground, sessions, id, None).await;
}

/// A send a job's review asks for (docs/job-review.md, 「The sends the review asks for」): carried as the job's
/// first send is, in the job's own session where it can be resumed, and its end written as any job send's end
/// is, back into the review where it answered.
pub async fn carry_review_send<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  send: crate::job_review::ReviewSend,
) {
  carry(ground, sessions, id, Some(send)).await;
}

// One send of a job carried, its end written, and the send its review hands back carried on.
async fn carry<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  send: Option<crate::job_review::ReviewSend>,
) {
  let _carried = Carrying::of(id);
  let ended = launched(&ground, sessions.clone(), id, send).await;

  if was_let_go(&ended) {
    return launched_again(ground, sessions, id, Carrying::of(id)).await;
  }

  let handed = finish(&ground, sessions.clone(), id, ended).await;

  agency_server::places::base_mains::after_send(&ground);
  agency_server::places::workspace::after_send(&ground);

  if let (Some(sessions), Some(handed)) = (sessions, handed) {
    crate::job_review::carried_on(ground, sessions, id, handed).await;
  }
}

/// The words of the send a job carries, kept on its row until that send comes back from its session, or let go
/// (docs/api.md, 「assignments and jobs」): a server that starts launches a job whose send had not gone out again
/// from them. A store that would not take them is said and stops nothing.
pub(crate) async fn keep_owed_words(db: &sea_orm::DatabaseConnection, id: i64, words: Option<&str>) {
  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "owed_words" = $1 WHERE "id" = $2"#,
    vec![words.map(str::to_owned).into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the words of its send were not kept: {why}");
  }
}

// The words of the send a job carries, as its row keeps them.
async fn kept_owed_words(db: &sea_orm::DatabaseConnection, id: i64) -> Option<String> {
  one(db, r#"SELECT "owed_words" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<String>>("", "owed_words")
    .ok()
    .flatten()
}

/// Every job whose send had not gone out when the process before this one went away, launched again from what
/// its row keeps (docs/api.md, 「assignments and jobs」): one still `starting`, one `running` with the words of
/// a send that never came back from its session, and one `reviewing` whose review's send was still taking its
/// checkout back. A job this process carries, or whose send is kept in flight for the pickup, is left; so is a
/// `running` job whose checkout stands on another machine. Each is marked carried before this answers, so the
/// pass that ends a job left running, which runs next, leaves it. Answers how many were launched again.
pub async fn resume_launches<S: Sessions + 'static>(
  ground: &Arc<Ground>,
  sessions: Option<Arc<S>>,
) -> usize {
  let rows = match all(
    &ground.db,
    r#"SELECT "id", "state", "worker_name", "run_name", "run_id", "report", "review_session", "owed_words"
       FROM "jobs"
       WHERE "state" = 'starting'
          OR ("state" = 'running' AND "owed_words" IS NOT NULL)
          OR ("state" = 'reviewing' AND "review_step" IS NOT NULL AND "owed_words" IS NOT NULL)
       ORDER BY "id""#,
    vec![],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("agency: the jobs whose send had not gone out were not read: {why}");
      return 0;
    }
  };
  let mut resumed = 0;

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let state: String = row.try_get("", "state").unwrap_or_default();
    let worker: String = row.try_get("", "worker_name").unwrap_or_default();
    let run_name: Option<String> = row.try_get("", "run_name").ok().flatten();
    let run_id: Option<i64> = row.try_get("", "run_id").ok().flatten();
    let reported = row.try_get::<Option<String>>("", "report").ok().flatten().is_some();
    let continues = row.try_get::<Option<String>>("", "review_session").ok().flatten().is_some();

    if is_carrying(id) {
      continue;
    }

    if reattached(ground, id).await {
      continue;
    }

    if let Some(run_name) = run_name.as_deref().filter(|name| !name.is_empty())
      && agency_server::run_pickup::kept(&ground.db, run_name).await
    {
      continue;
    }

    if state == "running" && on_node(ground, &worker).await {
      println!("job {id}: not launched again: its worker {worker} stands on another machine");
      continue;
    }

    // A send that went out and never came back left its run in the ledger open: it is closed as cut, and the
    // job's next send opens its own.
    if state == "running" {
      cut(ground, run_id).await;
    }

    let carried = Carrying::of(id);

    noted_line(ground, id, RESUMED).await;
    println!("job {id}: launched again after agency restarted, {state}");

    let ground = ground.clone();
    let sessions = sessions.clone();

    tokio::spawn(go_again(ground, sessions, id, reported || continues, carried));

    resumed += 1;
  }

  resumed
}

/// Whether the end of the job's send is still to be heard: no send of the job is carried here and the run its
/// last send opened stands open.
pub(crate) async fn end_unheard(ground: &Ground, id: i64) -> bool {
  if is_carrying(id) {
    return false;
  }

  let Ok((member, _)) = job(&ground.db, id).await else { return false };

  run_open(&ground.db, member["runId"].as_i64()).await
}

// Whether the run the ledger holds under this number stands open.
async fn run_open(db: &sea_orm::DatabaseConnection, run: Option<i64>) -> bool {
  match run.filter(|run| *run > 0) {
    Some(run) => run_ledger::read(db, run)
      .await
      .map(|held| held.is_some_and(|held| held.finished_at.is_none()))
      .unwrap_or(false),
    None => false,
  }
}

/// The ledger run of a send that never came back closed as cut, where it stands open.
pub(crate) async fn cut(ground: &Ground, run: Option<i64>) {
  if let Some(run) = run
    && run_open(&ground.db, Some(run)).await
  {
    closed(ground, run, agency_server::run_sweep::CUT, None, None).await;
  }
}

/// Whether the end of the send that went out into `session` as `run_name`, with `ledger` as its run, is still to be
/// had from that session, going there or ended unheard; an error where the session cannot be read.
pub(crate) async fn send_followed(
  ground: &Ground,
  sessions: &JobSessions,
  id: i64,
  session: &SessionId,
  run_name: &str,
  ledger: Option<i64>,
) -> Result<bool, String> {
  let going = match sessions.run_going(session).await {
    Ok(going) => going.is_some_and(|run| run == run_name),
    Err(fault) if fault.kind == FaultKind::Unknown => false,
    Err(fault) => return Err(fault.message),
  };
  let key = sessions::send_key(id, &session.0);

  Ok(
    going
      || (run_open(&ground.db, ledger).await
        && agency_server::send_keys::kept(&ground.db, &session.0, &key).await.is_some()),
  )
}

// Where the pipeline stands apart and was started again under a job's send, agency carries the send on: it goes
// in the job's session under the job's run name, or ended there while nothing here heard it. The job is then
// carried again, waiting on that send under the key it went out under, and its end written as a send picked up
// is. Answers whether the job's send is so followed, or cannot yet be told apart from one that is.
async fn reattached(ground: &Ground, id: i64) -> bool {
  if crate::agency::apart().is_none() {
    return false;
  }

  let Some(sessions) = sessions::of_ground(ground) else { return false };
  let Ok((member, prompt)) = job(&ground.db, id).await else { return false };
  let named = |field: &str| member[field].as_str().filter(|text| !text.is_empty()).map(str::to_owned);
  let (Some("running"), Some(session), Some(run_name)) =
    (member["state"].as_str(), named("sessionId"), named("runName"))
  else {
    return false;
  };
  let session = SessionId(session);
  match send_followed(ground, &sessions, id, &session, &run_name, member["runId"].as_i64()).await {
    Ok(true) => {}
    Ok(false) => return false,
    Err(why) => {
      eprintln!("job {id}: left as it stands, its session not read: {why}");
      return true;
    }
  }

  let carried = Carrying::of(id);
  let ground = sessions.ground();
  let mark = JobMark {
    job: id,
    item: member["itemId"].as_i64(),
  };
  let words = kept_owed_words(&ground.db, id).await.unwrap_or(prompt);

  println!("job {id}: its send in {} is waited on again", session.0);

  tokio::spawn(async move {
    let Some(over) = sessions.over() else { return };
    let attached = over.attach(&session, mark, words).await;
    let kept = crate::job_words::carried_before(&ground.db, id).await;
    let taken = roads_kept(&ground, id)
      .await
      .and_then(|(roads, _)| roads.last().map(|road| road.0.clone()));
    let end = match attached {
      Ok(end) if let_go(&end) => {
        if let Some(taken) = &taken {
          settle_let_go(&ground, id, taken, None, &end, kept, &run_name).await;
        } else {
          kept.left(&ground.db).await;
        }

        let ledger = member["runId"].as_i64().unwrap_or_default();

        closed(&ground, ledger, agency_server::run_sweep::CUT, None, None).await;
        launched_again(sessions.ground(), Some(sessions.clone()), id, carried).await;
        return;
      }
      Ok(end) => {
        if road::stopped_answering(&end, JOB_WORK_KEY).is_some() {
          kept.left(&ground.db).await;
        } else {
          kept.taken(&ground.db, id, &run_name).await;
        }

        end
      }
      Err(fault) => {
        kept.left(&ground.db).await;
        SendEnd::failed(run_name, fault.message, None)
      }
    };
    let _carried = carried;

    if let Some(taken) = &taken {
      crate::job_review::session_left(&ground.db, id, taken, &end).await;
    }

    job_send_ended(&ground, id, end).await;
  });

  true
}

// A job's send carried again from the words its row keeps, the job marked carried meanwhile: a job that never
// reported carries its first send; one that did, or that keeps a session to continue as a job whose program did
// not outlive the restart does, carries its send as one its review asks for, on the session it keeps.
// Boxed, since the launch it makes comes back here where agency lets its send go.
fn go_again<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  continues: bool,
  carried: Carrying,
) -> Asked<'static> {
  Box::pin(async move {
    let _carried = carried;

    if continues {
      crate::job_review::resumed_send(ground, sessions, id).await;
    } else {
      launch(ground, sessions, id).await;
    }
  })
}

// What a send comes to where agency let it go at its restart and the pipeline, standing apart, lived on: no end of
// the job, which goes out again.
const LET_GO: &str = "agency let the job's send go at its restart";

// Whether a send's end is agency's word that it let the send go. In agency's own process no send lives to hear it.
fn let_go(end: &SendEnd) -> bool {
  crate::agency::apart().is_some() && end.ending.as_deref() == Some(agency_server::run_pickup::LET_GO)
}

pub(crate) fn was_let_go(ended: &Result<Option<Ended>, String>) -> bool {
  matches!(ended, Err(why) if why == LET_GO)
}

// What agency's own process keeps of a send it let go, kept here: the session its program worked in for the job's
// next send, with the words that open it, and the job's kept words left for that send where no program took them.
async fn settle_let_go(
  ground: &Ground,
  id: i64,
  taken: &Road,
  effort: Option<String>,
  end: &SendEnd,
  kept: crate::job_words::Carried,
  run_name: &str,
) {
  let Some(session) = end.continues.clone() else {
    kept.left(&ground.db).await;
    return;
  };
  let worked = agency_server::job_listener::Resumed {
    provider: taken.provider.clone(),
    account: taken.account.clone(),
    model: taken.model.clone(),
    session,
    effort,
    prefix: None,
  };

  crate::job_review::keep_resumption(&ground.db, id, &worked, &RESIDENT_RUN.resumed_words).await;
  kept.taken(&ground.db, id, run_name).await;
}

// The job launched again from what its row keeps, as a server that starts launches it.
async fn launched_again<S: Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  carried: Carrying,
) {
  let continues = keeps_a_session(&ground.db, id).await;

  noted_line(&ground, id, RESUMED).await;
  println!("job {id}: launched again after agency restarted");
  tokio::spawn(go_again(ground, sessions, id, continues, carried));
}

// Whether a job that goes out again goes on as a send its review asks for: it has reported, or keeps a session to
// continue.
async fn keeps_a_session(db: &sea_orm::DatabaseConnection, id: i64) -> bool {
  one(db, r#"SELECT "report", "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .is_some_and(|row| {
      ["report", "review_session"]
        .iter()
        .any(|column| row.try_get::<Option<String>>("", column).ok().flatten().is_some())
    })
}

/// What a job launched again after agency's restart says in its log.
pub const RESUMED: &str =
  "agency restarted before this job's send went out, so the job is launched again from what its row keeps.";

// Whether a job's checkout stands on another machine, whose runs are no record this machine keeps.
async fn on_node(ground: &Ground, worker: &str) -> bool {
  agency_server::queue::workers::worker_row(&ground.db, worker)
    .await
    .ok()
    .flatten()
    .and_then(|checkout| checkout.node)
    .is_some_and(|node| !node.trim().is_empty())
}

/// A job's send that ended after the process that launched it went away, ended as the launch would have
/// ended it (docs/api.md, 「assignments and jobs」): its run closed with the send's end, the job ended with
/// its report, its assignment released, its lease returned and its end told to the room.
pub async fn job_send_ended(ground: &Ground, id: i64, end: agent_session::SendEnd) {
  let ledger = match job(&ground.db, id).await {
    Ok((member, _)) => member["runId"].as_i64().unwrap_or_default(),
    Err(why) => {
      eprintln!("job {id}: its send's end was not written: {}", why.error);
      return;
    }
  };
  noted_cause(ground, id, &end).await;

  if waits_for_road(ground, id, ledger, &end).await {
    return;
  }

  let ended = ended_of(ground, ledger, end).await;
  let carried = Carrying::of(id);
  let handed = finish(ground, None::<Arc<JobSessions>>, id, Ok(Some(ended))).await;

  // A stage moved to another seat while its send was picked up goes on at the new seat, as a send the process
  // that launched it carried would have.
  if let (Some(handed), Some(sessions)) = (handed, sessions::of_ground(ground)) {
    tokio::spawn(async move {
      let _carried = carried;

      crate::job_review::carried_on(sessions.ground(), sessions, id, handed).await;
    });
  }
}

/// What the end of a branch's send taken up from the process before comes to, its run closed with it: an error that
/// sends the branch out again where agency let the send go, or its road stopped answering for a while, as while
/// agency's gateway restarts.
pub(crate) async fn branch_send_taken_up(
  ground: &Ground,
  ledger: i64,
  end: agent_session::SendEnd,
) -> Result<Option<Ended>, String> {
  let unserved = road::stopped_answering(&end, JOB_WORK_KEY).is_some_and(|stopped| {
    matches!(
      road::BlockKind::of_words(&stopped),
      Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. })
    )
  });

  if let_go(&end) || unserved {
    closed(ground, ledger, agency_server::run_sweep::CUT, None, send_spent(&end)).await;

    return Err(LET_GO.to_owned());
  }

  Ok(Some(ended_of(ground, ledger, end).await))
}

// A job's send picked up across agency's restart that ended on its road unable to serve now — the connection
// refused or a server error, as while agency's gateway restarts — ends no job, as the live carrying's send does
// not (docs/sessions.md, 「A restart hands the session over」): the road is left with its block, the send's run
// closed in the ledger, and the job kept running with the words of its next send, the road's stop ahead of the
// words the send carried, to go on in the session the pickup kept once the road answers again. It goes on
// through the session contract where one stands, and otherwise through the launches that follow the pickup at
// the server's start. A job asked to stop, whose road is not known or whose road no failure blocks ends as its
// send did. Answers whether the job waits.
async fn waits_for_road(ground: &Ground, id: i64, ledger: i64, end: &agent_session::SendEnd) -> bool {
  let Some(stopped) = road::stopped_answering(end, JOB_WORK_KEY) else {
    return false;
  };

  if !matches!(
    road::BlockKind::of_words(&stopped),
    Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. })
  ) {
    return false;
  }

  if agency_server::queue::stops::job_stop_reason(&ground.db, id)
    .await
    .ok()
    .flatten()
    .is_some()
    || called_off(ground, id).await
  {
    return false;
  }

  let Some(taken) = roads_kept(ground, id)
    .await
    .and_then(|(roads, _)| roads.last().map(|(road, _)| road.clone()))
  else {
    return false;
  };

  // The road's block is what holds the job until the road answers; a road no failure blocks, one on a provider
  // that holds logins, has nothing to wait on.
  road::leave(ground, &taken, &stopped).await;

  if road::block_until(ground, &taken).await.is_none() {
    return false;
  }

  let carried = match kept_owed_words(&ground.db, id).await {
    Some(words) => words,
    None => match job(&ground.db, id).await {
      Ok((_, prompt)) => prompt,
      Err(_) => return false,
    },
  };
  let line = policy::fill_marks(
    &policy::roads::ROADS.job.picked_up_waits,
    &[("road", &taken.words()), ("why", &stopped)],
  );

  noted_line(ground, id, &line).await;
  eprintln!("job {id}: {line}");
  closed(ground, ledger, "failed", None, send_spent(end)).await;
  keep_owed_words(&ground.db, id, Some(&continued(&taken, &stopped, &carried))).await;

  if let Some(sessions) = sessions::of_ground(ground) {
    let continues = keeps_a_session(&ground.db, id).await;

    tokio::spawn(go_again(sessions.ground(), Some(sessions), id, continues, Carrying::of(id)));
  }

  true
}

// A job's end written whole, however its send came to it: a job a stop marked ends stopped with the stop's
// reason, and nothing is written where the job was ended from outside, while it waited for a road or after.
async fn finish<S: Sessions + 'static>(
  ground: &Ground,
  sessions: Option<Arc<S>>,
  id: i64,
  ended: Result<Option<Ended>, String>,
) -> Option<crate::job_review::Handover> {
  let stop = agency_server::queue::stops::job_stop_reason(&ground.db, id).await.ok().flatten();
  // A stop over the send outranks a move of its stage's seat: the job ends, and nothing is handed back.
  let moved = match stop {
    Some(_) => None,
    None => agency_server::queue::stops::job_move_reason(&ground.db, id).await.ok().flatten(),
  };
  let whole = agency_server::queue::stops::send_was_whole(&ground.db, id).await.unwrap_or(false);

  let _ = agency_server::queue::stops::clear_job_stop(&ground.db, id).await;
  let _ = agency_server::queue::stops::clear_job_move(&ground.db, id).await;
  let _ = agency_server::queue::stops::clear_send_whole(&ground.db, id).await;
  // The alike-call run the job's sends shared is let go with the job.
  let _ = agency_server::queue::settings::forget(
    &ground.db,
    &agency_server::job_run::claude::send::job_clock_key(id),
  )
  .await;

  // What it kept of its checks is let go with it, and a mark put on it is cleared.
  let item = one(&ground.db, r#"SELECT "item_id" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<i64>("", "item_id").ok())
    .unwrap_or_default();

  crate::job_checks::ended(&ground.db, ground.vars(), id, item).await;

  if ended_outside(ground, id).await {
    return None;
  }

  if let Some(why) = moved {
    return moved_on(ground, id, ended, &why, whole).await;
  }

  let (state, outcome, report, spent) = match (stop, ended) {
    (Some(why), ended) => {
      let ended = ended.ok().flatten();

      // The send's answer to the stop words is the job's handoff (docs/sessions.md, 「The handoff a job's
      // session leaves」); a send that ended with none leaves its run log instead.
      handoff_noted(ground, id, &ended).await;

      let spent = ended.and_then(|(_, _, _, spent)| spent);

      println!("job {id}: stop consumed: {}", why.trim());

      ("stopped".to_owned(), Some("stopped".to_owned()), Some(why), spent)
    }
    (None, Ok(Some(end))) => end,
    (None, Ok(None)) => return None,
    (None, Err(why)) => ("stopped".to_owned(), Some("failed".to_owned()), Some(why), None),
  };

  // What was said into the job's send while it ran stands in its report, read off its run's own log.
  let report = match crate::words::with_words(&ground.db, id, report.clone()).await {
    Ok(report) => report,
    Err(why) => {
      eprintln!("job {id}: the words said into its send were not added to its report: {}", why.detail);

      report
    }
  };

  // An answered send ends no job: its report goes to the job's review (docs/job-review.md), and where the stage
  // it reports ran on, the next stage's send is handed back here for the caller that stands the places to carry it
  // (docs/job-review.md, 「A stage that is not examined runs on」).
  if state == "ended" && outcome.is_none() {
    return crate::job_review::reported(
      ground,
      id,
      report.as_deref().unwrap_or_default(),
      spent,
      sessions.is_some(),
    )
    .await;
  }

  written_end(ground, id, &state, outcome, report, spent).await;

  None
}

// A job whose stage was asked to move to another seat while its send was carried (docs/job-review.md, 「A stage
// moved to another seat」): the send is cut and what it did is dropped, and the job goes on at the same stage. The
// stage is handed back to be carried on its new seat, a new session opening on the words the cut send went out
// with, which carry the handoff last noted ahead of them, in the same checkout.
async fn moved_on(
  ground: &Ground,
  id: i64,
  ended: Result<Option<Ended>, String>,
  why: &str,
  whole: bool,
) -> Option<crate::job_review::Handover> {
  let ended = ended.ok().flatten();

  spent_added(&ground.db, id, ended.and_then(|(_, _, _, spent)| spent)).await;
  hold_job(ground, id, None, false).await;

  let (member, prompt) = job(&ground.db, id).await.ok()?;

  // The cancellation raised over the send's run to ask it to end is taken back, or the next send's name would
  // be refused.
  if let Some(name) = member["runName"].as_str().filter(|name| !name.is_empty()) {
    let _ = agency_server::queue::cancels::take_back(&ground.db, name).await;
  }

  // The words the cut send went out with stand as the new seat's words, with no handoff noted afresh from what the
  // cut send answered or its log: what it did is dropped.
  let carried = kept_owed_words(&ground.db, id).await.unwrap_or(prompt);
  let words = carried;
  // A send that went out on words of its own, which carry the job's prompt, goes on in a new session opened on those
  // words; a send that continued a session of its stage goes on in a new one on the job's record of that stage.
  let fresh = whole;

  keep_owed_words(&ground.db, id, Some(&words)).await;
  noted_line(ground, id, why).await;
  println!("job {id}: {why}");
  publish(ground, "job.changed", member);

  Some(crate::job_review::Handover {
    words,
    session: None,
    fresh,
    branches: false,
  })
}

// What a send spent added to its job's row, where the job goes on after it.
pub(crate) async fn spent_added(db: &sea_orm::DatabaseConnection, id: i64, spent: Option<Spent>) {
  let Some(spent) = spent else { return };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "token_count" = COALESCE("token_count", 0) + $1,
         "input_tokens" = CASE WHEN $2::bigint IS NULL THEN "input_tokens" ELSE COALESCE("input_tokens", 0) + $2 END,
         "output_tokens" = CASE WHEN $3::bigint IS NULL THEN "output_tokens" ELSE COALESCE("output_tokens", 0) + $3 END,
         "cache_read_tokens" = CASE WHEN $4::bigint IS NULL THEN "cache_read_tokens"
           ELSE COALESCE("cache_read_tokens", 0) + $4 END,
         "cache_write_tokens" = CASE WHEN $5::bigint IS NULL THEN "cache_write_tokens"
           ELSE COALESCE("cache_write_tokens", 0) + $5 END
       WHERE "id" = $6"#,
    vec![
      spent.total().into(),
      spent.input_tokens.into(),
      spent.output_tokens.into(),
      spent.cache_read_tokens.into(),
      spent.cache_write_tokens.into(),
      id.into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: what its send spent was not added: {why}");
  }
}

// The handoff of a send asked to end, its answer or else the job's run log, noted on the job's item.
async fn handoff_noted(ground: &Ground, id: i64, ended: &Option<Ended>) -> crate::job_handoff::Handoff {
  let answer = ended.as_ref().and_then(|(state, outcome, report, _)| {
    (state == "ended" && outcome.is_none()).then_some(report.as_deref()).flatten()
  });
  let handoff = match crate::job_handoff::answered(answer) {
    Some(handoff) => handoff,
    None => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.no_answer).await,
  };

  job_handoff_noted(ground, id, &handoff).await;

  handoff
}

// A handoff noted on the item of the job it was written for.
async fn job_handoff_noted(ground: &Ground, id: i64, handoff: &crate::job_handoff::Handoff) {
  if let Ok((member, _)) = job(&ground.db, id).await
    && let Some(item) = member["itemId"].as_i64()
  {
    crate::job_handoff::noted(ground, id, item, handoff).await;
  }
}

/// A job's end written: its state, outcome and report, what its last send spent added to the rest, the check due
/// let go with it, its slot given back, its assignment released, and its end delivered to its item's orderer
/// (docs/api.md, 「assignments and jobs」).
pub(crate) async fn written_end(
  ground: &Ground,
  id: i64,
  state: &str,
  outcome: Option<String>,
  report: Option<String>,
  spent: Option<Spent>,
) {
  let now = now_ms();

  println!("job {id}: ended {state}, outcome {}", outcome.as_deref().unwrap_or("answered"));

  // What the job's sends kept between them goes with the job: a word that its work is done no send's end took, and
  // the mark of the words its reports told. A send's end reads both, so they are let go here and nowhere sooner.
  let _ = crate::job_review::forget_said(&ground.db, id).await;
  let _ = agency_server::queue::settings::forget(&ground.db, &crate::words::told_key(id)).await;

  if let Some(outcome) = &outcome {
    noted(ground, id, outcome, report.as_deref()).await;
  }

  if let Err(why) = run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "state" = $1, "outcome" = $2, "report" = $3, "ended_at" = $5,
           "review_check" = NULL, {SPENT_ADDED}
         WHERE "id" = $6"#
    ),
    vec![
      state.to_owned().into(),
      outcome.clone().into(),
      report.clone().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      now.into(),
      id.into(),
      spent.and_then(|spent| spent.input_tokens).into(),
      spent.and_then(|spent| spent.output_tokens).into(),
      spent.and_then(|spent| spent.cache_read_tokens).into(),
      spent.and_then(|spent| spent.cache_write_tokens).into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its end was not written: {why}");
  }

  add_job_cost(&ground.db, id, spent, None).await;
  seats::of(ground).job_ended(id, &ending(state, outcome.as_deref())).await;

  if let Ok((member, _)) = job(&ground.db, id).await {
    let assignment_id = member["assignmentId"].as_i64().unwrap_or_default();

    if let Err(why) = release(&ground.db, assignment_id).await {
      eprintln!("job {id}: its assignment {assignment_id} was not released: {}", why.error);
    }

    // What the job left in its support checkout is parked and cleared for the next job (docs/worker-slots.md,
    // 「A support checkout after its job」); a launch there waits for it on the checkout's lock.
    if state != "reviewing"
      && let Some(worker) = member["workerName"].as_str()
      && let Err(why) = agency_server::places::checkouts::clear_after_job(ground, worker).await
    {
      eprintln!("job {id}: its checkout {worker} was not cleared: {why}");
    }

    crate::job_end::delivered(ground, &member).await;
    publish(ground, if state == "ended" { "job.ended" } else { "job.changed" }, member);
  }
}

/// What a job's send spent added to what its earlier sends spent: `$4` the total, `$7` to `$10` the input,
/// output, cache-read and cache-write tokens, each figure left as it stood where the send reported none.
pub const SPENT_ADDED: &str = r#""token_count" = COALESCE("token_count", 0) + $4,
  "input_tokens" = CASE WHEN $7::bigint IS NULL THEN "input_tokens" ELSE COALESCE("input_tokens", 0) + $7 END,
  "output_tokens" = CASE WHEN $8::bigint IS NULL THEN "output_tokens" ELSE COALESCE("output_tokens", 0) + $8 END,
  "cache_read_tokens" = CASE WHEN $9::bigint IS NULL THEN "cache_read_tokens"
    ELSE COALESCE("cache_read_tokens", 0) + $9 END,
  "cache_write_tokens" = CASE WHEN $10::bigint IS NULL THEN "cache_write_tokens"
    ELSE COALESCE("cache_write_tokens", 0) + $10 END"#;

/// What a job's sends cost added to its row, in millionths of a dollar, and the supply source its last send took
/// (docs/run-records.md, 「The run ledger」); nothing where the send reported no cost and took no source.
pub async fn add_job_cost(
  db: &sea_orm::DatabaseConnection,
  id: i64,
  spent: Option<Spent>,
  source: Option<&str>,
) {
  let cost = spent.map(|spent| spent.cost_micros).filter(|cost| *cost > 0);

  if cost.is_none() && source.is_none() {
    return;
  }

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET
         "cost_micros" = CASE WHEN $2::bigint IS NULL THEN "cost_micros" ELSE COALESCE("cost_micros", 0) + $2 END,
         "supply_source" = COALESCE($3, "supply_source")
       WHERE "id" = $1"#,
    vec![id.into(), cost.into(), source.map(str::to_owned).into()],
  )
  .await
  {
    eprintln!("job {id}: its cost was not written: {}", why.detail);
  }
}

// The reason a job's end gives its slot back with: its state and, where it names one, its outcome.
fn ending(state: &str, outcome: Option<&str>) -> String {
  match outcome.filter(|outcome| !outcome.is_empty() && *outcome != state) {
    Some(outcome) => format!("{state}, {outcome}"),
    None => state.to_owned(),
  }
}

/// How long after it began a job is old enough to be read as gone when no live execution stands behind it:
/// past any launch window, so a launch still placing its send is never mistaken for one the process lost.
pub const REAP_GRACE_MS: i64 = 2 * 60 * 1000;

/// What a stopped job's report says where its stop named no reason.
pub const STOPPED: &str = "The job was stopped from outside before it finished.";

/// What a job with no live execution behind it is told: the process that ran it went away.
pub const REAPED: &str = "The agency process that ran this job went away before the job could write its own end (a restart), so the job is stopped.";

// A job's live execution: an open execution row of its worker's, laid on the worker line, begun at the job's
// own start. The worker runs one job at a time, so one that begins in the job's first minute is its own.
async fn live_execution(
  db: &sea_orm::DatabaseConnection,
  worker: &str,
  started_at: i64,
) -> Result<bool, Refused> {
  Ok(
    agency_server::door::execution::worker_open_between(
      db,
      worker,
      started_at - 1_000,
      started_at + 60_000,
    )
    .await?,
  )
}

/// A job found `starting` or `running` with no live execution behind it, ended as stopped with the reason
/// (docs/api.md, 「assignments and jobs」): the process that ran it went away, so no later end would ever be
/// written. Its assignment is released, its open run closed, its lease returned and its report told to the
/// room, exactly as any other end. A job whose worker stands on another machine is left, since its execution
/// is no record this machine keeps. Answers how many jobs ended.
pub async fn reap_stale(ground: &Ground) -> Result<usize, Refused> {
  // Before any job is ended below, whose own release says more than its row does.
  ended_seats_given_back(ground).await?;

  let now = now_ms();
  let rows = all(
    &ground.db,
    r#"SELECT "id", "worker_name", "assignment_id", "run_id", "run_name", "started_at", "state"
       FROM "jobs" WHERE "state" IN ('starting', 'running') ORDER BY "id""#,
    vec![],
  )
  .await?;
  let mut reaped = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id")?;
    let worker: String = row.try_get("", "worker_name")?;
    let run_id: Option<i64> = row.try_get("", "run_id")?;
    let started_at: i64 = row.try_get("", "started_at")?;
    let state: String = row.try_get("", "state")?;

    if now - started_at < REAP_GRACE_MS || is_carrying(id) || reattached(ground, id).await {
      continue;
    }

    // A worker on a node runs elsewhere: its execution is no row this machine holds.
    let node: Option<String> = agency_server::queue::workers::worker_row(&ground.db, &worker)
      .await?
      .and_then(|checkout| checkout.node)
      .filter(|node| !node.trim().is_empty());

    if node.is_some() {
      println!("job {id}: left {state}: its worker {worker} stands on {}", node.unwrap_or_default());
      continue;
    }

    // A send kept in flight is the pickup's: it hands the job its end once the send's record holds one.
    let run_name: Option<String> = row.try_get("", "run_name").ok().flatten();

    if let Some(run_name) = run_name.filter(|name| !name.is_empty())
      && agency_server::run_pickup::kept(&ground.db, &run_name).await
    {
      continue;
    }

    let live = live_execution(&ground.db, &worker, started_at).await?;
    let run_open = match run_id.filter(|run| *run > 0) {
      Some(run) => run_ledger::read(&ground.db, run)
        .await
        .map(|held| held.is_some_and(|held| held.finished_at.is_none()))
        .unwrap_or(false),
      None => false,
    };

    if live && (run_open || run_id.is_none()) {
      continue;
    }

    let report = format!("{REAPED} It was {state} when the process ended.");

    if run(
      &ground.db,
      r#"UPDATE "jobs" SET "state" = 'stopped', "outcome" = 'stopped', "report" = $1, "ended_at" = $2
         WHERE "id" = $3 AND "state" IN ('starting', 'running')"#,
      vec![report.clone().into(), now.into(), id.into()],
    )
    .await?
      == 0
    {
      continue;
    }

    noted(ground, id, "stopped", Some("the agency process that ran it went away (a restart)")).await;
    seats::of(ground)
      .job_ended_aside(id, "stopped: the agency process that ran it went away")
      .await;

    if let Some(assignment) = row.try_get::<Option<i64>>("", "assignment_id").ok().flatten()
      && assignment > 0
      && let Err(why) = release(&ground.db, assignment).await
    {
      eprintln!("job {id}: its assignment {assignment} was not released: {}", why.error);
    }

    if let Some(run_id) = run_id.filter(|run| *run > 0) {
      let closing = Closing {
        finished_at: now,
        outcome: "stopped".to_owned(),
        context_tokens: None,
        spent: None,
      };

      if let Err(why) = run_ledger::end(ground, run_id, &closing).await {
        println!("job {id}: its run {run_id} was not closed: {why:?}");
      }
    }

    if let Ok((member, _)) = job(&ground.db, id).await {
      crate::job_end::delivered(ground, &member).await;
      publish(ground, "job.changed", member);
    }

    reaped += 1;
  }

  Ok(reaped)
}

// The slot requests ended jobs still hold given back with the reason each ended with: a release its end could not
// make, as where agency drained under it, is made here.
async fn ended_seats_given_back(ground: &Ground) -> Result<(), Refused> {
  let rows = all(
    &ground.db,
    r#"SELECT DISTINCT j."id", j."state", j."outcome"
       FROM "role_slot_requests" r JOIN "jobs" j ON r."owner" = $1 || j."id"
       WHERE r."state" IN ('waiting', 'reserved', 'active')
         AND j."state" NOT IN ('starting', 'running', 'reviewing')
       ORDER BY j."id""#,
    vec![dispatch::JOB_OWNER.into()],
  )
  .await?;
  let seats = seats::of(ground);

  for row in rows {
    let state: String = row.try_get("", "state")?;
    let outcome: Option<String> = row.try_get("", "outcome")?;

    seats.job_ended_aside(row.try_get("", "id")?, &ending(&state, outcome.as_deref())).await;
  }

  Ok(())
}

// A job's end that is no answer, written into its log under its run as a note: its outcome and why.
async fn noted(ground: &Ground, id: i64, outcome: &str, why: Option<&str>) {
  let Ok((member, _)) = job(&ground.db, id).await else {
    return;
  };
  let mut log = RunLog::new(Target {
    agent: member["workerName"].as_str().unwrap_or_default().to_owned(),
    kind: AgentKind::Checkout,
    run: member["runName"].as_str().map_or_else(|| format!("job-{id}"), str::to_owned),
    chat_id: member["roomId"].as_i64(),
    job_id: Some(id),
  });
  let text = match why.map(str::trim).filter(|why| !why.is_empty()) {
    Some(why) => format!("The job ended {outcome}: {why}"),
    None => format!("The job ended {outcome}, and its send gave no reason."),
  };

  log.write(&ground.db, Line::note(text)).await;
}

pub(crate) type Ended = (String, Option<String>, Option<String>, Option<Spent>);

// What a job's report says where its send stopped on a tool call written as text.
const TEXT_TOOL_CALL_REPORT: &str = "The send stopped on a tool call written as text rather than made. The \
  call did not run, so the job left no report. Check that the tool it called is offered to the run, then \
  run the job again.";

/// The words a job's send ended on (docs/job-review.md, 「The words」): the answer of the last send its round spanned,
/// so the words of a send that ended on the job's own background work and was woken by its notice are no part of
/// the report; the whole answer where the send's road reads no such sends.
fn ended_on(end: &agent_session::SendEnd) -> Option<String> {
  end.answers.last().map(|last| last.text.clone()).or_else(|| end.answer.clone())
}

/// What a job's end takes from its send's end: the outcome — none where the send answered — and the report
/// it leaves. An answer that is a tool call written as text is no report: the call never ran and the work
/// never happened, so the job ends failed with a line saying so rather than an empty outcome holding the
/// call's text (docs/api.md, 「A job ends by itself as its send ends」).
fn ended_by(
  outcome: agent_session::Outcome,
  answer: Option<String>,
  reason: Option<String>,
) -> (Option<String>, Option<String>) {
  if matches!(outcome, agent_session::Outcome::Answered)
    && answer.as_deref().is_some_and(agency_server::door::written_call::text_tool_call)
  {
    return (Some("failed".to_owned()), Some(TEXT_TOOL_CALL_REPORT.to_owned()));
  }

  let outcome = match outcome {
    agent_session::Outcome::Answered => None,
    other => Some(format!("{other:?}").to_lowercase()),
  };
  let report = match outcome {
    None => answer,
    Some(_) => answer.or(reason),
  };

  (outcome, report)
}

/// What carries one send of a job on one road: the worker's session through the session contract, or a
/// test's stand-in for it. A send that could not be carried at all is its error; any send that was is its
/// end, however it ended. The entry is the road's, with the effort and answer ceiling the send goes out on.
pub trait Carrier {
  fn carry(
    &mut self,
    taken: &Road,
    entry: &Entry,
    prompt: &str,
  ) -> impl Future<Output = Result<SendEnd, String>>;

  /// The accounts the next send walks, in order, as its resolution answered them (docs/provider-order.md, 「A row's
  /// roads, in their order」): nothing kept, unless the carrier keeps them.
  fn walks(&mut self, _accounts: Vec<String>) {}
}

/// The job a walk of roads carries: its id, its worker, the holder that asked it, its `holderName`, and the
/// prompt it was launched with. A holder the store holds a supervisor for is the supervisor a role that names
/// no road follows.
pub struct Carried<'a> {
  pub id: i64,
  pub worker: &'a str,
  pub holder: &'a str,
  pub prompt: &'a str,
  /// The branch of the job's fork this send works, none for a send of the job's own line.
  pub branch: Option<&'a Branch>,
}

/// A branch of a job's fork as one send of it is carried: its node, the role the node runs as and its stage number.
/// Such a send holds a seat, a session and a ledger run of its own, and writes none of what the job's row keeps of
/// its own line of sends.
#[derive(Clone, Debug)]
pub struct Branch {
  pub node: String,
  pub role: String,
  pub stage: i64,
  /// The agent the node runs on, none where it runs on a seat its role gives.
  pub agent: Option<String>,
}

impl Carried<'_> {
  // The role the send runs as.
  async fn role(&self, ground: &Ground) -> Result<String, String> {
    match self.branch {
      Some(branch) => Ok(branch.role.clone()),
      None => role_of_job(ground, self.id).await,
    }
  }

  // The agent the send's stage names.
  async fn agent(&self, ground: &Ground) -> Option<String> {
    match self.branch {
      Some(branch) => branch.agent.clone(),
      None => item_agent_of_job(ground, self.id).await,
    }
  }

  // The words the send goes out with, kept on the job's row for its own line alone.
  async fn keep_words(&self, db: &sea_orm::DatabaseConnection, words: &str) {
    if self.branch.is_none() {
      keep_owed_words(db, self.id, Some(words)).await;
    }
  }

  // The model the send is asked on, which only the job's own line keeps.
  async fn model(&self, ground: &Ground, role: &str) -> Result<Option<Pin>, String> {
    match self.branch {
      Some(_) => Ok(None),
      None => taken_model(ground, self.id, role).await,
    }
  }
}

// One road a job's send went out on, as the job keeps and answers it.
fn road_value(taken: &Road, reason: Option<&str>) -> Value {
  json!({
    "provider": taken.provider,
    "model": taken.model,
    "account": taken.account,
    "at": now_ms(),
    "reason": reason,
  })
}

// The line a job's report ends with where its sends went out on more than one road: each road it left, why,
// and the road it ended on.
fn moved_line(roads: &[(Road, Option<String>)]) -> Option<String> {
  if roads.len() < 2 {
    return None;
  }

  let words = &policy::roads::ROADS.job;
  let mut parts = vec![];

  for (at, (taken, _)) in roads.iter().enumerate() {
    match roads.get(at + 1).and_then(|(_, why)| why.as_deref()) {
      Some(why) => parts.push(policy::fill_marks(&words.road, &[("road", &taken.words()), ("why", why)])),
      None => parts.push(taken.words()),
    }
  }

  Some(policy::fill_marks(&words.moved, &[("roads", &parts.join(", then "))]))
}

// A job's report with the account of its roads at its end, where it moved.
fn with_roads(report: Option<String>, roads: &[(Road, Option<String>)]) -> Option<String> {
  match (report, moved_line(roads)) {
    (Some(report), Some(moved)) => Some(format!("{report}\n\n{moved}")),
    (None, Some(moved)) => Some(moved),
    (report, None) => report,
  }
}

fn summed(spent: Option<Spent>, more: Option<Spent>) -> Option<Spent> {
  match (spent, more) {
    (Some(spent), Some(more)) => Some(Spent {
      input_tokens: agency_server::run_ledger::added(spent.input_tokens, more.input_tokens),
      output_tokens: agency_server::run_ledger::added(spent.output_tokens, more.output_tokens),
      cache_read_tokens: agency_server::run_ledger::added(spent.cache_read_tokens, more.cache_read_tokens),
      cache_write_tokens: agency_server::run_ledger::added(
        spent.cache_write_tokens,
        more.cache_write_tokens,
      ),
      cost_micros: spent.cost_micros + more.cost_micros,
    }),
    (spent, more) => spent.or(more),
  }
}

// The roads a job went out on written onto its row, with the model of the last and what chose it, and the
// job told.
async fn kept_roads(
  ground: &Ground,
  id: i64,
  roads: &[(Road, Option<String>)],
  values: &[Value],
  chosen_by: Option<road::ChosenBy>,
) {
  let model = roads.last().map(|(taken, _)| taken.model.clone());

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "roads" = $1, "model" = COALESCE($2, "model"), "chosen_by" = COALESCE($4, "chosen_by")
       WHERE "id" = $3"#,
    vec![
      Value::Array(values.to_vec()).to_string().into(),
      model.into(),
      id.into(),
      chosen_by.map(|chosen| chosen.word().to_owned()).into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its roads were not written: {why}");
  }
}

/// A road a job's send moved to inside its provider — the next Claude account, the one before it passed over
/// for its own failure (docs/cache-fallback.md, 「The Claude Code road is a list of accounts」) — added to
/// the job's roads with why the one before was left.
pub async fn add_road(ground: &Ground, id: i64, taken: &Road, reason: &str) {
  let mut values = roads_kept(ground, id).await.map(|(_, values)| values).unwrap_or_default();

  values.push(road_value(taken, Some(reason)));

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "roads" = $1 WHERE "id" = $2"#,
    vec![Value::Array(values).to_string().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the road its send moved to was not written: {why}");
  }
}

// The roads a job's row keeps, each with why the one before it was left, as the walk and the carrying wrote
// them; none where the row keeps none it can read.
async fn roads_kept(ground: &Ground, id: i64) -> Option<(Vec<(Road, Option<String>)>, Vec<Value>)> {
  let row = one(&ground.db, r#"SELECT "roads" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?;
  let text: String = row.try_get::<Option<String>>("", "roads").ok().flatten()?;
  let values: Vec<Value> = serde_json::from_str(&text).ok()?;
  let roads = values
    .iter()
    .map(|value| {
      let road = serde_json::from_value::<Road>(value.clone()).ok()?;
      let reason = value["reason"].as_str().map(str::to_owned);

      Some((road, reason))
    })
    .collect::<Option<Vec<_>>>()?;

  Some((roads, values))
}

/// That a job waits, with what it waits for and the sentence that says it (`docs/api.md`, 「assignments and
/// jobs」), or no longer does: its `heldFor`, its kind and the one thing that kind names written, the moment its
/// wait begun marked where none stands, the job published, and its item's orderer told of the wait where `tell`
/// says this is where the wait begins.
pub async fn hold_job(ground: &Ground, id: i64, hold: Option<agency_server::job_hold::Hold>, tell: bool) {
  let (why, kind, of) = match &hold {
    Some(hold) => (Some(hold.why.clone()), Some(hold.kind), hold.of.clone()),
    None => (None, None, None),
  };
  let begins = why.is_some() && tell;

  // A wait told begins unowed until its notice's row is written, so the sender owes one a stop cut off. The
  // moment it began is marked as the hold is, and a hold of another kind or of other words is a new wait: its
  // moment and its notice clocks begin again, so neither a wait that ended is read on as standing nor a wait that
  // just began is told again at once. The read that tells what a job waits on answers that moment, and the pass
  // that tells a long wait again fills only what stands unmarked.
  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "held_for" = $1, "held_kind" = $2, "held_of" = $3,
         "wait_since" = CASE
           WHEN $1 IS NULL THEN NULL
           WHEN "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1 THEN $6
           ELSE COALESCE("wait_since", $6) END,
         "wait_told_at" = CASE
           WHEN $1 IS NULL OR "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1
             THEN NULL ELSE "wait_told_at" END,
         "wait_raised_at" = CASE
           WHEN $1 IS NULL OR "held_kind" IS DISTINCT FROM $2 OR "held_for" IS DISTINCT FROM $1
             THEN NULL ELSE "wait_raised_at" END,
         "wait_unowed_at" = CASE WHEN $1 IS NULL THEN NULL WHEN $4 THEN $5 ELSE "wait_unowed_at" END
       WHERE "id" = $7"#,
    vec![
      why.into(),
      kind.into(),
      of.into(),
      begins.into(),
      now_ms().into(),
      now_ms().into(),
      id.into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: its hold was not written: {why}");
  }

  if let Ok((member, _)) = job(&ground.db, id).await {
    if let (true, Some(hold)) = (tell, hold.as_ref()) {
      tell_waiting(ground, &member, &hold.why).await;
    }

    publish(ground, "job.changed", member);
  }
}

// A job's wait told to its item's orderer as it begins (docs/agent-control.md, 「An item's change is told to its
// orderer」); a test's ground tells no one.
async fn tell_waiting(ground: &Ground, member: &Value, why: &str) {
  if ground.testing() {
    return;
  }

  crate::job_notices::tell_waiting(&ground.db, ground.vars(), member, why).await;
}

// Whether a job was ended or stopped from outside while this process carried it.
async fn ended_outside(ground: &Ground, id: i64) -> bool {
  job(&ground.db, id)
    .await
    .is_ok_and(|(member, _)| matches!(member["state"].as_str(), Some("ended" | "stopped")))
}

// Whether a job stopped from outside, asked to stop, or asked to move its stage to another seat is to go no
// further while it waits: a stop ends the job, a move hands its stage back on the new seat.
pub(crate) async fn called_off(ground: &Ground, id: i64) -> bool {
  stop_asked(ground, id).await || moved_away(ground, id).await
}

// Whether a job was stopped from outside or asked to stop.
pub(crate) async fn stop_asked(ground: &Ground, id: i64) -> bool {
  ended_outside(ground, id).await
    || agency_server::queue::stops::job_stop_reason(&ground.db, id)
      .await
      .ok()
      .flatten()
      .is_some()
}

// Whether a send is to go no further while it waits: the job's own where the job is called off; a branch's where the
// job is stopped or the branch was, a move being of the job's own sends.
async fn send_off(ground: &Ground, id: i64, branch: Option<&Branch>) -> bool {
  match branch {
    Some(branch) => crate::job_branches::stopped(id, &branch.node) || stop_asked(ground, id).await,
    None => called_off(ground, id).await,
  }
}

// Whether the job's stage was asked to move to another seat, its send not yet handed back.
async fn moved_away(ground: &Ground, id: i64) -> bool {
  agency_server::queue::stops::job_move_reason(&ground.db, id)
    .await
    .ok()
    .flatten()
    .is_some()
}

// A job waiting for a road: held with the closed road's sentence and asked again as quota or a road moves, and
// on the policy's clock, until a provider of its walk can answer. Where `blocked` names the road whose provider
// answered that it cannot serve now, the wait holds while that answer's block stands, since no other reading of
// the road sees the answer. False where the job was ended from outside, or asked to stop, while it waited.
async fn wait_for_road(
  ground: &Ground,
  job: &Carried<'_>,
  resolution: &road::Resolution,
  blocked: Option<&Road>,
  standing: Option<&agency_server::order::Entry>,
  left: &[Closed],
) -> Result<bool, String> {
  // Asked again as each usage reading, account change, rest or road fact comes in, and on the policy's clock
  // where none does.
  let mut moved = crate::events::Watch::of(ground, &agency_server::order::QUOTA_MOVES).await;
  let sentence = resolution.no_road.clone().unwrap_or_else(|| resolution.sentence());

  hold_job(
    ground,
    job.id,
    Some(agency_server::job_hold::Hold::bare(agency_server::job_hold::ROAD, resolution.brief())),
    true,
  )
  .await;
  // A role with no road to follow has no walk to report: the sentence is the whole of it.
  if resolution.no_road.is_none() {
    road::went(ground, resolution, None, &[]).await;
  }
  noted_line(ground, job.id, &sentence).await;

  let every = ground.road_wait();
  // A fallback that reads open though the job waits was left for what no reading sees, so the wait passes over the
  // roads the job left; where none does, each of them is closed by its reading and wakes the job as it reopens.
  let role = job.role(ground).await?;
  let left = match fallback_for_job(ground, job, Some(&role), standing, resolution, &[]).await? {
    Some(_) => left,
    None => &[],
  };

  loop {
    if let Ok(false) = tokio::time::timeout(every, moved.changed()).await {
      tokio::time::sleep(every).await;
    }

    if send_off(ground, job.id, job.branch).await {
      hold_job(ground, job.id, None, false).await;

      return Ok(false);
    }

    // The road a provider answered it cannot serve now stays closed while the block that answer wrote stands:
    // the road's own availability says it answers, so only its block holds the job. A road through agency's
    // gateway stays closed as long as the gateway cannot serve it, whatever the block's span.
    if let Some(road) = blocked
      && (road::block_until(ground, road).await.is_some() || road::gateway_down(ground, road).await)
    {
      continue;
    }

    let role = job.role(ground).await?;
    let item = job.model(ground, &role).await?;
    let orderer = orderer_of_job(ground, job.id).await?;
    let asked_by = Some(orderer.as_str())
      .filter(|name| !name.is_empty())
      .or(Some(job.holder))
      .filter(|name| !name.is_empty());

    // The road the job's next send asks first: the one it stands on, where it stands on one.
    let user = job_carrying(ground, job).await;
    let now = match standing {
      Some(standing) => road::for_job_on(ground, Some(&role), standing, &[], user).await?,
      None => {
        let taker = job_taker(ground, job).await?;

        road::for_job(ground, Some(&role), Some(job.worker), item.as_ref(), &[], asked_by, user, &taker)
          .await?
      }
    };

    if now.road().is_some()
      || (now.clear() && fallback_for_job(ground, job, Some(&role), standing, &now, left).await?.is_some())
    {
      hold_job(ground, job.id, None, false).await;
      noted_line(ground, job.id, "A road is open, going out").await;

      return Ok(true);
    }
  }
}

/// A job carried across its roads (docs/cache-fallback.md, 「One road resolution」): each send goes out on
/// the road the resolution answers for the job's worker now; a send whose road stopped answering is carried
/// again on the next road, the same job in the same checkout, at most once on each provider, its prompt
/// opened with the line saying it continues the work; where nothing in the order can answer, the job
/// waits, held with the reason, until a provider can; and where the provider answered that it cannot serve
/// now — a 5xx, a refused connection — the job waits for that answer's block to open, its sentence in
/// `heldFor`, rather than ending as the send did — unless its last send ended on every Claude account
/// refusing it, which ends the job on that login failure. The end it answers carries every road's spending
/// and, in its report, where the job ran and why it moved, the Claude accounts its sends moved across among
/// them; none where the job was ended from outside.
pub async fn carry_job<C: Carrier>(
  ground: &Ground,
  job: &Carried<'_>,
  carrier: &mut C,
) -> Result<Option<Ended>, String> {
  // A support worker's worktree stands before any road takes its send, since the send's program is stood
  // in it and a program handed a folder that is not there never starts (docs/worker-slots.md, 「Names and
  // places」).
  agency_server::places::checkouts::ensure_support_checkout(ground, job.worker).await?;

  let role = job.role(ground).await?;
  let item = job.model(ground, &role).await?;
  let item = item.as_ref();
  // The fallback road of the job's agent the job moved onto, where it did, in this send or an earlier one: it stays
  // there to its end, so a send of a job that moved goes out on that road again without asking the road it left
  // (docs/role-agents.md, 「An agent's roads」) — unless no seat the job may take runs it any longer, when the
  // send goes out as its role (docs/repositories.md, 「A model no seat runs」).
  let moved_road = match job.branch {
    Some(_) => None,
    None => standing_road(ground, job.id).await,
  };
  let standing = match moved_road {
    Some(road)
      if !seat_runs(
        ground,
        &role,
        launch_account(ground, job.id).await?,
        Some(&road.provider),
        &road.model,
      )
      .await? =>
    {
      println!(
        "job {}: no seat of the {role} role it may take runs the road {} {} it moved onto, so its send goes out \
         as its role",
        job.id, road.provider, road.model
      );

      None
    }
    standing => standing,
  };
  let role = Some(role.as_str());
  let asked_by = Some(job.holder).filter(|name| !name.is_empty());
  // The model the job was asked on, written back on its row where it leaves a fallback that cannot carry it; none
  // where the job stood on a fallback before this carrying began, whose row names that fallback's alone.
  let asked_on = item.filter(|_| standing.is_none()).cloned();
  // The job's own road for its item's model, the road it goes out on first; a road it stands on that is not this
  // one is a fallback it moved onto.
  let own_road = own_road_on(ground, job, role, item).await?;
  // Whom the job's runs are for: its seat's owner, else its holder's, whose logins alone its roads walk, on the
  // roads of the seats it may be let in on alone.
  let user = job_carrying(ground, job).await;
  let taker = job_taker(ground, job).await?;
  let mut on_fallback: Option<agency_server::order::Entry> = standing.or_else(|| own_road.clone());
  // Why the job moved onto its fallback, kept for the road the next send goes out on.
  let mut fell_back_why: Option<String> = None;
  let mut left: Vec<Closed> = vec![];
  let mut roads: Vec<(Road, Option<String>)> = vec![];
  let mut values: Vec<Value> = vec![];
  let mut spent: Option<Spent> = None;
  let mut prompt = job.prompt.to_owned();
  let mut last: Option<Ended> = None;
  // The kind of failure the last send left its road for, where it left one.
  let mut last_stop: Option<road::BlockKind> = None;
  // Whether the last send ended on every Claude account of its walk refusing it.
  let mut refused_everywhere = false;
  // Whether the job waits for supply, told once for the wait (docs/supply.md, 「Running out mid-send」).
  let mut supply_waits = false;
  // The provider and model of a model the person owns that refused the job's last send, which marks no key of
  // theirs, so the job's next choice on it passes their personal supply over (docs/supply.md, 「Owned supply」).
  let mut owned_refused: Option<(String, String)> = None;

  job.keep_words(&ground.db, &prompt).await;

  loop {
    // A job whose stage was asked to move to another seat goes out on no road, nor does a branch called off.
    let off = match job.branch {
      Some(_) => send_off(ground, job.id, job.branch).await,
      None => moved_away(ground, job.id).await,
    };

    if off {
      return Ok(None);
    }

    let resolution = match &on_fallback {
      Some(fallback) => road::for_job_on(ground, role, fallback, &left, user).await?,
      None => road::for_job(ground, role, Some(job.worker), item, &left, asked_by, user, &taker).await?,
    };
    let Some((taken, entry)) = resolution.going().map(|(road, entry)| (road.clone(), entry.clone())) else {
      // A provider that answered it cannot serve now — a 5xx, a refused connection — is waited for rather
      // than ended as that send's failure: the road's own availability does not read that answer, so the
      // answer's block is what holds the job (docs/cache-fallback.md, 「Who receives that failure」).
      let answered_it_cannot_serve =
        matches!(last_stop, Some(road::BlockKind::Outage | road::BlockKind::RetryAfter { .. }));

      // Where the road cannot answer for a clear reason — read before anything went out, or a send the provider
      // refused for the credential or a limit — the job moves onto its agent's next fallback road that answers, and
      // goes on there with the handoff of the session it leaves; a road refused for anything else is waited for
      // (docs/role-agents.md, 「An agent's fallback roads」).
      let clear = if left.is_empty() {
        resolution.clear()
      } else {
        matches!(last_stop, Some(road::BlockKind::Access | road::BlockKind::Limit { .. }))
      };

      if !answered_it_cannot_serve
        && clear
        && let Some((fallback, why)) =
          fallback_for_job(ground, job, role, on_fallback.as_ref(), &resolution, &left).await?
      {
        let words = format!("{}/{}", fallback.provider, fallback.model);
        let line = format!(
          "The road cannot answer now, so the job goes on on its agent's fallback road {words}: {why}"
        );

        noted_line(ground, job.id, &line).await;
        eprintln!("job {}: {line}", job.id);
        if job.branch.is_none() {
          fallback_written(ground, job.id, &fallback).await;
        }

        prompt = crate::job_handoff::ahead(
          &crate::job_handoff::road_stopped(ground, job.id).await.text,
          &format!("{line}\n\n{}", job.prompt),
        );
        job.keep_words(&ground.db, &prompt).await;
        on_fallback = Some(fallback);
        fell_back_why = Some(line);
        left.clear();
        last = None;
        last_stop = None;
        continue;
      }

      // A fallback road that cannot carry the job, with none below it that answers, is left for the top of its
      // agent's list, its own road for the item's model where it has one, the road it left passed over: the job goes
      // out on the first road that answers or waits for one, never ending for it (docs/role-agents.md, 「An agent's
      // roads」). A fallback whose provider answered that it cannot serve now is waited for on its block instead,
      // the session it had kept.
      if !answered_it_cannot_serve && on_fallback.is_some() && on_fallback != own_road {
        on_fallback = own_road.clone();

        if job.branch.is_none() {
          fallback_left(ground, job.id, asked_on.as_ref()).await;
        }

        continue;
      }

      // Every road that can answer now was already tried in this job, or every account of the last refused
      // it, which only a person settles: it ends as its last send did.
      if !answered_it_cannot_serve
        && let Some((state, outcome, report, _)) = last.take()
        && (refused_everywhere
          || road::for_job(ground, role, Some(job.worker), item, &[], asked_by, user, &taker)
            .await?
            .road()
            .is_some())
      {
        return Ok(Some((state, outcome, with_roads(report, &roads), spent)));
      }

      let blocked = if answered_it_cannot_serve { roads.last().map(|(road, _)| road) } else { None };

      if !wait_for_road(ground, job, &resolution, blocked, on_fallback.as_ref(), &left).await? {
        return Ok(None);
      }

      left.clear();
      last = None;
      last_stop = None;
      continue;
    };
    // The supply the send goes out on inside its road: a person's job waits, holding no slot, where none is
    // left (docs/supply.md, 「Choosing a source as a run starts」).
    let passed = owned_refused
      .as_ref()
      .is_some_and(|(provider, model)| *provider == taken.provider && *model == taken.model);
    let chosen = match supply_of_send(ground, job, &taken, passed).await? {
      agency_server::supply::Choice::Go(chosen) => chosen,
      // A road naming a credential whose source the person's order does not hold is a clear reason read before
      // anything went out: the job leaves that road and walks on to the next of its list (docs/supply.md, 「A road
      // naming a credential」).
      agency_server::supply::Choice::Closed(closed)
        if closed.why == agency_server::supply::Shortfall::CredentialClosed && taken.account.is_some() =>
      {
        left.push(Closed {
          account: taken.account.clone(),
          ..Closed::plain(&taken.provider, closed.reason)
        });
        last_stop = Some(road::BlockKind::Access);
        continue;
      }
      agency_server::supply::Choice::Closed(closed) => {
        if !wait_for_supply(ground, job, &taken, &closed, &mut supply_waits).await? {
          return Ok(None);
        }

        // A beat of the wait past, the model the person owns is asked again, as a refused key is once its
        // person sets it again.
        owned_refused = None;
        continue;
      }
    };

    if std::mem::take(&mut supply_waits) {
      hold_job(ground, job.id, None, false).await;
    }

    let why = roads
      .last()
      .and_then(|_| left.last().map(|left| left.reason.clone()))
      .or_else(|| fell_back_why.take());
    // A send that goes out again on the road the last one left, its provider having answered it cannot serve
    // now, has not moved: the road is written once, and the job's report names no move.
    let moved = roads.last().is_none_or(|(last, _)| last != &taken);

    road::went(ground, &resolution, Some(&taken), &[]).await;

    if moved {
      values.push(road_value(&taken, why.as_deref()));
      roads.push((taken.clone(), why));

      if job.branch.is_none() {
        kept_roads(ground, job.id, &roads, &values, resolution.chosen_by).await;
      }
    }

    let walked = resolution.walked_accounts();

    carrier.walks(walked.clone());

    let carried = Box::pin(carrier.carry(&taken, &entry, &prompt));
    let (end, ran_out) = Box::pin(metered_carry(ground, job, &taken, &chosen, carried)).await?;
    let end = end?;

    // A reservation with nothing left stopped the send: the job waits for supply and carries on in the same
    // checkout once a source takes it (docs/supply.md, 「Running out mid-send」).
    if let Some(closed) = ran_out {
      spent = summed(spent, send_spent(&end));
      noted_line(ground, job.id, &closed.sentence).await;
      prompt = crate::job_handoff::ahead(
        &crate::job_handoff::road_stopped(ground, job.id).await.text,
        &continued(&taken, &closed.reason, job.prompt),
      );
      job.keep_words(&ground.db, &prompt).await;

      if !wait_for_supply(ground, job, &taken, &closed, &mut supply_waits).await? {
        return Ok(Some((
          "ended".to_owned(),
          Some("stopped".to_owned()),
          with_roads(Some(closed.sentence), &roads),
          spent,
        )));
      }

      continue;
    }

    // The walk inside the send keeps each Claude account it moved the send to on the job's row as it moves.
    if job.branch.is_none()
      && let Some((kept, kept_values)) = roads_kept(ground, job.id).await
      && kept_values.len() > values.len()
    {
      roads = kept;
      values = kept_values;
    }

    spent = summed(spent, send_spent(&end));
    noted_cause(ground, job.id, &end).await;

    let (outcome, report) = ended_by(end.outcome, ended_on(&end), end.reason.clone());

    // The road answered a real send: only now is a road that had moved or closed back (docs/provider-order.md,
    // 「The facts told」).
    if end.outcome == agent_session::Outcome::Answered {
      road::answered(ground, &resolution, &taken).await;
    }

    // A send on the fallback road the job moved onto that ended on a question nobody is coming to answer is that
    // road unable to carry the job, never the job's end: the road is passed over and the job asks its agent's list
    // again (docs/cache-fallback.md, 「Who receives that failure」).
    if end.outcome == agent_session::Outcome::Blocked
      && on_fallback.is_some()
      && on_fallback != own_road
      && !send_off(ground, job.id, job.branch).await
    {
      let line =
        policy::fill_marks(&policy::roads::ROADS.job.fallback_blocked, &[("road", &taken.words())]);

      noted_line(ground, job.id, &line).await;
      eprintln!("job {}: {line}", job.id);

      let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

      prompt = crate::job_handoff::ahead(&handoff.text, &continued(&taken, &line, job.prompt));
      job.keep_words(&ground.db, &prompt).await;
      if walked.is_empty() {
        left.push(Closed {
          account: taken.account.clone(),
          ..Closed::plain(&taken.provider, line)
        });
      } else {
        left.extend(walked.iter().map(|account| Closed {
          account: Some(account.clone()),
          ..Closed::plain(&taken.provider, line.clone())
        }));
      }
      refused_everywhere = false;
      last_stop = None;
      last = None;
      continue;
    }

    // A job asked to stop goes out on no further road, whatever its send came to.
    let stopped = match road::stopped_answering(&end, JOB_WORK_KEY) {
      Some(stopped) if !send_off(ground, job.id, job.branch).await => stopped,
      _ => return Ok(Some(("ended".to_owned(), outcome, with_roads(report, &roads), spent))),
    };

    // The road the send ended on: the Claude account its walk last moved it to, where it moved.
    let ended_on = roads.last().map_or_else(|| taken.clone(), |(road, _)| road.clone());

    // A person's own credential, or their organisation's, the provider refused passes over to the next source on the
    // same road, in a new session, and blocks no road (docs/supply.md, 「Running out mid-send」).
    if chosen.source.is_persons_own()
      && road::BlockKind::of_words(&stopped).is_some_and(|kind| kind.is_credential())
    {
      personal_refused(ground, job, &chosen, &stopped).await;
      if matches!(chosen.source, agency_server::supply::Source::Owned) {
        owned_refused = Some((chosen.provider.clone(), chosen.model.clone()));
      }
      noted_line(
        ground,
        job.id,
        &format!("The job's own supply on {} was refused: {stopped}", ended_on.words()),
      )
      .await;

      let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

      prompt = crate::job_handoff::ahead(&handoff.text, &continued(&ended_on, &stopped, job.prompt));
      job.keep_words(&ground.db, &prompt).await;
      refused_everywhere = false;
      last_stop = road::BlockKind::of_words(&stopped);
      last = Some(("ended".to_owned(), outcome, report, None));
      continue;
    }

    noted_line(
      ground,
      job.id,
      &format!("The job's road {} stopped answering: {stopped}", ended_on.words()),
    )
    .await;
    road::leave(ground, &taken, &stopped).await;

    // A road that stopped answering cannot be asked for the session's handoff: the job's run log stands for
    // it, noted on the item and opening the send on the next road (docs/sessions.md, 「The handoff a job's
    // session leaves」).
    let handoff = crate::job_handoff::road_stopped(ground, job.id).await;

    prompt = crate::job_handoff::ahead(&handoff.text, &continued(&ended_on, &stopped, job.prompt));
    job.keep_words(&ground.db, &prompt).await;
    last_stop = road::BlockKind::of_words(&stopped);
    // Every account the send walked is a road it left, each by its own account; a road that named none is left
    // whole.
    if walked.is_empty() {
      left.push(Closed::plain(&taken.provider, stopped));
    } else {
      left.extend(walked.iter().map(|account| Closed {
        account: Some(account.clone()),
        ..Closed::plain(&taken.provider, stopped.clone())
      }));
    }
    refused_everywhere = matches!(
      &end.failure,
      Some(agent_session::Failure::Account {
        failure: agent_session::AccountFailure::Login,
        ..
      })
    );
    last = Some(("ended".to_owned(), outcome, report, None));
  }
}

/// The supply a job's send takes on the road it goes out on (docs/supply.md, 「Choosing a source as a run
/// starts」): the source chosen, kept for its launch and its walk under its checkout and its job and written on its
/// row; or, where none is left, why.
/// The supply a job's send goes out on; where `owned_passed`, a model the person owns refused the job on this
/// road, and its personal supply is passed over to the rest of its order.
async fn supply_of_send(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  owned_passed: bool,
) -> Result<agency_server::supply::Choice, String> {
  let account = agency_server::supply::payer_of(ground, job.holder).await.map_err(|why| why.detail)?;
  let room = room_of_job(ground, job.id).await;
  let asked = agency_server::supply::Asked {
    kind: agency_server::supply::Kind::Job,
    id: job.id,
    agent: job.worker,
    account,
    provider: &taken.provider,
    model: &taken.model,
    credential: taken.account.as_deref(),
    job: Some(job.id),
    supervisor: Some(job.holder).filter(|holder| !holder.is_empty()),
    room,
  };
  let mut choice = agency_server::supply::choose(ground, &asked).await.map_err(|why| why.detail)?;

  if owned_passed
    && let agency_server::supply::Choice::Go(chosen) = &choice
    && matches!(chosen.source, agency_server::supply::Source::Owned)
  {
    choice = agency_server::supply::pass_owned(ground, chosen).await.map_err(|why| why.detail)?;
  }

  if let agency_server::supply::Choice::Go(chosen) = &choice {
    let told = agency_server::supply::told::Told {
      supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
      room,
    };

    agency_server::supply::settle_choice(ground, job.worker, chosen, Some(job.id), &told).await;
    let key = agency_server::supply::job_key(job.id);

    agency_server::supply::remember(&ground.roots.data, &key, chosen);
    crate::agency::tell_supply(&[job.worker, &key], chosen).await?;
    add_job_cost(&ground.db, job.id, None, Some(chosen.source.word())).await;
  }

  Ok(choice)
}

/// The room a job answers in, where its row names one.
async fn room_of_job(ground: &Ground, id: i64) -> Option<i64> {
  one(&ground.db, r#"SELECT "room_id" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<i64>>("", "room_id")
    .ok()
    .flatten()
}

/// A job with no supply left held with the sentence that says so, holding no slot, for one beat of the supply's
/// wait, told once for the wait: answers whether it goes on to ask again, false where it was called off.
async fn wait_for_supply(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  closed: &agency_server::supply::Closed,
  waits: &mut bool,
) -> Result<bool, String> {
  if !std::mem::replace(waits, true) {
    hold_job(
      ground,
      job.id,
      Some(agency_server::job_hold::Hold::bare(
        agency_server::job_hold::SUPPLY,
        closed.sentence.clone(),
      )),
      true,
    )
    .await;
    noted_line(ground, job.id, &closed.sentence).await;

    let account = agency_server::supply::account_of(ground, job.holder).await.map_err(|why| why.detail)?;
    let told = agency_server::supply::told::Told {
      supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
      room: room_of_job(ground, job.id).await,
    };

    agency_server::supply::told::closed(
      ground,
      &agency_server::supply::job_key(job.id),
      account,
      Some(job.id),
      &taken.provider,
      &taken.model,
      &told,
      closed,
    )
    .await;
  }

  tokio::time::sleep(std::time::Duration::from_secs(policy::supply::SUPPLY.wait_seconds.max(1))).await;

  if send_off(ground, job.id, job.branch).await {
    hold_job(ground, job.id, None, false).await;

    return Ok(false);
  }

  Ok(true)
}

/// A job's send carried with the meter on its reservation, where it went out on one: the send's end, and where
/// the meter found no source left, why, the send cancelled as its program is asked to stop. The reservation is
/// settled as the send ends.
async fn metered_carry<F>(
  ground: &Ground,
  job: &Carried<'_>,
  taken: &Road,
  chosen: &agency_server::supply::Chosen,
  carry: F,
) -> Result<(Result<SendEnd, String>, Option<agency_server::supply::Closed>), String>
where
  F: std::future::Future<Output = Result<SendEnd, String>>,
{
  use agency_server::supply::meter;
  use agency_server::supply::meter::Reading;

  let since = now_ms();
  let reading = if taken.provider == "claude-code" {
    Reading::JobStatusLine {
      job: job.id,
      worker: job.worker.to_owned(),
      since,
    }
  } else {
    Reading::Gateway {
      run: job.worker.to_owned(),
      since,
    }
  };
  let Some(shared) =
    meter::metered(chosen, reading, job.worker, Some(job.id), room_of_job(ground, job.id).await)
  else {
    return Ok((carry.await, None));
  };
  let watch = meter::watch(ground, shared.clone());

  tokio::pin!(carry);
  tokio::pin!(watch);

  let (end, ran_out) = tokio::select! {
    end = &mut carry => (end, None),
    closed = &mut watch => {
      let closed = Some(closed);

      if let Ok((member, _)) = crate::control::work::job(&ground.db, job.id).await
        && let Some(name) = member["runName"].as_str().filter(|name| !name.is_empty())
      {
        let _ = RunStops::of_ground(ground).cancel(name).await;
      }

      (carry.await, closed)
    }
  };

  if let Err(why) = meter::finish(ground, &shared).await {
    eprintln!("job {}: its supply reservation was not settled: {why}", job.id);
  }

  Ok((end, ran_out))
}

/// A person's own credential refused under a job's send: a gateway road's key waits for its person, told once
/// to their own supervisor room; a Claude login's walk already marked it, and a model they own marks no key,
/// since none was used (docs/supply.md, 「Owned supply」).
async fn personal_refused(
  ground: &Ground,
  job: &Carried<'_>,
  chosen: &agency_server::supply::Chosen,
  why: &str,
) {
  if chosen.account.is_none() {
    return;
  }

  if let Err(refused) = agency_server::supply::refuse_personal_key(ground, chosen).await {
    eprintln!("job {}: its refused key was not marked: {}", job.id, refused.detail);
  }

  let told = agency_server::supply::told::Told {
    supervisor: Some(job.holder.to_owned()).filter(|holder| !holder.is_empty()),
    room: room_of_job(ground, job.id).await,
  };

  agency_server::supply::told::refused(ground, &told, &chosen.run, &chosen.provider, why).await;
}

/// The next fallback road of a job that can answer now, after the road it stands on, with the reason the road
/// before it gave: of its agent's roads, or, where its stage names none, of every seat it may be let in on. None
/// where no fallback is left past it, or where one refuses for no clear reason, which is waited for as any road
/// is (docs/role-agents.md, 「An agent's fallback roads」).
async fn fallback_for_job(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
  standing: Option<&agency_server::order::Entry>,
  refused: &road::Resolution,
  left: &[Closed],
) -> Result<Option<(agency_server::order::Entry, String)>, String> {
  let roads = roads_of_job(ground, job, role).await?;
  // Past the road the job stands on, its login with it, where it stands on one of these roads; from the first
  // road where it stands on none, since the road its first send was refused on is the one its item
  // names, which need not be the agent's own (docs/role-agents.md, 「An agent's roads」).
  let from = standing
    .and_then(|standing| {
      roads.iter().position(|road| {
        (&road.provider, &road.model, &road.account)
          == (&standing.provider, &standing.model, &standing.account)
      })
    })
    .map_or(0, |at| at + 1);
  let mut why = refused
    .sentence()
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .collect::<Vec<_>>()
    .join(" ");
  // Whose logins the job walks is asked once for every fallback the send tries.
  let carrying = job_carrying(ground, job).await;

  for fallback in roads.into_iter().skip(from) {
    // A road the job's send just left, refused for its credential or a limit on its way, is not asked again.
    if left.iter().any(|closed| {
      closed.provider == fallback.provider
        && (closed.account.is_none() || closed.account == fallback.account)
    }) {
      continue;
    }

    let resolution = road::for_job_on(ground, role, &fallback, &[], carrying).await?;

    if resolution.going().is_some() {
      return Ok(Some((fallback, why)));
    }

    if !resolution.clear() {
      return Ok(None);
    }

    why = resolution
      .sentence()
      .lines()
      .map(str::trim)
      .filter(|line| !line.is_empty())
      .collect::<Vec<_>>()
      .join(" ");
  }

  Ok(None)
}

// The roads of the seats the line may let a stage naming no agent in on, every seat's first before any's second:
// those of the job's account, standing where its checkout does and open to its place, so no other owner's login
// is walked (docs/role-agents.md, 「An agent's roads」).
async fn unnamed_roads(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<Vec<agency_server::order::Entry>, String> {
  let role = role.unwrap_or_else(|| agency_server::agent_roles::job_role());
  let Some(held) = agency_server::agent_roles::named(&ground.db, role).await.map_err(|why| why.detail)?
  else {
    return Ok(vec![]);
  };
  let seats = held.seats_for(&job_taker(ground, job).await?);

  Ok(held.seated(seats, &[]).order.entries)
}

/// Whom a job is taken for, which says the seats of its role it may be let in on: the owner of the seat it runs on,
/// else its launch's account or its holder's, the node its checkout stands on and the place its stages serve
/// (docs/role-agents.md, 「Which agent a run takes」).
async fn job_taker(ground: &Ground, job: &Carried<'_>) -> Result<Taker, String> {
  let place = stage_seats_of(ground, job.id).await?.map(|config| config.place);
  let account = match job.agent(ground).await {
    Some(name) => named_agent_account(&ground.db, &name).await?,
    None => None,
  };
  let account = match account {
    Some(account) => Some(account),
    None => item_account(ground, job.id, job.holder).await?,
  };

  Ok(Taker {
    account,
    node: worker_node(ground, job.worker).await?,
    place: place.unwrap_or_else(|| agency_server::queue::GLOBAL_PLACE.to_owned()),
  })
}

/// The node a checkout stands on, none where it stands on this machine.
async fn worker_node(ground: &Ground, worker: &str) -> Result<Option<String>, String> {
  Ok(
    agency_server::queue::workers::worker_row(&ground.db, worker)
      .await
      .map_err(|why| why.detail)?
      .and_then(|worker| worker.node)
      .filter(|node| !node.trim().is_empty()),
  )
}

/// The job's row moved onto a fallback road of its agent, so a screen and a relaunch read the road it stands on.
async fn fallback_written(ground: &Ground, job: i64, fallback: &agency_server::order::Entry) {
  let _ = store::run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_provider" = $1, "item_model" = $2, "standing_road" = $3 WHERE "id" = $4"#,
    vec![
      fallback.provider.clone().into(),
      fallback.model.clone().into(),
      serde_json::to_string(fallback).ok().into(),
      job.into(),
    ],
  )
  .await;
}

/// The logins a job's runs walk: its seat's owner's, none where its seat is gone or names no owner.
/// Whom a job's runs are for, whose logins alone its roads walk (docs/supply.md, 「Who owns a login」): the owner of the
/// seat it runs on, else the account its launch was for, else the account or the unit its holder, the supervisor or
/// the seat that holds it, acts for; nobody's where none names an owner. A person's job walks the logins their supply reaches as the run's own start
/// walks them: their own, or their organisation's where their own carry none and their order takes the organisation's
/// (docs/supply.md, 「Organisation supply」).
async fn job_carrying(
  ground: &Ground,
  send: &Carried<'_>,
) -> agency_server::control::claude_accounts::Carrying {
  use agency_server::control::claude_accounts::Carrying;

  let (job, holder) = (send.id, send.holder);
  let seat = match send.agent(ground).await {
    Some(name) => agency_server::role_agents::carrying_of(&ground.db, &name).await,
    None => Carrying::Nobody,
  };
  let seat = match seat {
    Carrying::Nobody => Carrying::from(launch_account(ground, job).await.ok().flatten()),
    owned => owned,
  };

  match carrying_or_holder(ground, seat, holder).await {
    Carrying::Own(account) => {
      let agent = send.agent(ground).await.unwrap_or_default();

      agency_server::supply::judged_logins(ground, account, &agent, agency_server::supply::Kind::Job, job)
        .await
        .unwrap_or(Carrying::Own(account))
    }
    other => other,
  }
}

/// A seat's owner's logins, or its holder's where the seat names no owner.
async fn carrying_or_holder(
  ground: &Ground,
  seat: agency_server::control::claude_accounts::Carrying,
  holder: &str,
) -> agency_server::control::claude_accounts::Carrying {
  match seat {
    agency_server::control::claude_accounts::Carrying::Nobody => {
      agency_server::role_agents::carrying_of(&ground.db, holder).await
    }
    owned => owned,
  }
}

/// The first of the job's roads on the model its item names, its login with it: the road a job that stands on none
/// goes out on first. The item's model alone is read off the first agent of the role by name, whose login need not
/// be the job's own, nor one its account may walk (docs/role-agents.md, 「An agent's roads」). None where the item
/// names no model or the job holds no road on it.
async fn own_road_on(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
  item: Option<&Pin>,
) -> Result<Option<agency_server::order::Entry>, String> {
  let Some(item) = item else { return Ok(None) };

  Ok(
    roads_of_job(ground, job, role)
      .await?
      .into_iter()
      .find(|road| road.provider == item.provider && road.model == item.model),
  )
}

// The roads a job goes out on: its agent's, or, where its stage names none, those of the seats it may be let in on.
async fn roads_of_job(
  ground: &Ground,
  job: &Carried<'_>,
  role: Option<&str>,
) -> Result<Vec<agency_server::order::Entry>, String> {
  match job.agent(ground).await {
    Some(name) => Ok(
      agency_server::role_agents::named(&ground.db, &name)
        .await
        .map_err(|why| why.detail)?
        .map(|agent| agent.roads())
        .unwrap_or_default(),
    ),
    None => unnamed_roads(ground, job, role).await,
  }
}

/// The job's row moved off the fallback road it stood on, so a relaunch asks its agent's list from the top again;
/// the model it was asked on is written back where it is known.
async fn fallback_left(ground: &Ground, job: i64, asked_on: Option<&Pin>) {
  let _ = store::run(
    &ground.db,
    r#"UPDATE "jobs" SET "standing_road" = NULL,
         "item_provider" = COALESCE($1, "item_provider"), "item_model" = COALESCE($2, "item_model")
       WHERE "id" = $3"#,
    vec![
      asked_on.map(|pin| pin.provider.clone()).into(),
      asked_on.map(|pin| pin.model.clone()).into(),
      job.into(),
    ],
  )
  .await;
}

/// The road of its agent the job moved onto in an earlier send, its account with it, as its row keeps it; none
/// where the job stands on the road it was asked on (docs/role-agents.md, 「An agent's roads」).
async fn standing_road(ground: &Ground, job: i64) -> Option<agency_server::order::Entry> {
  let row = one(&ground.db, r#"SELECT "standing_road" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .ok()
    .flatten()?;
  let text = row.try_get::<Option<String>>("", "standing_road").ok().flatten()?;

  serde_json::from_str(&text).ok()
}

/// The agent a job's item names, as its row keeps it from the launch (docs/repositories.md, 「An agent an item
/// names」); none where its item named none.
pub async fn item_agent_of_job(ground: &Ground, id: i64) -> Option<String> {
  one(&ground.db, r#"SELECT "item_agent" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()?
    .try_get::<Option<String>>("", "item_agent")
    .ok()
    .flatten()
    .filter(|name| !name.is_empty())
}

/// The supervisor a job works for: the one that ordered its item, or its launcher where the item named no
/// orderer (docs/agent-ownership.md, 「What the supervisor's row carries」). The launcher is not the orderer: a
/// launch the ordered take carried out names the seat it ran on as its holder
/// (docs/agent-control.md, 「A free seat asks for the top item of its place」).
pub async fn orderer_of_job(ground: &Ground, id: i64) -> Result<String, String> {
  let orderer = agency_server::job_facts::ORDERER_SQL;
  let row = one(
    &ground.db,
    &format!(r#"SELECT {orderer} AS "orderer" FROM "jobs" j WHERE j."id" = $1"#),
    vec![id.into()],
  )
  .await
  .map_err(|why| format!("job {id}: its orderer could not be read: {why}"))?
  .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let orderer = row
    .try_get::<Option<String>>("", "orderer")
    .map_err(|why| format!("job {id}: its orderer could not be read: {why}"))?;

  Ok(orderer.map(|orderer| orderer.trim().to_owned()).unwrap_or_default())
}

/// Whether the supervisor that ordered a job names a road of its own: a stage's agent that names no road follows
/// the road of the supervisor that asks the job (docs/role-agents.md, 「An agent that follows its asker」).
pub(crate) async fn orderer_has_road(ground: &Ground, orderer: Option<&str>) -> Result<bool, store::Fault> {
  let Some(orderer) = orderer.map(str::trim).filter(|orderer| !orderer.is_empty()) else {
    return Ok(false);
  };

  Ok(
    agency_server::supervisors::named(&ground.db, orderer)
      .await?
      .and_then(|supervisor| supervisor.road())
      .is_some(),
  )
}

/// The model a job's send goes out on as its row keeps it — its item's, or the one a stage of it was let in on —
/// where a seat the job may take runs it; none where it names none, or where no such seat does, the send then
/// going out as its role on the roads of the role's seats (docs/repositories.md, 「A model no seat runs」).
async fn taken_model(ground: &Ground, id: i64, role: &str) -> Result<Option<Pin>, String> {
  let Some(pin) = item_model_of_job(ground, id).await? else {
    return Ok(None);
  };
  let account = launch_account(ground, id).await?;

  if seat_runs(ground, role, account, Some(&pin.provider), &pin.model).await? {
    return Ok(Some(pin));
  }

  println!(
    "job {id}: no seat of the {role} role it may take runs {} {}, so its send goes out as its role",
    pin.provider, pin.model
  );

  Ok(None)
}

/// Whether the role's seats still run this model for a job: true where no agent of the role stands on it at all,
/// the model then walked as it is named, and otherwise only where one the job may take does — switched on, at
/// work rather than at rest, of the account the job's launch was for — or one that follows its asker. A role the
/// register holds none of is taken to run it (docs/repositories.md, 「A model no seat runs」); a role that cannot
/// be read is an error naming it.
async fn seat_runs(
  ground: &Ground,
  role: &str,
  account: Option<i64>,
  provider: Option<&str>,
  model: &str,
) -> Result<bool, String> {
  let Some(held) = agency_server::agent_roles::named(&ground.db, role)
    .await
    .map_err(|why| format!("the {role} role could not be read: {}", why.detail))?
  else {
    return Ok(true);
  };
  let on_it = |agent: &agency_server::role_agents::RoleAgent| {
    agent
      .roads()
      .iter()
      .any(|road| road.model == model && provider.is_none_or(|provider| road.provider == provider))
  };

  if !held.agents.iter().any(on_it) {
    return Ok(true);
  }

  Ok(held.agents.iter().any(|agent| {
    agent.enabled
      && !agent.rest
      && account.is_none_or(|account| agent.owner_account.is_none_or(|owner| owner == account))
      && (agent.entry().is_none() || on_it(agent))
  }))
}

/// The account a job's launch was for, as its stage seats keep it; none where they keep none, an error where the
/// job or its stage seats cannot be read.
async fn launch_account(ground: &Ground, id: i64) -> Result<Option<i64>, String> {
  Ok(stage_seats_of(ground, id).await?.and_then(|config| config.account))
}

async fn stage_seats_of(ground: &Ground, id: i64) -> Result<Option<StageSeats>, String> {
  let row = one(&ground.db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| format!("job {id}: its stage seats could not be read: {why}"))?
    .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let kept = row
    .try_get::<Option<String>>("", "stage_seats")
    .map_err(|why| format!("job {id}: its stage seats could not be read: {why}"))?;

  StageSeats::read(id, kept.as_deref())
}

/// The agents live jobs are promised by the seat their current stage names: each live job whose current stage's
/// seat names an agent the job holds no active slot request on. The queue's take asks neither an item nor a stage
/// of any seat promised here, so a seat a supervisor gave a job by moving its stage goes to that job across a
/// restart (docs/job-review.md, 「A stage moved to another seat」).
pub(crate) async fn promised_seats(ground: &Ground) -> Result<BTreeSet<String>, String> {
  let rows = all(
    &ground.db,
    &format!(
      r#"SELECT "id", "review_stage", "review_stages", "review_nodes", "stage_seats"
         FROM "jobs" WHERE "state" IN {}"#,
      agency_server::job_facts::LIVE
    ),
    vec![],
  )
  .await
  .map_err(|why| format!("the promised seats could not be read: {}", why.detail))?;
  let mut promised = BTreeSet::new();

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let kept: Option<String> = row.try_get("", "stage_seats").map_err(|why| why.to_string())?;
    let Some(config) = StageSeats::read(id, kept.as_deref())? else { continue };
    let under: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
    let plan: Vec<String> = row
      .try_get::<Option<String>>("", "review_stages")
      .ok()
      .flatten()
      .and_then(|text| serde_json::from_str(&text).ok())
      .unwrap_or_default();
    let pipeline =
      crate::job_review::pipeline_kept(row.try_get("", "review_nodes").map_err(|why| why.to_string())?)
        .map_err(|why| format!("job {id}: {why}"))?;
    let total = i64::try_from(plan.len().max(pipeline.node.len())).unwrap_or_default();
    let at_report = under.is_none() && !plan.is_empty();

    if at_report {
      continue;
    }

    let current = under.unwrap_or(1);
    let Some(node) =
      pipeline_graph::seat_node_at(&pipeline, current, usize::try_from(total).unwrap_or_default())
    else {
      continue;
    };
    let Some(agent) = config.stages.get(&node.key).and_then(|seat| seat.agent.clone()) else {
      continue;
    };
    let on = kept_seat(ground, id).await?.and_then(|held| held.seat.or(held.agent_wanted));

    if on.as_deref() != Some(agent.as_str()) {
      promised.insert(agent);
    }
  }

  Ok(promised)
}

/// The model a job's item names, as its row keeps it from the launch (docs/repositories.md, 「A model an item
/// names」); none where its item named none, an error where the row cannot be read.
pub async fn item_model_of_job(ground: &Ground, id: i64) -> Result<Option<Pin>, String> {
  let fault = |why: &dyn std::fmt::Display| format!("job {id}: its item's model could not be read: {why}");
  let row = one(
    &ground.db,
    r#"SELECT "item_provider", "item_model" FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| fault(&why))?
  .ok_or_else(|| format!("job {id}: the store holds no such job"))?;

  Ok(Pin::of_parts(
    row.try_get::<Option<String>>("", "item_provider").map_err(|why| fault(&why))?,
    row.try_get::<Option<String>>("", "item_model").map_err(|why| fault(&why))?,
  ))
}

/// What every stage of a job's plan names for its seat, and the place and account its launch was for: kept on the
/// job as its launch read the item, so a stage's send resolves the same seat after a restart
/// (docs/repositories.md, 「An agent an item names」).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct StageSeats {
  /// The place the item stood in, whose seats a candidate taken for a model belongs to.
  pub(super) place: String,
  /// The account the launch was for, none for the deployment's own.
  pub(super) account: Option<i64>,
  /// Each stage's seat by its key.
  pub(super) stages: BTreeMap<String, StageSeat>,
}

impl StageSeats {
  /// What the item's labels name for every stage of the plan, the stage's own labels over the item's own: the
  /// item's own `agent` and `model` name the first stage alone, and every stage after it runs as its role. A stage
  /// whose labels name neither an agent nor a model takes the agent its node names, from `agents` by node key
  /// (docs/job-review.md, 「Stages」).
  fn of(
    pipeline: &Pipeline,
    item: &Value,
    account: Option<i64>,
    agents: &BTreeMap<String, String>,
  ) -> Self {
    let labels = &item["labels"];
    let place = item["queueName"]
      .as_str()
      .filter(|place| !place.is_empty())
      .unwrap_or(agency_server::queue::GLOBAL_PLACE)
      .to_owned();
    let first = pipeline_graph::node_at(pipeline, 1, 1).map(|node| node.key.as_str());
    let stages = pipeline
      .node
      .iter()
      .map(|node| {
        let mut seat = agency_server::repositories::stage_seat(
          labels,
          &node.key,
          &node.agent,
          first == Some(node.key.as_str()),
        );

        if seat.agent.is_none() && seat.model.is_none() {
          seat.agent = agents.get(&node.key).cloned();
        }

        (node.key.clone(), seat)
      })
      .collect();

    Self {
      place,
      account,
      stages,
    }
  }

  /// The seat the plan's first stage names; the item's own where the plan names no stage.
  fn first(&self, pipeline: &Pipeline, item: &Value, role: &str) -> StageSeat {
    pipeline_graph::seat_node_at(pipeline, 1, 1)
      .and_then(|node| self.stages.get(&node.key).cloned())
      .unwrap_or_else(|| agency_server::repositories::stage_seat(&item["labels"], "", role, true))
  }

  /// What the stage at `stage`, counted from 1, of a plan of `count` stages names for its seat: the seat of the node
  /// whose seat its sends run on, so every part's implementation runs as the implementation's seat, a review as the
  /// seat of the node it examines and the verification as the verification's (docs/job-review.md, 「Parts」).
  fn at<'a>(
    &'a self,
    pipeline: &'a Pipeline,
    stage: i64,
    count: usize,
  ) -> Option<(&'a str, &'a StageSeat)> {
    let key = pipeline_graph::seat_node_at(pipeline, stage, count)?.key.as_str();

    self.stages.get(key).map(|seat| (key, seat))
  }

  /// What the job's row keeps, none where it keeps none; text that cannot be read is an error naming the job and
  /// the column.
  pub(super) fn read(id: i64, text: Option<&str>) -> Result<Option<Self>, String> {
    text
      .map(|text| {
        serde_json::from_str(text)
          .map_err(|why| format!("job {id}: its stage_seats could not be read: {why}"))
      })
      .transpose()
  }
}

/// The seat the stage under way names, settled before its send goes out: an agent it names is written on the row
/// where the row does not already run on it, and a model it names settles the road (docs/repositories.md,
/// 「An agent an item names」). A stage naming no agent does not ask the line for one by its role or model alone:
/// it waits for the supervisor to give it a seat (`granted`), and once an agent stands named on its seat the stage
/// is settled again from the start. The seat of the stage before is given back as the send asks for this one. A
/// stage the row keeps no seats for, or one whose role or road the row already holds, changes nothing. False where
/// the job should not go on; the reason it cannot is its error.
async fn stage_seat(ground: &Ground, id: i64) -> Result<bool, String> {
  loop {
    match settle_stage_seat(ground, id).await? {
      Settled::Done(go_on) => return Ok(go_on),
      Settled::Granted => {}
    }
  }
}

// What one settling of a stage's seat came to: the job goes on (`true`) or stops (`false`), or the supervisor gave
// the stage an agent and the stage is settled again from the start.
enum Settled {
  Done(bool),
  Granted,
}

// What a stage waited for its supervisor came to: the job went no further, or the stage now names an agent.
enum WaitEnd {
  CalledOff,
  Named,
}

// The stage waiting for its supervisor to give it a seat.
struct WaitFor<'a> {
  id: i64,
  item: i64,
  key: &'a str,
  role: &'a str,
  model: Option<&'a str>,
  config: &'a StageSeats,
  node: Option<&'a str>,
}

// A stage naming no agent waits for its supervisor to give it a seat rather than asking the line for one by its
// role or model alone (docs/job-review.md, 「Stages」): the seat the stage before held is given back, no agent
// stands on the row, the wait is kept as a `StageWait` and the job is held at its seat, and the job looks again
// until the stage's seat names an agent, the job was called off, or the job ended while it waited. `Named` where
// the stage now names an agent, whose seat the caller settles again from the start; `CalledOff` where the job
// goes no further.
async fn granted(ground: &Ground, wait: WaitFor<'_>) -> Result<WaitEnd, String> {
  let WaitFor {
    id,
    item,
    key,
    role,
    model,
    config,
    node,
  } = wait;
  let mut waits = false;

  loop {
    if !waits {
      waits = true;

      if let Some(kept) = kept_seat(ground, id).await? {
        seats::of(ground)
          .give_back(&kept.token, "released: its stage waits for the supervisor to name its seat")
          .await?;
      }

      run(&ground.db, r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1"#, vec![id.into()])
        .await
        .map_err(|why| why.to_string())?;

      let record = StageWait {
        job: id,
        item,
        key: key.to_owned(),
        role: role.to_owned(),
        model: model.map(str::to_owned),
        place: config.place.clone(),
        account: config.account,
        node: node.map(str::to_owned),
        since: now_ms(),
        question: None,
        waited_at: None,
      };
      stage_waits::write(&ground.db, &record).await?;

      let why = format!("stage {key} waits for the supervisor to give it a seat");
      let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, role, why.clone());

      hold_job(ground, id, Some(hold), true).await;
      noted_line(ground, id, &format!("Waiting: {why}")).await;
    }

    if called_off(ground, id).await {
      stage_waits::forget(&ground.db, id, key).await?;

      return Ok(WaitEnd::CalledOff);
    }

    if stage_seats_of(ground, id)
      .await?
      .and_then(|config| config.stages.get(key).cloned())
      .and_then(|seat| seat.agent)
      .is_some()
    {
      stage_waits::forget(&ground.db, id, key).await?;

      // A wait written before agency restarted ends here too.
      if job_held(ground, id).await {
        hold_job(ground, id, None, false).await;
      }

      return Ok(WaitEnd::Named);
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

async fn settle_stage_seat(ground: &Ground, id: i64) -> Result<Settled, String> {
  let row = one(
    &ground.db,
    r#"SELECT "review_stage", "review_stages", "stage_seats", "item_id", "item_agent", "item_model", "role",
         "worker_name", "review_nodes"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let Some(row) = row else { return Ok(Settled::Done(false)) };
  let stage: Option<i64> = row.try_get("", "review_stage").map_err(|why| why.to_string())?;
  let Some(stage) = stage else { return Ok(Settled::Done(true)) };
  let item: i64 = row.try_get("", "item_id").map_err(|why| why.to_string())?;
  let kept: Option<String> = row.try_get("", "stage_seats").map_err(|why| why.to_string())?;
  let Some(config) = StageSeats::read(id, kept.as_deref())? else {
    return Ok(Settled::Done(true));
  };
  let count = match row.try_get::<Option<String>>("", "review_stages").map_err(|why| why.to_string())? {
    Some(text) => serde_json::from_str::<Vec<String>>(&text)
      .map_err(|why| format!("job {id}: its review_stages could not be read: {why}"))?
      .len(),
    None => 0,
  };
  let nodes = row.try_get("", "review_nodes").map_err(|why| why.to_string())?;
  let pipeline = crate::job_review::pipeline_kept(nodes).map_err(|why| format!("job {id}: {why}"))?;
  // A stage that runs no send of its own, a tool node, has no seat to settle; a review or an instruction node that
  // names no agent runs on the seat of the node before it.
  let Some(seat_node) = pipeline_graph::seat_node_at(&pipeline, stage, count) else {
    return Ok(Settled::Done(true));
  };
  let key = seat_node.key.as_str();
  // A stage the launch kept no seat for, a graph installed after it, takes the agent its node names and runs as
  // its node's role where it names none.
  let seat = match config.stages.get(key) {
    Some(seat) => seat.clone(),
    None => {
      let node = seat_node;
      let agent = crate::node_agents::seat_of(ground, &pipeline.name, node, config.account).await?;

      StageSeat {
        agent,
        model: None,
        role: Some(node.agent.clone()).filter(|role| !role.is_empty()),
      }
    }
  };
  let current_agent: Option<String> = row.try_get("", "item_agent").map_err(|why| why.to_string())?;
  let current_model: Option<String> = row.try_get("", "item_model").map_err(|why| why.to_string())?;
  let current_role: String = row.try_get("", "role").map_err(|why| why.to_string())?;
  let role = seat.role.as_deref().unwrap_or(&current_role);
  // A model the stage names whose seats of its role are all off is let go before anything is judged: the line would
  // never let a send waiting for it in, so the stage runs as its role, as a stage naming neither does
  // (docs/repositories.md, 「A model no seat runs」).
  let model = match seat.model.as_deref() {
    Some(model)
      if seat.agent.is_none() && !seat_runs(ground, role, config.account, None, model).await? =>
    {
      println!(
        "job {id}: no seat of the {role} role it may take runs {model}, so its stage {key} runs as its role"
      );

      None
    }
    model => model,
  };
  let same = match (&seat.agent, model) {
    (Some(agent), _) => current_agent.as_deref() == Some(agent.as_str()),
    (None, Some(model)) => {
      current_model.as_deref() == Some(model)
        && seat.role.as_deref().is_none_or(|role| role == current_role)
    }
    // A stage naming neither runs as its role: the same role keeps the seat it has, and another role asks for a
    // seat of its own (docs/repositories.md, 「An agent an item names」).
    (None, None) => seat.role.as_deref().is_none_or(|role| role == current_role),
  };

  if same {
    // A stage naming no agent and holding no seat the line let it in on waits for its supervisor to give it one:
    // the line is never asked for a seat by role or model alone (docs/job-review.md, 「Stages」).
    if seat.agent.is_none() && kept_seat(ground, id).await?.is_none() {
      let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
      let node = agency_server::queue::workers::worker_row(&ground.db, &worker)
        .await
        .map_err(|why| why.detail)?
        .and_then(|worker| worker.node)
        .filter(|node| !node.trim().is_empty());

      return match granted(
        ground,
        WaitFor {
          id,
          item,
          key,
          role,
          model,
          config: &config,
          node: node.as_deref(),
        },
      )
      .await?
      {
        WaitEnd::CalledOff => Ok(Settled::Done(false)),
        WaitEnd::Named => Ok(Settled::Granted),
      };
    }

    // A stage naming no agent keeps no agent on the row between sends: the seat it held is taken up again by the
    // line, never pinned on the row, and one given back while the job waited is the line's to give again.
    if seat.agent.is_none() && current_agent.is_some() {
      run(&ground.db, r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1"#, vec![id.into()])
        .await
        .map_err(|why| why.to_string())?;
    }

    return Ok(Settled::Done(true));
  }

  // The node the job's checkout stands on, where it stands on one: a run works in that checkout, so a stage's
  // agent must stand where it does (docs/role-agents.md, 「What an agent is」).
  let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
  let node = agency_server::queue::workers::worker_row(&ground.db, &worker)
    .await
    .map_err(|why| why.detail)?
    .and_then(|worker| worker.node)
    .filter(|node| !node.trim().is_empty());
  let orderer = orderer_of_job(ground, id).await?;
  let follow = orderer_has_road(ground, Some(orderer.as_str())).await.map_err(|why| why.detail)?;

  if seat.agent.is_none()
    && role != current_role
    && !role_seat_stood(ground, id, role, &config, follow).await?
  {
    return Ok(Settled::Done(false));
  }

  let seats = agency_server::role_agents::item_seats(
    ground,
    seat.agent.as_deref(),
    model,
    role,
    config.account,
    &config.place,
    follow,
  )
  .await
  .map_err(|why| why.detail)?;
  // A stage that names no agent is not pinned to one here: the candidates only show that a seat of its role and
  // road stands, and the stage waits for its supervisor to name its agent (docs/job-review.md, 「Stages」).
  let named = seat.agent.is_some();
  let chosen = match seats {
    Ok(ItemSeats::Named(agent)) => Some((*agent).into_agent()),
    Ok(ItemSeats::Model { candidates, .. }) if !candidates.is_empty() => {
      stage_standing(candidates, node.as_deref(), role, follow, stage, key)?;

      None
    }
    Ok(ItemSeats::Model { model, .. }) => {
      let agents = agency_server::role_agents::listing(&ground.db, role).await.map_err(|why| why.detail)?;
      let called = format!("Job#{id}");

      return Err(policy::fill_marks(
        &JOB_REVIEW.no_candidate,
        &[("item", &called), ("model", &model), ("role", role), ("agents", &agents)],
      ));
    }
    // A stage naming neither agent nor model shows the seats of its role, and waits for its supervisor.
    Ok(ItemSeats::Role { candidates }) if !candidates.is_empty() => {
      stage_standing(candidates, node.as_deref(), role, follow, stage, key)?;

      None
    }
    Ok(ItemSeats::Role { .. }) => {
      let agents = agency_server::role_agents::listing(&ground.db, role).await.map_err(|why| why.detail)?;
      let called = format!("Job#{id}");

      return Err(policy::fill_marks(
        &JOB_REVIEW.agent_unnamed,
        &[("item", &called), ("role", role), ("agents", &agents)],
      ));
    }
    Err(unseated) => {
      let called = format!("Job#{id}");

      return Err(unseated.refusal(&called).map(|(_, sentence)| sentence).unwrap_or_else(|| {
        format!("the stage {stage} ({key}) names no agent and no model, so the job cannot go on")
      }));
    }
  };
  let Some(chosen) = chosen else {
    return match granted(
      ground,
      WaitFor {
        id,
        item,
        key,
        role,
        model,
        config: &config,
        node: node.as_deref(),
      },
    )
    .await?
    {
      WaitEnd::CalledOff => Ok(Settled::Done(false)),
      WaitEnd::Named => Ok(Settled::Granted),
    };
  };
  let chosen_role = chosen.role.clone();
  let entry = chosen.entry();

  if entry.is_none() && !follow {
    return Err(format!(
      "the agent {} of the {chosen_role} role follows a supervisor's road, and the supervisor that ordered the \
       job names no road, so the job cannot go on at stage {stage} ({key})",
      chosen.name
    ));
  }

  if named
    && let (Some(home), Some(node)) = (chosen.home_node.as_deref(), node.as_deref())
    && home != node
  {
    return Err(format!(
      "the agent {} stands on node {home}, and the job's checkout stands on {node}, so it cannot carry stage \
       {stage} ({key}) in this checkout",
      chosen.name
    ));
  }

  let item_agent = named.then(|| chosen.name.clone());

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = $1, "role" = $2, "item_provider" = $3, "item_model" = $4,
         "standing_road" = NULL WHERE "id" = $5"#,
    vec![
      item_agent.clone().into(),
      chosen_role.clone().into(),
      entry.as_ref().map(|entry| entry.provider.clone()).into(),
      entry.as_ref().map(|entry| entry.model.clone()).into(),
      id.into(),
    ],
  )
  .await
  .map_err(|why| why.to_string())?;

  match item_agent {
    Some(agent) => println!("job {id}: stage {stage} ({key}) runs on the agent {agent}"),
    None => println!("job {id}: stage {stage} ({key}) asks for a free agent of the {chosen_role} role"),
  }

  Ok(Settled::Done(true))
}

// The agent each node of `pipeline` runs on for `account`, by node key: the one its reference names or the seat given
// of the declaration it holds. A node that names none is left out.
async fn node_seats_of(
  ground: &Ground,
  pipeline: &Pipeline,
  account: Option<i64>,
) -> Result<BTreeMap<String, String>, String> {
  let mut agents = BTreeMap::new();

  for node in &pipeline.node {
    if let Some(agent) = crate::node_agents::seat_of(ground, &pipeline.name, node, account).await? {
      agents.insert(node.key.clone(), agent);
    }
  }

  Ok(agents)
}

// The agent a branch's node runs on: the seat the launch kept for it, else the one its node names now.
pub(crate) async fn branch_agent(
  ground: &Ground,
  id: i64,
  pipeline: &Pipeline,
  node: &policy::job_review::Node,
) -> Result<Option<String>, String> {
  let config = stage_seats_of(ground, id).await?;

  match config.as_ref().and_then(|config| config.stages.get(&node.key)) {
    Some(seat) => Ok(seat.agent.clone()),
    None => {
      crate::node_agents::seat_of(ground, &pipeline.name, node, config.and_then(|config| config.account))
        .await
    }
  }
}

/// A branch naming no agent waits for its supervisor to give it a seat, as a stage does: its wait is kept under the
/// job and the branch's node key, the job is held at its seat, and the wait looks until the branch's seat names
/// an agent, the job was stopped, or the branch was stopped (docs/job-review.md, 「Stages」). `Some` is the agent
/// the branch then goes out on; none where the branch goes no further.
pub(crate) async fn wait_for_branch_seat(
  ground: &Ground,
  id: i64,
  node: &Node,
) -> Result<Option<String>, String> {
  let key = node.key.as_str();
  let mut waits = false;

  loop {
    if !waits {
      waits = true;

      let row = one(
        &ground.db,
        r#"SELECT "item_id", "worker_name" FROM "jobs" WHERE "id" = $1"#,
        vec![id.into()],
      )
      .await
      .map_err(|why| why.to_string())?;
      let Some(row) = row else { return Ok(None) };
      let item: i64 = row.try_get("", "item_id").map_err(|why| why.to_string())?;
      let worker: String = row.try_get("", "worker_name").map_err(|why| why.to_string())?;
      let node_name = agency_server::queue::workers::worker_row(&ground.db, &worker)
        .await
        .map_err(|why| why.detail)?
        .and_then(|worker| worker.node)
        .filter(|node| !node.trim().is_empty());
      let config = stage_seats_of(ground, id).await?;
      let place = config
        .as_ref()
        .map(|config| config.place.clone())
        .unwrap_or_else(|| agency_server::queue::GLOBAL_PLACE.to_owned());
      let account = config.as_ref().and_then(|config| config.account);
      let model = config
        .as_ref()
        .and_then(|config| config.stages.get(key))
        .and_then(|seat| seat.model.clone());
      let record = StageWait {
        job: id,
        item,
        key: key.to_owned(),
        role: node.agent.clone(),
        model,
        place,
        account,
        node: node_name,
        since: now_ms(),
        question: None,
        waited_at: None,
      };

      stage_waits::write(&ground.db, &record).await?;

      let why = format!("stage {key} waits for the supervisor to give it a seat");
      let hold =
        agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, &node.agent, why.clone());

      hold_job(ground, id, Some(hold), true).await;
      noted_line(ground, id, &format!("Waiting: {why}")).await;
    }

    if stop_asked(ground, id).await || crate::job_branches::stopped(id, key) {
      stage_waits::forget(&ground.db, id, key).await?;
      release_branch_hold(ground, id, key).await;

      return Ok(None);
    }

    if let Some(agent) = stage_seats_of(ground, id)
      .await?
      .and_then(|config| config.stages.get(key).cloned())
      .and_then(|seat| seat.agent)
    {
      stage_waits::forget(&ground.db, id, key).await?;
      release_branch_hold(ground, id, key).await;

      return Ok(Some(agent));
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }
}

// A branch's seat hold let go once no other stage of the job still waits: another branch of the fork keeps the
// job held until it too has its seat or stops.
async fn release_branch_hold(ground: &Ground, id: i64, key: &str) {
  let others = stage_waits::every(&ground.db)
    .await
    .map(|waits| waits.into_iter().any(|wait| wait.job == id && wait.key != key))
    .unwrap_or(false);

  if !others && job_held(ground, id).await {
    hold_job(ground, id, None, false).await;
  }
}

// The wait of a stage that names no agent and runs as another role while the job's place holds no seat of that
// role its launch may take (docs/role-slots.md, 「A stage with no seat」): the job gives back the seat of the stage
// before, holds as a seat wait naming the role, and looks again until such a seat stands. False where the job was
// called off while it waited.
async fn role_seat_stood(
  ground: &Ground,
  id: i64,
  role: &str,
  config: &StageSeats,
  follow: bool,
) -> Result<bool, String> {
  let mut waits = false;

  loop {
    let seats = agency_server::role_agents::item_seats(
      ground,
      None,
      None,
      role,
      config.account,
      &config.place,
      follow,
    )
    .await
    .map_err(|why| why.detail)?;

    if matches!(seats, Ok(ItemSeats::Role { candidates }) if !candidates.is_empty()) {
      break;
    }

    if !waits {
      waits = true;

      if let Some(kept) = kept_seat(ground, id).await? {
        seats::of(ground)
          .give_back(&kept.token, "released: its next stage runs as another role or agent")
          .await?;
      }

      run(&ground.db, r#"UPDATE "jobs" SET "item_agent" = NULL WHERE "id" = $1"#, vec![id.into()])
        .await
        .map_err(|why| why.to_string())?;

      let why = policy::fill_marks(
        &policy::job_notices::JOB_NOTICES.reasons.why.no_seat,
        &[("queue", &config.place), ("role", role)],
      );
      let hold = agency_server::job_hold::Hold::naming(agency_server::job_hold::SEAT, role, why.clone());

      hold_job(ground, id, Some(hold), true).await;
      noted_line(ground, id, &format!("Waiting: {why}")).await;
    }

    if called_off(ground, id).await {
      return Ok(false);
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
  }

  // A wait written before agency restarted ends here too.
  if job_held(ground, id).await {
    hold_job(ground, id, None, false).await;
  }

  Ok(true)
}

/// The candidates that stand where the job's checkout does, the rest left to a stage on another node: an agent
/// that names no home stands wherever its run is placed (docs/role-agents.md, 「What an agent is」).
pub(super) fn standing(
  candidates: Vec<agency_server::role_agents::Seated>,
  node: Option<&str>,
) -> Vec<agency_server::role_agents::RoleAgent> {
  candidates
    .into_iter()
    .filter(|agent| agent.stands_on(node))
    .map(agency_server::role_agents::Seated::into_agent)
    .collect()
}

// The candidates of an unnamed stage that stand where the job's checkout does, or why none of them can carry it.
fn stage_standing(
  candidates: Vec<agency_server::role_agents::Seated>,
  node: Option<&str>,
  role: &str,
  follow: bool,
  stage: i64,
  key: &str,
) -> Result<(), String> {
  let standing = standing(candidates, node);

  if standing.is_empty() {
    return Err(no_one_standing(role, node, stage, key));
  }

  if !follow && standing.iter().all(|agent| agent.entry().is_none()) {
    return Err(format!(
      "the agent {} of the {role} role follows a supervisor's road, and the supervisor that ordered the job \
       names no road, so the job cannot go on at stage {stage} ({key})",
      standing[0].name
    ));
  }

  Ok(())
}

// Why a stage naming no agent cannot run: no candidate of its role stands on the node the job's checkout does.
fn no_one_standing(role: &str, node: Option<&str>, stage: i64, key: &str) -> String {
  match node {
    Some(node) => format!(
      "no agent of the {role} role stands on node {node}, where the job's checkout stands, so it cannot carry \
       stage {stage} ({key}) in this checkout"
    ),
    None => format!("the {role} role holds no agent for stage {stage} ({key})"),
  }
}

/// The seat the stage under way runs on, kept on the job under its own number as its send goes out, so a read of
/// the job answers each stage with the seat it ran on rather than with the last seat the job took
/// (docs/job-review.md, 「Stages」). The row already holds that seat: `stage_seat` wrote it, or the launch wrote
/// the first stage's. A job standing at no stage — its final report — keeps nothing new.
async fn stage_taken_of(ground: &Ground, id: i64) -> Result<(), String> {
  let Some(row) = one(
    &ground.db,
    r#"SELECT "review_stage", "stage_taken", "role", "item_agent", "item_provider", "item_model"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| why.to_string())?
  else {
    return Ok(());
  };
  let Some(stage) = row.try_get::<Option<i64>>("", "review_stage").map_err(|why| why.to_string())? else {
    return Ok(());
  };
  let kept: Option<String> = row.try_get("", "stage_taken").map_err(|why| why.to_string())?;
  let mut taken: crate::job_review::TakenSeats = match kept.as_deref() {
    Some(text) => serde_json::from_str(text)
      .map_err(|why| format!("job {id}: its stage_taken could not be read: {why}"))?,
    None => crate::job_review::TakenSeats::default(),
  };

  taken.insert(
    stage,
    crate::job_review::TakenSeat {
      role: row.try_get("", "role").map_err(|why| why.to_string())?,
      agent: row.try_get("", "item_agent").map_err(|why| why.to_string())?,
      provider: row.try_get("", "item_provider").map_err(|why| why.to_string())?,
      model: row.try_get("", "item_model").map_err(|why| why.to_string())?,
    },
  );

  let text = serde_json::to_string(&taken).map_err(|why| why.to_string())?;

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "stage_taken" = $1 WHERE "id" = $2"#,
    vec![text.into(), id.into()],
  )
  .await
  .map(|_| ())
  .map_err(|why| why.to_string())
}

/// What the item `POST /jobs` is handed names its job's agent by (docs/repositories.md, 「An agent an item
/// names」), before the launch takes one: the agent its `agent` label names alone, or the candidates of its role
/// for the model its `model` label names, by name.
struct Seat {
  candidates: Vec<agency_server::role_agents::Seated>,
  /// The role and the model asked, for an item naming a model.
  asked: Option<(String, String)>,
}

impl Seat {
  /// The agent the job is launched on, taken inside the transaction that writes the job: every candidate's row
  /// held in name order, so a launch at once with this one waits and then finds the agent this one took busy;
  /// then the first candidate free (docs/role-agents.md, 「When an agent is busy」). 409 `agent-busy` where none
  /// is, naming the rule, its limit and what each carries.
  async fn take<C: sea_orm::ConnectionTrait>(
    self,
    db: &C,
    item_id: i64,
  ) -> Result<agency_server::role_agents::Seated, Refused> {
    let Seat { candidates, asked } = self;

    for agent in &candidates {
      agency_server::role_agents::lock(db, &agent.name).await?;
    }

    let carried = agency_server::agent_capacity::carried(db, None).await?;
    let mut busy: Vec<String> = vec![];

    for agent in candidates {
      if carried.takes_more(&agent.name) {
        return Ok(agent);
      }

      busy.push(carried.told(&agent.name));
    }

    let rule = agency_server::agent_capacity::rule();
    let sentence = match asked {
      None => format!(
        "Job#{item_id} names the agent {}, and {rule}; launch it once the agent is free",
        busy.join("; ")
      ),
      Some((role, model)) => format!(
        "Job#{item_id} names {MODEL_LABEL}={model} for the {role} role, and every agent of that role on it is \
         busy: {}, and {rule}; launch it once one of them is free",
        busy.join("; ")
      ),
    };

    Err(Refused::new(StatusCode::CONFLICT, sentence).with_code("agent-busy"))
  }
}

/// What the item `POST /jobs` is handed names its job's agent by (docs/repositories.md, 「An agent an item
/// names」): the agent its `agent` label names, which stands over a `model` label; else the candidates of `role`
/// for the model its `model` label names, of the launching supervisor's `account`. 422 `agent-unnamed` for
/// neither, listing the agents of the role it would run as so its supervisor names one; 422 `unknown-agent` for
/// an agent the agency does not register; 422 `agent-names-no-road` for one that follows a supervisor's road,
/// since no supervisor asks a job; and 422 `no-candidate` for a model with no candidate the launch may take. A
/// refusal is told to the item's orderer once for that label, or for that role and model.
async fn item_seat(
  ground: &Arc<Ground>,
  item_id: i64,
  item: &Value,
  seat: &StageSeat,
  role: &str,
  account: Option<i64>,
  follow: bool,
) -> Result<Seat, Refused> {
  let db = &ground.db;
  let label = seat.agent.as_deref();
  let role = seat.role.as_deref().unwrap_or(role);
  let called = format!("Job#{item_id}");
  // The place the item stands in, whose seats a candidate taken for its model alone belongs to
  // (docs/role-agents.md, 「The place a seat belongs to」).
  let place = item["queueName"]
    .as_str()
    .filter(|place| !place.is_empty())
    .unwrap_or(agency_server::queue::GLOBAL_PLACE);
  let seats = agency_server::role_agents::item_seats(
    ground,
    label,
    seat.model.as_deref(),
    role,
    account,
    place,
    follow,
  )
  .await?;

  let (sentence, code) = match seats {
    Ok(ItemSeats::Model { model, candidates }) if !candidates.is_empty() => {
      return Ok(Seat {
        candidates,
        asked: Some((role.to_owned(), model)),
      });
    }
    Ok(ItemSeats::Model { model, .. }) => {
      let (sentence, untaken) =
        crate::control::item_filings::no_candidate(ground, &called, role, &model, account, place).await?;

      if !ground.testing() {
        let ground = ground.clone();
        let item = item.clone();
        let role = role.to_owned();
        let roads = agency_server::role_agents::roads_held(
          &role,
          &agency_server::role_agents::of_role(db, &role).await?,
        );

        tokio::spawn(async move {
          if let Err(fault) = crate::watches::queue_idle::tell_no_candidate(
            &ground.db,
            ground.vars(),
            item_id,
            &item,
            &role,
            &model,
            &roads,
            &untaken,
          )
          .await
          {
            eprintln!("job of item #{item_id}: its model with no candidate was not told: {fault}");
          }
        });
      }

      return Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, sentence).with_code("no-candidate"));
    }
    // A named agent with no road of its own follows the road of the supervisor that ordered the job, which asks
    // it; where that supervisor names no road, the launch cannot take it.
    Ok(ItemSeats::Named(agent)) if agent.entry().is_some() || follow => {
      return Ok(Seat {
        candidates: vec![*agent],
        asked: None,
      });
    }
    Ok(ItemSeats::Named(agent)) => (
      format!(
        "{called} names {AGENT_LABEL}={}, which follows a supervisor's road, and the supervisor that ordered the \
         job names no road",
        agent.name
      ),
      "agent-names-no-road",
    ),
    // A stage whose item names neither an agent nor a model runs on a free agent of its role.
    Ok(ItemSeats::Role { candidates }) if !candidates.is_empty() => {
      return Ok(Seat {
        candidates,
        asked: None,
      });
    }
    Ok(ItemSeats::Role { .. }) => {
      let agents = agency_server::role_agents::listing(db, role).await?;
      let sentence = policy::fill_marks(
        &policy::job_review::JOB_REVIEW.agent_unnamed,
        &[("item", &called), ("role", role), ("agents", &agents)],
      );

      (sentence, "agent-unnamed")
    }
    Err(unseated) => match unseated.refusal(&called) {
      Some((code, sentence)) => (sentence, code),
      None => {
        let agents = agency_server::role_agents::listing(db, role).await?;
        let sentence = policy::fill_marks(
          &policy::job_review::JOB_REVIEW.agent_unnamed,
          &[("item", &called), ("role", role), ("agents", &agents)],
        );

        (sentence, "agent-unnamed")
      }
    },
  };

  if !ground.testing() {
    let ground = ground.clone();
    let item = item.clone();
    let told = label.unwrap_or(agency_server::repositories::AUTO).to_owned();
    let why = sentence.clone();

    tokio::spawn(async move {
      if let Err(fault) = crate::watches::queue_idle::tell_agent_refused(
        &ground.db,
        ground.vars(),
        item_id,
        &item,
        &told,
        &why,
      )
      .await
      {
        eprintln!("job of item #{item_id}: its refused agent was not told: {fault}");
      }
    });
  }

  Err(Refused::new(StatusCode::UNPROCESSABLE_ENTITY, sentence).with_code(code))
}

/// The role the item `POST /jobs` is handed names with its `role` label (docs/repositories.md, 「A role an item
/// names」): none for `auto` or no label, and 422 `unknown-role` with the label's text for one the store does not
/// hold.
async fn item_role(ground: &Arc<Ground>, item_id: i64, item: &Value) -> Result<Option<String>, Refused> {
  let db = &ground.db;
  let label = item["labels"][ROLE_LABEL].as_str().map(str::trim).unwrap_or_default();

  if label.is_empty() || label == agency_server::repositories::AUTO {
    return Ok(None);
  }

  match agency_server::agent_roles::named(db, label).await {
    Ok(Some(_)) => Ok(Some(label.to_owned())),
    Ok(None) => {
      if !ground.testing() {
        let ground = ground.clone();
        let item = item.clone();
        let label = label.to_owned();
        let roles = agency_server::agent_roles::names(db).await?;

        tokio::spawn(async move {
          let told = crate::watches::queue_idle::tell_role_unknown(
            &ground.db,
            ground.vars(),
            item_id,
            &item,
            &label,
            &roles,
          );

          if let Err(fault) = told.await {
            eprintln!("job of item #{item_id}: its unknown role was not told: {fault}");
          }
        });
      }

      Err(
        Refused::new(
          StatusCode::UNPROCESSABLE_ENTITY,
          format!("Job#{item_id} names {ROLE_LABEL}={label}, which is no role the store holds"),
        )
        .with_code("unknown-role"),
      )
    }
    Err(why) => Err(Refused::new(StatusCode::INTERNAL_SERVER_ERROR, why.to_string())),
  }
}

/// The role a job runs as: the one its row names, the policy's job role where it names none (docs/repositories.md,
/// 「A job」). A job the store does not hold, or a store that cannot be read, is a fault naming the job.
pub async fn role_of_job(ground: &Ground, id: i64) -> Result<String, String> {
  let row = one(&ground.db, r#"SELECT "role" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| format!("job {id}: its role could not be read: {why}"))?
    .ok_or_else(|| format!("job {id}: the store holds no such job"))?;
  let role = row
    .try_get::<Option<String>>("", "role")
    .map_err(|why| format!("job {id}: its role could not be read: {why}"))?;

  Ok(
    role
      .filter(|role| !role.is_empty())
      .unwrap_or_else(|| agency_server::agent_roles::job_role().to_owned()),
  )
}

// One line written into a job's log under its run.
pub(crate) async fn noted_line(ground: &Ground, id: i64, text: &str) {
  noted_with(&ground.db, id, text, None).await;
}

// One line written into a job's log under its run, with the facts the line carries beside its words.
pub(crate) async fn noted_with(
  db: &sea_orm::DatabaseConnection,
  id: i64,
  text: &str,
  metadata: Option<agency_server::run_log::json::Json>,
) {
  let Ok((member, _)) = job(db, id).await else {
    return;
  };
  let mut log = RunLog::new(Target {
    agent: member["workerName"].as_str().unwrap_or_default().to_owned(),
    kind: AgentKind::Checkout,
    run: member["runName"].as_str().map_or_else(|| format!("job-{id}"), str::to_owned),
    chat_id: member["roomId"].as_i64(),
    job_id: Some(id),
  });

  log
    .write(
      db,
      Line {
        metadata,
        ..Line::note(text.to_owned())
      },
    )
    .await;
}

// How often a job waiting for its role's slot asks for it again: the line counts asks, never time
// (docs/role-slots.md, 「The line」).
const SLOT_ASK_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

// A job's sends, each a run of its role at its checkout (docs/agents.md, 「A run」): on the work parts of its
// road, holding a slot of its role while it goes, in a session of the role's started for the send and ended
// with it, with a run of the ledger opened for it and closed as it ends.
struct OnSession<'a, S: Sessions> {
  ground: &'a Ground,
  sessions: Arc<S>,
  member: &'a Value,
  worker: &'a str,
  role: &'a str,
  // The supervisor the job works for, whose own variables its program holds.
  orderer: &'a str,
  // The one agent its item named, where it named one.
  agent: Option<&'a str>,
  room: i64,
  name: &'a str,
  title: &'a str,
  roads: usize,
  // When this send of the job began, which keeps each send's slot requests apart from those of the job's
  // earlier sends, a review asking for several (docs/job-review.md, 「The sends the review asks for」).
  began: i64,
  // The session a send of the job's review continues, where the job's last send left one.
  resume: Option<agency_server::job_listener::Resumed>,
  // The prompt a send of its review goes out with where that session cannot be continued on the road taken.
  carried: Option<String>,
  // The accounts the next send walks, as its resolution answered them.
  walked: Vec<String>,
  // The branch of the job's fork the send works, none for a send of the job's own line.
  branch: Option<&'a Branch>,
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // The seat one send of the job goes out on, on its road and keyed by its checkout so one checkout carries one
  // run at a time.
  async fn slot(&self, id: i64, taken: &Road, parts: &WorkParts) -> Result<Option<Request>, String> {
    let fixed = agency_server::order::Entry {
      provider: taken.provider.clone(),
      account: taken.account.clone(),
      model: taken.model.clone(),
      effort: parts.mapping.effort.clone(),
      thinking: None,
      thinking_budget: None,
      answer_tokens: parts.mapping.answer_tokens.and_then(|tokens| i64::try_from(tokens).ok()),
      advisor: None,
    };
    // The ask belongs to the account of the agent the item named, where it named one: the job runs on that
    // agent's seat. A stage naming no agent asks as the account its launch was for, whose seats alone it may be
    // let in on (docs/role-slots.md, 「Accounts」; docs/repositories.md, 「An agent an item names」).
    let agent_account = match self.agent {
      Some(agent) => named_agent_account(&self.ground.db, agent).await?,
      None => item_account(self.ground, id, self.member["holderName"].as_str().unwrap_or_default()).await?,
    };
    let seat_place = stage_seats_of(self.ground, id).await?.map(|config| config.place);
    let request_key = match self.branch {
      Some(branch) => format!("job-{id}{}{}-{}-{}", seats::BRANCH_KEY, branch.node, self.began, self.roads),
      None => format!("job-{id}-{}-{}", self.began, self.roads),
    };
    let asked = dispatch::Asked {
      request_key,
      owner: format!("{}{id}", dispatch::JOB_OWNER),
      wanted: dispatch::Wanted {
        role: self.role,
        path: Some(&parts.cwd),
        fixed: Some(fixed),
        agent: self.agent,
      },
      // One checkout holds one active request, so the branches that share it name none.
      place_key: self.branch.is_none().then_some(self.worker),
      // The place the item stands in, whose seats take a stage naming no agent: a named agent takes the request
      // wherever it stands (docs/role-agents.md, 「The place a seat belongs to」).
      seat_place: seat_place.as_deref(),
      title: Some(self.title),
      account: agent_account.as_deref(),
      ..dispatch::Asked::default()
    };

    match self.branch {
      Some(branch) => branch_seat(self.ground, id, branch, &asked).await,
      None => job_seat(self.ground, id, &asked).await,
    }
  }
}

/// The seat a send of a job goes out on (docs/role-slots.md, 「The line」). The seat the job already holds is
/// taken as it stands, asking nothing, so a later send of the job — a stage handed over, a question or a rework
/// of its review — runs before any other job waiting for its agent. A stage naming no agent keeps no seat on the
/// job: it asks for a free seat of its role, and the seat the line lets it in on is written on the job. A job
/// that holds none, at its first send or after its review paused it, asks for a slot of its role and asks again
/// until the line lets it in, however long that takes. None where the job was stopped while it waited, its ask
/// then cancelled.
///
/// The lease is bound to no run: the job's sends each start and end a session of their own and its review waits
/// with none, so a lease bound to a send's run would be given back as that send ended. Only the job's end, or
/// its review's pause, gives it back.
pub async fn job_seat(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);

  if let Some(kept) = kept_seat(ground, id).await? {
    let held = kept.seat.as_deref().or(kept.agent_wanted.as_deref());

    // A stage naming an agent keeps the seat the job holds on that agent alone; one naming none keeps the seat
    // it holds where it runs as the same role on the same road, and gives it back where the role or the road
    // differs, the next stage asking in its own role's line (docs/repositories.md, 「An agent an item names」).
    let continues = match asked.wanted.agent {
      Some(agent) => held == Some(agent),
      None => kept.role == asked.wanted.role && road_kept(&kept, asked.wanted.fixed.as_ref()),
    };

    if continues {
      // A stage naming no agent asks as a role, and the seat the line gives it is written on the job so its
      // next send, and everything that reads the job, names the agent it runs on.
      if asked.wanted.agent.is_none() {
        record_admitted_seat(ground, id, &kept).await;
      }

      return Ok(Some(kept));
    }

    // The job's next stage runs as another role or agent: the seat of the stage that passed is given back, and
    // the send asks for the stage's own (docs/repositories.md, 「An agent an item names」).
    println!("job {id}: its seat on {held:?} gives way to the stage's role or agent");
    seats
      .give_back(&kept.token, "released: its next stage runs as another role or agent")
      .await?;
  }

  let held = match waiting_seat(ground, id, asked).await? {
    Some(waiting) => waiting,
    None => seats.ask(asked).await?,
  };

  waited_in_line(ground, id, asked, held, None).await
}

// The seat a send of a branch goes out on: the one the branch holds where it runs as the same role on the same
// road, else one asked for it and kept on its node (docs/job-review.md, 「Stages」).
async fn branch_seat(
  ground: &Ground,
  id: i64,
  branch: &Branch,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);

  if let Some(token) = crate::job_branches::seat_of(&ground.db, id, &branch.node).await?
    && let Some(kept) = seats.read(&token).await?
    && matches!(kept.state.as_str(), "active" | "waiting")
  {
    if kept.role == asked.wanted.role && road_kept(&kept, asked.wanted.fixed.as_ref()) {
      return waited_in_line(ground, id, asked, kept, Some(branch)).await;
    }

    seats.give_back(&kept.token, "released: its branch asks again on another road").await?;
  }

  let held = seats.ask(asked).await?;

  if !crate::job_branches::keep_seat(&ground.db, id, &branch.node, &held.token).await? {
    seats.give_back(&held.token, "cancelled: the job was called off").await?;

    return Ok(None);
  }

  waited_in_line(ground, id, asked, held, Some(branch)).await
}

// A request waited on in its role's line until it is let in; none where the job was called off while it waited.
async fn waited_in_line(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
  mut held: Request,
  branch: Option<&Branch>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);
  let mut told = false;
  // A job written waiting for its seat (docs/api.md, 「assignments and jobs」) that the line lets in at its first
  // ask after all goes out with its hold cleared.
  let written_held = branch.is_none() && job_held(ground, id).await;
  let seat = seat_words(asked.wanted.role, asked.wanted.agent);

  loop {
    paused_seats_given_back(ground).await;

    if let Some(let_in) = seats.admit(&held).await? {
      // A stage naming no agent is let in on a seat the line picks, and the seat it was let in on — with the
      // provider and model it goes out on — is written on the job (docs/role-agents.md, 「Which agent a run
      // takes」).
      match branch {
        Some(branch) => crate::job_branches::seat_taken(&ground.db, id, branch, &let_in).await?,
        None if asked.wanted.agent.is_none() => record_admitted_seat(ground, id, &let_in).await,
        None => {}
      }

      if told || written_held {
        hold_job(ground, id, None, false).await;
      }

      if told {
        noted_line(ground, id, &format!("Let in on {seat}, going out")).await;
      }

      return Ok(Some(let_in));
    }

    // A job whose item named an agent that no longer stands where the line could let it in is ended failed
    // with that reason, not left waiting in `starting` on a seat that can never open (docs/api.md,
    // 「assignments and jobs」). Its ask is given back so it keeps no place in the line.
    if let Some(wanted) = held.agent_wanted.as_deref()
      && let Some(why) = never_let_in(ground, &held, wanted).await
    {
      seats.give_back(&held.token, &format!("cancelled: {why}")).await?;

      return Err(why);
    }

    // Not let in at its first ask: the job names the wait as its hold until it is let in, the wait is told
    // to the item's orderer once, and the job's log says it.
    if !told {
      told = true;

      // The seat it waits behind is the agent its item named, or the role its send asks a seat of where none was
      // named; the same choice its sentence words, told as the fact it is (docs/api.md, 「item states」).
      let behind = asked.wanted.agent.unwrap_or(asked.wanted.role);

      hold_job(
        ground,
        id,
        Some(agency_server::job_hold::Hold::naming(
          agency_server::job_hold::SEAT,
          behind,
          format!("{} slot", asked.wanted.role),
        )),
        true,
      )
      .await;
      noted_line(ground, id, &format!("Waiting for {seat}")).await;
    }

    if send_off(ground, id, branch).await {
      seats.give_back(&held.token, "cancelled: the job was called off").await?;

      return Ok(None);
    }

    tokio::time::sleep(SLOT_ASK_EVERY).await;
    held = seats.read(&held.token).await?.ok_or("The job's slot request is gone")?;
  }
}

// Whether the road a send asks for is the road the seat the job holds goes out on: a stage naming a model keeps
// the seat only on that model, and one naming none keeps it on whatever road it holds.
fn road_kept(kept: &Request, asked: Option<&Entry>) -> bool {
  asked.is_none_or(|asked| kept.provider == asked.provider && kept.model == asked.model)
}

// The seat a job's send was let in on written on its row, with the provider and model it goes out on, so its next
// send and every read of the job name the agent the line gave it (docs/role-agents.md, 「Which agent a run takes」).
async fn record_admitted_seat(ground: &Ground, id: i64, let_in: &Request) {
  let Some(seat) = let_in.seat.as_deref() else { return };
  let provider = (!let_in.provider.is_empty()).then(|| let_in.provider.clone());
  let model = (!let_in.model.is_empty()).then(|| let_in.model.clone());

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = $2, "item_model" = $3 WHERE "id" = $4"#,
    vec![seat.into(), provider.into(), model.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the seat it was let in on was not kept: {}", why.detail);
  }
}

// Whether a job's row names a wait now.
async fn job_held(ground: &Ground, id: i64) -> bool {
  one(&ground.db, r#"SELECT "held_for" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "held_for").ok().flatten())
    .is_some()
}

// The account a job's slot ask belongs to where its stage names no agent: the account its launch was for, kept on
// its stage seats, else its holder's, the supervisor or the seat that launched it (docs/role-slots.md, 「Accounts」).
async fn item_account(ground: &Ground, id: i64, holder: &str) -> Result<Option<String>, String> {
  if let Some(account) = launch_account(ground, id).await? {
    return Ok(Some(account.to_string()));
  }

  if holder.is_empty() {
    return Ok(None);
  }

  let fault = |why: String| format!("the holder {holder}'s account could not be read: {why}");
  let owner = match agency_server::supervisors::named(&ground.db, holder)
    .await
    .map_err(|why| fault(why.detail))?
  {
    Some(supervisor) => supervisor.owner_account,
    None => agency_server::role_agents::named(&ground.db, holder)
      .await
      .map_err(|why| fault(why.detail))?
      .and_then(|seat| seat.owner_account),
  };

  Ok(owner.map(|account| account.to_string()))
}

// The account of the agent an item named, none where it named none or the register holds it as the
// deployment's own; a register that cannot be read is an error naming the agent.
async fn named_agent_account<C: ConnectionTrait>(db: &C, agent: &str) -> Result<Option<String>, String> {
  let held = agency_server::role_agents::named(db, agent)
    .await
    .map_err(|why| format!("the agent {agent}'s account could not be read: {}", why.detail))?;

  Ok(held.and_then(|held| held.owner_account).map(|account| account.to_string()))
}

// Why a job waiting on the agent its item named can never be let in, if so: the register no longer holds
// that agent, or it stands under another role or another account than the one the request belongs to. An
// agent merely switched off waits instead: the owner switching it on frees the line again (docs/role-slots.md,
// 「The cap」).
async fn never_let_in(ground: &Ground, held: &Request, wanted: &str) -> Option<String> {
  let agent = match agency_server::role_agents::named(&ground.db, wanted).await {
    Ok(Some(agent)) => agent,
    Ok(None) => {
      return Some(format!(
        "the agent {wanted} the item named is no longer registered, so the job cannot go out"
      ));
    }
    Err(why) => {
      eprintln!("the named agent {wanted} could not be read for the waiting job: {why}");
      return None;
    }
  };

  if agent.role != held.role {
    return Some(format!(
      "the agent {wanted} now stands under the {} role, not the {} role the job asks, so the job cannot go out",
      agent.role, held.role
    ));
  }

  let owner = agent.owner_account.map(|account| account.to_string());

  if owner != held.account {
    let stands = match owner.as_deref() {
      Some(account) => format!("account {account}"),
      None => "the deployment".to_owned(),
    };
    let asked_as = match held.account.as_deref() {
      Some(account) => format!("account {account}"),
      None => "the deployment's own".to_owned(),
    };

    return Some(format!(
      "the agent {wanted} now belongs to {stands}, not to {asked_as} the job's slot asks as, so the job cannot go out"
    ));
  }

  None
}

/// The seat a job holds now, kept from an earlier send: its newest slot request still let in.
async fn kept_seat(ground: &Ground, id: i64) -> Result<Option<Request>, String> {
  seats::of(ground).newest(&format!("{}{id}", dispatch::JOB_OWNER), "active").await
}

// The job's request still waiting in the line, left by a launch of the process before this one (docs/api.md,
// 「assignments and jobs」): taken up again where it asks for the road and the agent this send asks for, so the
// job keeps its place, and cancelled otherwise, so the job asks again.
async fn waiting_seat(
  ground: &Ground,
  id: i64,
  asked: &dispatch::Asked<'_>,
) -> Result<Option<Request>, String> {
  let seats = seats::of(ground);
  let Some(waiting) = seats.newest(&format!("{}{id}", dispatch::JOB_OWNER), "waiting").await? else {
    return Ok(None);
  };
  let road = asked.wanted.fixed.as_ref().map(|fixed| (fixed.provider.as_str(), fixed.model.as_str()));
  let same = road.is_none_or(|(provider, model)| waiting.provider == provider && waiting.model == model)
    && waiting.agent_wanted.as_deref() == asked.wanted.agent
    && waiting.role == asked.wanted.role
    && waiting.account.as_deref() == asked.account;

  if same {
    println!("job {id}: its slot request {} waiting in the line is taken up again", waiting.token);

    return Ok(Some(waiting));
  }

  seats.give_back(&waiting.token, "cancelled: the job asks again on another road").await?;

  Ok(None)
}

/// The seats of jobs their review paused given back (docs/job-review.md, 「The owner's word」): a job whose owner's
/// question passed its due time gave its checkout up and answers for its agent no longer until it takes them
/// again, so a job waiting for that agent is let in on it.
pub async fn paused_seats_given_back(ground: &Ground) {
  let paused = all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "state" = 'reviewing' AND "review_parked""#,
    vec![],
  )
  .await;
  let seats = seats::of(ground);

  for row in paused.unwrap_or_default() {
    if let Ok(id) = row.try_get::<i64>("", "id")
      && matches!(seats.newest(&format!("{}{id}", dispatch::JOB_OWNER), "active").await, Ok(Some(_)))
    {
      seats.job_ended(id, "paused: its review waits on the owner").await;
    }
  }
}

impl<S: Sessions + Send + Sync> Carrier for OnSession<'_, S> {
  fn walks(&mut self, accounts: Vec<String>) {
    self.walked = accounts;
  }

  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    let ground = self.ground;
    let member = self.member;
    let id = member["id"].as_i64().unwrap_or_default();
    let mut parts = role_work_parts(
      ground,
      self.role,
      self.worker,
      self.orderer,
      self.room,
      self.name,
      self.title,
      entry,
    )
    .await?;

    if !self.walked.is_empty() {
      parts.accounts = std::mem::take(&mut self.walked);
    }

    self.roads += 1;

    // The seat stays the job's past this send: its end, or its review's pause, gives it back.
    let Some(_seat) = self.slot(id, taken, &parts).await? else {
      return Err(format!("job {id} was stopped while it waited for a slot of the {} role", self.role));
    };
    // A send of the review continues the job's own session on the road and the effort that session stands on;
    // on another, or where the send's line puts it back for a prefix moved under the session, the session is
    // asked for its handoff first, noted on the item, and the send opens a new one carrying the job's prompt and
    // its review so far, opened on that handoff (docs/sessions.md, 「The handoff a job's session leaves」).
    // A session belongs to the login it was opened under, so one the turn would carry under another login's home
    // is left for a fresh session on the handoff too (agency's docs/cache-fallback.md, 「A job keeps its login」).
    let effort = parts.mapping.effort.as_deref();
    let resume = match self.resume.as_ref().filter(|resumed| resumed.on(taken, effort)) {
      Some(resumed) if resumes_on_its_login(ground, resumed, taken, &parts.accounts).await => {
        Some(resumed.session.clone())
      }
      _ => None,
    };

    if let (Some(left), None) = (&self.resume, &resume) {
      return self.opened_on_handoff(id, taken, &parts, prompt, left).await;
    }

    // A fresh session opens on the job's prompt, so it carries the checkout's bundle read now, under the title
    // and above the handoff (docs/worker-bench.md, 「Preamble」).
    let item = member["itemId"].as_i64().unwrap_or_default();
    let fresh = match (&resume, &self.carried) {
      (None, Some(carried)) => {
        Some(crate::control::preamble::bundled(ground, self.worker, item, carried).await)
      }
      _ => None,
    };
    let prompt = fresh.as_deref().unwrap_or(prompt);
    // Where the session's record is gone the send opens a new one on what it carries, its run log standing for
    // the handoff the session can no longer write.
    let gone = match (&resume, &self.carried) {
      (Some(_), Some(_)) => {
        Some(crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await)
      }
      _ => None,
    };
    let instead = match (&gone, &self.carried) {
      (Some(handoff), Some(carried)) => {
        let opening = crate::job_handoff::ahead(&handoff.text, carried);

        Some(crate::control::preamble::bundled(ground, self.worker, item, &opening).await)
      }
      _ => None,
    };
    let continued = Continued {
      session: resume.clone(),
      instead,
      prefix: self.resume.as_ref().and_then(|resumed| resumed.prefix.clone()),
    };
    let carried = self.on_session(id, taken, &parts, prompt, continued).await;

    // The send's line put it back before anything went in: the prefix the session was opened under moved.
    if let (Ok(end), Some(left)) = (&carried, &self.resume)
      && end.outcome == agent_session::Outcome::Reprepared
    {
      return self.opened_on_handoff(id, taken, &parts, prompt, left).await;
    }

    if let Ok(end) = &carried {
      if self.branch.is_none() {
        crate::job_review::session_left(&ground.db, id, taken, end).await;
      }

      // A send that answered on another session than the one it was to continue opened on the run log.
      if let (Some(named), Some(handoff)) = (&resume, &gone)
        && end.reply.as_ref().and_then(|reply| reply.session_id.as_deref()) != Some(named.as_str())
      {
        self.noted(id, handoff).await;
      }
    }

    carried
  }
}

/// Whether a turn going out on `taken`, walking `walked` where its resolution named the accounts it walks, runs on the
/// login the session `resumed` was opened on, where its provider holds logins: a session belongs to the login it was
/// opened under, so one opened on another login is never resumed under this one's home (agency's
/// docs/cache-fallback.md, 「A provider that holds logins」). A provider whose run carries one turn on one login goes
/// out on the road's own login, which must be the session's. One whose run walks its logins inside the turn walks
/// the session's login first while that login answers the turn's model and is among those it walks (「A job keeps
/// its login」), so the turn runs there exactly while it is open. A session of no login, opened on the machine's own,
/// goes on only where the road names none either.
pub async fn resumes_on_its_login(
  ground: &Ground,
  resumed: &agency_server::job_listener::Resumed,
  taken: &Road,
  walked: &[String],
) -> bool {
  let Ok(provider) = agency_server::control::harness::named(&taken.provider) else {
    return true;
  };

  if !provider.holds_logins() {
    return true;
  }

  let Some(account) = resumed.account.as_deref() else {
    return taken.account.is_none();
  };

  if !provider.walks_accounts_in_turn() {
    return taken.account.as_deref() == Some(account);
  }

  if !walked.is_empty() && !walked.iter().any(|id| id == account) {
    return false;
  }

  let judging = agency_server::control::claude_accounts::Judging::of(ground);
  let named = [account.to_owned()];

  match agency_server::control::claude_accounts::walk_named(
    judging,
    &taken.provider,
    &named,
    Some(&taken.model),
  )
  .await
  {
    Ok(open) => !open.is_empty(),
    Err(why) => {
      eprintln!(
        "the login {account} a job's session stands on could not be judged, so it is not resumed: {}",
        why.error
      );
      false
    }
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // The send on a fresh session where the job's own cannot be continued: the session it leaves asked for its
  // handoff and the handoff noted on the item before anything else, then the send opened on it ahead of what it
  // carries.
  async fn opened_on_handoff(
    &self,
    id: i64,
    taken: &Road,
    parts: &WorkParts,
    prompt: &str,
    left: &agency_server::job_listener::Resumed,
  ) -> Result<SendEnd, String> {
    let ground = self.ground;
    let handoff = asked_handoff(ground, self.sessions.as_ref(), self.member, left).await;

    self.noted(id, &handoff).await;

    let item = self.member["itemId"].as_i64().unwrap_or_default();
    let fresh = match &self.carried {
      Some(carried) => {
        let opening = crate::job_handoff::ahead(&handoff.text, carried);

        Some(crate::control::preamble::bundled(ground, self.worker, item, &opening).await)
      }
      None => None,
    };
    let carried = self
      .on_session(id, taken, parts, fresh.as_deref().unwrap_or(prompt), Continued::default())
      .await;

    if let Ok(end) = &carried {
      crate::job_review::session_left(&ground.db, id, taken, end).await;
    }

    carried
  }
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // A handoff noted on the job's item.
  async fn noted(&self, id: i64, handoff: &crate::job_handoff::Handoff) {
    if let Some(item) = self.member["itemId"].as_i64() {
      crate::job_handoff::noted(self.ground, id, item, handoff).await;
    }
  }
}

// The job's session a send continues, where it names one: the harness session, the words the send goes out with
// instead where its record is gone, and the key of the command it was opened under.
#[derive(Default)]
struct Continued {
  session: Option<String>,
  instead: Option<String>,
  prefix: Option<String>,
}

impl<S: Sessions + Send + Sync> OnSession<'_, S> {
  // One send of the job in a session of its role started for it at the checkout on the road, the session
  // ended with the send.
  async fn on_session(
    &self,
    id: i64,
    taken: &Road,
    parts: &WorkParts,
    prompt: &str,
    continued: Continued,
  ) -> Result<SendEnd, String> {
    let ground = self.ground;
    let member = self.member;
    let session = self
      .sessions
      .start(Start {
        agent: self.worker.to_owned(),
        scope: Scope::Apart(Apart {
          provider: taken.provider.clone(),
          model: taken.model.clone(),
          effort: parts.mapping.effort.clone(),
          cwd: parts.cwd.clone(),
          role: Some(self.role.to_owned()),
          // A job's first send names no session of its own and opens a new one, never the one its agent kept
          // from another job (docs/sessions.md, 「A role's session」).
          fresh: continued.session.is_none(),
          resume: continued.session,
          resume_else: continued.instead,
          resume_prefix: continued.prefix,
          road: Some(parts_road(parts)),
          ..Apart::default()
        }),
      })
      .await
      .map_err(|fault| fault.message)?;
    // The stage of the plan this send works, kept on the run it opens with, so every figure the send leaves
    // is counted to a stage of the item (docs/run-records.md, 「The run ledger」).
    let stage = match self.branch {
      Some(branch) => Some(branch.stage),
      None => agency_server::job_facts::stage_worked(&ground.db, id).await?,
    };
    let ledger = run_ledger::open(
      &ground.db,
      &Opening {
        agent: self.worker.to_owned(),
        kind: AgentKind::Checkout,
        chat_id: member["roomId"].as_i64(),
        // A branch's run counts to its job, which the sweep of runs left behind reads (docs/run-records.md).
        work_unit: format!("job-{id}"),
        depth: 0,
        cap_ms: None,
        started_at: now_ms(),
        started_by: Some(member["holderName"].as_str().unwrap_or_default().to_owned()),
        search_id: None,
        round: None,
        message_id: None,
        title: None,
        stage,
        carried: false,
      },
    )
    .await
    .map_err(|why| why.detail)?;

    // The supply source the send went out on is kept on its run (docs/run-records.md, 「The run ledger」).
    if let Some(chosen) = agency_server::supply::chosen_for(&ground.roots.data, self.worker) {
      let _ = run_ledger::mark_supply(&ground.db, ledger, chosen.source.word()).await;
    }

    // Whether this send is the job's first to go out, which its orderer is told of (docs/agent-control.md, 「A
    // job's start is told to its orderer」).
    let first = one(&ground.db, r#"SELECT "state" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .ok()
      .flatten()
      .and_then(|row| row.try_get::<String>("", "state").ok())
      .is_some_and(|state| state == "starting");
    let marked = match self.branch {
      Some(branch) => {
        crate::job_branches::send_began(&ground.db, id, &branch.node, &session.id.0, self.name, ledger)
          .await
      }
      None => run(
        &ground.db,
        r#"UPDATE "jobs" SET "state" = 'running', "session_id" = $1, "run_name" = $2, "model" = $3,
             "run_id" = $5
           WHERE "id" = $4"#,
        vec![
          session.id.0.clone().into(),
          self.name.to_owned().into(),
          parts.mapping.model.clone().into(),
          id.into(),
          ledger.into(),
        ],
      )
      .await
      .map(drop)
      .map_err(|why| why.detail),
    };

    // A run opened for a send that never goes out is closed with it.
    if let Err(why) = marked {
      closed(ground, ledger, "failed", None, None).await;
      self.ended(&session.id).await;
      return Err(why);
    }

    crate::job_words::session_began(&ground.db, id, &session.id.0).await;

    if let Ok((member, _)) = job(&ground.db, id).await {
      if first {
        crate::job_notices::tell_started(&ground.db, ground.vars(), &member, &taken.model).await;
      }

      publish(ground, "job.changed", member);
    }

    // The words kept for the job while no send of it took them go out behind this send's own prompt
    // (docs/agent-control.md, 「Words for a running job」). A branch takes none: they wait for a send of the job's
    // own line.
    let kept = match self.branch {
      Some(_) => crate::job_words::Carried::default(),
      None => crate::job_words::carried(&ground.db, ground.peers.gate.as_ref(), id).await,
    };
    let sent = self
      .sessions
      .send(SessionSend {
        session: session.id.clone(),
        prompt: kept.behind(prompt),
        context: SendContext {
          job: Some(JobMark {
            job: id,
            item: member["itemId"].as_i64(),
          }),
          work: Some(parts.clone()),
          ..SendContext::default()
        },
      })
      .await;

    if let Ok(end) = &sent
      && let_go(end)
    {
      if self.branch.is_none() {
        settle_let_go(ground, id, taken, parts.mapping.effort.clone(), end, kept, &parts.name).await;
      }

      closed(ground, ledger, agency_server::run_sweep::CUT, None, None).await;
      return Err(LET_GO.to_owned());
    }

    // The send came back from its session, answered or not: its words are no longer the job's to go out with,
    // unless its stage was asked to move: the stage's new seat opens its session on them.
    if self.branch.is_none() && !moved_away(ground, id).await {
      keep_owed_words(&ground.db, id, None).await;
    }

    self.ended(&session.id).await;

    let end = match sent {
      Ok(end) => end,
      Err(fault) => {
        kept.left(&ground.db).await;
        closed(ground, ledger, "failed", None, None).await;
        return Err(fault.message);
      }
    };

    // A send whose road stopped answering goes out again on the next, which carries the kept words again.
    if road::stopped_answering(&end, JOB_WORK_KEY).is_some() {
      kept.left(&ground.db).await;
    } else {
      kept.taken(&ground.db, id, &parts.name).await;
    }
    let outcome = match end.outcome {
      agent_session::Outcome::Answered => "answered".to_owned(),
      other => format!("{other:?}").to_lowercase(),
    };

    closed(
      ground,
      ledger,
      &outcome,
      end.reply.as_ref().and_then(|reply| reply.context_tokens),
      send_spent(&end),
    )
    .await;

    Ok(end)
  }

  // A send's session ended with it, its place closed (docs/agents.md, 「A run in a pane of its own」).
  async fn ended(&self, session: &SessionId) {
    if let Err(fault) = self.sessions.end(session).await {
      eprintln!("{}: the job's session was not ended: {}", session.0, fault.message);
    }
  }
}

/// The handoff of the session a job's last send answered on, `left`, asked one more send on its own road and
/// under the job's run (docs/sessions.md, 「The handoff a job's session leaves」): what that session answered,
/// else the last lines the job's run logged.
pub(crate) async fn asked_handoff<S: Sessions>(
  ground: &Ground,
  sessions: &S,
  member: &Value,
  left: &agency_server::job_listener::Resumed,
) -> crate::job_handoff::Handoff {
  let id = member["id"].as_i64().unwrap_or_default();
  let role = member["roleName"].as_str().unwrap_or_else(|| agency_server::agent_roles::job_role());
  let worker = member["workerName"].as_str().unwrap_or_default();
  let room = member["roomId"].as_i64().unwrap_or_default();
  let name = format!("job-{id}");
  let title = member["prompt"]
    .as_str()
    .and_then(|prompt| prompt.lines().next())
    .map_or_else(|| name.clone(), |line| line.trim_start_matches("# ").to_owned());
  let entry = Entry {
    provider: left.provider.clone(),
    account: left.account.clone(),
    model: left.model.clone(),
    // The session is asked at the effort it answered on, where its last send named one.
    effort: left.effort.clone(),
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
  };
  let parts = match orderer_of_job(ground, id).await {
    Ok(orderer) => role_work_parts(ground, role, worker, &orderer, room, &name, &title, &entry).await,
    Err(why) => Err(why),
  };
  let parts = match parts {
    Ok(parts) => parts,
    Err(why) => {
      eprintln!("job {id}: the session it leaves could not be asked for its handoff: {why}");
      return crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await;
    }
  };
  let session = match sessions
    .start(Start {
      agent: worker.to_owned(),
      scope: Scope::Apart(Apart {
        provider: left.provider.clone(),
        model: left.model.clone(),
        effort: parts.mapping.effort.clone(),
        cwd: parts.cwd.clone(),
        role: Some(role.to_owned()),
        resume: Some(left.session.clone()),
        road: Some(parts_road(&parts)),
        ..Apart::default()
      }),
    })
    .await
  {
    Ok(session) => session,
    Err(fault) => {
      eprintln!("job {id}: the session it leaves could not be asked for its handoff: {}", fault.message);
      return crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await;
    }
  };
  let sent = sessions
    .send(SessionSend {
      session: session.id.clone(),
      prompt: JOB_HANDOFF.instruction.clone(),
      context: SendContext {
        job: Some(JobMark {
          job: id,
          item: member["itemId"].as_i64(),
        }),
        work: Some(parts),
        ..SendContext::default()
      },
    })
    .await;

  if let Err(fault) = sessions.end(&session.id).await {
    eprintln!("{}: the session asked for its handoff was not ended: {}", session.id.0, fault.message);
  }

  match sent {
    // Only the session asked writes its handoff: an answer from one opened in its place is no handoff of it.
    Ok(end)
      if end.reply.as_ref().and_then(|reply| reply.session_id.as_deref())
        == Some(left.session.as_str()) =>
    {
      match crate::job_handoff::answered(end.answer.as_deref()) {
        Some(handoff) => handoff,
        None => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.no_answer).await,
      }
    }
    Ok(_) => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await,
    Err(fault) => {
      eprintln!("job {id}: the session it leaves did not answer for its handoff: {}", fault.message);
      crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.failed).await
    }
  }
}

/// The handoff of a session handed over as its job ends, asked before the session is closed and noted on the
/// job's item, where a job's send last answered on it (docs/sessions.md, 「The handoff a job's session leaves」).
pub async fn handed_over<S: Sessions>(ground: &Ground, sessions: &S, session: &str) {
  // A deployment that names no job service has nowhere to note it, so nothing is asked.
  if agency_server::queue::orderer::JobService::of(ground.vars()).is_none() {
    return;
  }

  let Ok(Some(row)) = one(
    &ground.db,
    r#"SELECT "id", "review_session" FROM "jobs" WHERE "session_id" = $1 ORDER BY "id" DESC LIMIT 1"#,
    vec![session.to_owned().into()],
  )
  .await
  else {
    return;
  };
  let id: i64 = row.try_get("", "id").unwrap_or_default();
  let left: Option<agency_server::job_listener::Resumed> = row
    .try_get::<Option<String>>("", "review_session")
    .ok()
    .flatten()
    .and_then(|kept| serde_json::from_str(&kept).ok());
  let Ok((member, _)) = job(&ground.db, id).await else {
    return;
  };
  let Some(item) = member["itemId"].as_i64() else {
    return;
  };
  let handoff = match &left {
    Some(left) => asked_handoff(ground, sessions, &member, left).await,
    None => crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.record_gone).await,
  };

  crate::job_handoff::noted(ground, id, item, &handoff).await;
}

/// One send of a job carried on the sessions given, to the end it comes to: its first, launched with its kept
/// words or its composed prompt, or one its review asks for (docs/job-review.md, 「The sends the review asks
/// for」).
pub async fn launched<S: Sessions + Send + Sync>(
  ground: &Ground,
  sessions: Option<Arc<S>>,
  id: i64,
  send: Option<crate::job_review::ReviewSend>,
) -> Result<Option<Ended>, String> {
  // A tool node runs no send: its tool is called, with no seat or session settled, and what the tool wrote is the
  // stage's report. A stage sent out again after a restart calls its tool again.
  if let Some(node) = tool_node(ground, id).await? {
    return called_tool(ground, id, None, &node).await;
  }

  // A send of the review runs on the seat of the stage it works; the stage's agent and road are settled before
  // the send is carried (docs/repositories.md, 「An agent an item names」).
  if send.is_some() {
    if !stage_seat(ground, id).await? {
      return Ok(None);
    }

    // What the stage settled on is kept under its own number before its send goes out, so the read the send's
    // words are made from answers this stage with this seat. A record that cannot be read or written ends the
    // stage's send as an error naming the job.
    stage_taken_of(ground, id).await?;
  }

  let (member, prompt) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let worker_name = member["workerName"].as_str().unwrap_or_default().to_owned();
  let holder = member["holderName"].as_str().unwrap_or_default().to_owned();
  // Who the job works for, whose brain its prompt reads and whose account its program acts as, is the supervisor
  // that ordered its item; its holder, whose seat and supply carry the run, is whoever launched it.
  let orderer = orderer_of_job(ground, id).await?;
  let item = member["itemId"].as_i64().unwrap_or_default();

  println!("job {id}: starting on worker {worker_name} for item {item}");

  let role = role_of_job(ground, id).await?;
  let room = member["roomId"].as_i64().unwrap_or(0);
  let title = prompt.lines().next().unwrap_or_default().trim_start_matches("# ").to_owned();
  let name = format!("job-{id}");
  let Some(sessions) = sessions else {
    return Err("agency stands no places to carry sessions on".to_owned());
  };
  // Every checkout the job is to be lent is lent before its send goes out, the job waiting while one is busy
  // (docs/worker-slots.md, 「A checkout lent to a job」); a job stopped meanwhile goes no further.
  let Some(lent) = crate::control::loans::lend_job(ground, id).await? else {
    return Ok(None);
  };
  let lent_section =
    crate::control::loans::lent_words(&lent, &agency_server::places::loan_branch::job_branch(item));

  // The job's own support worktree is made before its prompt is composed, since the prompt's header reads the
  // checkout's directory (docs/worker-slots.md, 「Names and places」).
  agency_server::places::checkouts::ensure_support_checkout(ground, &worker_name).await?;
  agency_server::places::checkouts::put_job_on_branch(ground, &worker_name, item).await?;
  // Its checkouts' job trees link one another, so a consumer builds on a lent library's checkout
  // (docs/worker-slots.md, 「A checkout lent to a job」).
  crate::control::loans::wire_job(ground, id).await.map_err(|why| why.error)?;

  // The gate's reading goes with a job's first prompt whenever the supervisor the job works for has both switches
  // on, whatever the instruction says; a job working for nobody stands as it was. The first prompt closes
  // with what the review opens with; a send the review asks for goes out with its own words instead.
  let whole = send.as_ref().is_none_or(|send| send.fresh);
  let (prompt, resume, carried) = match send {
    // A first send launched again after agency's restart goes out with the words it kept, its reference and its
    // review's opening already in them.
    None => match kept_owed_words(&ground.db, id).await {
      Some(words) => (words, None, None),
      None => {
        let prompt = under_title(&prompt, &lent_section);

        if !lent_section.is_empty() {
          kept_prompt(&ground.db, id, &prompt).await;
        }

        // The checkout's bundle is read now and stands above the lent checkouts, never kept on the job's row
        // (docs/worker-bench.md, 「Preamble」).
        let prompt = crate::control::preamble::bundled(ground, &worker_name, item, &prompt).await;
        let prompt = if reading_reaches(ground, &orderer).await {
          referenced(ground.peers.gate.as_ref(), &orderer, &member, &prompt).await
        } else {
          prompt
        };
        let opening = crate::job_review::opened(ground, id).await?;

        (format!("{prompt}\n\n{opening}"), None, None)
      }
    },
    Some(send) => {
      // A send that took loans again after its review paused says where each now stands, ahead of its words.
      let words = match lent.iter().any(|lent| lent.fresh) {
        true => format!("{lent_section}\n{}", send.words),
        false => send.words,
      };

      // A stage handed over opens a fresh session on its words alone: they already carry the job's prompt, the
      // stage's content and its step, so neither the session of the stage before nor the review's record is
      // added (docs/job-review.md, 「The sends the review asks for」). Every other send continues its stage's
      // session, and opens on the record where that session cannot be resumed.
      if send.fresh {
        // The first stage's words open the job's own prompt, which carries its checkout's bundle from the launch.
        let carried = (member["review"]["stage"].as_i64() != Some(1)).then(|| words.clone());

        (words, None, carried)
      } else {
        let carried = crate::job_review::carried(ground, &member, &prompt, &words).await;

        (words, send.resume, Some(carried))
      }
    }
  };
  if let Err(why) = agency_server::queue::stops::mark_send_whole(&ground.db, id, whole).await {
    eprintln!("job {id}: the words its send went out on were not marked: {}", why.detail);
  }

  let item_agent = item_agent_of_job(ground, id).await;
  let mut carrier = OnSession {
    ground,
    sessions,
    member: &member,
    worker: &worker_name,
    role: &role,
    orderer: &orderer,
    agent: item_agent.as_deref(),
    room,
    name: &name,
    title: &title,
    roads: 0,
    began: now_ms(),
    resume,
    carried,
    walked: Vec::new(),
    branch: None,
  };

  carry_job(
    ground,
    &Carried {
      id,
      worker: &worker_name,
      holder: &holder,
      prompt: &prompt,
      branch: None,
    },
    &mut carrier,
  )
  .await
}

// The tool node the job stands at, none where it stands at no stage or at a node that runs a send.
async fn tool_node(ground: &Ground, id: i64) -> Result<Option<Node>, String> {
  let standing = crate::job_review::standing(&ground.db, id).await.map_err(|why| why.error)?;
  let Some(stage) = standing.stage else { return Ok(None) };
  let pipeline = standing.pipeline();

  Ok(
    pipeline_graph::node_at(&pipeline, stage, standing.stages.len())
      .filter(|node| node.kind == NodeKind::Tool)
      .cloned(),
  )
}

/// The tool `node` names called for the job, in place of a send: the end of the stage, or none where the job was
/// called off. Its report is what the tool wrote, and the stage's word that its step is done is said for it. A tool
/// that failed or was refused says no word, so its report, which names why, goes to the examiner as a step left
/// unsaid. The node of a branch of a fork names its `branch`.
pub(crate) async fn called_tool(
  ground: &Ground,
  id: i64,
  branch: Option<&str>,
  node: &Node,
) -> Result<Option<Ended>, String> {
  let Some(tool) = &node.tool else {
    return Err(format!("job {id}: its node {} is a tool node naming no tool", node.key));
  };

  if stop_asked(ground, id).await {
    return Ok(None);
  }

  let (member, _) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let orderer = orderer_of_job(ground, id).await?;
  let role = role_of_job(ground, id).await?;
  let run = match branch {
    Some(key) => format!("job-{id}{}{key}", seats::BRANCH_KEY),
    None => format!("job-{id}"),
  };
  let worker = member["workerName"].as_str().unwrap_or_default();
  let checkout = agency_server::worker_session::records::checkout_path(&ground.db, worker)
    .await
    .map_err(|why| format!("job {id}: its checkout {worker} could not be read: {why}"))?
    .unwrap_or_default();
  let caller = crate::agency::ToolCaller {
    agent: &orderer,
    role: &role,
    checkout: &checkout,
    run: &run,
  };
  let report = match crate::agency::call_tool(ground, &caller, tool).await {
    Ok(report) => match crate::job_review::say_done(ground, id, branch, Vec::new(), Vec::new(), None).await
    {
      Ok(_) => report,
      Err(refused) => refused.error,
    },
    Err(report) => report,
  };

  println!("job {id}: its tool node {} called {}/{}", node.key, tool.namespace, tool.name);

  Ok(Some(("ended".to_owned(), None, Some(report), None)))
}

/// One send of a branch of a job's fork, opened on `words` in a new session: its end, or none where the job was
/// called off before it came. The job's checkout stands as the send that forked left it.
pub(crate) async fn launched_branch<S: Sessions + Send + Sync>(
  ground: &Ground,
  sessions: Arc<S>,
  id: i64,
  branch: &Branch,
  words: &str,
) -> Result<Option<Ended>, String> {
  let (member, prompt) = job(&ground.db, id).await.map_err(|why| why.error)?;
  let worker = member["workerName"].as_str().unwrap_or_default().to_owned();
  let holder = member["holderName"].as_str().unwrap_or_default().to_owned();
  let orderer = orderer_of_job(ground, id).await?;
  let title = prompt.lines().next().unwrap_or_default().trim_start_matches("# ").to_owned();
  let name = format!("job-{id}{}{}", seats::BRANCH_KEY, branch.node);
  let mut carrier = OnSession {
    ground,
    sessions,
    member: &member,
    worker: &worker,
    role: &branch.role,
    orderer: &orderer,
    agent: branch.agent.as_deref(),
    room: member["roomId"].as_i64().unwrap_or(0),
    name: &name,
    title: &title,
    roads: 0,
    began: now_ms(),
    resume: None,
    carried: Some(words.to_owned()),
    walked: Vec::new(),
    branch: Some(branch),
  };

  carry_job(
    ground,
    &Carried {
      id,
      worker: &worker,
      holder: &holder,
      prompt: words,
      branch: Some(branch),
    },
    &mut carrier,
  )
  .await
}

// The prompt a job was launched with, written again once it names the checkouts lent to it.
async fn kept_prompt(db: &sea_orm::DatabaseConnection, id: i64, prompt: &str) {
  if let Err(why) =
    run(db, r#"UPDATE "jobs" SET "prompt" = $1 WHERE "id" = $2"#, vec![prompt.into(), id.into()]).await
  {
    eprintln!("job {id}: the prompt naming its loans was not kept: {why}");
  }
}

// What a job's send's end makes of the job, its run closed with it.
/// Why a job's send ended short kept on the job, as the engine's error kind names it; a send the engine names no
/// error for leaves what stands.
async fn noted_cause(ground: &Ground, id: i64, end: &agent_session::SendEnd) {
  let Some(kind) = end.engine_error.as_ref().and_then(|engine| engine.kind.clone()) else {
    return;
  };

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "end_cause" = $1 WHERE "id" = $2"#,
    vec![kind.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: why its send ended was not kept: {}", why.detail);
  }
}

async fn ended_of(ground: &Ground, ledger: i64, end: agent_session::SendEnd) -> Ended {
  let spent = send_spent(&end);
  let context = end.reply.as_ref().and_then(|reply| reply.context_tokens);
  let (outcome, report) = ended_by(end.outcome, ended_on(&end), end.reason);

  closed(ground, ledger, outcome.as_deref().unwrap_or("answered"), context, spent).await;

  ("ended".to_owned(), outcome, report, spent)
}

// A job send's run closed in the ledger as the send ended, with what it spent.
async fn closed(
  ground: &Ground,
  ledger: i64,
  outcome: &str,
  context_tokens: Option<i64>,
  spent: Option<Spent>,
) {
  let closing = Closing {
    finished_at: now_ms(),
    outcome: outcome.to_owned(),
    context_tokens,
    spent,
  };

  if let Err(NotClosed::Store(why)) = run_ledger::end(ground, ledger, &closing).await {
    eprintln!("run {ledger}: the job's run could not be closed in the ledger: {}", why.detail);
  }
}

/// The jobs: recent, by room, by worker, by holder, running.
pub struct ListJobs;

impl Route for ListJobs {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let db = &call.ground().db;
    let asked = job_search(&call)?;
    // After a cursor the nearest jobs are the oldest of the newer ones, so they are read upward.
    let upward = asked.after.is_some();
    let sql = format!(
      r#"SELECT {JOB_COLUMNS} FROM "jobs"
         WHERE ($1::bigint IS NULL OR "id" > $1) AND ($2::bigint IS NULL OR "id" < $2)
           AND ($3::text IS NULL OR "worker_name" = $3) AND ($4::text IS NULL OR "holder_name" = $4)
           AND ($5::jsonb = '[]'::jsonb OR "state" IN (SELECT jsonb_array_elements_text($5::jsonb)))
           AND ($6::boolean IS NULL OR ("state" IN ('starting', 'running', 'reviewing')) = $6)
           AND ($7::bigint IS NULL OR "room_id" = $7) AND ($8::bigint IS NULL OR "item_id" = $8)
           AND ($10::jsonb IS NULL OR "worker_name" IN (SELECT jsonb_array_elements_text($10::jsonb)))
           AND ($11::text IS NULL OR "role" = $11)
         ORDER BY "id" {} LIMIT $9"#,
      if upward { "ASC" } else { "DESC" }
    );
    let states = serde_json::to_string(&asked.states).unwrap_or_else(|_| "[]".to_owned());
    let rows = all(
      db,
      &sql,
      vec![
        asked.after.into(),
        asked.before.into(),
        match asked.worker {
          Some(worker) => Some(standing_checkout(db, worker).await?),
          None => None,
        }
        .into(),
        asked.holder.into(),
        states.into(),
        asked.running.into(),
        asked.room.into(),
        asked.item.into(),
        ((asked.limit + 1) as i64).into(),
        checkouts_named(db, asked.repository.as_deref()).await?.into(),
        asked.role.into(),
      ],
    )
    .await?;
    let mut items: Vec<Value> = rows.iter().map(job_value).collect::<Result<_, _>>()?;
    let more = items.len() > asked.limit;

    name_repositories(db, &mut items).await?;

    items.truncate(asked.limit);

    if upward {
      items.reverse();
    }

    carry_waiting(call.ground(), &mut items).await;

    Ok(answer(StatusCode::OK, page(items, more)))
  }
}

/// Every name the jobs' list is asked by (docs/api.md, 「assignments and jobs」).
const JOB_FILTERS: [&str; 11] = [
  "running",
  "itemId",
  "roomId",
  "repositoryName",
  "roleName",
  "workerName",
  "holderName",
  "state",
  "after",
  "before",
  "limit",
];

// What the jobs' list is narrowed by and where its page stands, as the query names it.
struct JobSearch {
  after: Option<i64>,
  before: Option<i64>,
  limit: usize,
  running: Option<bool>,
  states: Vec<String>,
  item: Option<i64>,
  room: Option<i64>,
  repository: Option<String>,
  worker: Option<String>,
  role: Option<String>,
  holder: Option<String>,
}

fn job_search(call: &Call) -> Result<JobSearch, Refused> {
  if let Some(name) = call.query_names().into_iter().find(|name| !JOB_FILTERS.contains(&name.as_str())) {
    return Err(bad(format!("the jobs are not narrowed by {name}")));
  }

  let running = query_flag(call, "running")?;
  let limit = match query_number(call, "limit")? {
    Some(limit) if limit < 1 => return Err(bad("limit is a whole number of at least 1")),
    Some(limit) => usize::try_from(limit).unwrap_or(500).min(500),
    None => 50,
  };

  Ok(JobSearch {
    after: query_number(call, "after")?,
    before: query_number(call, "before")?,
    limit,
    running,
    states: query_text(call, "state")
      .map(|states| {
        states
          .split(',')
          .map(str::trim)
          .filter(|state| !state.is_empty())
          .map(str::to_owned)
          .collect()
      })
      .unwrap_or_default(),
    item: query_number(call, "itemId")?,
    room: query_number(call, "roomId")?,
    repository: query_text(call, "repositoryName"),
    worker: query_text(call, "workerName"),
    role: query_text(call, "roleName"),
    holder: query_text(call, "holderName"),
  })
}

agency_server::moved!(ListJobs);

/// One job and the tokens its model has spent.
pub struct ReadJob;

impl Route for ReadJob {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let ground = call.ground();
    let mut member = job(&ground.db, id).await?.0;

    carry_waiting(ground, std::slice::from_mut(&mut member)).await;

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ReadJob);

/// Whether this process carries a send of the job now: what a server standing apart from the pipeline asks before
/// it closes an ended job's open run as cut.
pub struct ReadJobCarried;

impl Route for ReadJobCarried {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}/carried";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let carried = bmo_agency_client::JobCarried {
      carried: is_carrying(id),
    };

    Ok(answer(StatusCode::OK, serde_json::json!(carried)))
  }
}

agency_server::moved!(ReadJobCarried);

/// What each job of `members` waits on, filled in as `jobWaiting` (docs/api.md, 「assignments and jobs」). The
/// rows are read in one query and every agent's background record once, so a page of the list costs one read of
/// each and not one per row.
pub(crate) async fn carry_waiting(ground: &Ground, members: &mut [Value]) {
  let ids: Vec<i64> = members.iter().filter_map(|member| member["id"].as_i64()).collect();
  // A wait the reading did not reach says nothing rather than refusing the page: the jobs stand on it either
  // way, and a consumer that needs a wait reads the answer again.
  let marks = job_waits::marks(&ground.db, &ids).await.unwrap_or_default();

  job_waits::carry(&marks, members);

  // The two marks of a job that makes no progress: its send standing still, and its check failing again over
  // checkouts nobody changed, each with its moment (docs/api.md, 「assignments and jobs」).
  let held = crate::job_checks::Marks::read(&ground.db).await;

  for member in members.iter_mut() {
    let live = matches!(member["state"].as_str(), Some("starting" | "running" | "reviewing"));
    let (stalled, looping) = match live {
      true => held.carried(member["itemId"].as_i64().unwrap_or_default()),
      false => (Value::Null, Value::Null),
    };

    member["jobStalled"] = stalled;
    member["jobLooping"] = looping;
  }
}

// How often a stop looks again whether the job's send has ended.
const STOP_LOOK: std::time::Duration = std::time::Duration::from_millis(250);

/// A job stopped by asking its send to end (docs/api.md, 「assignments and jobs」): the reason kept as its stop
/// mark and its run cancelled, then waited on, however long the send's own ending takes, until the send's
/// end has written the job stopped with that reason. A job no send carries is written stopped at once.
pub async fn stop_job(ground: &Ground, stops: &RunStops, id: i64, reason: &str) -> Result<Value, Refused> {
  let db = &ground.db;
  let (member, _) = job(db, id).await?;
  let state = member["state"].as_str().unwrap_or_default();

  if !matches!(state, "starting" | "running" | "reviewing") {
    return Err(Refused::new(StatusCode::CONFLICT, format!("job {id} is {state}")));
  }

  let run_name = member["runName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned);
  let kept = match &run_name {
    Some(name) => agency_server::run_pickup::kept(db, name).await,
    None => false,
  };

  agency_server::queue::stops::mark_job_stopped(db, id, reason).await?;

  if let Some(name) = &run_name {
    stops.cancel(name).await?;
  }

  let mut branches = BTreeSet::new();

  cancel_branches(db, stops, id, &mut branches).await?;

  if is_carrying(id) || kept || !branches.is_empty() {
    // The send has ended once the job's end is written and nothing carries or keeps the send any more, so
    // the worker reads idle by the time the stop answers.
    loop {
      // A job that forked while it was being stopped names branches the first pass did not.
      let waits = cancel_branches(db, stops, id, &mut branches).await?;

      let (mut member, _) = job(db, id).await?;
      let mut held = is_carrying(id);

      for name in run_name.iter().chain(&branches) {
        held = held || agency_server::run_pickup::kept(db, name).await;
      }

      if !held && !matches!(member["state"].as_str(), Some("starting" | "running" | "reviewing")) {
        for name in run_name.iter().chain(&branches) {
          let _ = agency_server::queue::cancels::take_back(db, name).await;
        }

        carry_waiting(ground, std::slice::from_mut(&mut member)).await;

        return Ok(member);
      }

      // No branch's end writes the job's, so a job left waiting on its branches is written stopped below.
      if !held && waits {
        break;
      }

      tokio::time::sleep(STOP_LOOK).await;
    }
  }

  // No send carries it: the stop is written here, as the send's end would have written it, its run log
  // standing for the handoff of a session no send holds.
  println!("job {id}: stop consumed: no send carried it: {}", reason.trim());
  job_handoff_noted(
    ground,
    id,
    &crate::job_handoff::from_log(ground, id, &JOB_HANDOFF.why.stopped_idle).await,
  )
  .await;
  let _ = agency_server::queue::stops::clear_job_stop(db, id).await;
  let now = now_ms();

  run(
    db,
    r#"UPDATE "jobs" SET "state" = 'stopped', "outcome" = 'stopped', "report" = $1, "ended_at" = $2
       WHERE "id" = $3 AND "state" IN ('starting', 'running', 'reviewing')"#,
    vec![reason.into(), now.into(), id.into()],
  )
  .await?;
  seats::of(ground).job_ended(id, &format!("stopped: {reason}")).await;
  release(db, member["assignmentId"].as_i64().unwrap_or_default()).await?;

  for name in run_name.iter().chain(&branches) {
    let _ = agency_server::queue::cancels::take_back(db, name).await;
  }

  let (member, _) = job(db, id).await?;

  crate::job_end::delivered(ground, &member).await;
  publish(ground, "job.changed", member.clone());

  let mut member = member;

  carry_waiting(ground, std::slice::from_mut(&mut member)).await;

  Ok(member)
}

// The runs of the branches the job waits on cancelled, each once: `cancelled` holds those already asked. Whether it
// waits on any.
async fn cancel_branches(
  db: &sea_orm::DatabaseConnection,
  stops: &RunStops,
  id: i64,
  cancelled: &mut BTreeSet<String>,
) -> Result<bool, Refused> {
  let runs = crate::job_branches::runs(db, id).await.map_err(Refused::failed)?;
  let waits = !runs.is_empty();

  for run in runs {
    if !cancelled.contains(&run) {
      stops.cancel(&run).await?;
      cancelled.insert(run);
    }
  }

  Ok(waits)
}

/// A job's stage moved to another seat while its send is carried: the sentence kept as the job's move mark and its
/// run cancelled, with no wait on the send's own ending. What the cut send did is dropped and the same stage is
/// handed back on the new seat from the words the send went out with (docs/job-review.md, 「A stage moved to
/// another seat」). Answers whether a send was asked; false where nothing carries the job, whose next send then goes
/// out on the new seat as it is.
pub async fn move_send(ground: &Ground, stops: &RunStops, id: i64, why: &str) -> Result<bool, Refused> {
  let db = &ground.db;
  let (member, _) = job(db, id).await?;
  let run_name = member["runName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned);
  let kept = match &run_name {
    Some(name) => agency_server::run_pickup::kept(db, name).await,
    None => false,
  };

  if !is_carrying(id) && !kept {
    return Ok(false);
  }

  agency_server::queue::stops::mark_job_moved(db, id, why).await?;

  if let Some(name) = &run_name {
    stops.cancel(name).await?;
  }

  Ok(true)
}

/// A head pane that died: every job its worker is running ends failed with the pane's exit code and last
/// stderr line as its report; its lease is given back by the ordinary end.
pub async fn pane_died(ground: &Ground, worker: &str, code: i32, last: &str) -> Result<Vec<i64>, String> {
  let rows = all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "worker_name" = $1 AND "state" IN ('starting', 'running') ORDER BY "id""#,
    vec![worker.into()],
  )
  .await
  .map_err(|why| why.to_string())?;
  let mut ended = vec![];
  let reason = format!(
    "The pane for {worker} died with exit code {code}. Its last stderr line: {}",
    if last.trim().is_empty() { "none" } else { last.trim() }
  );

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };

    job_send_ended(ground, id, agent_session::SendEnd::failed("pane-death", &reason, None)).await;
    ended.push(id);
  }

  Ok(ended)
}

/// A pane's death told to agency: the worker, its exit code and the last line it wrote on stderr.
pub struct PaneDeath;

impl Route for PaneDeath {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/pane-deaths";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let key = call.query("agent").unwrap_or_default();
    let code: i32 = call
      .query("code")
      .unwrap_or_default()
      .parse()
      .map_err(|_| bad("code is a whole number"))?;
    let last = call.query("last").unwrap_or_default();

    if key.trim().is_empty() {
      return Err(bad("agent is required"));
    }

    // Only a checkout's head stands where a job runs; a supervisor's head of the same name ends no job of it.
    let Some(worker) = agency_server::places::checkout_of_key(&key) else {
      return Ok(answer(StatusCode::ACCEPTED, json!({ "jobs": [] })));
    };

    match pane_died(call.ground(), worker, code, &last).await {
      Ok(jobs) => Ok(answer(StatusCode::ACCEPTED, json!({ "jobs": jobs }))),
      Err(why) => Err(Refused::failed(why)),
    }
  }
}

agency_server::moved!(PaneDeath);

/// End a job with its outcome, or stop it, its send asked to end first.
pub struct ChangeJob;

impl Route for ChangeJob {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/jobs/{jobId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let asked = body(&mut call).await?;
    let db = &call.ground().db;
    let now = now_ms();
    let (member, _) = job(db, id).await?;
    let state = member["state"].as_str().unwrap_or_default();
    if state == "ended" || state == "stopped" {
      return Err(Refused::new(StatusCode::CONFLICT, format!("job {id} is {state}")));
    }

    let wanted = asked
      .get("state")
      .and_then(Value::as_str)
      .map(|state| match state {
        "ended" => Ok("ended"),
        "stopped" => Ok("stopped"),
        other => Err(bad(format!("a job ends or stops, not {other}"))),
      })
      .transpose()?
      .unwrap_or("ended");
    let outcome = asked.get("outcome").and_then(Value::as_str).map(str::to_owned);
    let report = asked.get("report").and_then(Value::as_str).map(str::to_owned);

    if wanted == "stopped" {
      let reason = report.unwrap_or_else(|| STOPPED.to_owned());

      let stops = RunStops::of_call(&call);

      return Ok(answer(StatusCode::OK, stop_job(call.ground(), &stops, id, &reason).await?));
    }

    run(
      db,
      r#"UPDATE "jobs" SET "state" = $1, "outcome" = COALESCE($2, "outcome"),
              "report" = COALESCE($3, "report"), "ended_at" = $4 WHERE "id" = $5"#,
      vec![wanted.into(), outcome.clone().into(), report.into(), now.into(), id.into()],
    )
    .await?;
    seats::of(call.ground()).job_ended(id, &ending(wanted, outcome.as_deref())).await;
    let assignment_id = member["assignmentId"].as_i64().unwrap_or_default();

    if let Err(why) = release(db, assignment_id).await {
      eprintln!("job {id}: its assignment {assignment_id} was not released: {}", why.error);
    }

    let (member, _) = job(db, id).await?;

    crate::job_end::delivered(call.ground(), &member).await;
    publish(
      call.ground(),
      if wanted == "ended" { "job.ended" } else { "job.changed" },
      member.clone(),
    );

    Ok(answer(StatusCode::OK, member))
  }
}

agency_server::moved!(ChangeJob);

/// The prompt a job was launched with.
pub struct ReadJobPrompt;

impl Route for ReadJobPrompt {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/jobs/{jobId}/prompt";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let id: i64 = call
      .param("jobId")
      .and_then(|id| id.parse().ok())
      .ok_or_else(|| bad("jobId is a number"))?;
    let row = one(
      &call.ground().db,
      r#"SELECT "prompt", "prompt_english" FROM "jobs" WHERE "id" = $1"#,
      vec![id.into()],
    )
    .await?
    .ok_or_else(|| missing(format!("job {id}")))?;

    Ok(answer(
      StatusCode::OK,
      json!({
        "jobId": id,
        "text": row.try_get::<String>("", "prompt")?,
        "english": row.try_get::<Option<String>>("", "prompt_english")?,
      }),
    ))
  }
}

agency_server::moved!(ReadJobPrompt);

// ---- session work and loads ----

fn results_of(row: Option<&QueryResult>) -> Result<Vec<Value>, Refused> {
  let Some(row) = row else { return Ok(Vec::new()) };
  let text: String = row.try_get("", "results")?;

  Ok(serde_json::from_str(&text).unwrap_or_default())
}

fn session_work_value(session: &str, row: Option<&QueryResult>) -> Result<Value, Refused> {
  let item = row.and_then(|row| row.try_get::<Option<i64>>("", "item_id").ok().flatten());

  Ok(json!({ "sessionId": session, "itemId": item, "results": results_of(row)? }))
}

async fn session_work_row(
  db: &sea_orm::DatabaseConnection,
  session: &str,
) -> Result<Option<QueryResult>, Refused> {
  Ok(
    one(
      db,
      r#"SELECT "item_id", "results" FROM "session_work" WHERE "session_id" = $1"#,
      vec![session.into()],
    )
    .await?,
  )
}

/// The item and results a worker session holds.
pub struct ReadSessionWork;

impl Route for ReadSessionWork {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/session-work/{sessionId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default();
    let row = session_work_row(&call.ground().db, session).await?;

    Ok(answer(StatusCode::OK, session_work_value(session, row.as_ref())?))
  }
}

agency_server::moved!(ReadSessionWork);

/// Record the item a session serves.
pub struct ChangeSessionWork;

impl Route for ChangeSessionWork {
  const METHOD: Method = Method::PATCH;
  const PATH: &'static str = "/session-work/{sessionId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default().to_owned();
    let asked = body(&mut call).await?;
    let item = number(&asked, "itemId");
    let db = &call.ground().db;
    let now = now_ms();

    run(
      db,
      r#"INSERT INTO "session_work" ("session_id", "item_id", "results", "changed_at")
         VALUES ($1, $2, '[]', $3)
         ON CONFLICT ("session_id") DO UPDATE SET "item_id" = EXCLUDED."item_id", "changed_at" = EXCLUDED."changed_at""#,
      vec![session.clone().into(), item.map(Into::into).unwrap_or(DbValue::BigInt(None)), now.into()],
    )
    .await?;
    let row = session_work_row(db, &session).await?;

    Ok(answer(StatusCode::OK, session_work_value(&session, row.as_ref())?))
  }
}

agency_server::moved!(ChangeSessionWork);

/// Record a result sent into a session.
pub struct PutSessionResult;

impl Route for PutSessionResult {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/session-work/{sessionId}/results/{resultKey}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default().to_owned();
    let key = call.param("resultKey").unwrap_or_default().to_owned();
    let result = body(&mut call).await?;
    let db = &call.ground().db;
    let row = session_work_row(db, &session).await?;
    let mut results = results_of(row.as_ref())?;
    results.retain(|held| held.get("key").and_then(Value::as_str) != Some(key.as_str()));
    results.push(json!({ "key": key, "result": result }));
    let text = serde_json::to_string(&results).unwrap_or_else(|_| "[]".to_owned());

    run(
      db,
      r#"INSERT INTO "session_work" ("session_id", "results", "changed_at") VALUES ($1, $2, $3)
         ON CONFLICT ("session_id") DO UPDATE SET "results" = EXCLUDED."results", "changed_at" = EXCLUDED."changed_at""#,
      vec![session.clone().into(), text.into(), now_ms().into()],
    )
    .await?;
    let row = session_work_row(db, &session).await?;

    Ok(answer(StatusCode::OK, session_work_value(&session, row.as_ref())?))
  }
}

agency_server::moved!(PutSessionResult);

/// Forget a session's results as it folds.
pub struct DeleteSessionResults;

impl Route for DeleteSessionResults {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/session-work/{sessionId}/results";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default();
    run(
      &call.ground().db,
      r#"UPDATE "session_work" SET "results" = '[]', "changed_at" = $1 WHERE "session_id" = $2"#,
      vec![now_ms().into(), session.into()],
    )
    .await?;

    Ok(StatusCode::NO_CONTENT.into_response())
  }
}

agency_server::moved!(DeleteSessionResults);

async fn loads_value(db: &sea_orm::DatabaseConnection, session: &str) -> Result<Value, Refused> {
  let row = one(
    db,
    r#"SELECT "documents" FROM "session_loads" WHERE "session_id" = $1"#,
    vec![session.into()],
  )
  .await?;
  let documents: Vec<Value> = row
    .as_ref()
    .and_then(|row| row.try_get::<String>("", "documents").ok())
    .and_then(|text| serde_json::from_str(&text).ok())
    .unwrap_or_default();

  Ok(json!({ "sessionId": session, "documents": documents }))
}

/// The documents loaded into a session.
pub struct ReadSessionLoads;

impl Route for ReadSessionLoads {
  const METHOD: Method = Method::GET;
  const PATH: &'static str = "/session-loads/{sessionId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default();

    Ok(answer(StatusCode::OK, loads_value(&call.ground().db, session).await?))
  }
}

agency_server::moved!(ReadSessionLoads);

/// Keep a session's loads.
pub struct PutSessionLoads;

impl Route for PutSessionLoads {
  const METHOD: Method = Method::PUT;
  const PATH: &'static str = "/session-loads/{sessionId}";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default().to_owned();
    let asked = body(&mut call).await?;
    let documents = asked.get("documents").cloned().filter(Value::is_array).unwrap_or_else(|| json!([]));
    let db = &call.ground().db;
    let text = serde_json::to_string(&documents).unwrap_or_else(|_| "[]".to_owned());

    run(
      db,
      r#"INSERT INTO "session_loads" ("session_id", "documents", "changed_at") VALUES ($1, $2, $3)
         ON CONFLICT ("session_id") DO UPDATE SET "documents" = EXCLUDED."documents", "changed_at" = EXCLUDED."changed_at""#,
      vec![session.clone().into(), text.into(), now_ms().into()],
    )
    .await?;

    Ok(answer(StatusCode::OK, loads_value(db, &session).await?))
  }
}

agency_server::moved!(PutSessionLoads);

/// Forget a session's loads.
pub struct DeleteSessionLoads;

impl Route for DeleteSessionLoads {
  const METHOD: Method = Method::DELETE;
  const PATH: &'static str = "/session-loads/{sessionId}";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let session = call.param("sessionId").unwrap_or_default();
    run(
      &call.ground().db,
      r#"DELETE FROM "session_loads" WHERE "session_id" = $1"#,
      vec![session.into()],
    )
    .await?;

    Ok(StatusCode::NO_CONTENT.into_response())
  }
}

agency_server::moved!(DeleteSessionLoads);
