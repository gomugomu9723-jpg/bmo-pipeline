//! A job's review (docs/job-review.md): every answered send of a job is a report. Where its stage is examined the
//! orderer examines it, one check at a time, before the job goes on to its next stage or ends; where it is not, the
//! stage runs on to the next on its send's word that it is done, or the verifier rules on the change itself; every
//! move written onto the item's review in the job service.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{JobReviewAsk, JobReviewed, JobState, ReviewPosition};
use policy::fill_marks;
use policy::job_review::{Examiner, JOB_REVIEW, NodeKind, Pipeline};
use sea_orm::{ConnectionTrait, DatabaseConnection};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use store::{all, one, run};

use crate::job_branches;
use crate::watches::{closes, deploy_flush};
use agency_server::job_facts::{CLOSE, kept};
use agency_server::job_listener::Resumed;
use agency_server::notice_settings::orderer_examines;

use crate::control::work::{SPENT_ADDED, carry_review_send, job, publish, written_end};
use crate::job_review_moves as moves;
use crate::pipeline_graph::{self, Next, Outcome, Progress};
use crate::sessions::{self, JobSessions};
use agency_server::Refusal;
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::places::Ground;
use agency_server::queue::holds::JOB_HOLDER;
use agency_server::queue::orderer::JobService;
use agency_server::road::Road;
use agency_server::run_ledger::Spent;

/// The kinds of send a review runs: the work of a stage or a rework, a question, the close, and the final report.
const WORK: &str = "work";

/// What a review under way waits on before its next send goes out: the close send whose permission is yet to be
/// written or handed over, or the stage that works on the live system whose item is yet to go live.
const WAIT_CLOSE: &str = "close";

/// What a review waits on while the branches of its job's fork run.
pub const WAIT_BRANCHES: &str = "branches";

/// The writing that stamps where a review's present wait begins (docs/job-review.md, 「The checks」): the moment
/// the check came due, the send became owed, or the owner's question was put, with the clocks of the wait before it
/// let go, so a wait that follows another within a minute is not told as the old one. The minute pass keeps the
/// stamp for as long as the review waits, whether on its orderer, on a send it owes or on the owner.
const WAIT_BEGINS: &str = r#""review_since" = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint,
         "review_told_at" = NULL, "review_wait_raised_at" = NULL"#;

/// Who made a move the review was handed by `agent`: the owner, agency's own review, or the supervisor.
fn actor_of(agent: &str) -> &'static str {
  if agent == JOB_REVIEW.owner_name {
    "owner"
  } else if agent == JOB_REVIEW.actor {
    "agency"
  } else {
    "supervisor"
  }
}

// The rows a send's end is written on: a job whose own send ran, or one that waits on the branches of its fork.
const SEND_ENDED: &str =
  r#"("state" IN ('starting', 'running') OR ("state" = 'reviewing' AND "review_waits" = 'branches'))"#;

const QUESTION: &str = "question";

/// A send the review asks for: its words, and the session it continues. `fresh` is a send that opens a new session
/// on words already carrying the job's prompt, the stage's content and its step, as a stage handed over is; no
/// record of the review and no earlier stage's words are added to it.
pub struct ReviewSend {
  pub words: String,
  pub resume: Option<Resumed>,
  pub fresh: bool,
}

/// Where a job's review stands, as its row keeps it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Standing {
  pub(crate) item: i64,
  pub(crate) worker: String,
  pub(crate) state: String,
  pub(crate) stages: Vec<String>,
  pub(crate) stage: Option<i64>,
  /// Where each node of the job's pipeline stands, as the row keeps it; read through `nodes_in`.
  pub(crate) nodes: Option<Progress>,
  pub(crate) round: i64,
  pub(crate) check: Option<String>,
  pub(crate) rejections: i64,
  pub(crate) question: Option<i64>,
  pub(crate) parked: bool,
  pub(crate) words: Option<String>,
  pub(crate) session: Option<Resumed>,
  pub(crate) step: Option<String>,
  pub(crate) waits: Option<String>,
  pub(crate) assignment: i64,
  /// The job's own prompt: the title, its item's number and the words of its item that every stage opens on.
  pub(crate) prompt: Option<String>,
  /// The parts the investigation divided the work into, each in its own implementation and verification
  /// (docs/job-review.md, 「Parts」). Fewer than two is the work as one line.
  pub(crate) parts: Vec<String>,
  /// The investigation's report, handed to every part's implementation after the stage that named the parts.
  pub(crate) finding: Option<String>,
  /// What was found where a stage that was to run on came short, told with the check its report owes.
  pub(crate) found: Vec<String>,
  /// The job this one took up again at the stage it stopped at, whose plan, parts and finding its review opened on
  /// (docs/job-review.md, 「A stopped job resumed」).
  pub(crate) resumed_from: Option<i64>,
  /// The checks owed once the change is live that the words running stages on named, by the stage whose word
  /// named them, kept on the job so the final report carries them to the orderer
  /// (docs/job-review.md, 「The worker's word that the work is done」).
  pub(crate) live_checks: BTreeMap<i64, Vec<String>>,
}

impl Standing {
  // The pipeline the job runs.
  pub(crate) fn pipeline(&self) -> Arc<Pipeline> {
    pipeline_graph::of(self.nodes.as_ref())
  }

  // Where the job's nodes stand in a plan of `count` stages; none for a job that keeps no plan.
  fn nodes_in(&self, count: usize) -> Option<Progress> {
    Progress::of_row(&self.pipeline(), self.nodes.clone(), self.stage, count)
  }

  // What `review_nodes` is written with beside the stage and the plan this standing holds.
  fn kept_nodes(&self) -> Option<String> {
    self.nodes_in(self.stages.len()).map(|nodes| written_nodes(&nodes))
  }
}

pub(crate) fn written_nodes(nodes: &Progress) -> String {
  serde_json::to_string(nodes).unwrap_or_default()
}

/// The pipeline a job runs, as the `review_nodes` its row keeps name it; an error where that column cannot be read.
pub fn pipeline_kept(review_nodes: Option<String>) -> Result<Arc<Pipeline>, String> {
  let nodes: Option<Progress> = kept(review_nodes, "review_nodes")?;

  Ok(pipeline_graph::of(nodes.as_ref()))
}

const STANDING: &str = r#"SELECT "item_id", "worker_name", "state", "review_stages", "review_stage",
  "review_nodes", "review_round", "review_check", "rejections", "review_question", "review_parked",
  "review_words", "review_session", "review_step", "review_waits", "assignment_id", "prompt", "review_parts",
  "review_finding", "resumed_from", "review_live_checks"
  FROM "jobs" WHERE "id" = $1"#;

pub(crate) async fn standing(db: &DatabaseConnection, id: i64) -> Result<Standing, Refused> {
  let Some(row) = one(db, STANDING, vec![id.into()]).await? else {
    return Err(Refused::new(StatusCode::NOT_FOUND, format!("no job {id} stands")).with_code("no-job"));
  };
  let text = |column: &str| row.try_get::<Option<String>>("", column).ok().flatten();
  let fail = |why: String| Refused::failed(format!("job {id}: {why}"));
  let stages = kept(text("review_stages"), "review_stages").map_err(fail)?;
  let session = text("review_session")
    .map(|text| {
      serde_json::from_str(&text)
        .map_err(|why| fail(format!("its review_session could not be read: {why}")))
    })
    .transpose()?;
  let parts = kept(text("review_parts"), "review_parts").map_err(fail)?;
  let live_checks = kept(text("review_live_checks"), "review_live_checks").map_err(fail)?;
  let nodes = text("review_nodes")
    .map(|text| {
      serde_json::from_str(&text).map_err(|why| fail(format!("its review_nodes could not be read: {why}")))
    })
    .transpose()?;

  Ok(Standing {
    item: row.try_get("", "item_id")?,
    worker: row.try_get("", "worker_name")?,
    state: row.try_get("", "state")?,
    stages,
    stage: row.try_get("", "review_stage")?,
    nodes,
    round: row.try_get("", "review_round")?,
    check: text("review_check"),
    rejections: row.try_get("", "rejections")?,
    question: row.try_get("", "review_question")?,
    parked: row.try_get("", "review_parked")?,
    words: text("review_words"),
    session,
    step: text("review_step"),
    waits: text("review_waits"),
    assignment: row.try_get::<Option<i64>>("", "assignment_id")?.unwrap_or_default(),
    prompt: text("prompt"),
    parts,
    finding: text("review_finding"),
    found: Vec::new(),
    resumed_from: row.try_get("", "resumed_from")?,
    live_checks,
  })
}

/// What one stage of a job's plan actually ran on: the agent its send went out on, the role it ran as, and the
/// road its sends went out on. Kept on the job under the stage's number as that stage settles its seat, so each
/// stage answers with its own seat and not with the one the job last took
/// (docs/job-review.md, 「Stages」, `docs/api.md`, 「assignments and jobs」).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakenSeat {
  /// The role the stage ran as.
  pub role: Option<String>,
  /// The agent the stage's send went out on.
  pub agent: Option<String>,
  /// The provider of the road the stage's sends went out on.
  pub provider: Option<String>,
  /// The model the stage's sends went out on.
  pub model: Option<String>,
}

/// Every stage's taken seat by its number, counted from 1; a stage the job never reached holds no row.
pub type TakenSeats = BTreeMap<i64, TakenSeat>;

// The role the pipeline names for a stage of the plan, which the stage runs as where nothing names it another: the
// role of the node whose seat its sends run on, none for a stage that runs no send.
fn role_of(pipeline: &Pipeline, key: &str) -> Option<String> {
  pipeline_graph::seat_node(pipeline, key).map(|node| node.agent.clone())
}

// Each stage of the plan as a read of the job answers it, in the plan's own order: what its send runs as, and
// what it took as its seat once its send opened. The array is as long as the plan, so a stage the job has not
// reached is answered too, with its role alone and `taken` false (docs/api.md, 「assignments and jobs」).
fn stage_seats(pipeline: &Pipeline, stages: &[String], parts: &[String], taken: &TakenSeats) -> Vec<Value> {
  // The parts are named where the plan runs its repeated nodes by them: the slot of a repeated node says which of
  // its runs it is, and that run works the part of that number (docs/job-review.md, 「Parts」).
  let divided = parts.len() > 1 && pipeline.node.iter().any(|node| node.repeat.is_some());
  let part_of = |number: i64| {
    let slot = pipeline_graph::slot_at(pipeline, number, stages.len())?;

    (divided && slot.node.repeat.is_some())
      .then(|| parts.get(slot.part.checked_sub(1)?).map(|part| (slot.part, part)))
      .flatten()
  };

  (1..=i64::try_from(stages.len()).unwrap_or_default())
    .map(|number| {
      let seat = taken.get(&number);
      let key = stage_key(pipeline, number, stages.len()).unwrap_or_default();
      let part = part_of(number);

      json!({
        "key": key,
        "role": seat.and_then(|seat| seat.role.clone()).or_else(|| role_of(pipeline, key)),
        "agent": seat.and_then(|seat| seat.agent.clone()),
        "provider": seat.and_then(|seat| seat.provider.clone()),
        "model": seat.and_then(|seat| seat.model.clone()),
        "taken": seat.is_some(),
        "part": part.map(|(_, part)| part.clone()),
        "partIndex": part.and_then(|(index, _)| i64::try_from(index).ok()),
        "parts": divided.then_some(i64::try_from(parts.len()).unwrap_or_default()),
      })
    })
    .collect()
}

/// Where a job's review stands, as every read of the job answers it (docs/api.md, 「assignments and jobs」).
pub fn value(row: &sea_orm::QueryResult) -> Result<Value, sea_orm::DbErr> {
  let fault = sea_orm::DbErr::Custom;
  let stages: Vec<String> =
    kept(row.try_get::<Option<String>>("", "review_stages")?, "review_stages").map_err(fault)?;
  let parts: Vec<String> =
    kept(row.try_get::<Option<String>>("", "review_parts")?, "review_parts").map_err(fault)?;
  let stage = row.try_get::<Option<i64>>("", "review_stage")?;
  let pipeline = pipeline_kept(row.try_get("", "review_nodes")?).map_err(fault)?;
  let mut taken: TakenSeats =
    kept(row.try_get::<Option<String>>("", "stage_taken")?, "stage_taken").map_err(fault)?;

  // The row holds the seat of the stage under way, written as that stage settled it and never written back, so
  // a stage that settled its seat before the job kept them one by one is answered from the row.
  if let Some(stage) = stage.filter(|stage| !taken.contains_key(stage)) {
    taken.insert(
      stage,
      TakenSeat {
        role: row.try_get::<Option<String>>("", "role")?,
        agent: row.try_get::<Option<String>>("", "item_agent")?,
        provider: row.try_get::<Option<String>>("", "item_provider")?,
        model: row.try_get::<Option<String>>("", "item_model")?,
      },
    );
  }

  Ok(json!({
    "stages": stages,
    "stageSeats": stage_seats(&pipeline, &stages, &parts, &taken),
    "stage": stage,
    "round": row.try_get::<i64>("", "review_round")?,
    "check": row.try_get::<Option<String>>("", "review_check")?,
    "rejections": row.try_get::<i64>("", "rejections")?,
    "question": row.try_get::<Option<i64>>("", "review_question")?,
    "parked": row.try_get::<bool>("", "review_parked")?,
    "waits": row.try_get::<Option<String>>("", "review_waits")?,
  }))
}

/// The columns `value` reads, for a job's read to name.
pub const COLUMNS: &str = r#""review_stages", "review_parts", "stage_taken", "review_stage", "review_round",
  "review_check", "rejections", "review_question", "review_parked", "review_waits", "review_nodes", "role",
  "item_agent", "item_provider", "item_model""#;

// The reference every entry of a job's review is written under.
fn reference(id: i64) -> String {
  format!("job:{id}")
}

// Where the work stands in the plan, as the head of every word agency hands out names it.
fn stands(stage: Option<i64>, stages: &[String]) -> String {
  match (stages.len(), stage) {
    (0 | 1, _) => JOB_REVIEW.stage_one.clone(),
    (count, Some(stage)) => fill_marks(
      &JOB_REVIEW.stage_of,
      &[
        ("stage", &stage.to_string()),
        ("stages", &count.to_string()),
        (
          "step",
          usize::try_from(stage - 1)
            .ok()
            .and_then(|at| stages.get(at))
            .map(String::as_str)
            .unwrap_or_default(),
        ),
      ],
    ),
    (_, None) => JOB_REVIEW.stage_final.clone(),
  }
}

/// The head every word agency hands to a worker, an orderer or the owner opens with, made here and nowhere else:
/// the item's number and what its work is to reach, and where the work stands in the plan (docs/job-review.md,
/// 「The head every word opens with」). The goal is said on the head's one line as it stands, and an item raised
/// before a goal was a field is said with the one text it was written with. Where neither can be read the head
/// names the number alone.
pub async fn head(
  vars: &BTreeMap<String, String>,
  item: i64,
  stage: Option<i64>,
  stages: &[String],
) -> String {
  let stands = stands(stage, stages);

  match item_goal(vars, item).await {
    Some(goal) => fill_marks(
      &JOB_REVIEW.job_head,
      &[
        ("item", &item.to_string()),
        ("goal", &agency_server::item_words::one_line(&goal)),
        ("stage", stands.as_str()),
      ],
    ),
    None => fill_marks(
      &JOB_REVIEW.job_head_untitled,
      &[("item", &item.to_string()), ("stage", stands.as_str())],
    ),
  }
}

/// The head of the words handed to a job already working, read from its own row: what a note carried to it opens
/// with, where only its id and item are at hand.
pub async fn head_of_job(
  vars: &BTreeMap<String, String>,
  db: &DatabaseConnection,
  job: i64,
  item: i64,
) -> Result<String, String> {
  let standing = standing(db, job).await.map_err(|why| why.error)?;

  Ok(head(vars, item.max(standing.item), standing.stage, &standing.stages).await)
}

// The head above the words that go out with it.
fn under(head: String, words: String) -> String {
  format!("{head}\n\n{words}")
}

// What the item says its work is to reach, read from its record: its goal, or the one text of an item raised
// before a goal was a field. Nothing where the record cannot be read, or says nothing at all.
async fn item_goal(vars: &BTreeMap<String, String>, item: i64) -> Option<String> {
  let service = service_of(vars)?;
  let body = service.call(reqwest::Method::GET, &format!("/items/{item}"), None).await.ok()?;
  let goal = agency_server::item_words::goal(&body);

  (!goal.is_empty()).then(|| goal.to_owned())
}

// The plan the investigation left, told to the verification with the report before it, so the verifier checks the
// work against the plan itself and not only against what the coder's report says of it (docs/job-review.md, 「The
// sends the review asks for」). Nothing where the investigation left no report.
fn plan_told(standing: &Standing) -> String {
  standing
    .finding
    .as_deref()
    .filter(|plan| !plan.trim().is_empty())
    .map(|plan| fill_marks(&JOB_REVIEW.plan_told, &[("plan", plan)]))
    .unwrap_or_default()
}

// What the supervisor said of the work since the plan, read from the item's record of this job: each sending back and
// correction its orderer wrote, in the order they came, told to the verification with the plan, so a verifier weighs
// the supervisor's newer word over the plan or an earlier word rather than failing work that followed it
// (docs/job-review.md, 「The sends the review asks for」). Agency's own sendings back, the verifier's fails among them,
// are no word of the supervisor's. Nothing where none was said or the deployment names no job service, an error
// where the record cannot be read.
async fn orderer_said(ground: &Ground, id: i64, item: i64) -> Result<String, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(String::new());
  };
  let page = service
    .call(
      reqwest::Method::GET,
      &format!("/items/{item}/reviews?ref={}&limit=500", reference(id)),
      None,
    )
    .await
    .map_err(|why| format!("item {item}: what its supervisor said of the work could not be read: {why}"))?;
  let said: Vec<String> = page["items"]
    .as_array()
    .into_iter()
    .flatten()
    .filter(|entry| matches!(entry["kind"].as_str(), Some("rejection" | "correction")))
    .filter(|entry| entry["actorName"].as_str().is_some_and(|actor| actor != JOB_REVIEW.actor))
    .filter_map(|entry| entry["body"].as_str().map(str::trim).filter(|body| !body.is_empty()))
    .enumerate()
    .map(|(at, words)| {
      fill_marks(&JOB_REVIEW.orderer_said_one, &[("index", &(at + 1).to_string()), ("words", words)])
    })
    .collect();

  if said.is_empty() {
    return Ok(String::new());
  }

  Ok(fill_marks(&JOB_REVIEW.orderer_said, &[("words", &said.join("\n\n"))]))
}

fn step_of(standing: &Standing, stage: i64) -> &str {
  usize::try_from(stage - 1)
    .ok()
    .and_then(|at| standing.stages.get(at))
    .map_or("", String::as_str)
}

fn plan_of(stages: &[String]) -> String {
  stages
    .iter()
    .enumerate()
    .map(|(at, step)| format!("{}. {step}", at + 1))
    .collect::<Vec<_>>()
    .join("\n")
}

// The job service a review writes to, where the deployment names one.
fn service_of(vars: &BTreeMap<String, String>) -> Option<JobService> {
  JobService::of(vars)
}

// One entry of the item's review, written as the move is made; one that could not be written is said and
// stops nothing.
async fn entry(
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  kind: &str,
  body: &str,
  actor: &str,
  labels: Value,
) {
  entry_at(vars, id, standing, standing.stage, kind, body, actor, labels).await;
}

/// One entry of the item's review written under one stage rather than the stage the review stands in: the step a
/// rejection names, which need not be the step under way.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn entry_at(
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  stage: Option<i64>,
  kind: &str,
  body: &str,
  actor: &str,
  labels: Value,
) {
  let Some(service) = service_of(vars) else {
    return;
  };
  let body = json!({
    "kind": kind,
    "body": if body.trim().is_empty() { "-" } else { body },
    "actorName": actor,
    "ref": reference(id),
    "stage": stage,
    "round": standing.round.max(1),
    "labels": labels,
  });

  if let Err(why) = service
    .call(reqwest::Method::POST, &format!("/items/{}/reviews", standing.item), Some(&body))
    .await
  {
    eprintln!("job {id}: its review's {kind} was not written onto item #{}: {why}", standing.item);
  }
}

// The entry that says the investigation divided the work, written once the move off the investigation's stage
// stands on the job's row (docs/job-review.md, 「The record」). Fewer than two parts is no division and writes none.
async fn parts_entry(vars: &BTreeMap<String, String>, id: i64, standing: &Standing, left: i64) {
  if left != 1 || standing.parts.len() < 2 {
    return;
  }

  let parts = standing
    .parts
    .iter()
    .map(|part| fill_marks(&JOB_REVIEW.parts_planned_line, &[("part", part)]))
    .collect::<Vec<_>>()
    .join("\n");
  let count = standing.parts.len().to_string();
  let body = fill_marks(&JOB_REVIEW.parts_planned, &[("count", &count), ("parts", &parts)]);

  entry_at(vars, id, standing, Some(1), "plan", &body, &JOB_REVIEW.actor, json!({})).await;
}

// The work order's task of a stage moved to `state`, where the item's work order holds one.
async fn task_moved(_vars: &BTreeMap<String, String>, _item: i64, _stage: i64, _state: &str) {}

/// What a stage's task says of the work it stands for: who rules on its report as it ends
/// (the job service's `docs/api.md`, 「Work orders and tasks」).
struct Worked {
  examiner: Examiner,
}

/// The key of the pipeline's node a numbered stage of a plan of `count` stages works (docs/job-review.md,
/// 「Parts」). `None` for a number no stage stands at.
pub fn stage_key(pipeline: &Pipeline, stage: i64, count: usize) -> Option<&str> {
  pipeline_graph::node_at(pipeline, stage, count).map(|node| node.key.as_str())
}

// The task of one stage, as the policy names the stage its number stands at: no item carries steps of its own.
// A stage the policy does not name is examined, as every part after the investigation is.
fn worked(pipeline: &Pipeline, stage: i64, count: usize) -> Option<Worked> {
  let node = pipeline_graph::node_at(pipeline, stage, count)?;

  Some(Worked {
    examiner: node.examiner(),
  })
}

/// Whether the job's send works now the step that settles the plan, the plan settled before any work, read from
/// where its review stands; not where the job's standing cannot be read. The investigation alone settles a plan: a
/// later stage that is not examined works a step already written, so a note carried to it asks work of it.
pub async fn plans_now(db: &DatabaseConnection, job: i64) -> bool {
  let Ok(standing) = standing(db, job).await else {
    return false;
  };
  let Some(stage) = standing.stage else {
    return false;
  };
  let pipeline = standing.pipeline();
  let count = standing.stages.len();

  stage_key(&pipeline, stage, count) == Some("investigation") && asks_mark(&pipeline, stage, count)
}

/// Whether the send of a stage works a step whose work is not examined, so that it runs on once the send said its
/// step is done.
pub fn asks_mark(pipeline: &Pipeline, stage: i64, count: usize) -> bool {
  worked(pipeline, stage, count).is_some_and(|step| step.examiner == Examiner::None)
}

// The words a stage is handed with, closed with what its send says once the step is done: a step that is not
// examined runs on on that word, an examined one passes on it with no question, and a step the verifier rules on
// says with it that the result passes.
fn asked_on(pipeline: &Pipeline, stage: i64, count: usize, words: String) -> String {
  match worked(pipeline, stage, count).map(|step| step.examiner) {
    Some(Examiner::None) => format!("{words}{}", JOB_REVIEW.run_on_ask),
    Some(Examiner::Verifier) => format!("{words}{}", JOB_REVIEW.verifier_ask),
    _ => format!("{words}{}", JOB_REVIEW.done_ask),
  }
}

// The words a rework goes out with, closed with the word its own send is asked for where the stage it works is not
// examined: a rework that ends whole then runs on to the stage behind it, as the stage's first send does, instead of
// coming back to the orderer with a second report of that stage. A rework of an examined stage, and one of the final
// report, is closed with nothing of its own.
fn rework_on(pipeline: &Pipeline, stage: Option<i64>, count: usize, words: String) -> String {
  match stage {
    Some(stage) if asks_mark(pipeline, stage, count) => asked_on(pipeline, stage, count, words),
    _ => words,
  }
}

/// What the end of a stage's send came to where the stage may be one that is not examined
/// (docs/job-review.md, 「A stage that is not examined runs on」).
enum Ran {
  /// The stage is examined, or the job runs no plan of steps: its report is examined as any other.
  Examined,
  /// The step is done whole: stage `next` of the plan `stages`, the job's nodes standing as `nodes` says, goes out
  /// at once in a new session of its own.
  On {
    next: i64,
    stages: Vec<String>,
    nodes: Progress,
  },
  /// The step is done whole and the pipeline forks behind it: the branches `nodes` has under way go out side by
  /// side.
  Fork { stages: Vec<String>, nodes: Progress },
  /// The verifier ruled on the change and no `pass` edge takes the work on: whether it passes, what the job's
  /// checkouts hold that does not, and what stands outside the code where it said no change to the code can make it
  /// pass.
  Verdict {
    pass: bool,
    found: Vec<String>,
    blocked: Option<String>,
  },
  /// The work is not whole, or the way on is not agency's to take: what was found, told with the report.
  Short(Vec<String>),
  /// The node behind the one that ended is a review node: the job stands at stage `next` of the plan `stages`, its
  /// nodes standing as `nodes` says, with the report due its check, and `found` told with it
  /// (docs/job-review.md, 「Stages」).
  Review {
    next: i64,
    stages: Vec<String>,
    nodes: Progress,
    found: Vec<String>,
  },
}

// The judgement a report is made on before it is owed an examination: what the stage's task says it examines,
// whether its send said with `bmo job done` that the step is done, what the job's checkouts hold, and the plan as it
// stands now. A stage whose task cannot be read is examined, as is one whose next stage the plan does not leave for
// agency to hand over.
async fn runs_on(ground: &Ground, id: i64, standing: &Standing, said: &Said, carries: bool) -> Ran {
  let Some(stage) = standing.stage else {
    return Ran::Examined;
  };

  // A job running no plan of steps has one stage examined whole: no step stands behind it to run on.
  if standing.stages.is_empty() {
    return Ran::Examined;
  }

  let pipeline = standing.pipeline();
  let Some(step) = worked(&pipeline, stage, standing.stages.len()) else {
    return Ran::Short(vec![JOB_REVIEW.run_on_unread.clone()]);
  };

  // A review node's own send, an answer or a correction on the seat it examines, comes back to the same check.
  if step.examiner == Examiner::Orderer {
    return Ran::Examined;
  }

  let plan = plan_of_job(standing);
  let count = plan.steps.len();
  let mut outcome = Outcome::Done;

  // The verifier's own verdict is the stage's ruling: the word with `bmo job done` says the result passes, and
  // nothing of the job's checkouts may stand outside a commit for the close. A pass a `pass` edge leads on from
  // runs on as a work stage does (docs/job-review.md, 「Stages」).
  if step.examiner == Examiner::Verifier {
    let found = open_work(ground, id, standing).await;
    let pass = matches!(said, Said::Stands { .. }) && found.is_empty();
    let blocked = match said {
      Said::Blocked { why } => Some(why.clone()),
      _ => None,
    };

    outcome = Outcome::Pass;

    let leads_on = standing.nodes_in(count).is_some_and(|mut nodes| {
      matches!(
        pipeline_graph::next(&pipeline, &mut nodes, count, outcome),
        Next::Run { .. } | Next::Fork { .. }
      )
    });

    if !(pass && leads_on) {
      return Ran::Verdict {
        pass,
        found,
        blocked,
      };
    }
  }

  // A tool node whose tool failed says no word, and its report already names why: the examiner is handed that alone.
  let calls_tool = pipeline_graph::node_at(&pipeline, stage, standing.stages.len())
    .is_some_and(|node| node.kind == NodeKind::Tool);

  if calls_tool && matches!(said, Said::Unsaid | Said::Blocked { .. }) {
    return Ran::Short(Vec::new());
  }

  let mut found = Vec::new();

  match said {
    Said::Stands { .. } => {}
    Said::Moved => found.push(JOB_REVIEW.run_on_moved.clone()),
    // Only a verification says its work cannot pass, so no other stage's send stands on that word.
    Said::Unsaid | Said::Blocked { .. } => found.push(JOB_REVIEW.run_on_unsaid.clone()),
  }

  found.extend(open_work(ground, id, standing).await);

  let mut nodes = standing.nodes_in(count);
  let went = nodes.as_mut().map(|nodes| pipeline_graph::next(&pipeline, nodes, count, outcome));
  let next = match went {
    // The review node behind it takes the report whether or not the send said its step done: no send goes out.
    Some(Next::Run { stage })
      if !plan.finished
        && worked(&pipeline, stage, count).is_some_and(|step| step.examiner == Examiner::Orderer) =>
    {
      return match nodes {
        Some(nodes) => Ran::Review {
          next: stage,
          stages: plan.steps,
          nodes,
          found,
        },
        None => Ran::Short(found),
      };
    }
    Some(Next::Run { stage }) if !plan.finished => Some(stage),
    Some(Next::Fork { .. }) if !plan.finished => {
      found.extend(job_branches::cannot_fork(ground, &standing.worker, carries).await);

      return match nodes {
        Some(nodes) if found.is_empty() => Ran::Fork {
          stages: plan.steps,
          nodes,
        },
        _ => Ran::Short(found),
      };
    }
    Some(Next::Refused(why)) => {
      found.push(why);
      None
    }
    _ => {
      found.push(JOB_REVIEW.run_on_finished.clone());
      None
    }
  };

  if next.is_some() {
    if plan.live == next {
      found.push(JOB_REVIEW.run_on_live.clone());
    } else if !carries {
      found.push(JOB_REVIEW.run_on_unplaced.clone());
    }
  }

  match (next, nodes) {
    (Some(next), Some(nodes)) if found.is_empty() => Ran::On {
      next,
      stages: plan.steps,
      nodes,
    },
    _ => Ran::Short(found),
  }
}

// What the job's checkouts hold that the step does not: files no commit took, in every checkout the job holds,
// since a part of the work may change any repository its item named or it borrowed. A git reading that cannot be
// made says nothing of its own.
async fn open_work(ground: &Ground, id: i64, standing: &Standing) -> Vec<String> {
  let held = held_checkouts(&ground.db, id, standing.assignment).await;

  uncommitted(&held).await
}

// A line for each checkout that holds files no commit took, naming them. A checkout that stands but cannot be read
// is named too, with why, so work it may hold never ends a job unseen; one that does not stand says nothing.
async fn uncommitted(held: &[(String, std::path::PathBuf)]) -> Vec<String> {
  let mut found = Vec::new();

  for (repository, checkout) in held {
    match open_files(checkout).await {
      Ok(files) if !files.is_empty() => found.push(fill_marks(
        &JOB_REVIEW.run_on_uncommitted,
        &[("checkout", repository), ("files", &files.join(", "))],
      )),
      Ok(_) => {}
      // A folder no git checkout stands in, such as a host worker's empty folder, holds nothing a commit could take.
      Err(why) if checkout.is_dir() && under_git(checkout) => {
        eprintln!("{repository}: its files outside a commit were not read: {why}");
        found.push(fill_marks(&JOB_REVIEW.run_on_unreadable, &[("checkout", repository), ("why", &why)]));
      }
      Err(_) => {}
    }
  }

  found
}

// A pass that would carry the work past its last stage — to the close or to the job's end — over files no commit
// took sends the work back instead, as agency's own rejection: nothing outside a commit can merge, so a job never
// ends with its work left in its checkout (docs/job-review.md, 「The close's send」). Answers whether it sent the
// work back; a pass that hands the next stage over is let go as it is.
async fn sent_back_open(
  ground: &Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  id: i64,
  standing: &mut Standing,
  plan: &Plan,
) -> Result<bool, Refused> {
  let stages = i64::try_from(plan.steps.len()).unwrap_or(i64::MAX);

  if standing.stage.is_some_and(|stage| stage < stages) {
    return Ok(false);
  }

  let found = uncommitted(&held_checkouts(&ground.db, id, standing.assignment).await).await;

  if found.is_empty() {
    return Ok(false);
  }

  let told = standing.clone();
  let check = standing.check.clone().unwrap_or_default();
  let found = found.join("\n");

  standing.rejections += 1;
  standing.round += 1;
  standing.check = None;
  standing.waits = None;
  let words = fill_marks(&JOB_REVIEW.uncommitted_ask, &[("found", &found)]);

  carried_out(ground.clone(), sessions, id, standing, WORK, words).await?;

  entry(
    ground.vars(),
    id,
    &told,
    "rejection",
    &found,
    &JOB_REVIEW.actor,
    json!({ "check": check, "uncommitted": "files" }),
  )
  .await;
  moves::moved(&ground.db, id, moves::REJECTED_OPEN, "agency", told.stage, told.round).await;
  println!("job {id}: its pass found files no commit took, so the work went back");

  Ok(true)
}

/// The files a checkout holds outside any commit, by the path each stands at.
/// Whether a git checkout stands at the path or above it: a `.git` folder or file in it or in a folder it lies in.
fn under_git(path: &std::path::Path) -> bool {
  path.ancestors().any(|at| at.join(".git").exists())
}

pub(crate) async fn open_files(checkout: &std::path::Path) -> Result<Vec<String>, String> {
  let output = tokio::process::Command::new("git")
    .args(["status", "--porcelain", "-z"])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
  }

  // Each record is `XY <path>` ended by a null, so a name is told whole; a moved or copied file names where it
  // came from in the record that follows its own, which is no file of its own.
  let said = String::from_utf8_lossy(&output.stdout);
  let mut records = said.split('\0').filter(|record| !record.is_empty());
  let mut files = Vec::new();

  while let Some(record) = records.next() {
    files.push(record.get(3..).unwrap_or(record).to_owned());

    if matches!(record.chars().next(), Some('R') | Some('C')) {
      records.next();
    }
  }

  Ok(files)
}

/// The next stage of a job that ran on, kept on its row and handed to the caller that stands the places to carry
/// it: the words of its send and the session its last send worked in.
pub struct Handover {
  /// The words the next stage's send goes out with.
  pub words: String,
  /// The session the job's last send worked in, where its row keeps one.
  pub session: Option<Resumed>,
  /// Whether the words open a new session on their own, with no record of the review added to them.
  pub fresh: bool,
  /// Whether the pipeline forked instead: the branches the job's row has under way each go out on words of their own.
  pub branches: bool,
}

/// Where the writing that runs a stage on came to.
enum RanOut {
  /// The row moved: the next stage is handed to the caller that stands the places to carry its send.
  Handed(Handover),
  /// The job no longer stood `starting` or `running`: nothing was written, nothing is told and no task moved.
  Stopped,
  /// The store would not take the writing: the report goes on to its examination, as an examined stage's would.
  Unwritten,
}

// The report of a stage that ran on written with the next stage handed over, in one writing: the row stands at the
// next stage, its send kept with its words and the report and spend of the send that ended, so a restart between
// this writing and the send going out leaves a job the pass over uncarried sends carries, and no report is heard
// twice and no orderer told twice (docs/job-review.md, 「A stage that is not examined runs on」). Where `checks`
// names what the send's word owed once the change is live, they are kept on the job with the run-on, for the final
// report to carry them to the orderer; where it names none, what the job kept before stands.
#[allow(clippy::too_many_arguments)]
async fn ran_out(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  next: i64,
  stages: &[String],
  nodes: Progress,
  content: &str,
  (code, who): (&str, &str),
  checks: Option<&[String]>,
) -> RanOut {
  let moved = Standing {
    stage: Some(next),
    nodes: Some(nodes),
    stages: stages.to_vec(),
    round: 1,
    waits: None,
    check: None,
    ..standing.clone()
  };
  // The next stage opens a new session on the job's prompt, its content and its step, never on the session of the
  // stage that ran on: an implementation is given the investigation's report and its part's step, and a
  // verification the report of the implementation it checks and the change's diff
  // (docs/job-review.md, 「The sends the review asks for」).
  let sent = stage_words(ground, &moved, next, content).await;
  // The word that runs the stage on is the latest word of that stage's checks owed once the change is live;
  // what the other stages named stands as it was.
  let kept = checks.map(|checks| {
    let mut held = standing.live_checks.clone();

    held.insert(standing.stage.unwrap_or_default(), checks.to_vec());

    serde_json::to_string(&held).unwrap_or_default()
  });
  let mut params = vec![
    serde_json::to_string(stages).unwrap_or_default().into(),
    next.into(),
    sent.clone().into(),
    spent.as_ref().map_or(0, Spent::total).into(),
    words.to_owned().into(),
    id.into(),
    spent.as_ref().and_then(|spent| spent.input_tokens).into(),
    spent.as_ref().and_then(|spent| spent.output_tokens).into(),
    spent.as_ref().and_then(|spent| spent.cache_read_tokens).into(),
    spent.as_ref().and_then(|spent| spent.cache_write_tokens).into(),
    standing.finding.clone().into(),
    moved.kept_nodes().into(),
  ];

  if let Some(kept) = &kept {
    params.push(kept.clone().into());
  }

  let written = run(
    &ground.db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = 1, "review_waits" = NULL,
           "review_step" = 'work', "review_check" = NULL, "review_words" = NULL, "review_told" = NULL,
           "owed_words" = $3, "report" = $5, "state" = 'running', "review_session" = NULL,
           "review_finding" = $11, "review_nodes" = $12{live}, {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#,
      live = if kept.is_some() { r#", "review_live_checks" = $13"# } else { "" }
    ),
    params,
  )
  .await;

  match written {
    Err(why) => {
      eprintln!("job {id}: its report ran on no further: {}", why.detail);

      return RanOut::Unwritten;
    }
    // No row changed: the job was stopped while its send's end was being heard, so it is handed no next stage,
    // its tasks stand where they stood, and nobody is told of a run-on that did not happen.
    Ok(0) => return RanOut::Stopped,
    Ok(_) => {}
  }

  crate::control::work::add_job_cost(&ground.db, id, spent, None).await;
  entry(
    ground.vars(),
    id,
    standing,
    "report",
    words,
    &standing.worker,
    ran_on_labels(&ground.db, id, standing).await,
  )
  .await;

  if standing.stages.len() > 1 {
    task_moved(ground.vars(), standing.item, standing.stage.unwrap_or_default(), "done").await;
    task_moved(ground.vars(), standing.item, next, "current").await;
  }

  moves::moved(&ground.db, id, code, who, standing.stage, standing.round).await;
  println!("job {id}: stage {} ran on to stage {next}", standing.stage.unwrap_or_default());

  RanOut::Handed(Handover {
    words: sent,
    session: None,
    fresh: true,
    branches: false,
  })
}

// A verifier's ruling as its write left it: its cost added where the job took it, a failed write said as `what`.
async fn cost_written(
  db: &DatabaseConnection,
  id: i64,
  spent: Option<Spent>,
  written: Result<u64, store::Fault>,
  what: &str,
) -> Option<()> {
  match written {
    Ok(0) => None,
    Ok(_) => {
      crate::control::work::add_job_cost(db, id, spent, None).await;
      Some(())
    }
    Err(why) => {
      eprintln!("job {id}: {what}: {}", why.detail);
      None
    }
  }
}

// The labels of a report's entry: the heads its job's checkouts stand on.
pub(crate) async fn head_labels(db: &DatabaseConnection, id: i64, standing: &Standing) -> Value {
  let mut labels = json!({});
  tell_heads(&mut labels, held_heads(db, id, standing).await);

  labels
}

/// The verifier's pass that no `pass` edge leads on from, written as the stage's ruling: its report entered, and
/// the close owed where a commit stands outside its main, or the report put to the final examination where none
/// does (docs/job-review.md, 「Stages」).
async fn verifier_passed(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
) -> Option<Handover> {
  let db = &ground.db;
  // Where nothing stands outside its main branch, no close send will bring a report: the verifier's own is the final
  // report, examined as the close's would be, with the checks the work named riding under it
  // (docs/job-review.md, 「The close's send」).
  let merges = !unmerged(db, id, standing.assignment).await.is_empty();
  let kept = kept_checks(&standing.live_checks);
  let check = (!merges).then(|| JOB_REVIEW.check.name.clone());
  let count = standing.stages.len();
  let mut nodes = standing.nodes_in(count);

  if let Some(nodes) = &mut nodes {
    pipeline_graph::next(&standing.pipeline(), nodes, count, Outcome::Pass);
  }

  let written = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = NULL, "review_round" = 1,
           "review_waits" = $2, "review_step" = NULL, "review_check" = $11, "review_words" = $12,
           "review_told" = $13, "owed_words" = NULL, "report" = $3, "state" = 'reviewing',
           "review_session" = NULL, "review_nodes" = $14, {WAIT_BEGINS}, {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      merges.then_some(WAIT_CLOSE).into(),
      words.to_owned().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      spent.as_ref().and_then(|spent| spent.input_tokens).into(),
      spent.as_ref().and_then(|spent| spent.output_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_read_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_write_tokens).into(),
      check.clone().into(),
      (!merges).then(|| words.to_owned()).into(),
      (!merges)
        .then(|| {
          Told::now(
            Heard::Report,
            Said::Stands {
              live_checks: kept.clone(),
            },
          )
        })
        .into(),
      nodes.as_ref().map(written_nodes).into(),
    ],
  )
  .await;

  cost_written(db, id, spent, written, "the verifier's pass was not written").await?;

  let labels = head_labels(db, id, standing).await;

  // Where the verifier's report is the final one, the checks the work named ride under it in the record.
  let written_words = if merges { words.to_owned() } else { with_live_checks(words.to_owned(), &kept) };

  entry(ground.vars(), id, standing, "report", &written_words, &standing.worker, labels).await;
  moves::moved(db, id, moves::VERIFIER_PASSED, "verifier", standing.stage, standing.round).await;

  let stage = standing.stage.unwrap_or_default();

  if merges {
    println!("job {id}: the verifier passed stage {stage}; the close is owed");
  } else {
    println!(
      "job {id}: the verifier passed stage {stage}; nothing is left to merge, so its report is the final one"
    );

    // Where agency examines the work itself, no orderer is told of the check (`self_review` takes it up).
    if orderer_examines(db).await {
      let due = Standing {
        stage: None,
        round: 1,
        check,
        words: Some(words.to_owned()),
        waits: None,
        step: None,
        ..standing.clone()
      };

      let said = Said::Stands {
        live_checks: kept.clone(),
      };

      tell_check(db, ground.vars(), id, &due, Heard::Report, &said, None).await;
    }
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  None
}

/// The verifier's failed verdict written as the stage's ruling: its report entered, and the implementation handed
/// the work again with the verifier's grounds (docs/job-review.md, 「Stages」). Where the `fail` edge was taken its
/// most, the report stands examined and is put to the supervisor as a question.
async fn verifier_failed(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  blocked: Option<String>,
) -> Option<Handover> {
  // The verification checks the whole work once, after the last implementation, so its `fail` edge leads back to
  // that part (docs/job-review.md, 「Parts」).
  let count = standing.stages.len();
  let mut nodes = standing.nodes_in(count)?;
  let pipeline = standing.pipeline();
  let went = pipeline_graph::next(&pipeline, &mut nodes, count, Outcome::Fail);

  // Work that no change to its code can make pass goes to the orderer at once: sent back, it would only come round
  // again to the same finding until the rounds ran out (docs/job-review.md, 「Stages」).
  if let Some(why) = blocked {
    let told = fill_marks(&JOB_REVIEW.verifier_blocked, &[("why", &why), ("words", words)]);

    return verifier_examined(ground, id, standing, &told, spent, false).await;
  }

  let implementation = match went {
    Next::Loop { stage } => stage,
    Next::Bounded => return verifier_examined(ground, id, standing, words, spent, true).await,
    Next::Refused(why) => {
      let told = format!("{words}\n\n{why}");

      return verifier_examined(ground, id, standing, &told, spent, false).await;
    }
    Next::Run { .. } | Next::End | Next::Fork { .. } | Next::Waits => return None,
  };
  let db = &ground.db;
  let rejection = rejection_of(ground, standing, words, implementation).await;
  let written = sent_back_row(db, id, standing, words, spent, &rejection, &nodes).await;

  cost_written(db, id, spent, written, "the verifier's failed verdict was not written").await?;

  Some(sent_back(ground, id, standing, words, rejection).await)
}

/// A failed verdict's rejection: the stage it sends the work back to, what that stage's record takes, and the words
/// its send goes out on.
pub(crate) struct Rejection {
  stage: i64,
  body: String,
  words: String,
}

/// The rejection that sends the work of `standing` back to stage `stage` on the report `words`.
pub(crate) async fn rejection_of(
  ground: &Ground,
  standing: &Standing,
  words: &str,
  stage: i64,
) -> Rejection {
  let grounds = told_with(words, &standing.found);
  let body = fill_marks(&JOB_REVIEW.verifier_rejection, &[("words", &grounds)]);
  let words = under(
    head(ground.vars(), standing.item, Some(stage), &standing.stages).await,
    rework_on(&standing.pipeline(), Some(stage), standing.stages.len(), body.clone()),
  );

  Rejection { stage, body, words }
}

/// The job's row put to the work `rejection` sends back, its nodes standing as `nodes` says.
pub(crate) async fn sent_back_row(
  db: &impl ConnectionTrait,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  rejection: &Rejection,
  nodes: &Progress,
) -> Result<u64, store::Fault> {
  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3,
           "rejections" = $5, "review_waits" = NULL, "review_step" = 'work', "review_check" = NULL,
           "review_words" = NULL, "review_told" = NULL, "owed_words" = $6, "report" = $11,
           "state" = 'running', "review_session" = NULL, "review_nodes" = $13, {SPENT_ADDED}
         WHERE "id" = $12 AND {SEND_ENDED}"#
    ),
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      rejection.stage.into(),
      (standing.round + 1).into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      (standing.rejections + 1).into(),
      rejection.words.clone().into(),
      spent.as_ref().and_then(|spent| spent.input_tokens).into(),
      spent.as_ref().and_then(|spent| spent.output_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_read_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_write_tokens).into(),
      words.to_owned().into(),
      id.into(),
      written_nodes(nodes).into(),
    ],
  )
  .await
}

/// The record of work the row stands sent back on: the report and the rejection entered, the move kept, and the send
/// to carry.
pub(crate) async fn sent_back(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  rejection: Rejection,
) -> Handover {
  let db = &ground.db;
  let labels = head_labels(db, id, standing).await;

  entry(ground.vars(), id, standing, "report", words, &standing.worker, labels).await;
  let mut labels = json!({});
  if !standing.found.is_empty() {
    labels["uncommitted"] = json!("files");
  }

  entry_at(
    ground.vars(),
    id,
    standing,
    Some(rejection.stage),
    "rejection",
    &rejection.body,
    &JOB_REVIEW.actor,
    labels,
  )
  .await;
  moves::moved(db, id, moves::VERIFIER_REJECTED, "verifier", standing.stage, standing.round).await;
  println!(
    "job {id}: stage {} failed, so the work was handed back to stage {}",
    standing.stage.unwrap_or_default(),
    rejection.stage
  );

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  Handover {
    words: rejection.words,
    session: None,
    fresh: true,
    branches: false,
  }
}

/// The verifier's failed report that sends no work back, standing at the `promises` check. Where the loop is
/// `spent_out` it is put to the supervisor as a question; otherwise, or where the question could not be put, the
/// orderer is told of the check.
async fn verifier_examined(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  words: &str,
  spent: Option<Spent>,
  spent_out: bool,
) -> Option<Handover> {
  let db = &ground.db;
  let moved = examined(standing, words);
  let written = examined_row(db, id, &moved, words, spent).await;

  cost_written(db, id, spent, written, "the verifier's failed report was not handed to the orderer")
    .await?;
  put_to_supervisor(ground, id, standing, &moved, spent_out).await;

  None
}

/// `standing` as it stands at the check a failed report `words` that sends no work back comes to.
pub(crate) fn examined(standing: &Standing, words: &str) -> Standing {
  Standing {
    check: Some(JOB_REVIEW.check.name.clone()),
    rejections: standing.rejections + 1,
    words: Some(told_with(words, &standing.found)),
    ..standing.clone()
  }
}

/// The job's row put at the check `moved` stands at, on the report `words`.
pub(crate) async fn examined_row(
  db: &impl ConnectionTrait,
  id: i64,
  moved: &Standing,
  words: &str,
  spent: Option<Spent>,
) -> Result<u64, store::Fault> {
  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = $1,
           "review_words" = $2, "report" = $3, "review_told" = $11, "rejections" = $12, "review_waits" = NULL,
           "review_stage" = $13, "review_nodes" = COALESCE($14, "review_nodes"), {WAIT_BEGINS}, {SPENT_ADDED}
         WHERE "id" = $6 AND {SEND_ENDED}"#
    ),
    vec![
      moved.check.clone().into(),
      moved.words.clone().into(),
      words.to_owned().into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      spent.as_ref().and_then(|spent| spent.input_tokens).into(),
      spent.as_ref().and_then(|spent| spent.output_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_read_tokens).into(),
      spent.as_ref().and_then(|spent| spent.cache_write_tokens).into(),
      Told::now(Heard::Report, Said::Unsaid).into(),
      moved.rejections.into(),
      moved.stage.into(),
      moved.kept_nodes().into(),
    ],
  )
  .await
}

/// The record of a failed report the row stands at its check on, and the question put to the supervisor where the
/// loop is `spent_out`, else the orderer told of the check.
pub(crate) async fn put_to_supervisor(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  moved: &Standing,
  spent_out: bool,
) {
  let db = &ground.db;
  let told = moved.words.clone().unwrap_or_default();
  let labels = head_labels(db, id, standing).await;

  entry(ground.vars(), id, standing, "report", &told, &standing.worker, labels).await;
  moves::moved(db, id, moves::VERIFIER_HANDED, "verifier", standing.stage, standing.round).await;

  let asked = spent_out
    && match escalated(ground, &JOB_REVIEW.actor, id, moved, &told).await {
      Ok(_) => true,
      Err(why) => {
        eprintln!("job {id}: its spent loop was not put to the supervisor: {}", why.error);
        false
      }
    };

  if !asked {
    tell_check(db, ground.vars(), id, moved, Heard::Report, &Said::Unsaid, None).await;
    println!(
      "job {id}: stage {} failed, which the orderer takes as its check",
      standing.stage.unwrap_or_default()
    );
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }
}

// The words a check is told with: the report, and what was found where a stage that was to run on could not.
pub(crate) fn told_with(words: &str, found: &[String]) -> String {
  if found.is_empty() {
    return words.to_owned();
  }

  format!("{words}{}{}", JOB_REVIEW.run_on_heading, found.join("\n"))
}

/// The send a stage that ran on handed over, carried on in the task that heard the report it answers, so a chain
/// of stages that run on goes out send after send in one carrying task. Carrying a send ends in hearing its
/// report, which is where the next stage of such a chain is handed over: the road back is walked through a box,
/// which is what keeps each task's own size finite
/// (docs/job-review.md, 「A stage that is not examined runs on」).
pub fn carried_on<S: agent_session::Sessions + Send + Sync + 'static>(
  ground: Arc<Ground>,
  sessions: Arc<S>,
  id: i64,
  handed: Handover,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
  Box::pin(async move {
    if handed.branches {
      return job_branches::dispatch(ground, sessions, id).await;
    }

    let send = ReviewSend {
      words: handed.words,
      resume: handed.session,
      fresh: handed.fresh,
    };

    crate::control::work::carry_review_send(ground, Some(sessions), id, send).await;
  })
}

/// The review opened as a job is launched: its stages read from the item's work order and kept on the job, the
/// first stage's task made current, the `opened` entry written, and the words the first prompt closes with. A
/// review already opened, by the launch of a process before this one, is opened no second time: the words are
/// those of the stages it kept. An error where the job's row or its work order cannot be read.
pub async fn opened(ground: &Ground, id: i64) -> Result<String, String> {
  let standing = standing(&ground.db, id).await.map_err(|why| why.error)?;

  if standing.stage.is_some() || standing.step.is_some() {
    let examiner = standing
      .stage
      .and_then(|stage| worked(&standing.pipeline(), stage, standing.stages.len()))
      .map(|step| step.examiner);

    return opening(ground, id, &standing, examiner).await;
  }

  // A permission the item still holds is no permission of this review: the job that held it ended, or was
  // stopped, before it merged, and only this review's own close permits a commit now.
  crate::job_end::permission_withdrawn(ground.vars(), id, standing.item, "as its review opened").await;

  // A job resumed opens where the job it took up stood, with the plan, the parts, the finding and the live checks
  // that job kept; a job that took none up opens on the first stage of the fixed plan, and one whose job cannot be
  // read is an error.
  let stopped = match standing.resumed_from {
    Some(from) => stopped_review(&ground.db, from).await?,
    None => None,
  };
  let kept_before = stopped.as_ref().and_then(|stopped| stopped.nodes.as_ref());
  let pipeline = pipeline_graph::of(kept_before.or(standing.nodes.as_ref()));
  let (stages, seed, parts, finding, live_checks, looped) = match stopped {
    Some(stopped) => (
      stopped.stages,
      stopped.stage,
      stopped.parts,
      stopped.finding,
      stopped.live_checks,
      stopped.nodes,
    ),
    None => (fixed_plan(&pipeline).steps, 1, None, None, None, None),
  };

  // A new job runs its pipeline's first node, and a resumed one the node at the stage it goes on from.
  let mut nodes = Progress::from_stage(&pipeline, Some(seed), stages.len());

  // The loops of the job taken up count against the same most.
  if let (Some(nodes), Some(looped)) = (&mut nodes, &looped) {
    nodes.keep_loops(looped);
  }

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $4, "review_round" = 1, "review_step" = $2,
         "review_parts" = COALESCE($5, "review_parts"), "review_finding" = COALESCE($6, "review_finding"),
         "review_live_checks" = COALESCE($7, "review_live_checks"), "review_nodes" = $8
       WHERE "id" = $3"#,
    vec![
      serde_json::to_string(&stages).unwrap_or_default().into(),
      WORK.into(),
      id.into(),
      seed.into(),
      parts.clone().into(),
      finding.clone().into(),
      live_checks.into(),
      nodes.as_ref().map(written_nodes).into(),
    ],
  )
  .await
  {
    eprintln!("job {id}: where its review stands was not written: {}", why.detail);
  }

  let standing = Standing {
    stages: stages.clone(),
    stage: Some(seed),
    nodes,
    round: 1,
    parts: parts
      .as_deref()
      .and_then(|text| serde_json::from_str(text).ok())
      .unwrap_or(standing.parts),
    finding: finding.or(standing.finding),
    ..standing
  };
  let shown = if stages.is_empty() {
    plan_of(std::slice::from_ref(&JOB_REVIEW.stage_one))
  } else {
    plan_of(&stages)
  };
  let said = match standing.resumed_from.filter(|_| seed > 1) {
    Some(from) => fill_marks(
      &JOB_REVIEW.resumed,
      &[("job", &from.to_string()), ("stage", &seed.to_string()), ("plan", &shown)],
    ),
    None => {
      fill_marks(&JOB_REVIEW.opened, &[("stages", &stages.len().max(1).to_string()), ("plan", &shown)])
    }
  };

  entry(ground.vars(), id, &standing, "opened", &said, &JOB_REVIEW.actor, json!({})).await;

  if stages.len() > 1 {
    task_moved(ground.vars(), standing.item, seed, "current").await;
  }

  let examiner = worked(&pipeline, seed, stages.len()).map(|step| step.examiner);

  opening(ground, id, &standing, examiner).await
}

/// What the review of a job resumed from kept: the plan it ran, the stage it goes on from, the parts and the
/// finding the investigation left, the checks owed once the change is live, as the row writes them, and its nodes,
/// whose counts of loops go on.
struct Stopped {
  stages: Vec<String>,
  stage: i64,
  parts: Option<String>,
  finding: Option<String>,
  live_checks: Option<String>,
  nodes: Option<Progress>,
}

// The review a job resumed from kept, where it stood past its first stage; none where it did not. A job past its
// verification keeps no stage and goes on from the last one. A row that cannot be read is an error naming the job.
async fn stopped_review(db: &DatabaseConnection, id: i64) -> Result<Option<Stopped>, String> {
  let fault = |why: &dyn std::fmt::Display| {
    format!("job {id}: the review it is resumed from could not be read: {why}")
  };
  let Some(row) = one(
    db,
    r#"SELECT "review_stages", "review_stage", "review_parts", "review_finding", "review_live_checks",
         "review_nodes"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .map_err(|why| fault(&why))?
  else {
    return Err(format!("job {id}: the review it is resumed from stands in no job"));
  };
  let text = |column: &str| row.try_get::<Option<String>>("", column).map_err(|why| fault(&why));
  let stages: Vec<String> =
    kept(text("review_stages")?, "review_stages").map_err(|why| format!("job {id}: {why}"))?;
  let stage = row
    .try_get::<Option<i64>>("", "review_stage")
    .map_err(|why| fault(&why))?
    .unwrap_or(stages.len() as i64);
  let nodes: Option<Progress> =
    kept(text("review_nodes")?, "review_nodes").map_err(|why| format!("job {id}: {why}"))?;
  // A job stopped within a fork goes on from the node that forked it, whose send forks it again.
  let pipeline = pipeline_graph::of(nodes.as_ref());
  let stage = pipeline_graph::fork_stage(&pipeline, stage, stages.len()).unwrap_or(stage);

  if stage <= 1 || stage > stages.len() as i64 {
    return Ok(None);
  }

  Ok(Some(Stopped {
    stages,
    stage,
    parts: text("review_parts")?,
    finding: text("review_finding")?,
    live_checks: text("review_live_checks")?,
    nodes,
  }))
}

// The words a job's first prompt closes with, from the stages its review keeps, and what its send says once the
// step it works is done: the run-on word where that step is not examined, the word that the work is done where the
// orderer examines it, and the pass word where the verifier rules on it.
async fn opening(
  ground: &Ground,
  id: i64,
  standing: &Standing,
  examiner: Option<Examiner>,
) -> Result<String, String> {
  let vars = ground.vars();
  let stage = standing.stage.unwrap_or(1);
  let head = head(vars, standing.item, Some(stage), &standing.stages).await;
  let pipeline = standing.pipeline();

  // A stage after the investigation is given what a stage handed over is: the investigation's finding to an
  // implementation, the report of the implementation it checks, the plan and the change so far to a verification,
  // under the words of a stage that goes on from where an earlier job left off (docs/job-review.md, 「A stopped job
  // resumed」).
  if stage > 1 && standing.stages.len() > 1 {
    let content = match stage_key(&pipeline, stage, standing.stages.len()) {
      Some("implementation") => {
        fill_marks(&JOB_REVIEW.stage_report, &[("report", standing.finding.as_deref().unwrap_or_default())])
      }
      _ => {
        let report =
          last_report(ground, standing.resumed_from.unwrap_or(id), standing.item, stage - 1).await?;
        let mut content = fill_marks(&JOB_REVIEW.stage_report, &[("report", &report)]);

        content.push_str(&plan_told(standing));
        content.push_str(&orderer_said(ground, standing.resumed_from.unwrap_or(id), standing.item).await?);
        content.push_str(&changed_diff(ground, standing.item, &standing.worker).await?);
        content
      }
    };
    let step = match standing.resumed_from {
      Some(from) => fill_marks(&JOB_REVIEW.resumed_stage, &[("job", &from.to_string())]),
      None => fill_marks(&JOB_REVIEW.next_stage, &[("step", step_of(standing, stage))]),
    };
    let step = asked_on(&pipeline, stage, standing.stages.len(), step);

    return Ok(under(head, format!("{content}\n\n{step}")));
  }

  // The investigation is the job's first stage, and the only one given its item's background and conversation
  // (docs/job-review.md, 「Stages」).
  let content = match stage {
    1 => first_stage_content(vars, standing.item).await?,
    _ => String::new(),
  };

  if standing.stages.len() < 2 {
    let words = match content.is_empty() {
      true => JOB_REVIEW.one_stage.clone(),
      false => format!("{content}\n\n{}", JOB_REVIEW.one_stage),
    };

    return Ok(under(head, words));
  }

  let step = fill_marks(
    &JOB_REVIEW.first_stage,
    &[("plan", &plan_of(&standing.stages)), ("step", step_of(standing, stage))],
  );
  let words = match content.is_empty() {
    true => step,
    false => format!("{content}\n\n{step}"),
  };
  let words = under(head, words);

  Ok(match examiner {
    Some(Examiner::None) => {
      // The parts are the investigation's alone, so only its send is asked to name them: a later stage that is not
      // examined works a step already written, and the route refuses a part named anywhere else
      // (docs/job-review.md, 「Parts」).
      let with_parts = match stage_key(&pipeline, stage, standing.stages.len()) {
        Some("investigation") => format!(
          "{words}{}",
          fill_marks(&JOB_REVIEW.part_ask, &[("parts_most", &JOB_REVIEW.parts_most.to_string())])
        ),
        _ => words,
      };

      format!("{with_parts}{}", JOB_REVIEW.run_on_ask)
    }
    Some(Examiner::Verifier) => format!("{words}{}", JOB_REVIEW.verifier_ask),
    _ => format!("{words}{}", JOB_REVIEW.done_ask),
  })
}

// The last report the job's review recorded under `stage`, read from the job service; empty where none is kept or the
// deployment names no job service, an error where the record cannot be read.
pub(crate) async fn last_report(ground: &Ground, id: i64, item: i64, stage: i64) -> Result<String, String> {
  let Some(service) = service_of(ground.vars()) else {
    return Ok(String::new());
  };
  let page = service
    .call(
      reqwest::Method::GET,
      &format!("/items/{item}/reviews?ref={}&limit=500", reference(id)),
      None,
    )
    .await
    .map_err(|why| format!("item {item}: the reports its job's review kept could not be read: {why}"))?;

  Ok(
    page["items"]
      .as_array()
      .and_then(|entries| {
        entries
          .iter()
          .rfind(|entry| entry["kind"] == "report" && entry["stage"].as_i64() == Some(stage))
          .and_then(|entry| entry["body"].as_str().map(str::to_owned))
      })
      .unwrap_or_default(),
  )
}

// What stands around the work and the words it was asked in, read from the item's record: the investigation's own
// content, said under its own headings and nowhere else (docs/job-review.md, 「Stages」). A record that cannot be
// read is an error naming the item; one carrying neither, or a deployment naming no job service, says nothing.
async fn first_stage_content(vars: &BTreeMap<String, String>, item: i64) -> Result<String, String> {
  let Some(service) = service_of(vars) else {
    return Ok(String::new());
  };
  let body = service
    .call(reqwest::Method::GET, &format!("/items/{item}"), None)
    .await
    .map_err(|why| format!("item {item}: its record could not be read for the investigation: {why}"))?;
  let texts = &policy::job_prompt::JOB_PROMPT.texts;
  let mut said = Vec::new();

  if let Some(background) = agency_server::item_words::background(&body) {
    said.push(format!("{}\n\n{background}", texts.background));
  }

  // What the supervisor found before filing the work is where the investigation starts (docs/job-review.md,
  // 「Stages」).
  if let Some(found) = agency_server::item_words::found(&body) {
    said.push(format!("{}\n\n{found}", texts.found));
  }

  let pieces = agency_server::item_words::conversation(&body);

  if !pieces.is_empty() {
    let lines = pieces
      .iter()
      .map(|&(speaker, text)| fill_marks(&texts.conversation_line, &[("speaker", speaker), ("text", text)]))
      .collect::<Vec<_>>()
      .join("\n");

    said.push(format!("{}\n\n{lines}", texts.conversation));
  }

  Ok(said.join("\n\n"))
}

// The words a stage handed over opens its new session on: the job's own prompt, the head naming where the work
// stands, the content that stage is given of the stage before it, and the step it works
// (docs/job-review.md, 「The sends the review asks for」).
pub(crate) async fn stage_words(ground: &Ground, standing: &Standing, stage: i64, content: &str) -> String {
  let head = head(ground.vars(), standing.item, Some(stage), &standing.stages).await;
  let step = fill_marks(&JOB_REVIEW.next_stage, &[("step", step_of(standing, stage))]);
  let step = asked_on(&standing.pipeline(), stage, standing.stages.len(), step);
  let body = match content.trim().is_empty() {
    true => step,
    false => format!("{content}\n\n{step}"),
  };
  let said = under(head, body);

  match standing.prompt.as_deref().map(str::trim).filter(|base| !base.is_empty()) {
    Some(base) => format!("{base}\n\n{said}"),
    None => said,
  }
}

// What a stage handed over is given of the work before it: an implementation the investigation's report, and a
// verification the report of the implementation it checks together with the change so far
// (docs/job-review.md, 「The sends the review asks for」). Where the stage before the one handed over is the
// investigation, its report is kept as the finding, since every part's implementation is handed it.
pub(crate) async fn handover_content(
  ground: &Ground,
  id: i64,
  standing: &mut Standing,
  next: i64,
  count: usize,
  report: &str,
) -> Result<String, String> {
  let pipeline = standing.pipeline();

  Ok(match stage_key(&pipeline, next, count) {
    Some("implementation") => {
      if stage_key(&pipeline, next - 1, count) == Some("investigation") {
        standing.finding = Some(report.to_owned());
      }

      let finding = standing.finding.clone().unwrap_or_default();

      fill_marks(&JOB_REVIEW.stage_report, &[("report", &finding)])
    }
    Some("verification") => {
      let mut content = fill_marks(&JOB_REVIEW.stage_report, &[("report", report)]);

      content.push_str(&plan_told(standing));
      content.push_str(&orderer_said(ground, id, standing.item).await?);

      let diff = changed_diff(ground, standing.item, &standing.worker).await?;

      if !diff.is_empty() {
        content.push_str(&diff);
      }

      content
    }
    _ => fill_marks(&JOB_REVIEW.stage_report, &[("report", report)]),
  })
}

// The diff of the job's branch against its main: what the verification stage is given of the change the stages
// before it built (docs/job-review.md, 「The sends the review asks for」). Up to the policy's bound the diffs stand
// in the instruction, one section per repository; past it each repository's whole diff is a file in the item's
// scratch of `worker`, and the instruction names the files. A reading that cannot be made, or files that cannot be
// written, is an error naming the item.
async fn changed_diff(ground: &Ground, item: i64, worker: &str) -> Result<String, String> {
  let changes: Vec<_> = agency_server::places::workspace::changes(ground, item)
    .await
    .map_err(|why| format!("item {item}: the change its job's branches hold could not be read: {why}"))?
    .into_iter()
    .filter(|change| !change.diff.trim().is_empty())
    .collect();
  let size: usize = changes.iter().map(|change| change.diff.len()).sum();

  if size <= JOB_REVIEW.stage_diff_most {
    return Ok(
      changes
        .iter()
        .map(|change| {
          fill_marks(
            &JOB_REVIEW.stage_diff,
            &[("repository", change.repository.as_str()), ("diff", change.diff.as_str())],
          )
        })
        .collect::<Vec<_>>()
        .join("\n"),
    );
  }

  let folder = agency_server::places::dev::item_scratches(ground, worker)
    .join(item.to_string())
    .join("change");
  let fault = |why: std::io::Error| {
    format!("item {item}: the change could not be written as files in {}: {why}", folder.display())
  };

  match tokio::fs::remove_dir_all(&folder).await {
    Err(why) if why.kind() != std::io::ErrorKind::NotFound => return Err(fault(why)),
    _ => {}
  }

  tokio::fs::create_dir_all(&folder).await.map_err(fault)?;

  let mut files = Vec::new();

  for change in &changes {
    let path = folder.join(format!("{}.diff", change.repository));

    tokio::fs::write(&path, format!("{}\n", change.diff)).await.map_err(fault)?;
    files.push(fill_marks(
      &JOB_REVIEW.stage_diff_file,
      &[
        ("repository", change.repository.as_str()),
        ("path", &path.to_string_lossy()),
        ("lines", &(change.diff.lines().count()).to_string()),
        ("bytes", &(change.diff.len() + 1).to_string()),
        ("checkout", change.checkout.as_deref().unwrap_or("none")),
      ],
    ));
  }

  Ok(fill_marks(&JOB_REVIEW.stage_diff_files, &[("files", &files.join("\n"))]))
}

/// The role the plan's first stage runs as; the role a job runs as where the plan names no stage
/// (docs/job-review.md, 「Stages」).
pub fn first_stage_role(pipeline: &Pipeline) -> String {
  pipeline_graph::seat_node_at(pipeline, 1, 1)
    .map(|node| node.agent.clone())
    .unwrap_or_else(|| agency_server::agent_roles::job_role().to_owned())
}

/// The plan every job runs in: its steps in order, the stage that first works on the live system, and whether it has
/// finished (docs/job-review.md, 「Stages」).
struct Plan {
  steps: Vec<String>,
  live: Option<i64>,
  finished: bool,
}

// The plan every job runs in before its investigation names parts: the investigation, implementation and
// verification, each with whether its report is examined. No item carries steps of its own, so nothing is read for
// it.
fn fixed_plan(pipeline: &Pipeline) -> Plan {
  planned(pipeline, &[])
}

// The plan a job runs in as the parts its investigation named leave it (docs/job-review.md, 「Parts」): the
// investigation, then one implementation for each part in the order they were named, so a coder is handed a part
// of the work at a time, and one verification of the whole work after the last; the fixed plan where fewer than
// two parts were named, since one part is the work as one line.
fn plan_of_job(standing: &Standing) -> Plan {
  planned(&standing.pipeline(), &standing.parts)
}

fn planned(pipeline: &Pipeline, parts: &[String]) -> Plan {
  Plan {
    steps: pipeline_graph::steps(pipeline, parts),
    live: None,
    finished: false,
  }
}

/// The session a job's send answered on, kept so the review's next send continues it.
pub async fn session_left(db: &DatabaseConnection, id: i64, taken: &Road, end: &agent_session::SendEnd) {
  let Some(session) = end.reply.as_ref().and_then(|reply| reply.session_id.clone()) else {
    return;
  };
  let resumed = Resumed {
    provider: taken.provider.clone(),
    account: end
      .reply
      .as_ref()
      .and_then(|reply| reply.account.clone())
      .or_else(|| taken.account.clone()),
    model: taken.model.clone(),
    session,
    effort: end.went_out.as_ref().and_then(|went| went.effort.clone()),
    prefix: end.prefix.clone(),
  };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(&resumed).unwrap_or_default().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the session its send answered on was not kept: {}", why.detail);
  }
}

/// The session the job's review holds to continue, as its row keeps it; none where it holds none or it cannot be
/// read.
async fn held_session(db: &DatabaseConnection, id: i64) -> Option<Resumed> {
  one(db, r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "review_session").ok().flatten())
    .and_then(|text| serde_json::from_str::<Resumed>(&text).ok())
}

/// The session a job's send picked up across agency's restart worked in, kept for the review's next send exactly
/// as `session_left` keeps the one an end read here names (docs/sessions.md, 「A restart hands the session
/// over」; docs/job-review.md, 「The sends the review asks for」). `worked` is what the send's own record says:
/// the session its program worked in, on the road and at the effort that program ran at. The account and the
/// command key of the session the row holds carry over, since no record of a program states either and the send
/// went out on that road; where the row holds no session, `worked` answers the road whole. The name it gives
/// stands in the row in place of any earlier one, and every end of a picked-up send keeps it, answered or failed,
/// so the next send goes on in the conversation that send carried.
pub async fn session_picked_up(db: &DatabaseConnection, id: i64, worked: &Resumed) {
  if worked.session.is_empty() {
    return;
  }

  let said = |read: &str, held: String| if read.is_empty() { held } else { read.to_owned() };
  let resumed = match held_session(db, id).await {
    Some(held) => Resumed {
      provider: said(&worked.provider, held.provider),
      account: worked.account.clone().or(held.account),
      model: said(&worked.model, held.model),
      session: worked.session.clone(),
      effort: worked.effort.clone().or(held.effort),
      prefix: worked.prefix.clone().or(held.prefix),
    },
    None => worked.clone(),
  };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(&resumed).unwrap_or_default().into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the session its picked-up send worked in was not kept: {}", why.detail);
  }
}

/// A job whose send's program did not outlive agency's restart made ready to go out again in a new program
/// (docs/sessions.md, 「A restart hands the session over」): the session it resumes is the one that program was
/// working in, `written`, on the road, account and prefix of the session its last answered send left where it
/// holds one, which is the session the program resumed, else on `written`'s own; and the words of its send carry
/// `ahead` before them, once however many restarts it is resumed across.The job, keeping a session to continue, is launched again as a send its review asks for.
pub async fn keep_resumption(db: &DatabaseConnection, id: i64, written: &Resumed, ahead: &str) {
  let resumed = match held_session(db, id).await {
    Some(held) => Resumed {
      session: written.session.clone(),
      ..held
    },
    None => written.clone(),
  };

  if let Err(why) = run(
    db,
    r#"UPDATE "jobs" SET "review_session" = $1,
         "owed_words" = CASE WHEN starts_with("owed_words", $2) THEN "owed_words"
                             ELSE $2 || E'\n\n' || "owed_words" END
       WHERE "id" = $3 AND "owed_words" IS NOT NULL"#,
    vec![serde_json::to_string(&resumed).unwrap_or_default().into(), ahead.into(), id.into()],
  )
  .await
  {
    eprintln!("job {id}: the session its program left was not kept to resume: {}", why.detail);
  }
}

/// The prompt a send of the review goes out with where the job's session cannot be continued: the job's own
/// prompt, the stage's review so far read from the job service, and the send's words. Entries of the stages before
/// are left out, so a stage is given nothing of the work before it but what its own send carries
/// (docs/job-review.md, 「The sends the review asks for」).
pub async fn carried(ground: &Ground, member: &Value, prompt: &str, words: &str) -> String {
  let id = member["id"].as_i64().unwrap_or_default();
  let item = member["itemId"].as_i64().unwrap_or_default();
  let stage = member["review"]["stage"].as_i64();
  let record = match service_of(ground.vars()) {
    Some(service) => service
      .call(
        reqwest::Method::GET,
        &format!("/items/{item}/reviews?ref={}&limit=500", reference(id)),
        None,
      )
      .await
      .map(|page| {
        page["items"]
          .as_array()
          .into_iter()
          .flatten()
          .filter(|entry| entry["stage"].as_i64() == stage)
          .map(|entry| {
            format!(
              "### {} (round {}, by {})\n\n{}",
              entry["kind"].as_str().unwrap_or_default(),
              entry["round"],
              entry["actorName"].as_str().unwrap_or_default(),
              entry["body"].as_str().unwrap_or_default()
            )
          })
          .collect::<Vec<_>>()
          .join("\n\n")
      })
      .unwrap_or_default(),
    None => String::new(),
  };

  format!(
    "{}\n\n{words}",
    fill_marks(&JOB_REVIEW.carried, &[("prompt", prompt), ("record", &record)])
  )
}

// The orderer of the job's item, as every notice of the job finds it.
async fn orderer_of(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
) -> Option<(Value, agency_server::queue::orderer::Orderer)> {
  let (member, _) = job(db, id).await.ok()?;
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;

  Some((member, orderer))
}

/// The prefix of the key a job's check is owed under, its item's number after it.
pub const CHECK_OWED: &str = "job-review:";

/// What the words a check is told with are: the report, the worker's answer to the orderer's question, or the
/// owner's word (docs/job-review.md, 「The checks」).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Heard {
  Report,
  Answer,
  Ruling,
}

impl Heard {
  // What the review line says of the words under review where they are not the report.
  fn note(self) -> &'static str {
    match self {
      Self::Report => "",
      Self::Answer => &JOB_REVIEW.review_note_answer,
      Self::Ruling => &JOB_REVIEW.review_note_ruling,
    }
  }
}

/// What a due check is told of, kept on the job as the check comes due, so the sender owes the check where a stop
/// cut its row off (docs/job-review.md, 「The checks」).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Told {
  heard: Heard,
  /// When the check came due, in epoch milliseconds.
  at: i64,
  /// What the send that brought the words made of the word that its work is done: unsaid for the owner's word.
  #[serde(default)]
  said: Said,
}

impl Told {
  fn now(heard: Heard, said: Said) -> String {
    let told = Self {
      heard,
      at: agency_server::now_ms(),
      said,
    };

    serde_json::to_string(&told).unwrap_or_default()
  }
}

/// The settings row a job's word that the step its send works is done stands under, from `bmo job done` until the
/// send's end takes it (docs/job-review.md, 「The worker's word that the work is done」); the word of the branch at
/// `node` stands under a row of its own.
pub fn said_done_key(job: i64, node: Option<&str>) -> String {
  match node {
    Some(node) => format!("job_done:{job}:{node}"),
    None => format!("job_done:{job}"),
  }
}

/// Lets go every word of a job that its work is done: the job's own and each branch's.
pub async fn forget_said(db: &DatabaseConnection, id: i64) -> Result<(), Refusal> {
  let own = said_done_key(id, None);

  for node in agency_server::queue::settings::named(db, &format!("{own}:")).await? {
    agency_server::queue::settings::forget(db, &said_done_key(id, Some(&node))).await?;
  }

  agency_server::queue::settings::forget(db, &own).await
}

// A job's word that the step its send works is done, as `bmo job done` said it: where each checkout the job holds
// stood, and the checks owed once the change is live.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SaidDone {
  heads: BTreeMap<String, String>,
  #[serde(default)]
  live_checks: Vec<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  blocked: Option<String>,
}

/// What a send's end made of the word that its work is done (docs/job-review.md, 「The worker's word that the work
/// is done」): never said, said and then left behind by a checkout that moved, or standing with the checks owed once
/// the change is live that it named.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Said {
  #[default]
  Unsaid,
  Moved,
  Stands {
    live_checks: Vec<String>,
  },
  /// A verification's word that no change to the code makes the work pass, and what stands in its way.
  Blocked {
    why: String,
  },
}

/// The word that the step the job's send works is done, said with `bmo job done` (docs/job-review.md, 「The
/// worker's word that the work is done」): refused while a checkout the job holds keeps files no commit took, else
/// kept with where each checkout stands and the checks owed once the change is live, for the send's end to take.
/// The word of a branch's send names its `node` and is kept apart. Answers where each checkout stands.
pub async fn say_done(
  ground: &Ground,
  id: i64,
  node: Option<&str>,
  live_checks: Vec<String>,
  parts: Vec<String>,
  blocked: Option<String>,
) -> Result<BTreeMap<String, String>, Refused> {
  let standing = standing(&ground.db, id).await?;

  let pipeline = standing.pipeline();
  let under_way =
    node.or_else(|| stage_key(&pipeline, standing.stage.unwrap_or_default(), standing.stages.len()));

  // Only the verification rules on the work, so only it says the work cannot pass whatever its code does.
  if blocked.is_some() && under_way != Some("verification") {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-verification",
      format!(
        "job {id} is not at its verification, so it does not rule that its work cannot pass: put what stands in \
         the work's way to your supervisor with `bmo job ask`, or say the word without --blocked"
      ),
    ));
  }

  // Only the investigation divides the work: the parts are what its report hands every implementation after it.
  let start = pipeline_graph::start(&pipeline).map(|node| node.key.as_str());

  if !parts.is_empty() && under_way != start {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-investigation",
      format!(
        "job {id} is not at its investigation, so only the investigation divides the work: say the word without \
         --part"
      ),
    ));
  }

  // The checks owed once the change is live were named as the work ended, so the close names them no second time.
  if standing.step.as_deref() == Some(CLOSE) && !live_checks.is_empty() {
    return Err(refused(
      StatusCode::UNPROCESSABLE_ENTITY,
      "close-names-no-check",
      "the close's send names no check owed once the change is live: those were named as the work ended, so say it \
       again without --live-check"
        .to_owned(),
    ));
  }

  let found = uncommitted(&held_checkouts(&ground.db, id, standing.assignment).await).await;

  if !found.is_empty() {
    return Err(refused(
      StatusCode::CONFLICT,
      "uncommitted",
      format!(
        "files stand outside a commit, so the work is not said to be done; commit them, or take out what does not \
         belong to the work, and say it again:\n{}",
        found.join("\n")
      ),
    ));
  }

  // The parts the investigation named stand on the job before the word does, so the send's end reads both
  // (docs/job-review.md, 「Parts」). A word said again without them keeps the ones it named before.
  if !parts.is_empty() {
    let kept = serde_json::to_string(&parts).map_err(Refused::failed)?;

    run(
      &ground.db,
      r#"UPDATE "jobs" SET "review_parts" = $1 WHERE "id" = $2"#,
      vec![kept.into(), id.into()],
    )
    .await
    .map_err(|why| Refused::failed(why.detail))?;
  }

  let heads = held_heads(&ground.db, id, &standing).await;
  let said = SaidDone {
    heads: heads.clone(),
    live_checks,
    blocked,
  };
  let kept = serde_json::to_string(&said).map_err(Refused::failed)?;

  agency_server::queue::settings::set(&ground.db, &said_done_key(id, node), &kept)
    .await
    .map_err(|why| Refused::failed(why.detail))?;

  Ok(heads)
}

/// The words the close's send goes out with: the close the review permitted, `permitted`, and how the send says
/// that it merged, naming no check (docs/job-review.md, 「The worker's word that the work is done」).
pub fn close_words(permitted: &str) -> String {
  format!(
    "{}{}",
    fill_marks(&JOB_REVIEW.close_ask, &[("permitted", permitted)]),
    JOB_REVIEW.close_done_ask
  )
}

// What the send that just ended made of the word that its work is done, the word taken so that no later send reads
// it: it stands where every checkout the job holds stands where it stood as the word was said.
pub(crate) async fn heard_said(
  db: &DatabaseConnection,
  id: i64,
  standing: &Standing,
  node: Option<&str>,
) -> Said {
  let kept = match agency_server::queue::settings::take(db, &said_done_key(id, node)).await {
    Ok(Some(kept)) => kept,
    Ok(None) => return Said::Unsaid,
    Err(why) => {
      eprintln!("job {id}: its word that the work is done was not read: {}", why.detail);

      return Said::Unsaid;
    }
  };
  let Ok(said) = serde_json::from_str::<SaidDone>(&kept) else {
    return Said::Unsaid;
  };

  if held_heads(db, id, standing).await != said.heads {
    return Said::Moved;
  }

  if let Some(why) = said.blocked {
    return Said::Blocked { why };
  }

  Said::Stands {
    live_checks: said.live_checks,
  }
}

// The checks owed once the change is live that the words running stages on named: each stage's latest whole word
// stands, told in the order the stages ran, and a check two stages named is told once.
fn kept_checks(kept: &BTreeMap<i64, Vec<String>>) -> Vec<String> {
  let mut all: Vec<String> = Vec::new();

  for checks in kept.values() {
    for check in checks {
      if !all.contains(check) {
        all.push(check.clone());
      }
    }
  }

  all
}

// The checks owed once the change is live that the send's word named.
fn named_checks(said: &Said) -> &[String] {
  match said {
    Said::Stands { live_checks } => live_checks,
    _ => &[],
  }
}

// The words written into the job's record, and the checks owed once the change is live under them where any were
// named, so that whoever reads the report there reads those too.
fn with_live_checks(words: String, checks: &[String]) -> String {
  if checks.is_empty() {
    return words;
  }
  let checks = checks.iter().map(|check| format!("- {check}")).collect::<Vec<_>>().join("\n");

  format!("{words}{}", fill_marks(&JOB_REVIEW.live_checks_told, &[("checks", &checks)]))
}

/// The key a report entry's commit for one repository stands under. An entry's labels are the job service's
/// metadata of strings, which refuses any other value, so what the review holds per repository takes a key of its
/// own rather than a structure (docs/job-review.md, 「The record」).
const HEAD_LABEL: &str = "head.";

fn head_key(repository: &str) -> String {
  format!("{HEAD_LABEL}{repository}")
}

/// Writes where each checkout stood as one string label per repository.
fn tell_heads(labels: &mut Value, heads: BTreeMap<String, String>) {
  let held = labels.as_object_mut().expect("the review writes its labels as an object");

  for (repository, head) in heads {
    held.insert(head_key(&repository), Value::String(head));
  }
}

// What a stage that ran on whole is entered with: the mark, and where each checkout stood.
async fn ran_on_labels(db: &DatabaseConnection, id: i64, standing: &Standing) -> Value {
  let mut labels = json!({ "ran_on": "whole" });
  let heads = held_heads(db, id, standing).await;

  tell_heads(&mut labels, heads);

  labels
}

// Where each checkout the job holds stood as the report was written: the commit the next step's commits are told
// from, and what its own report stands on.
async fn held_heads(db: &DatabaseConnection, id: i64, standing: &Standing) -> BTreeMap<String, String> {
  let mut heads = BTreeMap::new();

  for (repository, checkout) in held_checkouts(db, id, standing.assignment).await {
    if let Ok(head) = read_head(&checkout).await {
      heads.insert(repository, head);
    }
  }

  heads
}

// The check due now owed to the orderer as one line naming the check: a standing notice, told again until the
// orderer moves (docs/job-review.md, 「The checks」). The words it examines are read by the orderer from the job's
// record; the line says what they are where they are not the report, and the checks the send's word named owed once
// the change is live; `handed` is why agency hands them over where the orderer does not examine the work.
async fn tell_check(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  id: i64,
  standing: &Standing,
  heard: Heard,
  said: &Said,
  handed: Option<String>,
) {
  if Receiver::of(vars).is_none() {
    eprintln!("job {id}: its review was not told: no receiver is named");
    return;
  }
  let Some((_, orderer)) = orderer_of(db, vars, id).await else {
    return;
  };
  let check = standing.check.clone().unwrap_or_default();
  let order = fill_marks(
    &JOB_REVIEW.review_order,
    &[
      ("item", &standing.item.to_string()),
      ("job", &id.to_string()),
      ("stage", &stage_mark(standing.stage, &standing.stages)),
      ("round", &standing.round.to_string()),
      ("check", &check),
      ("note", &handed.unwrap_or_else(|| format!("{}{}", heard.note(), live_note(said)))),
    ],
  );
  let body = instruction(
    "job-review",
    standing.item,
    &orderer,
    format!("The job of Job#{} awaits its review's check {check}", standing.item),
    order,
  );

  if let Err(why) = outbox::owe(db, vars, Notice::instruction(body, Keep::Standing)).await {
    eprintln!("job {id}: its review's check was not owed: {why}");
  }
}

// The checks a send's word named owed once the change is live, as the review line says them; nothing where it named
// none.
fn live_note(said: &Said) -> String {
  match said {
    Said::Stands { live_checks } if !live_checks.is_empty() => {
      fill_marks(&JOB_REVIEW.self_handed_live, &[("checks", &live_checks.join("; "))])
    }
    _ => String::new(),
  }
}

// Where the work stands in the plan as the review line marks it: `2/4`, `1/1` for a job of one stage, `final`
// after the last.
fn stage_mark(stage: Option<i64>, stages: &[String]) -> String {
  match (stages.len(), stage) {
    (0 | 1, _) => JOB_REVIEW.stage_mark_one.clone(),
    (count, Some(stage)) => {
      fill_marks(&JOB_REVIEW.stage_mark, &[("stage", &stage.to_string()), ("stages", &count.to_string())])
    }
    (_, None) => JOB_REVIEW.stage_mark_final.clone(),
  }
}

/// The checks owed to an orderer let go where no job of their item stands under review with a check due, no send
/// going out and no owner's question out, however the job came to move on: what the sender's clock runs before
/// it sends, so no check is told again once it is no longer due.
pub async fn checks_owed(db: &DatabaseConnection, vars: &BTreeMap<String, String>) -> Result<(), String> {
  let owed = outbox::owed(db, CHECK_OWED).await?;

  if owed.is_empty() {
    return Ok(());
  }

  let due: std::collections::BTreeSet<String> = store::all(
    db,
    r#"SELECT DISTINCT "item_id" FROM "jobs" WHERE "state" = 'reviewing' AND "review_check" IS NOT NULL
         AND "review_step" IS NULL AND "review_question" IS NULL"#,
    vec![],
  )
  .await
  .map_err(|why| why.detail)?
  .iter()
  .filter_map(|row| row.try_get::<i64>("", "item_id").ok())
  .map(|item| item.to_string())
  .collect();

  for (item, row) in owed.iter().filter(|(item, _)| !due.contains(*item)) {
    outbox::let_go_as_read(db, vars, &format!("{CHECK_OWED}{item}"), row).await?;
    println!("job review: the check owed for item #{item} let go, no longer due");
  }

  Ok(())
}

/// The checks due that no row is owed for, owed: each job standing under review with a check due, no send going
/// out and no owner's question out, whose check came due at least `owe_grace_seconds` ago and whose item has no
/// check owed — a stop of agency's cut its row off, or the store refused it. Answers how many were owed.
pub async fn unowed_checks(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
) -> Result<usize, String> {
  if Receiver::of(vars).is_none() || !orderer_examines(db).await {
    return Ok(0);
  }

  let grace = agency_server::notice_settings::NOTICE_OWE_GRACE_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    &format!(
      r#"SELECT "id", "review_told" FROM "jobs" WHERE "state" = 'reviewing' AND "review_check" IS NOT NULL
           AND "review_step" IS NULL AND "review_question" IS NULL AND "review_told" IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM "notices" WHERE "route" <> 'withdrawal'
             AND "key" = '{CHECK_OWED}' || "jobs"."item_id"::text)
         ORDER BY "id""#
    ),
    vec![],
  )
  .await
  .map_err(|why| why.detail)?;
  let before = agency_server::now_ms() - grace;
  let mut owed = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let told: String = row.try_get("", "review_told").map_err(|why| why.to_string())?;
    let Ok(told) = serde_json::from_str::<Told>(&told) else {
      eprintln!("job {id}: the words its check is told with were not read");
      continue;
    };

    if told.at > before {
      continue;
    }

    let standing = standing(db, id).await.map_err(|why| why.error)?;

    tell_check(db, vars, id, &standing, told.heard, &told.said, None).await;
    println!(
      "job {id}: its review's check {} owed, no row standing for it",
      standing.check.unwrap_or_default()
    );
    owed += 1;
  }

  Ok(owed)
}

// The check owed for a job's item as it stood before its orderer's move.
async fn check_owed(db: &DatabaseConnection, item: i64) -> Option<outbox::Owed> {
  outbox::owed(db, &format!("{CHECK_OWED}{item}")).await.ok()?.remove("")
}

// The check owed for a job's item let go once its orderer's move is made, as it stood before the move: a move that
// owed a check afresh leaves that one standing.
async fn check_moved(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  item: i64,
  owed: Option<outbox::Owed>,
) {
  let Some(owed) = owed else { return };

  if let Err(why) = outbox::let_go_as_read(db, vars, &format!("{CHECK_OWED}{item}"), &owed).await {
    eprintln!("job review: the check owed for item #{item} was not let go: {why}");
  }
}

/// A job's answered send written into its review (docs/job-review.md, 「The checks」): the report or the answer
/// written as its entry, the job standing `reviewing` with what the send spent added, its slot given back, and its
/// orderer told the check due now.
pub async fn reported(
  ground: &Ground,
  id: i64,
  words: &str,
  spent: Option<Spent>,
  carries: bool,
) -> Option<Handover> {
  let db = &ground.db;
  let Ok(mut standing) = standing(db, id).await else {
    return None;
  };
  let said = heard_said(db, id, &standing, None).await;
  let asked = standing.step.as_deref() == Some(QUESTION);
  let heard = if asked { Heard::Answer } else { Heard::Report };
  // Where the report ends at a review node: the stage that ended, whose entry the report is written under, and the
  // review stage the row moves to.
  let mut review: Option<Standing> = None;

  if !asked {
    // A stage whose work is not examined runs on where its send ended whole over work that stands where the step
    // belongs: its report is written, its task done and the next stage handed over, with no check owed and nobody
    // told. Where it cannot, what was found is told of it with its report
    // (docs/job-review.md, 「A stage that is not examined runs on」).
    match runs_on(ground, id, &standing, &said, carries).await {
      // An examined report is told with the files its checkouts hold outside any commit, which its pass would
      // send back (docs/job-review.md, 「The close's send」).
      Ran::Examined => {
        standing.found = uncommitted(&held_checkouts(db, id, standing.assignment).await).await;
      }
      Ran::Short(why) => standing.found = why,
      // A review node stands behind the stage: its report is the one the supervisor examines there, the check due
      // on the stage of that node (docs/job-review.md, 「Stages」).
      Ran::Review {
        next,
        stages,
        nodes,
        found,
      } => {
        let left = standing.clone();

        standing.found = found;
        standing.stage = Some(next);
        standing.round = 1;
        standing.stages = stages;
        standing.nodes = Some(nodes);
        review = Some(left);
      }
      // The verifier ruled: a pass hands the close over, and a fail sends the implementation the work again
      // (docs/job-review.md, 「Stages」).
      Ran::Verdict { pass: true, .. } => {
        return verifier_passed(ground, id, &standing, words, spent).await;
      }
      Ran::Verdict {
        pass: false,
        found,
        blocked,
      } => {
        standing.found = found;

        return verifier_failed(ground, id, &standing, words, spent, blocked).await;
      }
      Ran::Fork { stages, nodes } => {
        return forked(ground, id, standing, words, spent, (stages, nodes), &said).await;
      }
      Ran::On {
        next,
        stages,
        nodes,
      } => {
        let left = standing.stage.unwrap_or_default();

        match job_branches::content_on(ground, id, &mut standing, left, next, stages.len(), words).await {
          // What the next stage is to be given could not be read: the report is examined as an examined stage's
          // would, and the orderer is told.
          Err(why) => eprintln!("job {id}: its next stage was not handed over: {why}"),
          Ok(content) => match ran_out(
            ground,
            id,
            &standing,
            words,
            spent,
            next,
            &stages,
            nodes,
            &content,
            (moves::RAN_ON, "agency"),
            Some(named_checks(&said)),
          )
          .await
          {
            RanOut::Handed(handed) => {
              parts_entry(ground.vars(), id, &standing, left).await;

              return Some(handed);
            }
            // A job stopped meanwhile is examined by nobody and its report was not written: the send ends here.
            RanOut::Stopped => return None,
            // The row would not move: the report is examined as an examined stage's would, and the orderer is
            // told.
            RanOut::Unwritten => {}
          },
        }
      }
    }

    standing.check = Some(JOB_REVIEW.check.name.clone());
    standing.words = Some(told_with(words, &standing.found));
  }

  let report = if asked { standing.words.clone() } else { Some(words.to_owned()) };
  // The checks owed once the change is live ride the final report to the orderer: the close's own word names none,
  // so those the work named as its stage ran on, kept on the job, are what agency's review reads of it
  // (docs/job-review.md, 「The worker's word that the work is done」).
  let said = match (&said, standing.step.as_deref()) {
    (Said::Stands { .. }, Some(CLOSE)) => Said::Stands {
      live_checks: kept_checks(&standing.live_checks),
    },
    _ => said,
  };
  let written = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = $1,
           "review_words" = $2, "report" = $3, "review_told" = $11,
           "review_stages" = COALESCE($12, "review_stages"), "review_stage" = COALESCE($13, "review_stage"),
           "review_nodes" = COALESCE($14, "review_nodes"), "review_round" = COALESCE($15, "review_round"),
           {WAIT_BEGINS}, {SPENT_ADDED}
         WHERE "id" = $6 AND "state" IN ('starting', 'running')"#
    ),
    vec![
      standing.check.clone().into(),
      standing.words.clone().into(),
      report.into(),
      spent.as_ref().map_or(0, Spent::total).into(),
      Option::<i64>::None.into(),
      id.into(),
      spent.and_then(|spent| spent.input_tokens).into(),
      spent.and_then(|spent| spent.output_tokens).into(),
      spent.and_then(|spent| spent.cache_read_tokens).into(),
      spent.and_then(|spent| spent.cache_write_tokens).into(),
      Told::now(heard, said.clone()).into(),
      review
        .as_ref()
        .map(|_| serde_json::to_string(&standing.stages).unwrap_or_default())
        .into(),
      review.as_ref().and(standing.stage).into(),
      review.as_ref().and_then(|_| standing.kept_nodes()).into(),
      review.as_ref().map(|_| standing.round).into(),
    ],
  )
  .await;

  match written {
    Ok(0) => return None,
    Ok(_) => crate::control::work::add_job_cost(db, id, spent, None).await,
    Err(why) => {
      eprintln!("job {id}: its report was not written into its review: {}", why.detail);
      return None;
    }
  }

  println!(
    "job {id}: reviewing, {} of round {}",
    if asked { "an answer" } else { "a report" },
    standing.round
  );
  let mut labels = json!({});
  let heads = held_heads(db, id, &standing).await;

  tell_heads(&mut labels, heads);

  // What was found beside the report, and the checks owed once the change is live, are written with it, since the
  // line the orderer is told names no words.
  let written_words = if asked { words.to_owned() } else { told_with(words, &standing.found) };
  let written_words = with_live_checks(written_words, named_checks(&said));

  // The report of a stage a review node examines stands under the stage it was made at.
  let ended = review.as_ref().unwrap_or(&standing);

  entry(
    ground.vars(),
    id,
    ended,
    if asked { "answer" } else { "report" },
    &written_words,
    &standing.worker,
    labels,
  )
  .await;

  moves::moved(
    db,
    id,
    if asked { moves::ANSWER_HANDED } else { moves::HANDED },
    "agency",
    ended.stage,
    ended.round,
  )
  .await;

  // Where agency examines the work itself, no orderer is told of the check (`self_review` takes it up).
  if orderer_examines(&ground.db).await {
    tell_check(&ground.db, ground.vars(), id, &standing, heard, &said, None).await;
  }

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  None
}

// The report of a stage the pipeline forks behind written with its branches put under way, in one writing, as the
// report of a stage that ran on is.
async fn forked(
  ground: &Ground,
  id: i64,
  mut standing: Standing,
  words: &str,
  spent: Option<Spent>,
  (stages, nodes): (Vec<String>, Progress),
  said: &Said,
) -> Option<Handover> {
  let db = &ground.db;
  let left = standing.clone();
  let checks = Some(named_checks(said));

  match job_branches::fork(ground, id, &mut standing, (stages, nodes), words, spent, checks).await {
    // A job stopped while its send's end was being heard forks nothing.
    Ok(false) => return None,
    Ok(true) => {}
    Err(why) => {
      eprintln!("job {id}: its pipeline did not fork: {why}");
      return None;
    }
  }

  crate::control::work::add_job_cost(db, id, spent, None).await;
  entry(
    ground.vars(),
    id,
    &left,
    "report",
    words,
    &left.worker,
    ran_on_labels(db, id, &left).await,
  )
  .await;
  parts_entry(ground.vars(), id, &standing, left.stage.unwrap_or_default()).await;
  moves::moved(db, id, moves::RAN_ON, "agency", left.stage, left.round).await;

  if let Ok((member, _)) = job(db, id).await {
    publish(ground, "job.changed", member);
  }

  Some(Handover {
    words: String::new(),
    session: None,
    fresh: true,
    branches: true,
  })
}

// What the orderer may do with a report under review; agency's own review asks and passes with the same moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
  Ask,
  Correct,
  Reject,
  Pass,
  Escalate,
}

impl Action {
  fn read(word: &str) -> Option<Self> {
    match word {
      "ask" => Some(Self::Ask),
      "correct" => Some(Self::Correct),
      "reject" => Some(Self::Reject),
      "pass" => Some(Self::Pass),
      "escalate" => Some(Self::Escalate),
      _ => None,
    }
  }
}

fn refused(status: StatusCode, code: &str, sentence: String) -> Refused {
  Refused::new(status, sentence).with_code(code)
}

/// A job's report examined by its orderer (docs/job-review.md, 「What the orderer may do」).
pub struct ReviewJob;

impl Route for ReviewJob {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/job-reviews";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let bad = |why: String| refused(StatusCode::BAD_REQUEST, "bad-request", why);
    let ask: JobReviewAsk =
      serde_json::from_value(call.body().await?).map_err(|why| bad(format!("a job's review: {why}")))?;
    let Some(action) = Action::read(ask.action.trim()) else {
      return Err(bad(format!(
        "a job's review takes ask, correct, reject, pass or escalate, not {}",
        ask.action
      )));
    };
    let text = ask.text.as_deref().map(str::trim).unwrap_or_default().to_owned();

    if action != Action::Pass && text.is_empty() {
      return Err(bad(format!("a job's review: {} names its words in text", ask.action.trim())));
    }

    // A report written again belongs to the pass that ends the examination of it: nothing else carries a verdict
    // that lets the work's own words stand as they were (docs/job-review.md, 「The checks」).
    let corrected = ask.report.as_deref().map(str::trim).unwrap_or_default().to_owned();

    if !corrected.is_empty() && action != Action::Pass {
      return Err(bad(format!(
        "a job's review: only `pass` carries a `report` written again; {} names its verdict in text",
        ask.action.trim()
      )));
    }

    let ground = call.shared_ground();
    let sessions = sessions::of_call(&call);
    let id = ask.job_id;
    let standing = acted(
      ground,
      sessions,
      &ask.agent_name,
      id,
      action,
      Handed {
        text: &text,
        corrected: &corrected,
      },
    )
    .await?;

    Ok(answer(StatusCode::OK, json!(answered(id, &standing))))
  }
}

/// The owner's own pass of a job under review, from the console's merge button (docs/job-review.md, 「The owner's
/// pass」): the pass the orderer would make, carried in the owner's name with no send of his to carry it, so a pass
/// at the last stage hands the job its close.
pub struct OwnerPass;

impl Route for OwnerPass {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/jobs/{jobId}/owner-pass";

  async fn answer(&self, call: Call) -> Result<Response, Refused> {
    let Some(id) = call.param("jobId").and_then(|id| id.parse::<i64>().ok()) else {
      return Err(refused(StatusCode::BAD_REQUEST, "bad-request", "a job's id is required".to_owned()));
    };
    let standing = acted(
      call.shared_ground(),
      sessions::of_call(&call),
      &JOB_REVIEW.owner_name,
      id,
      Action::Pass,
      Handed {
        text: &JOB_REVIEW.owner_pass_words,
        corrected: "",
      },
    )
    .await?;

    Ok(answer(StatusCode::OK, json!(answered(id, &standing))))
  }
}

agency_server::moved!(OwnerPass);

/// The move the orderer's call made, as that call answers it (docs/job-review.md, 「What the orderer may do」):
/// the job's id and item, the state its own writing left it in and the review's position as that one writing put
/// it, with nothing of its report, its steps or its spend, which the review's instruction told or a read of the
/// job answers. The send a move asks for goes out apart from this answer, so what that send brings back, or an end
/// it came to, is told by the next instruction or by the job's own end and moves nothing of it.
fn answered(id: i64, standing: &Standing) -> JobReviewed {
  JobReviewed {
    id,
    item_id: standing.item,
    state: if standing.state == "ended" { JobState::Ended } else { JobState::Reviewing },
    review: ReviewPosition {
      stage: standing.stage,
      stages: (standing.stages.len() as i64).max(1),
      round: standing.round,
      check: standing.check.clone(),
      rejections: standing.rejections,
      question: standing.question,
    },
  }
}

agency_server::moved!(ReviewJob);

/// The words a move hands on: its own, the report the examiner wrote again where the move is a pass, the steps a
/// rejection sends back each with what is to be mended there, and the plan the pass writes behind the stage under
/// way where the pass names one.
struct Handed<'a> {
  text: &'a str,
  corrected: &'a str,
}

// The move made: refused where it does not fit the job, else written in one statement and answered as that
// writing put the review, with the send it asks for started apart
// from the answer.
async fn acted(
  ground: Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  agent: &str,
  id: i64,
  action: Action,
  handed: Handed<'_>,
) -> Result<Standing, Refused> {
  let Handed { text, corrected } = handed;
  let db = &ground.db;
  let mut standing = standing(db, id).await?;

  if standing.state != "reviewing" {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-reviewing",
      format!("job {id} is {}, not under review", standing.state),
    ));
  }

  // A send the review asked for is going out, its checkout being taken again first: nothing is examined until
  // its words come back.
  if standing.step.is_some() {
    return Err(refused(
      StatusCode::CONFLICT,
      "not-reviewing",
      format!("job {id}'s review has a send going out, and its words are not back yet"),
    ));
  }

  if let Some(question) = standing.question {
    return Err(refused(
      StatusCode::CONFLICT,
      "awaits-owner",
      format!("job {id} waits on the owner's question #{question}"),
    ));
  }

  let check = standing.check.clone().unwrap_or_default();
  let owed = check_owed(db, standing.item).await;
  let item = standing.item;
  let who = actor_of(agent);
  let pipeline = standing.pipeline();
  let at = standing
    .stage
    .and_then(|stage| pipeline_graph::node_at(&pipeline, stage, standing.stages.len()));

  // A tool node runs no session, so nothing can be asked of it or put into its hands.
  if matches!(action, Action::Ask | Action::Correct) && at.is_some_and(|node| node.kind == NodeKind::Tool) {
    return Err(refused(
      StatusCode::CONFLICT,
      "tool-node",
      format!("job {id}'s stage calls a tool and runs no send, so nothing can be asked or corrected there"),
    ));
  }

  match action {
    Action::Ask => {
      let words = fill_marks(&JOB_REVIEW.question_ask, &[("check", &check), ("words", text)]);
      let told = standing.clone();

      carried_out(ground.clone(), sessions, id, &standing, QUESTION, words).await?;

      // The record follows the row: a question the store refused is entered nowhere and asked once.
      entry(ground.vars(), id, &told, "question", text, agent, json!({ "check": check })).await;
      moves::moved(db, id, moves::ASKED, who, told.stage, told.round).await;
    }
    // A correction is the examiner's own sentence put into the work's hands: the round moves on and a send goes
    // out, and the count of times the work was sent back does not (docs/job-review.md, 「The checks」).
    Action::Correct => {
      let told = standing.clone();
      standing.round += 1;
      standing.check = None;
      let words = fill_marks(&JOB_REVIEW.correction_ask, &[("words", text)]);
      let words = rework_on(&standing.pipeline(), standing.stage, standing.stages.len(), words);

      carried_out(ground.clone(), sessions, id, &standing, WORK, words).await?;

      // The correction stands under the round it was made in, and only once the row moved.
      entry(ground.vars(), id, &told, "correction", text, agent, json!({ "corrects": "sentences" })).await;
      moves::moved(db, id, moves::CORRECTED, who, told.stage, told.round).await;
    }
    // A review node's rejection takes its `fail` edge back to the node it examines; where the edge was taken its
    // most, the work is put to the supervisor as a question (docs/job-review.md, 「Stages」).
    Action::Reject if at.is_some_and(|node| node.kind == NodeKind::Review) => {
      let told = standing.clone();
      let count = standing.stages.len();
      let mut nodes = standing.nodes_in(count).ok_or_else(|| {
        refused(
          StatusCode::CONFLICT,
          "pipeline-refused",
          format!("job {id} keeps no nodes to send back along"),
        )
      })?;

      match pipeline_graph::next(&pipeline, &mut nodes, count, Outcome::Fail) {
        Next::Loop { stage } => {
          standing.stage = Some(stage);
          standing.nodes = Some(nodes);
          standing.rejections += 1;
          standing.round += 1;
          standing.check = None;
          let words = fill_marks(&JOB_REVIEW.rejection_ask, &[("words", text)]);
          let words = rework_on(&pipeline, standing.stage, count, words);

          carried_out(ground.clone(), sessions, id, &standing, WORK, words).await?;

          entry(ground.vars(), id, &told, "rejection", text, agent, json!({ "check": check })).await;
          moves::moved(db, id, moves::REJECTED, who, told.stage, told.round).await;
        }
        Next::Bounded => {
          standing.question = Some(escalated(&ground, agent, id, &standing, text).await?);
        }
        Next::Refused(why) => return Err(refused(StatusCode::CONFLICT, "pipeline-refused", why)),
        Next::Run { .. } | Next::End | Next::Fork { .. } | Next::Waits => {
          return Err(refused(
            StatusCode::CONFLICT,
            "pipeline-refused",
            format!("job {id}'s review node has no edge to send the work back along"),
          ));
        }
      }
    }
    Action::Reject => {
      let told = standing.clone();

      standing.rejections += 1;
      standing.round += 1;
      standing.check = None;
      let words = fill_marks(&JOB_REVIEW.rejection_ask, &[("words", text)]);
      let words = rework_on(&standing.pipeline(), standing.stage, standing.stages.len(), words);

      carried_out(ground.clone(), sessions, id, &standing, WORK, words).await?;

      // The sending back is written once the row has moved, so a rejection the store refused counts nowhere twice.
      entry(ground.vars(), id, &told, "rejection", text, agent, json!({ "check": check })).await;
      moves::moved(db, id, moves::REJECTED, who, told.stage, told.round).await;
    }
    Action::Pass => {
      // The plan the pass goes on with is read, and written where the pass names the steps behind this stage, and
      // judged here, before anything of the verdict is written: a pass the plan refuses, or whose plan cannot be
      // saved, leaves no verdict beside the report it did not carry out (docs/job-review.md, 「Stages」).
      if let Some(plan) = plan_for(&ground, id, &mut standing).await? {
        // A pass over work left outside a commit goes no further: the work goes back, and no pass is entered.
        if sent_back_open(&ground, sessions.clone(), id, &mut standing, &plan).await? {
          check_moved(db, ground.vars(), item, owed).await;

          let (member, _) = job(db, id).await?;

          publish(&ground, "job.changed", member);

          return Ok(standing);
        }

        // The examiner's rewriting of the report stands in the record beside the worker's own words, which are kept
        // whole, and moves onto the job's own line, which is what a screen and a room are told
        // (docs/job-review.md, 「The checks」).
        if !corrected.is_empty() {
          run(
            db,
            r#"UPDATE "jobs" SET "report" = $1 WHERE "id" = $2 AND "state" = 'reviewing'"#,
            vec![corrected.to_owned().into(), id.into()],
          )
          .await?;
          entry(
            ground.vars(),
            id,
            &standing,
            "correction",
            corrected,
            agent,
            json!({ "corrects": "report" }),
          )
          .await;

          // What the job is ended with is the report its line carries, which the examiner just wrote again.
          standing.words = Some(corrected.to_owned());
        }

        // What one verdict settled stands on the record, and every step of the bundle stands done on the item's
        // work order once the pass carried the job on (docs/job-review.md, 「A bundle and its one verdict」).
        let labels = json!({ "check": check });

        let told = standing.clone();
        standing = passed(ground.clone(), sessions, agent, id, standing, plan).await?;

        // A pass the store refused leaves no verdict on the record, so the same pass made again reads the very
        // bundle it was refused on.
        entry(ground.vars(), id, &told, "pass", text, agent, labels).await;
        moves::moved(db, id, moves::PASSED, who, told.stage, told.round).await;
      }
    }
    Action::Escalate => {
      let most =
        at.map_or(JOB_REVIEW.escalate_after, |node| pipeline_graph::send_back_most(&pipeline, &node.key));

      if standing.rejections < most {
        return Err(refused(
          StatusCode::CONFLICT,
          "escalation-early",
          format!(
            "job {id}'s work was sent back {} times; it is put to the owner only once it was sent back {most} times",
            standing.rejections
          ),
        ));
      }

      standing.question = Some(escalated(&ground, agent, id, &standing, text).await?);
    }
  }

  check_moved(db, ground.vars(), item, owed).await;

  let (member, _) = job(db, id).await?;

  publish(&ground, "job.changed", member);

  Ok(standing)
}

// The report's check passed, and with it the stage: the next stage, the close the examination reached, the wait
// for the live system, the final report or the job's end following.
async fn passed(
  ground: Arc<Ground>,
  sessions: Option<Arc<JobSessions>>,
  agent: &str,
  id: i64,
  mut standing: Standing,
  plan: Plan,
) -> Result<Standing, Refused> {
  // Nothing is written here: the check the report stood on is let go by the writing that carries the job on —
  // the send going out, the wait standing, or the end — so a way on the store refuses leaves the check due and
  // told again rather than a row standing under review with nothing owed on it (docs/job-review.md,
  // 「The checks」). Every branch of a pass lets that check go: only a question's send leaves it standing.
  standing.check = None;
  let count = plan.steps.len();
  let mut nodes = standing.nodes_in(count);
  let went = nodes
    .as_mut()
    .map(|nodes| pipeline_graph::next(&standing.pipeline(), nodes, count, Outcome::Pass));

  // What this round answered is not kept as a mark on the send, which the report itself lets go: what is owed
  // next is read from what stands owed — the job's checkouts against their mains, the item's record of closes,
  // and the plan's own mark (docs/job-review.md, 「The close's send」).
  match (standing.stage, went) {
    // The stage passed: the next is handed over.
    (Some(stage), Some(Next::Run { stage: next })) => {
      standing.stage = Some(next);
      standing.nodes = nodes;
      standing.round = 1;
      standing.waits = None;
      let report = standing.words.clone().unwrap_or_default();
      let content =
        job_branches::content_on(&ground, id, &mut standing, stage, next, plan.steps.len(), &report)
          .await
          .map_err(Refused::failed)?;
      let words = stage_words(&ground, &standing, next, &content).await;

      carried_on_new(ground.clone(), sessions, id, &standing, words).await?;
      parts_entry(ground.vars(), id, &standing, stage).await;

      Ok(standing)
    }
    (Some(stage), Some(Next::Fork { .. })) => {
      let cannot = job_branches::cannot_fork(&ground, &standing.worker, sessions.is_some()).await;
      let (Some(sessions), Some(nodes), None) = (sessions, nodes, &cannot) else {
        return Err(refused(StatusCode::CONFLICT, "parallel-branches", cannot.unwrap_or_default()));
      };
      let report = standing.words.clone().unwrap_or_default();
      let parked = standing.parked;
      let stages = standing.stages.clone();

      standing.parked = false;

      if job_branches::fork(&ground, id, &mut standing, (stages, nodes), &report, None, None)
        .await
        .map_err(Refused::failed)?
      {
        parts_entry(ground.vars(), id, &standing, stage).await;

        let (assignment, worker) = (standing.assignment, standing.worker.clone());

        tokio::spawn(async move {
          if parked && !reclaimed(&ground, id, assignment, &worker).await {
            return;
          }

          job_branches::dispatch(ground, sessions, id).await;
        });
      }

      Ok(standing)
    }
    (_, Some(Next::Refused(why))) => Err(refused(StatusCode::CONFLICT, "pipeline-refused", why)),
    // The work passed: the close is handed over where the change still waits on it, and the job ends once that
    // close's report passed. No stage is kept after the verifier's pass, so a rework of a refused close passes
    // here too (docs/job-review.md, 「The close's send」).
    _ => {
      if close_sent(ground.clone(), sessions.clone(), id, &mut standing).await? {
        return Ok(standing);
      }

      ending(ground, id, &mut standing, agent).await.map(|()| standing)
    }
  }
}

/// A job whose work stands past its last stage with nothing left to examine: the close handed over where a commit
/// waits on it, else the job ended as agency's own.
pub(crate) async fn closed_or_ended<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &mut Standing,
) -> Result<(), Refused> {
  run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stage" = NULL, "review_nodes" = $1 WHERE "id" = $2"#,
    vec![standing.nodes.as_ref().map(written_nodes).into(), id.into()],
  )
  .await?;

  if close_sent(ground.clone(), sessions, id, standing).await? {
    return Ok(());
  }

  ending(ground, id, standing, &JOB_REVIEW.actor).await
}

/// The checks owed once the change is live that the word of the branch at `stage` named, kept on the job beside
/// those the other stages named.
pub(crate) async fn keep_live_checks(
  db: &sea_orm::DatabaseTransaction,
  id: i64,
  stage: i64,
  checks: &[String],
) -> Result<(), String> {
  let row = one(db, r#"SELECT "review_live_checks" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .map_err(|why| why.detail)?;
  let text = row.and_then(|row| row.try_get::<Option<String>>("", "review_live_checks").ok().flatten());
  let mut held: BTreeMap<i64, Vec<String>> = kept(text, "review_live_checks")?;

  held.insert(stage, checks.to_vec());

  run(
    db,
    r#"UPDATE "jobs" SET "review_live_checks" = $1 WHERE "id" = $2"#,
    vec![serde_json::to_string(&held).unwrap_or_default().into(), id.into()],
  )
  .await
  .map(drop)
  .map_err(|why| why.detail)
}

/// The plan a pass goes on with, read as it stands now rather than as the launch kept it: the parts the
/// investigation named are in it whether the report ran on or came to the orderer, and no pass puts the launch's
/// plan back over them (docs/job-review.md, 「Parts」). It is read, written and judged before the verdict is
/// written, so a pass that goes nowhere records none, and it answers `None` where the job was called off while the
/// plan was asked.
async fn plan_for(_ground: &Ground, _id: i64, standing: &mut Standing) -> Result<Option<Plan>, Refused> {
  let plan = plan_of_job(standing);

  standing.stages.clone_from(&plan.steps);

  Ok(Some(plan))
}

// The report of the last send taken whole, and the job's end following.
async fn ending(ground: Arc<Ground>, id: i64, standing: &mut Standing, agent: &str) -> Result<(), Refused> {
  // Only the pass that moves the row off `reviewing` ends the job: a pass reading the same wait again before its
  // end is seen writes no second record of it (docs/job-review.md, 「The close's send」).
  let claimed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "state" = 'ended', "review_waits" = NULL, "review_step" = NULL
         WHERE "id" = $1 AND "state" = 'reviewing'"#,
    vec![id.into()],
  )
  .await?;

  standing.state = "ended".to_owned();

  if claimed == 0 {
    return Ok(());
  }

  // A pass that reads the close's wait off the row keeps no words for the end there: the report the last send left
  // is the one the end carries, as a supervisor's pass carries the report it read.
  let words = match standing.words.as_deref() {
    Some(words) if !words.trim().is_empty() => standing.words.clone(),
    _ => one(&ground.db, r#"SELECT "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await?
      .and_then(|row| row.try_get::<Option<String>>("", "report").ok().flatten())
      .or_else(|| standing.words.clone()),
  };

  entry(
    ground.vars(),
    id,
    standing,
    "accepted",
    words.as_deref().unwrap_or_default(),
    agent,
    json!({}),
  )
  .await;
  println!("job {id}: its review took the work after {} rejections", standing.rejections);
  written_end(&ground, id, "ended", None, words, None).await;

  Ok(())
}

/// The examination reached the close: the commits the job holds outside their main branches are permitted one
/// per repository, under the supervisors' own caller, and the close's send goes out. Answers whether it handed a
/// send over or left the wait standing; where the job holds nothing unmerged, nothing is permitted and no send
/// goes out (docs/job-review.md, 「The close's send」). A job found no longer reviewing once the permission is
/// written has it taken back, and nothing is owed.
async fn close_sent<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &mut Standing,
) -> Result<bool, Refused> {
  let owed = unmerged(&ground.db, id, standing.assignment).await;

  if owed.is_empty() {
    return Ok(false);
  }

  let Some(supervisor) = JobService::of_supervisor(ground.vars()) else {
    eprintln!(
      "job {id}: the close waits: no supervisors' token is named to permit the merge — name \
       BMO_JOB_CHAT_TOKEN, or BMO_JOB_CHAT_TOKEN_FILE holding a file that does"
    );
    return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
  };

  if let Err(why) = closes::permitted(&supervisor, standing.item, &owed).await {
    eprintln!("job {id}: the merge was not permitted: {why}");
    return Ok(stands_waiting(&ground.db, id, WAIT_CLOSE).await?);
  }

  // The job was read reviewing before the permission was written, so a stop landing between the two ends the job
  // and reads the record before the entry stands. The job is read again after the write: the end is written before
  // the record is read and the entry before the job is, so whichever came second sees the other.
  if crate::job_review::standing(&ground.db, id).await?.state != "reviewing" {
    crate::job_end::permission_withdrawn(ground.vars(), id, standing.item, "as its job was found stopped")
      .await;

    return Ok(true);
  }

  let listed = owed
    .iter()
    .map(|close| {
      format!(
        "{} at {}",
        close.repository.as_deref().unwrap_or("the repository"),
        close.commit.as_deref().unwrap_or_default()
      )
    })
    .collect::<Vec<_>>()
    .join("; ");
  let words = close_words(&listed);

  standing.step = Some(CLOSE.to_owned());
  standing.waits = None;
  standing.round = 1;

  if let Err(why) = carried_out(ground.clone(), sessions, id, standing, CLOSE, words).await {
    eprintln!("job {id}: the close's send was not carried to its seat: {}", why.error);
    // The permission stands, so the close send is owed again: the pass that reads the waiting reviews hands it.
    standing.step = None;
    standing.waits = Some(WAIT_CLOSE.to_owned());
    stands_waiting(&ground.db, id, WAIT_CLOSE).await?;

    return Ok(true);
  }

  moves::moved(&ground.db, id, moves::CLOSE_HANDED, "agency", standing.stage, standing.round).await;
  println!("job {id}: the review permitted {listed} to merge and handed the close over");

  Ok(true)
}

// The wait a review stands in written, and answered as standing: the close send is then owed by the pass that
// reads the standing jobs again. The examination is behind its report once the wait stands, so the writing lets
// go of the check due with it.
async fn stands_waiting(db: &DatabaseConnection, id: i64, waits: &str) -> Result<bool, store::Fault> {
  run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_waits" = $1, "review_check" = NULL, {WAIT_BEGINS} WHERE "id" = $2"#
    ),
    vec![waits.into(), id.into()],
  )
  .await?;

  Ok(true)
}

/// Every job standing under review and waiting on a send it owes: the close send whose permission could not be
/// written, or the stage that works on the live system whose item is now deployed. Read every few seconds beside
/// the resting runs, so nothing is sent back by a supervisor's hand
/// (docs/job-review.md, 「The close's send」 and 「A stage that works on the live system」).
pub async fn owed_sends(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let rows = match all(
    &ground.db,
    r#"SELECT "id" FROM "jobs" WHERE "state" = 'reviewing' AND "review_waits" IN ('close', 'live')"#,
    vec![],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("job review: the waiting reviews were not read: {}", why.detail);
      return;
    }
  };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let mut standing = match standing(&ground.db, id).await {
      Ok(standing) if standing.state == "reviewing" => standing,
      _ => continue,
    };

    if standing.waits.as_deref() == Some(WAIT_CLOSE) {
      match close_sent(ground.clone(), sessions.clone(), id, &mut standing).await {
        // Nothing stands outside its main branch: no close is owed and no close send can be handed, so the job
        // ends as a pass would end it rather than holding its seat in a wait nothing will answer
        // (docs/job-review.md, 「The close's send」).
        Ok(false) => {
          if let Err(why) = ending(ground.clone(), id, &mut standing, &JOB_REVIEW.actor).await {
            eprintln!("job {id}: its review was not ended with nothing to merge: {}", why.error);
          }
        }
        Ok(true) => {}
        Err(why) => eprintln!("job {id}: its close send was not handed over: {}", why.error),
      }
    }
  }
}

/// The review agency makes itself where the orderer examines nothing (docs/job-review.md, 「The checks」): words
/// whose send said with `bmo job done` that the work is done pass it, and the owner's ruling does; where that word
/// named checks owed once the change is live, the orderer takes the words instead, to file them. A report whose send
/// did not say it is answered with the policy's question, and an answer whose send did not say it goes to the
/// orderer, told why above it. Nothing is read off the words themselves.
pub async fn self_review(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let db = &ground.db;

  if orderer_examines(db).await {
    return;
  }

  let Ok(rows) = all(
    db,
    &format!(
      r#"SELECT "id", "review_told" FROM "jobs" WHERE "state" = 'reviewing' AND "review_check" IS NOT NULL
           AND "review_step" IS NULL AND "review_question" IS NULL AND "review_told" IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM "notices" WHERE "route" <> 'withdrawal'
             AND "key" = '{CHECK_OWED}' || "jobs"."item_id"::text)
         ORDER BY "id""#
    ),
    vec![],
  )
  .await
  else {
    return;
  };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let Ok(told) = row.try_get::<String>("", "review_told") else { continue };
    let Ok(told) = serde_json::from_str::<Told>(&told) else { continue };
    let handed = match (&told.heard, &told.said) {
      (Heard::Ruling, _) => None,
      (_, Said::Stands { live_checks }) if live_checks.is_empty() => None,
      (_, Said::Stands { live_checks }) => Some((
        fill_marks(&JOB_REVIEW.self_handed_live, &[("checks", &live_checks.join("; "))]),
        "its send said the work is done and named checks owed once it is live, so its orderer files them",
      )),
      (Heard::Report, _) => None,
      (Heard::Answer, Said::Moved) => Some((
        JOB_REVIEW.self_handed_moved.clone(),
        "its send said the work is done and a checkout moved after it, so its orderer examines the answer",
      )),
      (Heard::Answer, Said::Unsaid | Said::Blocked { .. }) => Some((
        JOB_REVIEW.self_handed_unsaid.clone(),
        "its send did not say the work is done, so its orderer examines the answer",
      )),
    };

    // Words agency does not pass go to the orderer, told why above them, who settles what it can and puts the rest
    // to the owner (docs/job-review.md, 「The checks」).
    if let Some((why, logged)) = handed {
      let Ok(standing) = standing(db, id).await else { continue };

      tell_check(db, ground.vars(), id, &standing, told.heard, &told.said, Some(why)).await;
      println!("job {id}: {logged}");
      continue;
    }

    let (action, text) = match (&told.heard, &told.said) {
      (Heard::Report, Said::Unsaid | Said::Moved) => (Action::Ask, JOB_REVIEW.self_question.as_str()),
      _ => (Action::Pass, ""),
    };
    let handed = Handed {
      text,
      corrected: "",
    };

    match acted(ground.clone(), sessions.clone(), &JOB_REVIEW.actor, id, action, handed).await {
      Ok(_) => println!("job {id}: agency's own review made its move ({action:?})"),
      Err(why) => eprintln!("job {id}: agency's own review made no move: {}", why.error),
    }
  }
}

/// The reports whose record stands at a check the policy holds not, passed as they stand (docs/job-review.md,
/// 「The checks」): a job under review outlives the policy its check was read from, and no orderer is told of a
/// check that does not stand. Read at the pace the reviews that wait are read, so a replacement of agency takes
/// them on.
pub async fn pass_unheld_checks(ground: Arc<Ground>, sessions: Option<Arc<JobSessions>>) {
  let db = &ground.db;
  let rows = match all(
    db,
    r#"SELECT "id", "review_check" FROM "jobs" WHERE "state" = 'reviewing' AND "review_check" IS NOT NULL
         AND "review_step" IS NULL AND "review_question" IS NULL"#,
    vec![],
  )
  .await
  {
    Ok(rows) => rows,
    Err(why) => {
      eprintln!("job review: the checks the reviewing jobs stand on were not read: {}", why.detail);
      return;
    }
  };

  for row in rows {
    let Ok(id) = row.try_get::<i64>("", "id") else { continue };
    let Ok(check) = row.try_get::<String>("", "review_check") else { continue };

    if JOB_REVIEW.holds(&check) {
      continue;
    }

    let Ok(mut standing) = standing(db, id).await else { continue };
    let item = standing.item;
    let owed = check_owed(db, item).await;

    // The plan is read and judged before the pass is recorded, as it is for the orderer's own pass: where it
    // cannot be read or stands open at its last step, this round leaves the row for the next.
    let plan = match plan_for(&ground, id, &mut standing).await {
      Ok(Some(plan)) => plan,
      Ok(None) => continue,
      Err(why) => {
        eprintln!(
          "job {id}: its plan was not read for the check {check} the policy holds not: {}",
          why.error
        );

        continue;
      }
    };

    match sent_back_open(&ground, sessions.clone(), id, &mut standing, &plan).await {
      Ok(false) => {}
      Ok(true) => {
        check_moved(db, ground.vars(), item, owed).await;

        if let Ok((member, _)) = job(db, id).await {
          publish(&ground, "job.changed", member);
        }

        continue;
      }
      Err(why) => {
        eprintln!("job {id}: its work left outside a commit was not sent back: {}", why.error);

        continue;
      }
    }

    entry(
      ground.vars(),
      id,
      &standing,
      "pass",
      &fill_marks(&JOB_REVIEW.unheld_pass, &[("check", &check)]),
      &JOB_REVIEW.actor,
      json!({ "check": check }),
    )
    .await;

    moves::moved(db, id, moves::PASSED, "agency", standing.stage, standing.round).await;

    if let Err(why) = passed(ground.clone(), sessions.clone(), &JOB_REVIEW.actor, id, standing, plan).await
    {
      eprintln!("job {id}: its review's unheld check {check} was not passed over: {}", why.error);

      continue;
    }

    check_moved(db, ground.vars(), item, owed).await;
    println!("job {id}: its review's check {check}, which the policy holds not, passed as it stood");

    if let Ok((member, _)) = job(db, id).await {
      publish(&ground, "job.changed", member);
    }
  }
}

// Where the job's change still stands outside the main branch of the repository it belongs to: each checkout it
// holds whose head that main does not hold, by the name its close writes its record under. A git reading that
// cannot be made holds no work back: the close is not owed, and a close the worker asks for is answered by the
// job service's own refusal.
async fn unmerged(db: &DatabaseConnection, job: i64, assignment: i64) -> Vec<closes::Close> {
  use crate::watches::deploy_flush::Deployments as _;

  let mut owed = Vec::new();

  for (repository, checkout) in held_checkouts(db, job, assignment).await {
    let Ok(head) = read_head(&checkout).await else { continue };
    let Ok(main) = deploy_flush::Testbed.main_commit(&checkout).await else { continue };

    let mut held = agency_server::deployed::held_by(&checkout, &head, &main).await;

    // A main another merge moved on may not stand in the checkout yet, so it is fetched before the head is owed.
    if held.is_none() {
      deploy_flush::fetch_main(&checkout).await;
      held = agency_server::deployed::held_by(&checkout, &head, &main).await;
    }

    if held == Some(true) {
      continue;
    }

    owed.push(closes::Close {
      repository: Some(repository),
      phase: closes::OPEN.to_owned(),
      commit: Some(head),
    });
  }

  owed
}

// The checkouts the job holds, each with the repository name its close writes under: the name its testbed
// declaration gives, else the name of the repository row its checkout stands for.
pub async fn held_checkouts(
  db: &DatabaseConnection,
  job: i64,
  assignment: i64,
) -> Vec<(String, std::path::PathBuf)> {
  let mut held = Vec::new();

  for name in checkout_names(db, job, assignment).await {
    let Ok(Some(path)) = agency_server::worker_session::records::checkout_path(db, &name).await else {
      continue;
    };
    let path = std::path::PathBuf::from(&path);
    let repository = repository_name(db, &name, &path).await;

    held.push((repository, path));
  }

  held
}

/// The names of the checkouts the job holds: the one its own assignment took and every one lent to it while it
/// runs. A loan is read by the job's own holder name, never by the holder of its own assignment — that holder is
/// the seat or a supervisor, which may hold several jobs at the same time, so reading the loans by it would pull
/// in another job's checkout and miss this job's. The two readings `verbs::job_guard::checkouts` and
/// `control::loans` make are these (docs/job-review.md, 「The close's send」).
pub async fn checkout_names(db: &DatabaseConnection, job: i64, assignment: i64) -> Vec<String> {
  let mut names: Vec<String> = Vec::new();

  let own = one(
    db,
    r#"SELECT "worker_name" FROM "assignments" WHERE "id" = $1"#,
    vec![assignment.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<String>("", "worker_name").ok());

  if let Some(name) = own {
    names.push(name);
  }

  match all(
    db,
    r#"SELECT "worker_name" FROM "assignments"
        WHERE "holder_name" = $1 AND "state" IN ('held', 'running')"#,
    vec![format!("{JOB_HOLDER}{job}").into()],
  )
  .await
  {
    Ok(rows) => {
      for row in rows {
        let Ok(name) = row.try_get::<String>("", "worker_name") else { continue };

        if !names.contains(&name) {
          names.push(name);
        }
      }
    }
    Err(why) => eprintln!("job {job}'s loans were not read: {}", why.detail),
  }

  names
}

// The commit a checkout stands at.
async fn read_head(checkout: &std::path::Path) -> Result<String, String> {
  let output = tokio::process::Command::new("git")
    .args(["rev-parse", "HEAD"])
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .output()
    .await
    .map_err(|why| format!("git did not run: {why}"))?;

  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
  }

  Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// The writing that carries a job on from one report to its next send: its row stands at the review's position as
/// `standing` holds it — the plan it runs on, the stage under way or none for the final report, its round, the
/// count of times its work went back, what the review waits on — and the send goes out with all of it, in one
/// statement. A verdict cut off between the two would leave the job standing at a stage whose report still owed
/// its examination, at a round its send already left behind, or with its work counted as sent back and no rework
/// going out (docs/job-review.md, 「The checks」). Only a question's send leaves the check due standing: the same
/// report is examined again once its answer comes back, where every other verdict lets go of it and the report the
/// send brings comes with a check of its own.
async fn carried_out<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  kind: &str,
  words: String,
) -> Result<(), Refused> {
  let words = under(head(ground.vars(), standing.item, standing.stage, &standing.stages).await, words);

  // A send going out has said nothing yet of its work being done: a word a send left whose end was never heard goes.
  if let Err(why) = forget_said(&ground.db, id).await {
    eprintln!("job {id}: a word that its work is done was not let go: {}", why.detail);
  }

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3, "rejections" = $4,
         "review_waits" = $5, "review_step" = $6,
         "review_check" = CASE WHEN $6 = 'question' THEN "review_check" END, "owed_words" = $7,
         "review_nodes" = $9
       WHERE "id" = $8"#,
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      standing.stage.into(),
      standing.round.into(),
      standing.rejections.into(),
      standing.waits.clone().into(),
      kind.into(),
      words.clone().into(),
      id.into(),
      standing.kept_nodes().into(),
    ],
  )
  .await?;

  carry(ground, sessions, id, standing, words, false).await;

  Ok(())
}

// A stage handed over, carried as a send of its own: a new session opens on its words, which already carry the job's
// prompt, the content the stage is given and its step, so neither the session of the stage before nor any record of
// the review goes with it (docs/job-review.md, 「The sends the review asks for」).
pub(crate) async fn carried_on_new<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  words: String,
) -> Result<(), Refused> {
  // A send going out has said nothing yet of its work being done: a word a send left whose end was never heard goes.
  if let Err(why) = forget_said(&ground.db, id).await {
    eprintln!("job {id}: a word that its work is done was not let go: {}", why.detail);
  }

  run(
    &ground.db,
    r#"UPDATE "jobs" SET "review_stages" = $1, "review_stage" = $2, "review_round" = $3, "rejections" = $4,
         "review_waits" = $5, "review_step" = $6, "review_check" = NULL, "review_words" = NULL,
         "review_told" = NULL, "owed_words" = $7, "review_session" = NULL, "review_finding" = $9,
         "review_nodes" = $10
       WHERE "id" = $8"#,
    vec![
      serde_json::to_string(&standing.stages).unwrap_or_default().into(),
      standing.stage.into(),
      standing.round.into(),
      standing.rejections.into(),
      standing.waits.clone().into(),
      WORK.into(),
      words.clone().into(),
      id.into(),
      standing.finding.clone().into(),
      standing.kept_nodes().into(),
    ],
  )
  .await?;

  carry(ground, sessions, id, standing, words, true).await;

  Ok(())
}

// The send the review asked for, carried apart from the answer.
async fn carry<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  words: String,
  fresh: bool,
) {
  let send = ReviewSend {
    words,
    resume: match fresh {
      true => None,
      false => standing.session.clone(),
    },
    fresh,
  };
  let standing = standing.clone();

  tokio::spawn(async move { gone_out(ground, sessions, id, &standing, send).await });
}

// A send the review asked for carried: the job's checkout taken again first where it gave it up, the job written
// running, and the send carried as the job's first send is.
async fn gone_out<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
  standing: &Standing,
  send: ReviewSend,
) {
  if standing.parked && !reclaimed(&ground, id, standing.assignment, &standing.worker).await {
    return;
  }

  if let Err(why) = run(
    &ground.db,
    r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = $1 AND "state" = 'reviewing'"#,
    vec![id.into()],
  )
  .await
  {
    eprintln!("job {id}: its review's send was not started: {}", why.detail);
    return;
  }

  carry_review_send(ground, sessions, id, send).await;
}

/// A send the review asked for that had not gone out when agency restarted, carried again from the words the job
/// keeps (docs/api.md, 「assignments and jobs」): its checkout taken again where the job had still to take it,
/// and the send carried on the session the job's last send left, as it would have gone out.
pub async fn resumed_send<S: agent_session::Sessions + 'static>(
  ground: Arc<Ground>,
  sessions: Option<Arc<S>>,
  id: i64,
) {
  let words = store::one(&ground.db, r#"SELECT "owed_words" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<Option<String>>("", "owed_words").ok().flatten());
  let (Ok(standing), Some(words)) = (standing(&ground.db, id).await, words) else {
    eprintln!("job {id}: the send its review asked for could not be read again");
    return;
  };
  // A job standing at a stage handed over keeps no session to continue: its kept words are the whole fresh
  // session's prompt (docs/job-review.md, 「The sends the review asks for」).
  let fresh = standing.session.is_none();
  let send = ReviewSend {
    words,
    resume: standing.session.clone(),
    fresh,
  };

  gone_out(ground, sessions, id, &standing, send).await;
}

// How often a job that gave its checkout up looks again whether the checkout is free.
const RECLAIM_LOOK: std::time::Duration = std::time::Duration::from_secs(5);

// The checkout a parked job gave up taken again for it, once no other hold or job stands on it, however long
// that takes (docs/job-review.md, 「The owner's word」). While it waits the job stands under a checkout hold naming
// the repository, with the moment the wait began. False where the job was stopped while it waited.
pub(crate) async fn reclaimed(ground: &Ground, id: i64, assignment: i64, worker: &str) -> bool {
  let db = &ground.db;
  let mut waits = false;

  loop {
    if crate::control::work::called_off(ground, id).await {
      return false;
    }

    let taken = run(
      db,
      r#"UPDATE "assignments" SET "state" = 'running', "changed_at" = $1
         WHERE "id" = $2
           AND NOT EXISTS (SELECT 1 FROM "assignments" a
                 WHERE a."worker_name" = $3 AND a."id" <> $2 AND a."state" IN ('held', 'running'))
           AND NOT EXISTS (SELECT 1 FROM "jobs" j
                 WHERE j."worker_name" = $3 AND j."id" <> $4
                   AND (j."state" IN ('starting', 'running') OR (j."state" = 'reviewing' AND NOT j."review_parked")))"#,
      vec![agency_server::now_ms().into(), assignment.into(), worker.to_owned().into(), id.into()],
    )
    .await;

    match taken {
      Ok(1..) => break,
      Ok(0) => {
        if !waits {
          waits = true;

          let repository = checkout_repository(db, worker).await;
          let why = format!("it waits for its checkout of {repository} to be free again");

          crate::control::work::hold_job(
            ground,
            id,
            Some(agency_server::job_hold::Hold::naming(
              agency_server::job_hold::CHECKOUT,
              repository.clone(),
              why,
            )),
            false,
          )
          .await;
          crate::control::work::noted_line(
            ground,
            id,
            &format!("Waiting for its checkout of {repository}"),
          )
          .await;
        }
      }
      Err(why) => eprintln!("job {id}: its checkout {worker} could not be taken again yet: {}", why.detail),
    }

    tokio::time::sleep(RECLAIM_LOOK).await;
  }

  if waits {
    crate::control::work::hold_job(ground, id, None, false).await;
  }

  if let Err(why) =
    run(db, r#"UPDATE "jobs" SET "review_parked" = false WHERE "id" = $1"#, vec![id.into()]).await
  {
    eprintln!("job {id}: its checkout was taken again but not marked: {}", why.detail);
  }

  println!("job {id}: took its checkout {worker} again");

  true
}

// The repository a checkout stands for: the name its testbed declaration gives, else the name of its repository
// row, else the checkout's own name.
async fn checkout_repository(db: &DatabaseConnection, worker: &str) -> String {
  match agency_server::worker_session::records::checkout_path(db, worker).await {
    Ok(Some(path)) => repository_name(db, worker, std::path::Path::new(&path)).await,
    _ => worker.to_owned(),
  }
}

async fn repository_name(db: &DatabaseConnection, worker: &str, path: &std::path::Path) -> String {
  if let Some(declared) = agency_server::deployed::declared_name(path) {
    return declared;
  }

  match agency_server::queue::workers::repository_of(db, worker).await {
    Ok(Some(row)) => row.name,
    _ => worker.to_owned(),
  }
}

// The work put to the owner: the escalation written and the owner's question asked on the item.
async fn escalated(
  ground: &Ground,
  agent: &str,
  id: i64,
  standing: &Standing,
  text: &str,
) -> Result<i64, Refused> {
  let check = standing.check.clone().unwrap_or_default();
  // The escalation goes to the supervisor, which settles it or puts it to the owner in its own words; it never goes
  // before the owner as the review wrote it. It carries the choice the work needs, so its due time settles it.
  let Some(service) = JobService::of_supervisor(ground.vars()) else {
    return Err(refused(
      StatusCode::BAD_GATEWAY,
      "upstream-failed",
      "no supervisors' token is named to put the work to the owner: name BMO_JOB_CHAT_TOKEN, or \
       BMO_JOB_CHAT_TOKEN_FILE holding a file that does"
        .to_owned(),
    ));
  };
  let ask = fill_marks(
    &JOB_REVIEW.question_text,
    &[
      ("words", text),
      ("job", &id.to_string()),
      ("rejections", &standing.rejections.to_string()),
    ],
  );
  let question = json!({
    "askerName": JOB_REVIEW.actor,
    "itemId": standing.item,
    "addressee": "supervisor",
    "text": under(head(ground.vars(), standing.item, standing.stage, &standing.stages).await, ask),
    "choices": [JOB_REVIEW.send_back, JOB_REVIEW.take_it],
    "recommendation": { "answer": JOB_REVIEW.take_it, "why": JOB_REVIEW.take_it_why },
    "waitMs": JOB_REVIEW.owner_wait_seconds * 1000,
  });
  let upstream = |why| refused(StatusCode::BAD_GATEWAY, "upstream-failed", why);
  let number = match waiting_question(&service, &question).await.map_err(upstream)? {
    Some(number) => number,
    None => service
      .call(reqwest::Method::POST, "/questions", Some(&question))
      .await
      .map_err(upstream)?["id"]
      .as_i64()
      .ok_or_else(|| upstream("the job service answered the owner's question with no number".to_owned()))?,
  };

  entry(
    ground.vars(),
    id,
    standing,
    "escalation",
    text,
    agent,
    json!({ "check": check, "question": number.to_string() }),
  )
  .await;
  run(
    &ground.db,
    &format!(r#"UPDATE "jobs" SET "review_question" = $1, {WAIT_BEGINS} WHERE "id" = $2"#),
    vec![number.into(), id.into()],
  )
  .await?;
  moves::moved(&ground.db, id, moves::ESCALATED, actor_of(agent), standing.stage, standing.round).await;
  println!("job {id}: its work was put to the owner as question #{number}");

  Ok(number)
}

// The question on the item still waiting for an answer that asks what `question` asks — the same asker, words
// and choices — where one stands: an escalation made again after its question landed but its answer did not
// takes that one, so the owner is asked once and told once.
async fn waiting_question(service: &JobService, question: &Value) -> Result<Option<i64>, String> {
  let Some(item) = question["itemId"].as_i64() else {
    return Ok(None);
  };
  let page = service
    .call(reqwest::Method::GET, &format!("/questions?itemId={item}&limit=500"), None)
    .await?;
  let asks_the_same = |standing: &&Value| {
    matches!(standing["state"].as_str(), Some("open" | "paused"))
      && ["askerName", "text", "choices"].iter().all(|field| standing[field] == question[field])
  };

  Ok(
    page["items"]
      .as_array()
      .into_iter()
      .flatten()
      .rev()
      .find(asks_the_same)
      .and_then(|one| one["id"].as_i64()),
  )
}

// The job whose work waits on the owner's question, where one does.
async fn waiting_on(db: &DatabaseConnection, question: i64) -> Option<i64> {
  one(
    db,
    r#"SELECT "id" FROM "jobs" WHERE "review_question" = $1 AND "state" = 'reviewing' ORDER BY "id" DESC LIMIT 1"#,
    vec![question.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<i64>("", "id").ok())
}

/// The owner's question past its due time (docs/job-review.md, 「The owner's word」): the job whose work waits on
/// it gives its checkout up, and its orderer is told to launch the work that can go now. The same event taken
/// again moves nothing more and owes the notice again, so a stop between the two leaves it owed. Fails only where
/// the notice could not be owed, so the event is taken again.
pub async fn question_due(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  question: i64,
) -> Result<(), String> {
  let Some(id) = waiting_on(db, question).await else {
    return Ok(());
  };
  let Ok(standing) = standing(db, id).await else {
    return Ok(());
  };

  if !standing.parked {
    if let Err(why) = run(
      db,
      r#"UPDATE "assignments" SET "state" = 'released', "changed_at" = $1 WHERE "id" = $2 AND "state" IN ('held', 'running')"#,
      vec![agency_server::now_ms().into(), standing.assignment.into()],
    )
    .await
    {
      eprintln!("job {id}: its checkout was not given up: {}", why.detail);
      return Ok(());
    }

    let _ = run(db, r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = $1"#, vec![id.into()]).await;
    println!(
      "job {id}: gave its checkout {} up while the owner's question #{question} waits",
      standing.worker
    );
  }

  if Receiver::of(vars).is_none() {
    return Ok(());
  }

  let (member, _) = job(db, id).await.map_err(|why| why.error)?;
  let orderer = agency_server::queue::orderer::orderer_of_job(vars, &member).await;
  let order = fill_marks(
    &JOB_REVIEW.parked_order,
    &[
      ("item", &standing.item.to_string()),
      ("job", &id.to_string()),
      ("question", &question.to_string()),
    ],
  );
  let body = instruction(
    "job-review-parked",
    standing.item,
    &orderer,
    format!("The job of Job#{} gave its checkout up", standing.item),
    order,
  );

  outbox::owe(db, vars, Notice::instruction(body, Keep::Once))
    .await
    .map_err(|why| format!("job {id}: its checkout given up was not owed: {why}"))
}

/// The owner's settling answer to a job's question (docs/job-review.md, 「The owner's word」): written as the
/// round's ruling, and told to the orderer as the check due, with the owner's words.
pub async fn ruled(db: &DatabaseConnection, vars: &BTreeMap<String, String>, reply: &Value) {
  let Some(question) = reply["questionId"].as_i64() else {
    return;
  };
  let Some(id) = waiting_on(db, question).await else {
    return;
  };
  let Ok(mut standing) = standing(db, id).await else {
    return;
  };
  let words = [reply["choice"].as_str(), reply["text"].as_str()]
    .into_iter()
    .flatten()
    .map(str::trim)
    .filter(|said| !said.is_empty())
    .collect::<Vec<_>>()
    .join("\n\n");
  let actor = reply["actorName"].as_str().unwrap_or("owner");

  if let Err(why) = run(
    db,
    &format!(
      r#"UPDATE "jobs" SET "review_question" = NULL, "review_told" = $2, {WAIT_BEGINS} WHERE "id" = $1"#
    ),
    vec![id.into(), Told::now(Heard::Ruling, Said::Unsaid).into()],
  )
  .await
  {
    eprintln!("job {id}: the owner's answer was not taken: {}", why.detail);
    return;
  }

  standing.question = None;
  entry(
    vars,
    id,
    &standing,
    "ruling",
    &words,
    actor,
    json!({ "question": question.to_string() }),
  )
  .await;
  moves::moved(db, id, moves::RULED, "owner", standing.stage, standing.round).await;
  tell_check(db, vars, id, &standing, Heard::Ruling, &Said::Unsaid, None).await;
}
