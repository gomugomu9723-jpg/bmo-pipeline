//! A job's review (docs/job-review.md): an answered send puts the job under review rather than ending it, its
//! checkout and lease kept; the investigation and the implementation, which name no examiner, running on to the
//! stage behind them with their reports — the verification given the change's diff beside the implementation's —
//! and nothing told to the orderer; the orderer's moves refused where they do not fit — no send, a job not
//! under review,
//! the owner asked before the ceiling; a report examined by its one check and ended on its verdict, a job of one
//! stage ending once that check passes, a job of several going on to its next stage, even once its close merged
//! its commit, and the stage a plan marks for the live system held while its item still waits to go live and
//! handed by the pass that reads the deployment — handed once, standing at its own stage, whether the deployment
//! finished before the examination reached it or after, and going on from its own report rather than being handed
//! again; a job standing at a check the policy holds not passed over as it stands; a move's
//! answer read through the agency's own client while the job stays under review; and a rejection counted, its
//! round moved on and its rework turned out; the owner asked once for one question, an escalation made again taking the question that
//! waits, which stays open until a reply settles it; and the seat a job holds kept through its review and across
//! a restart, so its next stage runs on its agent before a job waiting for that agent starts.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use agency_jobs::control::work;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::{Front, router};

use agency_jobs::watches::job_events::{CURSOR_KEY, QUESTION_OWED};
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::{Asked, Wanted};
use agency_server::outbox::{owed, restarted, send_due};
use agency_server::places::Ground;
use agency_server::queue::settings;
use harness_providers::Machine;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::grounds::{deepseek_balance, let_in_seat, seeded, seeded_with};
use crate::support::peers::{Peers, item, stand};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;

// The pass with no gate deployed, so a word for a job goes as written. The front stands on a home of the pass's
// own, taken down with it: an ask's answer is carried across the server's own boundary.
async fn pass(
  db: &sea_orm::DatabaseConnection,
  vars: &std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  agency_jobs::watches::job_events::pass(db, vars, &crate::support::gates::none(), &front).await
}

const TOKEN: &str = "secret";

fn ground(scratch: &Scratch, home: &std::path::Path) -> Arc<Ground> {
  let variables: HashMap<String, String> = HashMap::new();
  let service =
    Service::new(scratch.db().clone(), Config::read(|name| variables.get(name).cloned()).unwrap());
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), home.to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
    ],
    home.join("data"),
  );

  Arc::new(Ground::new(&service, &machine, None))
}

// A ground naming the stand-in as its job service and its receiver, with the stand-in and its settings.
pub(super) async fn ground_on_peers(
  scratch: &Scratch,
  home: &std::path::Path,
) -> (Arc<Ground>, Peers, BTreeMap<String, String>) {
  on_peers(scratch, home, &[]).await
}

async fn on_peers(
  scratch: &Scratch,
  home: &std::path::Path,
  extra: &[(&str, &str)],
) -> (Arc<Ground>, Peers, BTreeMap<String, String>) {
  let (peers, mut vars) = stand().await;

  for (name, value) in extra {
    vars.insert((*name).to_owned(), (*value).to_owned());
  }

  let service = Service::new(scratch.db().clone(), Config::read(|_| None).unwrap());
  let env = [
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
  ]
  .into_iter()
  .chain(vars.clone());
  let ground = Arc::new(Ground::new(&service, &Machine::with_env(env, home.join("data")), None));

  (ground, peers, vars)
}

// The send the job's row owes and the words it carries, and what it stands held for: a pass that is refused
// moves none of them.
async fn owed_send(scratch: &Scratch, job: i64) -> Value {
  let row = store::one(
    scratch.db(),
    r#"SELECT "review_step" AS "t", "owed_words" AS "w", "held_for" AS "h" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap();
  match row {
    Some(row) => json!([
      row.try_get::<Option<String>>("", "t").ok().flatten(),
      row.try_get::<Option<String>>("", "w").ok().flatten(),
      row.try_get::<Option<String>>("", "h").ok().flatten()
    ]),
    None => Value::Null,
  }
}

// What the job's row keeps as the checks owed once the change is live that the word running a stage on named.
async fn kept_checks(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_live_checks" AS "c" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "c").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

// What the job's row keeps as its plan, which a pass writes from the plan it read.
async fn kept(scratch: &Scratch, job: i64) -> Value {
  let kept = store::one(
    scratch.db(),
    r#"SELECT "review_stages" AS "s" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten())
  .unwrap_or_default();

  serde_json::from_str(&kept).unwrap_or(Value::Null)
}

pub(super) async fn front(ground: Arc<Ground>) -> u16 {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  port
}

pub(super) async fn call(
  port: u16,
  method: reqwest::Method,
  path: &str,
  body: Option<Value>,
) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// The plan every job runs in, as the policy names its stages' words.
static RUNNING: std::sync::LazyLock<std::sync::Arc<policy::job_review::Pipeline>> =
  std::sync::LazyLock::new(agency_jobs::pipeline_graph::default);

fn fixed_plan() -> Vec<&'static str> {
  RUNNING.node.iter().map(|node| node.instruction.as_str()).collect()
}

// A repository's checkout with one running job on an item in `stages` stages, its assignment running.
// A job running on `worker`: given no stages, at the implementation stage of the plan every item runs in, which
// runs on on its send's word that the step is done; given stages, at the first of them. A test of the verifier's
// ruling or the close names its stage with `running_at`.
async fn running(scratch: &Scratch, worker: &str, job: i64, item: i64, stages: &[&str]) {
  let fixed = fixed_plan();
  let (stages, stage): (&[&str], i64) = if stages.is_empty() {
    (&fixed, i64::try_from(fixed.len()).unwrap_or(1).clamp(1, 2))
  } else {
    (stages, 1)
  };

  running_at(scratch, worker, job, item, stages, stage).await;
}

// The same, at `stage`, counted from 1.
pub(super) async fn running_at(
  scratch: &Scratch,
  worker: &str,
  job: i64,
  item: i64,
  stages: &[&str],
  stage: i64,
) {
  let now = now_ms();

  repository(scratch.db(), worker, &format!("/checkouts/{worker}"), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', $3, 'running', $4, $4)"#,
      vec![job.into(), item.into(), worker.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_step")
         VALUES ($1, $2, 0, 'harness', $1, $3, 'running', $4, 'work', $5, $6, 'work')"#,
      vec![
        job.into(),
        item.into(),
        worker.into(),
        now.into(),
        serde_json::to_string(stages).unwrap().into(),
        stage.into(),
      ],
    )
    .await;
}

async fn read(port: u16, job: i64) -> Value {
  call(port, reqwest::Method::GET, &format!("/jobs/{job}"), None).await.1
}

// What the job's review holds itself to be waiting on, as its row keeps it.
async fn waits(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_waits" AS "w" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "w").ok().flatten())
  .map(Value::from)
  .unwrap_or(Value::Null)
}

// Where the job's row says its review stands: the stage under way, what the review waits on, and the kind of send
// it has going out.
async fn stands(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_stage" AS "stage", "review_waits" AS "waits", "review_step" AS "step"
         FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .map(|row| {
    json!({
      "stage": row.try_get::<Option<i64>>("", "stage").unwrap(),
      "waits": row.try_get::<Option<String>>("", "waits").unwrap(),
      "step": row.try_get::<Option<String>>("", "step").unwrap(),
    })
  })
  .unwrap_or(Value::Null)
}

// What the job's row keeps as each stage's own seat, by the stage's number, or null where it keeps none.
async fn taken(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "stage_taken" AS "t" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "t").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

async fn review(port: u16, agent: &str, job: i64, action: &str, text: Option<&str>) -> (u16, Value) {
  call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({ "agentName": agent, "jobId": job, "action": action, "text": text })),
  )
  .await
}

// The seat of the agent a job's send was let in on, standing let in as a job's slot request does.
pub(super) async fn seated(scratch: &Scratch, job: i64) {
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ($1, $1, $2, 'job', 'coder', '/checkouts/', 'deepseek', 'deepseek-flash', '', 1, 'active', 0,
           'foreground', 'coder-05')"#,
      vec![format!("seat-{job}").into(), format!("job-{job}").into()],
    )
    .await;
}

async fn seat_state(scratch: &Scratch, job: i64) -> i64 {
  scratch
    .count(
      r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = $1 AND "state" = 'active'"#,
      vec![format!("job-{job}").into()],
    )
    .await
}

// Waits until the job stands in `state`, however its send comes to it.
async fn until_state(port: u16, job: i64, state: &str) -> Value {
  for _ in 0..200 {
    let member = read(port, job).await;

    if member["state"] == state {
      return member;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("job {job} never stood {state}: {}", read(port, job).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answered_send_puts_the_job_under_review_and_keeps_its_checkout() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;

  running(&scratch, "worker-r", 21, 61, &[]).await;
  seated(&scratch, 21).await;
  agency_jobs::job_review::reported(
    &ground,
    21,
    "Done: the guard is mended and its test passes.",
    None,
    true,
  )
  .await;

  // Its agent answers for it until it ends: the seat its send was let in on stays the job's under review.
  assert_eq!(seat_state(&scratch, 21).await, 1);

  let member = read(port, 21).await;

  assert_eq!(member["state"], "reviewing", "{member}");
  assert_eq!(member["report"], "Done: the guard is mended and its test passes.");
  assert_eq!(
    (&member["review"]["check"], &member["review"]["round"], &member["review"]["rejections"]),
    (&json!("promises"), &json!(1), &json!(0))
  );

  // The job keeps its checkout while it is under review.
  let (_, view) = call(port, reqwest::Method::GET, "/repositories/worker-r", None).await;

  assert!(!view["checkouts"][0]["job"].is_null(), "{view}");
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/21", None).await.1["state"], "running");

  let (_, listed) = call(port, reqwest::Method::GET, "/jobs?running=true", None).await;

  assert_eq!(listed["items"][0]["id"], 21, "{listed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_check_passed_hands_the_verification_stage_with_its_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "reviewing-chat-agent";

  running_at(&scratch, "worker-s", 22, 62, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 22, "All of it is done.", None, true).await;

  // A move outside the four, and one that needs words and names none, are refused.
  let (status, refused) = review(port, agent, 22, "approve", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, refused) = review(port, agent, 22, "reject", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  // The owner is not asked before the work was sent back as often as the ceiling.
  let (status, refused) = review(port, agent, 22, "escalate", Some("Is this his call?")).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("escalation-early")), "{refused}");

  // One check, one verdict: passed, it hands the verification stage over with its report.
  let (status, member) = review(port, agent, 22, "pass", Some("Every promise is kept.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(3), &Value::Null),
    "{member}"
  );

  // A job no longer under review takes no move.
  let (status, refused) = review(port, agent, 22, "pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("not-reviewing")), "{refused}");
}

// One report, one instruction, one verdict (docs/job-review.md, 「The checks」): the orderer is told the one check as
// one line naming it, with none of the report, and the single pass carries the stage on. The route's
// answer carries the job's position alone, read once through the route and once through the agency's own client,
// which is what the review tool calls.
#[tokio::test(flavor = "multi_thread")]
async fn one_check_and_one_verdict_settle_a_report_and_the_move_answers_where_the_job_stands() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "client-reviewing-agent";
  let report = "All of it is done: the guard is mended and its test passes.";

  peers.lock().unwrap().items.insert(66, item(66, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-c", 26, 66, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 26, report, None, true).await;

  // The one order names the one check and carries nothing of the report.
  send_due(scratch.db(), &vars).await.unwrap();

  let orders: Vec<String> = peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .filter(|told| told["kind"] == "job-review:66")
    .map(|told| told["said"]["order"].as_str().unwrap_or_default().to_owned())
    .collect();
  let order = orders.iter().find(|told| told.ends_with("check promises")).unwrap();

  assert!(order.starts_with("Job#66 review: job 26, stage "), "{order}");
  assert!(orders.iter().all(|told| !told.contains('\n') && !told.contains(report)), "{orders:?}");

  // The one verdict carries the stage on, its entry written once under the check it passed, and the answer carries
  // the job's position alone: no report, no steps and no spend.

  let (status, member) = review(port, agent, 26, "pass", Some("Every promise is kept.")).await;

  assert_eq!(status, 200, "{member}");
  let mut fields: Vec<&String> = member.as_object().unwrap().keys().collect();

  fields.sort();
  assert_eq!(fields, ["id", "itemId", "review", "state"]);
  assert_eq!(
    member["review"],
    json!({ "stage": 3, "stages": 3, "round": 1, "check": null, "rejections": 0, "question": null })
  );

  let passes: Vec<Value> = peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|call| call.path == "/items/66/reviews" && call.body["kind"] == "pass")
    .map(|call| call.body.clone())
    .collect();

  assert_eq!(passes.len(), 1, "{passes:?}");
  assert_eq!(passes[0]["labels"]["check"], "promises");

  // The stage went out as a send, which finds no seat on this ground; it is waited out, so nothing of it still
  // holds the store when the test's database is dropped.
  until_state(port, 26, "stopped").await;
}

// A job under review outlives the policy its check was read from: one standing at a check the policy holds not is
// passed as it stands, its orderer told nothing of it, and the review goes on from there (docs/job-review.md,
// 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_standing_at_a_check_the_policy_holds_not_is_passed_and_goes_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(70, item(70, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-n", 30, 70, &["Investigate", "Implement"]).await;

  // A report of an earlier agency, examined once already and standing at the check that followed that one: no send
  // going out, no owner's question out.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = 'decisions',
           "review_words" = 'The whole of it is done.'
         WHERE "id" = 30"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::pass_unheld_checks(ground.clone(), None).await;

  // The stage passed and the next one was handed over as a send, which finds no seat on this ground and is waited
  // out; the check that stands no more owes nothing.
  let member = until_state(port, 30, "stopped").await;

  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(2), &Value::Null),
    "{member}"
  );
  assert!(
    owed(scratch.db(), "job-review:70").await.unwrap().is_empty(),
    "nothing of it stands owed"
  );

  // Agency passed it, under its own name, naming the check its record stood on.
  let passes: Vec<Value> = peers
    .lock()
    .unwrap()
    .calls
    .iter()
    .filter(|call| call.path == "/items/70/reviews" && call.body["kind"] == "pass")
    .map(|call| call.body.clone())
    .collect();

  assert_eq!(passes.len(), 1, "{passes:?}");
  assert_eq!(passes[0]["actorName"], "agency", "{passes:?}");
  assert_eq!(passes[0]["labels"]["check"], "decisions", "{passes:?}");
  assert!(passes[0]["body"].as_str().unwrap().contains("holds not"), "{passes:?}");

  // No order goes out to an orderer for a check that does not stand.
  assert!(
    peers.lock().unwrap().instructed().iter().all(|told| told["kind"] != "job-review:70"),
    "{:?}",
    peers.lock().unwrap().instructed()
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_is_counted_and_a_stage_passed_hands_the_next_one_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "staging-chat-agent";

  // Sent back: counted, the round moves on, and the rework goes out as a send of the job.
  running(&scratch, "worker-t", 23, 63, &[]).await;
  agency_jobs::job_review::reported(&ground, 23, "Done, but the docs are for later.", None, true).await;

  let (status, member) =
    review(port, agent, 23, "reject", Some("The docs were part of the brief: write them now.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["rejections"], &member["review"]["round"]), (&json!(1), &json!(2)));

  // This ground stands no places, so the rework's send fails as it goes out; that it went out is what is read.
  until_state(port, 23, "stopped").await;

  // Two stages: the first stage's one verdict hands the second over as the next send.
  running(&scratch, "worker-u", 24, 64, &["Change the screen", "Check it with the design skill"]).await;
  agency_jobs::job_review::reported(&ground, 24, "The screen is changed.", None, true).await;

  let (status, member) = review(port, agent, 24, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["stage"], &member["review"]["round"]), (&json!(2), &json!(1)));
  assert_eq!(member["review"]["stages"], 3);
  assert_eq!(read(port, 24).await["review"]["stages"], json!(fixed_plan()));
  // The second stage goes out as a send the way the rework did; it is waited out, so no send of it still holds the
  // store when the test's database is dropped.
  until_state(port, 24, "stopped").await;
}

// The verification handed over by the orderer's pass — the road an implementation whose send did not say its step
// is done takes — is given that implementation's report and the diff of the job's branch against its main, and
// neither the investigation's report nor the item's background or conversation
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verification_stage_is_given_the_implementation_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "verifying-chat-agent";

  running(&scratch, "worker-v", 25, 65, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 25"#, vec![]).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-v", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/65"]);
  std::fs::write(std::path::Path::new(&base).join("work.txt"), "done\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "work.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "work"]);

  agency_jobs::job_review::reported(&ground, 25, "The guard is mended.", None, true).await;

  let (status, member) = review(port, agent, 25, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["review"]["stage"], json!(3), "the verification stage is handed over: {member}");

  let kept = owed_send(&scratch, 25).await[1].as_str().unwrap_or_default().to_owned();

  assert!(
    kept.contains("The guard is mended."),
    "the implementation's report is handed over: {kept}"
  );
  assert!(kept.contains("work.txt"), "the change's diff is handed over: {kept}");

  let heading = policy::job_review::JOB_REVIEW
    .stage_diff
    .trim_start()
    .split('{')
    .next()
    .unwrap_or_default()
    .trim();

  assert!(kept.contains(heading), "the diff stands under its own heading: {kept}");

  let session: Option<String> =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 25"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert_eq!(session, None, "the verification opens a fresh session");

  until_state(port, 25, "stopped").await;
}

// A review whose kept plan cannot be read opens no prompt on a plan of one stage: the error names the job and the
// column.
#[tokio::test]
async fn a_review_over_an_unreadable_plan_opens_no_prompt() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "review_stages")
         VALUES (64, 109, 0, 'harness', 64, 'worker-b', 'starting', $1, '# Mend the guard', 'worker-01',
           'not json')"#,
      vec![now.into()],
    )
    .await;

  let why = agency_jobs::job_review::opened(&ground, 64).await.expect_err("the plan cannot be read");

  assert!(why.contains("job 64") && why.contains("review_stages"), "{why}");
}

// The investigation is the one stage given the item's background, what was found before filing it and the words it
// was asked in (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test]
async fn the_investigation_is_given_the_item_s_background_and_conversation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;
  let now = now_ms();

  peers.lock().unwrap().items.insert(
    108,
    item(
      108,
      "leased",
      json!({
        "goal": "The guard refuses a good command.",
        "background": "The guard was written before the reader stood.",
        "found": "The guard reads the old field at src/guard.rs:40; its test passes the old field too.",
        "conversation": [
          { "speakerName": "the owner", "text": "The guard turns a good command away." },
          { "speakerName": "the supervisor", "text": "Mend it in the reader." }
        ],
      }),
    ),
  );
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent")
         VALUES (63, 108, 0, 'harness', 63, 'worker-b', 'starting', $1, '# Mend the guard', 'worker-01')"#,
      vec![now.into()],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 63)
    .await
    .expect("the review opens on the investigation");

  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.background.as_str()),
    "the background stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard was written before the reader stood."), "{opening}");
  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.found.as_str()),
    "what was found stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard reads the old field at src/guard.rs:40"), "{opening}");
  assert!(
    opening.contains(policy::job_prompt::JOB_PROMPT.texts.conversation.as_str()),
    "the conversation stands under its heading: {opening}"
  );
  assert!(opening.contains("The guard turns a good command away."), "{opening}");
  assert!(opening.contains("Mend it in the reader."), "{opening}");
}

// A job that stopped at `stage` of the fixed plan, and the job resumed from it, still `starting`.
async fn stopped_and_resumed(scratch: &Scratch, stopped: i64, resumed: i64, item: i64, stage: i64) {
  let now = now_ms();

  repository(scratch.db(), "worker-r", "/checkouts/worker-r", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "review_stages", "review_stage", "review_finding")
         VALUES ($1, $2, 0, 'harness', $1, 'worker-r', 'stopped', $3, '# Mend the guard', 'worker-01', $4, $5,
                 'The guard reads the old field.')"#,
      vec![
        stopped.into(),
        item.into(),
        now.into(),
        serde_json::to_string(&fixed_plan()).unwrap().into(),
        stage.into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES ($1, $2, 0, 'harness', $1, 'worker-r', 'starting', $3, '# Mend the guard', 'worker-01', $4)"#,
      vec![resumed.into(), item.into(), now.into(), stopped.into()],
    )
    .await;
}

// A job resumed opens on the stage the job it took up stopped at, with the plan and the finding that job kept, and
// the investigation's own content is not given again (docs/job-review.md, 「A stopped job resumed」).
#[tokio::test]
async fn a_resumed_job_opens_at_the_stage_its_stopped_job_stood_at_with_the_finding() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(
    120,
    item(
      120,
      "leased",
      json!({ "goal": "The guard refuses a good command.", "background": "Written before the reader." }),
    ),
  );
  stopped_and_resumed(&scratch, 70, 71, 120, 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 71)
    .await
    .expect("the review opens on the stage the stopped job stood at");
  let words = &policy::job_review::JOB_REVIEW;

  assert!(opening.contains("The guard reads the old field."), "{opening}");
  assert!(
    opening.contains(words.stage_report.trim().lines().next().unwrap_or_default()),
    "{opening}"
  );
  assert!(opening.contains(&words.resumed_stage.replace("{job}", "70")), "{opening}");
  assert!(!opening.contains(policy::job_prompt::JOB_PROMPT.texts.background.as_str()), "{opening}");
  assert!(!opening.contains("Written before the reader."), "{opening}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_stage", "review_stages", "review_finding", "review_round" FROM "jobs" WHERE "id" = 71"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(2));
  assert_eq!(row.try_get::<i64>("", "review_round").unwrap(), 1);
  assert_eq!(
    row.try_get::<Option<String>>("", "review_stages").unwrap(),
    Some(serde_json::to_string(&fixed_plan()).unwrap())
  );
  assert_eq!(
    row.try_get::<Option<String>>("", "review_finding").unwrap().as_deref(),
    Some("The guard reads the old field.")
  );

  let opened: Vec<Value> = peers
    .lock()
    .unwrap()
    .reviews
    .get(&120)
    .cloned()
    .unwrap_or_default()
    .into_iter()
    .filter(|entry| entry["ref"] == "job:71" && entry["kind"] == "opened")
    .collect();

  assert_eq!(opened.len(), 1, "{opened:?}");
  assert!(opened[0]["body"].as_str().unwrap().starts_with("Resumed from job 70"), "{opened:?}");
}

// A verification resumed is given the last report of the implementation the stopped job recorded, the plan the work
// was to follow and the change so far, as a verification handed over is.
#[tokio::test]
async fn a_resumed_verification_is_given_the_stopped_job_s_last_implementation_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 72, 73, 121, 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-r", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/121"]);
  std::fs::write(std::path::Path::new(&base).join("work.txt"), "done\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "work.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "work"]);

  {
    let mut held = peers.lock().unwrap();
    let entries = held.reviews.entry(121).or_default();

    for (at, text) in [(1, "The first implementation report."), (2, "The later implementation report.")] {
      entries.push(json!({
        "id": at, "itemId": 121, "kind": "report", "body": text, "actorName": "worker",
        "ref": "job:72", "stage": 2, "round": at, "labels": {},
      }));
    }
  }

  let opening = agency_jobs::job_review::opened(&ground, 73)
    .await
    .expect("the review opens on the verification");

  assert!(opening.contains("The later implementation report."), "{opening}");
  assert!(!opening.contains("The first implementation report."), "{opening}");
  assert!(opening.contains("## The plan"), "{opening}");
  assert!(
    opening.contains("The guard reads the old field."),
    "the plan the work was to follow is handed over: {opening}"
  );
  assert!(opening.contains("work.txt"), "the change's diff is handed over: {opening}");
}

// A job past its verification keeps no stage: resumed, it opens on the verification again, and the checks its stages
// named as owed once the change is live go with it.
#[tokio::test]
async fn a_job_resumed_from_past_the_verification_opens_on_it_with_the_live_checks() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 78, 79, 122, 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "review_stage" = NULL, "review_live_checks" = '["Open the page."]'
         WHERE "id" = 78"#,
      vec![],
    )
    .await;

  let opening = agency_jobs::job_review::opened(&ground, 79)
    .await
    .expect("the review opens on the verification");

  assert!(
    opening.contains(&policy::job_review::JOB_REVIEW.resumed_stage.replace("{job}", "78")),
    "{opening}"
  );

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_stage", "review_live_checks" FROM "jobs" WHERE "id" = 79"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(3));
  assert_eq!(
    row.try_get::<Option<String>>("", "review_live_checks").unwrap().as_deref(),
    Some(r#"["Open the page."]"#)
  );
}

// A checkout of the repository `name`, standing on `work/<item>` with one commit adding a file of `lines` lines of
// about a hundred bytes each, the first and last line carrying `name`.
async fn changed_repository(
  scratch: &Scratch,
  home: &std::path::Path,
  name: &str,
  item: i64,
  lines: usize,
) -> String {
  use crate::support::git::{at, git};

  if store::one(
    scratch.db(),
    r#"SELECT 1 AS "one" FROM "repositories" WHERE "name" = $1"#,
    vec![name.into()],
  )
  .await
  .unwrap()
  .is_none()
  {
    repository(scratch.db(), name, &format!("/checkouts/{name}"), &[]).await;
  }

  let base = checkout_of(scratch, home, name, false, false).await;
  let pad = "x".repeat(70);
  let body: String = (0..lines)
    .map(|at| match at {
      0 => format!("first {name} {pad}\n"),
      last if last + 1 == lines => format!("last {name} {pad}\n"),
      middle => format!("line {middle:07} {pad}\n"),
    })
    .collect();

  git(&["-C", &at(std::path::Path::new(&base)), "checkout", "-q", "-b", &format!("work/{item}")]);
  std::fs::write(std::path::Path::new(&base).join("big.txt"), body).unwrap();
  git(&["-C", &base, "add", "big.txt"]);
  git(&["-C", &base, "commit", "-q", "-m", "work"]);

  base
}

fn change_files(ground: &Ground, worker: &str, item: i64) -> std::path::PathBuf {
  agency_server::places::dev::item_scratches(ground, worker)
    .join(item.to_string())
    .join("change")
}

// A change whose diffs together pass the line one request to the agent may hold, one of them past the console's
// bound too, is handed to the verification as a file for each repository: the instruction stays small, names every
// file with its size, and each file holds its diff from the first changed line to the last
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_change_past_the_line_s_bound_is_handed_to_the_verification_as_whole_files() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  running(&scratch, "worker-big", 80, 130, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 80"#, vec![]).await;

  for (name, lines) in [("worker-big", 7_500), ("other-one", 3_500), ("other-two", 1_800)] {
    changed_repository(&scratch, home.path(), name, 130, lines).await;
  }

  said_done(&ground, 80, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 80, "The change is made.", None, true)
    .await
    .expect("the implementation ran on to the verification");
  let folder = change_files(&ground, "worker-big", 130);
  let mut total = 0;

  for name in ["worker-big", "other-one", "other-two"] {
    let path = folder.join(format!("{name}.diff"));
    let diff = std::fs::read_to_string(&path).unwrap_or_else(|why| panic!("{}: {why}", path.display()));

    total += diff.len();
    assert!(
      handed.words.contains(&path.to_string_lossy().into_owned()),
      "{name}: {}",
      handed.words.len()
    );
    assert!(
      diff.contains(&format!("+first {name} ")),
      "{name}: the first changed line stands in its file"
    );
    assert!(
      diff.contains(&format!("+last {name} ")),
      "{name}: the last changed line stands in its file"
    );
    assert!(
      handed.words.contains(&format!("{} lines, {} bytes", diff.lines().count(), diff.len())),
      "{name}: its size is told: {}",
      handed.words
    );
  }

  assert!(total > herdr::LINE_CAP_BYTES, "the change is past the line's bound: {total}");
  assert!(
    std::fs::read_to_string(folder.join("worker-big.diff")).unwrap().chars().count()
      > policy::workers::WORKERS.workspace_patch_most,
    "one diff is past the console's bound too"
  );

  let said = serde_json::to_string(&handed.words).unwrap();

  assert!(
    said.len() < herdr::LINE_CAP_BYTES,
    "the instruction stays within the line: {}",
    said.len()
  );
  assert!(!handed.words.contains("+first worker-big"), "no diff stands in the instruction");

  let sent = owed_send(&scratch, 80).await[1].as_str().unwrap_or_default().to_owned();

  assert!(serde_json::to_string(&sent).unwrap().len() < herdr::LINE_CAP_BYTES, "{}", sent.len());
}

// A verification taken up again writes the files anew in the new job's checkout: what a job before it left there
// is replaced, and a repository whose change is gone leaves no file; a repository whose branch no commit joins to
// its main stops the stage from opening, naming the repository.
#[tokio::test(flavor = "multi_thread")]
async fn a_verification_taken_up_again_writes_its_files_anew_and_refuses_a_branch_it_cannot_read() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 74, 75, 131, 3).await;
  changed_repository(&scratch, home.path(), "worker-r", 131, 6_000).await;

  let other = changed_repository(&scratch, home.path(), "other-r", 131, 3_000).await;
  let folder = change_files(&ground, "worker-r", 131);

  std::fs::create_dir_all(&folder).unwrap();
  std::fs::write(folder.join("gone.diff"), "left by a job before\n").unwrap();

  let opening = agency_jobs::job_review::opened(&ground, 75)
    .await
    .expect("the review opens on the verification");

  assert!(opening.contains("worker-r.diff") && opening.contains("other-r.diff"), "{opening}");
  assert!(folder.join("worker-r.diff").exists() && folder.join("other-r.diff").exists());
  assert!(!folder.join("gone.diff").exists(), "what a job before left is cleared");

  let base = home.path().join("worker-r");
  let at = crate::support::git::at(&base);

  std::fs::OpenOptions::new()
    .append(true)
    .open(base.join("big.txt"))
    .and_then(|mut file| std::io::Write::write_all(&mut file, b"newest line\n"))
    .unwrap();
  crate::support::git::git(&["-C", &at, "commit", "-q", "-a", "-m", "more"]);
  crate::support::git::git(&["-C", &other, "checkout", "-q", "main"]);
  crate::support::git::git(&["-C", &other, "branch", "-q", "-D", "work/131"]);

  agency_jobs::job_review::opened(&ground, 75).await.expect("the review opens again");

  assert!(
    std::fs::read_to_string(folder.join("worker-r.diff")).unwrap().contains("+newest line"),
    "the file holds the new change"
  );
  assert!(!folder.join("other-r.diff").exists(), "a repository with no change leaves no file");
}

// A repository whose branch shares no commit with its main cannot be read as a change: the stage does not open on
// less of it, and the error names the repository.
#[tokio::test]
async fn a_branch_no_commit_joins_to_its_main_opens_no_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let _port = front(ground.clone()).await;

  stopped_and_resumed(&scratch, 76, 77, 132, 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-r", false, false).await;

  crate::support::git::git(&["-C", &base, "checkout", "-q", "--orphan", "work/132"]);
  crate::support::git::git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "lost"]);

  let why = agency_jobs::job_review::opened(&ground, 77).await.expect_err("the stage does not open");

  assert!(why.contains("worker-r") && why.contains("item 132"), "{why}");
}

// The writing that carries a job on is what lets go of its report's check (docs/job-review.md, 「The checks」):
// refused, the check stays due and owed as it was, and the next verdict carries the job on. A row left standing
// under review with no check, no send, no wait and no question would be told to nobody and passed by nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_way_on_the_store_refuses_leaves_the_check_due_and_the_next_one_goes_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "refusing-chat-agent";

  peers.lock().unwrap().items.insert(71, item(71, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-x", 31, 71, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 31, "The first stage is whole.", None, true).await;

  // The store refuses the one writing that hands the next stage over.
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_handing CHECK
           (NOT ("review_stage" = 2 AND "review_waits" IS NULL))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 31, "pass", None).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 31).await;

  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("reviewing"), &json!(1), &json!("promises")),
    "the report is still owed its verdict: {stood}"
  );
  assert!(
    peers.lock().unwrap().reviews[&71].iter().all(|entry| entry["kind"] != json!("pass")),
    "a pass the store refused wrote no verdict: {:?}",
    peers.lock().unwrap().reviews[&71]
  );
  assert_eq!(owed(scratch.db(), "job-review:71").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it again: the next verdict carries the stage on and lets the check go with it.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_handing"#, vec![]).await;

  let (status, member) = review(port, agent, 31, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"]),
    (&json!(2), &Value::Null),
    "{member}"
  );
  assert!(
    owed(scratch.db(), "job-review:71").await.unwrap().is_empty(),
    "nothing of it stands owed"
  );

  // The stage went out as a send, which finds no seat on this ground; it is waited out.
  until_state(port, 31, "stopped").await;
}

// The close's send reads a job's checkouts by the job's own name, never by the seat holding it (docs/job-review.md,
// 「The close's send」). On the live system a seat carries several jobs at once and the checkouts lent to one stand
// under `job:<id>`, so reading them by the seat's holder would let one job's last pass permit another job's checkout
// and miss its own loans. The rows stand as they were read live: the own checkout under the seat, running;
// the loan under `job:<id>`, held; another job of the same seat on its own item, running.
#[tokio::test(flavor = "multi_thread")]
async fn the_close_reads_a_seat_s_two_jobs_apart_and_each_job_s_loans_as_its_own() {
  let scratch = Scratch::new().await;
  let now = now_ms();

  for (worker, path) in [
    ("agency-a", "/checkouts/agency-a"),
    ("job-a", "/checkouts/job-a"),
    ("mail-b", "/checkouts/mail-b"),
  ] {
    repository(scratch.db(), worker, path, &[]).await;
  }

  let assign = |id: i64, item: i64, holder: &str, worker: &str, state: &str| {
    vec![id.into(), item.into(), holder.into(), worker.into(), state.into(), now.into()]
  };

  for row in [
    assign(3003, 4531, "example-01", "agency-a", "running"), // job 908544's own checkout
    assign(3004, 4531, "job:908544", "job-a", "held"),       // job 908544's one lent checkout
    assign(3007, 4537, "example-01", "mail-b", "running"),   // job 908546's own checkout
  ] {
    scratch
      .run(
        r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
             "changed_at")
           VALUES ($1, $2, $3, $4, $5, $6, $6)"#,
        row,
      )
      .await;
  }

  // Job 908544's own two repositories — its own checkout and the one lent to it — and nothing of the other job the
  // same seat holds.
  let first = agency_jobs::job_review::checkout_names(scratch.db(), 908544, 3003).await;

  assert!(first.contains(&"agency-a".to_owned()), "its own checkout is read: {first:?}");
  assert!(first.contains(&"job-a".to_owned()), "its own loan is read: {first:?}");
  assert!(
    !first.contains(&"mail-b".to_owned()),
    "the seat's other job is no part of it: {first:?}"
  );

  // The other job reads only its own checkout: neither the first job's seat checkout nor its loan is its holder.
  let second = agency_jobs::job_review::checkout_names(scratch.db(), 908546, 3007).await;

  assert_eq!(second, vec!["mail-b".to_owned()], "{second:?}");
}

// A job's close reads the merge permission by the name of the repository, never by the name of the support
// checkout the job stands in: the checkout `<repository>-w2` is held under `<repository>` unless its testbed
// declaration gives another name.
#[tokio::test(flavor = "multi_thread")]
async fn a_support_checkout_without_a_declaration_is_held_under_its_repository_s_name() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let base = home.path().join("tool-repo");
  let support = home.path().join("tool-repo-w2");

  std::fs::create_dir_all(&base).unwrap();
  std::fs::create_dir_all(&support).unwrap();
  repository(scratch.db(), "tool-repo", base.to_str().unwrap(), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "support_checkouts" ("repository", "slot", "made_at") VALUES ('tool-repo', 2, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (3101, 4600, 'example-01', 'tool-repo-w2', 'running', $1, $1)"#,
      vec![now_ms().into()],
    )
    .await;

  let held = agency_jobs::job_review::held_checkouts(scratch.db(), 908600, 3101).await;

  assert_eq!(held, vec![("tool-repo".to_owned(), support.clone())], "{held:?}");

  std::fs::write(support.join("testbed.toml"), "name = \"declared-name\"\n").unwrap();

  let held = agency_jobs::job_review::held_checkouts(scratch.db(), 908600, 3101).await;

  assert_eq!(held, vec![("declared-name".to_owned(), support)], "{held:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_owner_s_word_holds_the_review_gives_the_checkout_up_past_its_wait_and_comes_back_as_a_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let agent = "escalating-chat-agent";
  let vars = std::collections::BTreeMap::new();

  running(&scratch, "worker-v", 25, 65, &[]).await;
  seated(&scratch, 25).await;
  agency_jobs::job_review::reported(&ground, 25, "Done, but one matter is the owner's.", None, true).await;

  // Past the ceiling the work may be put to the owner: refused here only because this ground names no job
  // service to ask the question in, never as too early.
  scratch.run(r#"UPDATE "jobs" SET "rejections" = 10 WHERE "id" = 25"#, vec![]).await;

  let (status, refused) = review(port, agent, 25, "escalate", Some("Is the colour his call?")).await;

  assert_eq!((status, refused["code"].as_str()), (502, Some("upstream-failed")), "{refused}");

  // While the owner's question waits, nothing of the review moves.
  scratch.run(r#"UPDATE "jobs" SET "review_question" = 77 WHERE "id" = 25"#, vec![]).await;

  let (status, refused) = review(port, agent, 25, "pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("awaits-owner")), "{refused}");

  // Past its due time the job gives its checkout up, its item still its own.
  agency_jobs::job_review::question_due(scratch.db(), &vars, 77).await.unwrap();

  let member = read(port, 25).await;

  assert_eq!(
    (&member["state"], &member["review"]["parked"]),
    (&json!("reviewing"), &json!(true)),
    "{member}"
  );
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/25", None).await.1["state"], "released");

  // Paused so, it answers for its agent no longer: the seat is given back for a job waiting on that agent.
  assert_eq!(seat_state(&scratch, 25).await, 1);
  agency_jobs::control::work::paused_seats_given_back(&ground).await;
  assert_eq!(seat_state(&scratch, 25).await, 0);

  // The owner's answer comes back as the check due, and the review moves again.
  agency_jobs::job_review::ruled(
    scratch.db(),
    &vars,
    &json!({ "questionId": 77, "choice": "Send the work back", "text": "Settle the colour yourself." }),
  )
  .await;

  assert_eq!(read(port, 25).await["review"]["question"], Value::Null);

  // Sent back, the job takes its checkout again before its send goes out.
  let (status, member) =
    review(port, agent, 25, "reject", Some("The owner says: settle the colour yourself.")).await;

  assert_eq!(status, 200, "{member}");

  let member = until_state(port, 25, "stopped").await;

  assert_eq!(member["review"]["parked"], false, "{member}");
}

// A review that stands with no send running past its park span holds no seat (docs/job-review.md, 「The checks」):
// the minute pass gives its checkout up and parks it, its agent's seat is given back for a job waiting on it, and
// its next send takes the checkout again and leaves the parked state.
#[tokio::test(flavor = "multi_thread")]
async fn a_review_waiting_past_its_park_span_gives_its_seat_back_and_takes_its_checkout_again() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parked-review-agent";

  peers.lock().unwrap().items.insert(66, item(66, "leased", json!({ "scope": "-660" })));
  running(&scratch, "worker-p", 26, 66, &[]).await;
  seated(&scratch, 26).await;
  agency_jobs::job_review::reported(&ground, 26, "Done.", None, true).await;

  // Past the park span, the minute pass gives the checkout up and parks the review.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_since" = $1 WHERE "id" = 26"#,
      vec![(now_ms() - 70 * 60_000).into()],
    )
    .await;

  assert_eq!(agency_jobs::job_notices::long_reviews(scratch.db(), &vars).await.unwrap(), 1);

  let member = read(port, 26).await;

  assert_eq!(
    (&member["state"], &member["review"]["parked"]),
    (&json!("reviewing"), &json!(true)),
    "{member}"
  );
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/26", None).await.1["state"], "released");

  // Parked so, it answers for its agent no longer: the seat is given back for a job waiting on that agent.
  assert_eq!(seat_state(&scratch, 26).await, 1);
  agency_jobs::control::work::paused_seats_given_back(&ground).await;
  assert_eq!(seat_state(&scratch, 26).await, 0);

  // Its next send takes the checkout again before it goes out and leaves the parked state.
  let (status, member) = review(port, agent, 26, "reject", Some("Do it again.")).await;

  assert_eq!(status, 200, "{member}");

  let member = until_state(port, 26, "stopped").await;

  assert_eq!(member["review"]["parked"], false, "{member}");
}

// One question is one row told once (docs/job-review.md, 「The owner's word」): an escalation made again after its
// question landed but its answer was lost takes the question that waits; with no reply it stays open and the job
// waits on it; a settling reply alone lets the review move; and a question already answered is never taken again.
#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_made_again_asks_the_owner_once_and_waits_until_a_reply_settles_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "asking-once-agent";
  let words = Some("Is the colour his call?");
  let first = format!("{QUESTION_OWED}1");

  peers.lock().unwrap().items.insert(67, item(67, "leased", json!({ "scope": "-670" })));
  settings::set(db, CURSOR_KEY, "0").await.unwrap();
  running(&scratch, "worker-q", 27, 67, &[]).await;
  agency_jobs::job_review::reported(&ground, 27, "Done, but one matter is the owner's.", None, true).await;
  scratch.run(r#"UPDATE "jobs" SET "rejections" = 10 WHERE "id" = 27"#, vec![]).await;

  // The question lands, but its answer is lost on the way back.
  peers.lock().unwrap().lost.insert("POST /questions".to_owned());

  let (status, refused) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, refused["code"].as_str()), (502, Some("upstream-failed")), "{refused}");
  peers.lock().unwrap().lost.clear();

  // Made again, the escalation takes the question that waits rather than asking the owner a second time.
  let (status, member) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, &member["review"]["question"]), (200, &json!(1)), "{member}");
  assert_eq!(peers.lock().unwrap().questions.len(), 1, "one question, one row");

  // The escalation goes to the supervisor, which settles it or puts it to the owner in its own words, with the
  // choice the work needs as its recommendation.
  {
    let held = peers.lock().unwrap();
    let asked = held
      .calls
      .iter()
      .find(|call| call.method.as_str() == "POST" && call.path == "/questions")
      .expect("the question asked");

    assert_eq!(asked.body["addressee"], "supervisor");
    assert_eq!(asked.body["choices"].as_array().map(Vec::len), Some(2), "a choice is offered");
    assert_eq!(
      asked.body["recommendation"]["answer"], asked.body["choices"][1],
      "taking it moves the work"
    );
    assert_eq!(asked.bearer.as_deref(), Some("supervisors-token"));
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told = peers.lock().unwrap().instructed();
  let questions_told: Vec<_> = told
    .iter()
    .filter(|said| said["kind"].as_str().is_some_and(|kind| kind.starts_with(QUESTION_OWED)))
    .collect();

  assert_eq!(questions_told.len(), 1, "told once: {questions_told:?}");

  // With no reply the question stays open: nothing here moves its state, and the job waits on it.
  {
    let held = peers.lock().unwrap();

    assert_eq!(held.questions[0]["state"], "open");
    assert!(
      !held
        .calls
        .iter()
        .any(|call| call.method.as_str() == "PATCH" && call.path.starts_with("/questions"))
    );
  }
  assert_eq!(read(port, 27).await["review"]["question"], json!(1));
  assert!(!owed(db, &first).await.unwrap().is_empty(), "its instruction still owed");

  // A settling reply answers it: the instruction is let go and the owner's word comes back as the check due.
  peers.lock().unwrap().settle(1, "Send the work back");
  pass(db, &vars).await.unwrap();

  assert!(owed(db, &first).await.unwrap().is_empty(), "its instruction let go");

  let member = read(port, 27).await;

  assert_eq!(
    (&member["state"], &member["review"]["question"]),
    (&json!("reviewing"), &Value::Null),
    "{member}"
  );

  // The same words put to the owner again once he answered are a new question: an answered one is never taken.
  let (status, member) = review(port, agent, 27, "escalate", words).await;

  assert_eq!((status, &member["review"]["question"]), (200, &json!(2)), "{member}");
  assert_eq!(peers.lock().unwrap().questions.len(), 2);
}

// One send's ask of a job's seat, as the job's send asks it: under the job's owner, at its checkout, naming the
// one agent its item names.
fn send_ask(job: i64, send: i64, agent: &str) -> Asked<'_> {
  Asked {
    request_key: format!("job-{job}-{send}-1"),
    owner: format!("{}{job}", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/seated"),
      fixed: None,
      agent: Some(agent),
    },
    ..Asked::default()
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_under_review_keeps_its_agent_from_a_waiting_job_and_its_next_stage_runs_on_its_own_seat() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  deepseek_balance(&ground, 5.0).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();
  let active = async |token: &str| dispatch::request(db, token).await.unwrap().unwrap().state == "active";

  // The first job's first stage is let in on the agent its item names.
  running(&scratch, "worker-first", 31, 71, &["Implement", "Verify"]).await;

  let first = let_in_seat(work::job_seat(&ground, 31, &send_ask(31, 1, agent))).await;

  assert_eq!(first.seat.as_deref(), Some(agent));

  // A second job naming the same agent waits for it.
  let second = dispatch::enqueue(&ground, &send_ask(32, 1, agent), dispatch::JOB, async |_, _| Ok(()))
    .await
    .unwrap();

  assert!(dispatch::acquire(&ground, &second).await.unwrap().is_none());

  // The first stage's send runs, its run seen standing by the line's pass, then ends with its report: the pass
  // reads that run gone, and agency restarts while the job stands under review.
  let mut standing = std::collections::HashSet::new();

  standing.insert("job-31".to_owned());

  for seen in [standing, std::collections::HashSet::new()] {
    let leases = dispatch::bound_leases(db).await.unwrap();

    dispatch::release_ended(db, &ground.events, &leases, &seen).await.unwrap();
  }

  agency_jobs::job_review::reported(&ground, 31, "Stage 1 is implemented.", None, true).await;
  dispatch::release_every_session(db, &ground.events).await.unwrap();
  work::paused_seats_given_back(&ground).await;

  assert!(active(&first.token).await, "the first job keeps its seat under review");

  let asked_again = dispatch::request(db, &second.token).await.unwrap().unwrap();

  assert!(
    dispatch::acquire(&ground, &asked_again).await.unwrap().is_none(),
    "the waiting job is not let in on the agent of a job under review (docs/role-agents.md, 「When an agent is busy」)"
  );

  // The first job's next stage goes out on the seat it holds, asking nothing.
  let next = let_in_seat(work::job_seat(&ground, 31, &send_ask(31, 2, agent))).await;

  assert_eq!(next.token, first.token, "the next stage runs on the seat its first stage held");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-31'"#, vec![])
      .await,
    1,
    "the next stage asks for no slot of its own"
  );
  assert!(active(&first.token).await, "the first job holds the agent's seat");
}

// A stage that names its own agent runs on that agent, and the job's row moves to it before its send goes out
// (docs/repositories.md, 「An agent an item names」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_another_agent_moves_the_job_onto_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('stage-one', 'worker', 'registered', 'example-one'),
                ('stage-two', 'worker', 'registered', 'example-two')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-s", 51, 111, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": "stage-one", "model": null, "role": "worker" },
      "implementation": { "agent": "stage-two", "model": null, "role": "worker" },
      "verification": { "agent": "stage-one", "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "stage_taken" = $3, "item_agent" = 'stage-one', "role" = 'worker',
           "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 51"#,
      vec![
        json!(fixed_plan()).to_string().into(),
        seats.to_string().into(),
        json!({
          "1": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" }
        })
        .to_string()
        .into(),
      ],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    51,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_agent", "role", "item_provider", "item_model" FROM "jobs" WHERE "id" = 51"#,
    vec![51.into()],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(row.try_get::<Option<String>>("", "item_agent").unwrap().as_deref(), Some("stage-two"));
  assert_eq!(row.try_get::<String>("", "role").unwrap(), "worker");
  assert_eq!(
    row.try_get::<Option<String>>("", "item_provider").unwrap().as_deref(),
    Some("registered")
  );
  assert_eq!(
    row.try_get::<Option<String>>("", "item_model").unwrap().as_deref(),
    Some("example-two"),
    "the stage's agent's road is the job's"
  );
  assert_eq!(
    taken(&scratch, 51).await,
    json!({
      "1": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" },
      "2": { "role": "worker", "agent": "stage-two", "provider": "registered", "model": "example-two" },
    }),
    "the stage keeps its own seat beside the first stage's, rather than over it"
  );
}

// The stage wait record kept for a job's stage, none where none stands.
async fn stage_wait(scratch: &Scratch, job: i64, key: &str) -> Option<Value> {
  let text = settings::get(scratch.db(), &format!("stage_seat_wait:{job}:{key}")).await.unwrap()?;

  Some(serde_json::from_str(&text).unwrap())
}

// Waits until the job's stage wait stands, and answers its record.
async fn wait_written(scratch: &Scratch, job: i64, key: &str) -> Value {
  tokio::time::timeout(Duration::from_secs(30), async {
    loop {
      if let Some(wait) = stage_wait(scratch, job, key).await {
        return wait;
      }

      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the stage waits for its supervisor")
}

// The supervisor names `agent` for the job's stage `key`, as a move writes its kept stage seats.
async fn name_stage(scratch: &Scratch, job: i64, key: &str, agent: &str) {
  let row =
    store::one(scratch.db(), r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
      .await
      .unwrap()
      .unwrap();
  let mut seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  seats["stages"][key]["agent"] = json!(agent);

  scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" = $2 WHERE "id" = $1"#,
      vec![job.into(), seats.to_string().into()],
    )
    .await;
}

// A stage that names a model alone asks the line for no seat by that model: it waits for its supervisor to name
// its agent, with the model it names kept in its wait (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_a_model_waits_for_its_supervisor_to_name_its_agent() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  running(&scratch, "worker-m", 52, 112, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": "deepseek-flash", "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'scout-01', "role" = 'worker',
           "item_provider" = 'deepseek', "item_model" = 'example-one' WHERE "id" = 52"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    52,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 52, "implementation").await;

  assert_eq!(wait["job"], 52, "{wait}");
  assert_eq!(wait["key"], "implementation", "{wait}");
  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], "deepseek-flash", "{wait}");
  assert_eq!(wait["place"], "todo", "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-52'"#, vec![])
      .await,
    0,
    "no slot is asked for a model alone"
  );

  let row = store::one(scratch.db(), r#"SELECT "item_agent" FROM "jobs" WHERE "id" = 52"#, vec![52.into()])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "item_agent").unwrap(),
    None,
    "the stage before's agent is given up while the stage waits"
  );

  carried.abort();
  let _ = carried.await;
}

// A stage naming a model whose seats of its role are all switched off lets the model go and waits for its
// supervisor to name an agent, then goes out on that agent's own road (docs/repositories.md, 「A model no seat
// runs」, docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_a_model_no_seat_runs_waits_for_its_supervisor_and_goes_out_as_its_role() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled")
         VALUES ('switched-off', 'worker', 'registered', 'model-no-seat-runs', 0)"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-m", 57, 117, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": "model-no-seat-runs", "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'scout-01', "role" = 'scout',
           "item_provider" = 'deepseek', "item_model" = 'example-one' WHERE "id" = 57"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let named: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents"
       WHERE "role" = 'worker' AND "enabled" = 1 AND "rest" = 0 AND "declared" = 0
         AND "model" = 'deepseek-flash'
       ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    57,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 57, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], Value::Null, "the model no seat runs is let go: {wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-57'"#, vec![])
      .await,
    0,
    "no slot is asked while the stage waits"
  );

  name_stage(&scratch, 57, "implementation", &named).await;
  tokio::time::timeout(Duration::from_secs(30), carried)
    .await
    .expect("the stage goes out once its supervisor names its agent")
    .unwrap();

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_agent", "item_model" FROM "jobs" WHERE "id" = 57"#,
    vec![57.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let agent = row.try_get::<Option<String>>("", "item_agent").unwrap();
  let model = row.try_get::<Option<String>>("", "item_model").unwrap();

  assert_eq!(
    agent.as_deref(),
    Some(named.as_str()),
    "the stage runs on the agent its supervisor named"
  );
  assert!(
    model.as_deref().is_some_and(|model| model != "model-no-seat-runs"),
    "the stage goes out on the agent's own road, not the model no seat runs: {model:?}"
  );

  // The stage's next send reads the let-go model as a stage naming an agent does: it keeps the road it went out
  // on.
  work::carry_review_send(
    ground,
    Some(StandIn::answering(&[("The stage is done again.", "s-2")])),
    57,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage again.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  let again =
    store::one(scratch.db(), r#"SELECT "item_model" FROM "jobs" WHERE "id" = 57"#, vec![57.into()])
      .await
      .unwrap()
      .unwrap()
      .try_get::<Option<String>>("", "item_model")
      .unwrap();

  assert_eq!(again, model, "the next send of the stage keeps the road its first send went out on");
}

// A job whose row keeps a model whose seats of its role are all switched off — one a stage of it was let in on
// before that seat was switched off — waits for its supervisor to name an agent and then goes out as that agent's
// road rather than on the model for good (docs/repositories.md, 「A model no seat runs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_send_kept_on_a_model_no_seat_runs_waits_for_its_supervisor_and_goes_out_as_its_role() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled")
         VALUES ('switched-off', 'worker', 'registered', 'model-no-seat-runs', 0)"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-m", 58, 118, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = NULL, "role" = 'worker',
           "item_provider" = 'registered', "item_model" = 'model-no-seat-runs' WHERE "id" = 58"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let named: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents"
       WHERE "role" = 'worker' AND "enabled" = 1 AND "rest" = 0 AND "declared" = 0
         AND "model" = 'deepseek-flash'
       ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    58,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 58, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-58'"#, vec![])
      .await,
    0,
    "no slot is asked while the stage waits"
  );

  name_stage(&scratch, 58, "implementation", &named).await;
  tokio::time::timeout(Duration::from_secs(30), carried)
    .await
    .expect("the stage goes out once its supervisor names its agent")
    .unwrap();

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_agent", "item_model" FROM "jobs" WHERE "id" = 58"#,
    vec![58.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let agent = row.try_get::<Option<String>>("", "item_agent").unwrap();
  let model = row.try_get::<Option<String>>("", "item_model").unwrap();

  assert_eq!(agent.as_deref(), Some(named.as_str()));
  assert!(
    model.as_deref().is_some_and(|model| model != "model-no-seat-runs"),
    "the send goes out on the named agent's road, not the model no seat runs: {model:?}"
  );
}

// A job's send asking for a seat of its role, on the road its send goes out on; `agent` names the one seat it
// asks for alone where it names one (docs/role-agents.md, 「Which agent a run takes」).
fn stage_ask<'a>(job: i64, agent: Option<&'a str>) -> Asked<'a> {
  Asked {
    request_key: format!("job-{job}-stage"),
    owner: format!("{}{job}", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/seated"),
      fixed: Some(agency_server::order::Entry {
        provider: "deepseek".into(),
        account: None,
        model: "deepseek-flash".into(),
        effort: None,
        thinking: None,
        thinking_budget: None,
        answer_tokens: None,
        advisor: None,
      }),
      agent,
    },
    place_key: Some("seated"),
    seat_place: Some("todo"),
    account: None,
    ..Asked::default()
  }
}

// One seat of the worker role kept busy by another job's active seat, so a stage's line passes it over.
async fn kept_busy(scratch: &Scratch, token: &str, seat: &str) {
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ($1, $1, 'job-999999', 'job', 'worker', '/checkouts/busy', 'deepseek', 'deepseek-flash', '', 1,
           'active', 0, 'foreground', $2)"#,
      vec![token.into(), seat.into()],
    )
    .await;
}

// A stage that names no agent waits for its supervisor to name one rather than taking the first seat of its role
// standing free at its send's start, and gives up the seat its row carried from the stage before
// (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_no_agent_waits_for_its_supervisor_rather_than_taking_a_free_seat_of_its_role() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  let agents = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap();
  let busy = agents[0].name.clone();

  kept_busy(&scratch, "busy-seat", &busy).await;
  running(&scratch, "worker-a", 53, 113, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = $3, "role" = 'worker', "item_provider" = 'deepseek',
           "item_model" = 'deepseek-flash' WHERE "id" = 53"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into(), busy.clone().into()],
    )
    .await;

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    53,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 53, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-53'"#, vec![])
      .await,
    0,
    "the stage asks no slot of its role, though a seat of its role stands free"
  );

  let row = store::one(scratch.db(), r#"SELECT "item_agent" FROM "jobs" WHERE "id" = 53"#, vec![53.into()])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "item_agent").unwrap(),
    None,
    "the seat the row carried from the stage before is given up"
  );

  carried.abort();
  let _ = carried.await;
}

// A stage of a project queue's job that names no agent waits for its supervisor in its project's place rather than
// asking the line for a seat, though a project seat of its role stands free (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_project_job_s_stage_naming_no_agent_waits_for_its_supervisor_in_its_project() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "place")
         VALUES ('worker-p3', 'worker', 'deepseek', 'deepseek-flash', 'project-3')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-a", 57, 117, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "project-3",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "worker" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = NULL, "role" = 'worker', "item_provider" = 'deepseek',
           "item_model" = 'deepseek-flash' WHERE "id" = 57"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    57,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let wait = wait_written(&scratch, 57, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["place"], "project-3", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-57'"#, vec![])
      .await,
    0,
    "no seat of the project or the global place is asked while the stage waits"
  );

  carried.abort();
  let _ = carried.await;
}

// A running job whose next stage runs as a role its project's queue holds no seat of waits there, as the queue's
// item does: it gives back the seat of the stage before, names the role and the queue as its wait though a global
// seat of the role stands free, waits for its supervisor once the project seats one, and goes on once the
// supervisor names that seat (docs/role-slots.md, 「A stage with no seat」, docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_whose_role_has_no_seat_in_its_project_waits_there_until_one_stands_and_then_for_its_supervisor()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  deepseek_balance(&ground, 5.0).await;
  running(&scratch, "worker-a", 59, 119, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "project-3",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": null, "model": null, "role": "worker" },
      "verification": { "agent": null, "model": null, "role": "worker" }
    }
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = NULL, "role" = 'scout' WHERE "id" = 59"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;
  // The seat the stage before held.
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('before', 'before', $1, 'job', 'scout', '/checkouts/worker-a', 'deepseek', 'deepseek-flash', '', 1,
           'active', 0, 'foreground', 'scout-p3')"#,
      vec![format!("{}59", dispatch::JOB_OWNER).into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions),
    59,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));
  let port = front(ground.clone()).await;
  let waiting = tokio::time::timeout(std::time::Duration::from_secs(30), async {
    loop {
      let member = read(port, 59).await;

      // The two stand on one row and are read one after the other, so both are waited for.
      if member["jobWaiting"]["for"] == "seat" && member["heldFor"].is_string() {
        return member;
      }

      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the job holds at its stage");

  assert_eq!(
    (&waiting["jobWaiting"]["seat"], &waiting["jobWaiting"]["place"], &waiting["heldFor"]),
    (
      &json!("worker"),
      &json!("project-3"),
      &json!("the queue project-3 holds no worker seat that could take it")
    ),
    "{waiting}"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "state" IN ('waiting', 'active')"#,
        vec![],
      )
      .await,
    0,
    "the seat of the stage before is given back, and no global seat is asked"
  );

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "place")
         VALUES ('worker-p3', 'worker', 'deepseek', 'deepseek-flash', 'project-3')"#,
      vec![],
    )
    .await;
  let wait = wait_written(&scratch, 59, "implementation").await;

  assert_eq!(wait["role"], "worker", "{wait}");
  assert_eq!(wait["place"], "project-3", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "state" IN ('waiting', 'active')"#,
        vec![],
      )
      .await,
    0,
    "no seat is asked once one stands: the stage waits for its supervisor"
  );

  name_stage(&scratch, 59, "implementation", "worker-p3").await;
  tokio::time::timeout(std::time::Duration::from_secs(30), carried)
    .await
    .expect("the job goes on once its supervisor names the seat")
    .unwrap();

  let let_in = store::one(
    scratch.db(),
    r#"SELECT "seat" FROM "role_slot_requests" WHERE "owner" = 'job-59' AND "token" <> 'before'"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(let_in.try_get::<Option<String>>("", "seat").unwrap().as_deref(), Some("worker-p3"));
  assert_eq!(read(port, 59).await["heldFor"], Value::Null);
  assert_eq!(stage_wait(&scratch, 59, "implementation").await, None);
}

// A stage that names no agent waits while every seat of its role is busy, and is let in on the first seat to
// free: no seat of its role is pinned while another stands empty (docs/role-slots.md, 「The line」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_no_agent_is_let_in_on_the_first_seat_of_its_role_to_free() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;

  deepseek_balance(&ground, 5.0).await;
  let agents = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap();

  for (at, agent) in agents.iter().enumerate() {
    kept_busy(&scratch, &format!("busy-{at}"), &agent.name).await;
  }

  let asked = stage_ask(61, None);
  let request = dispatch::enqueue(&ground, &asked, dispatch::JOB, async |_, _| Ok(())).await.unwrap();

  assert!(
    dispatch::acquire(&ground, &request).await.unwrap().is_none(),
    "every seat of its role is busy, so it waits"
  );

  // The first seat frees, and the waiting ask is let in on it.
  scratch
    .run(
      r#"UPDATE "role_slot_requests" SET "state" = 'released' WHERE "token" = 'busy-0'"#,
      vec![],
    )
    .await;

  let waiting = dispatch::request(&ground.db, &request.token).await.unwrap().unwrap();
  let let_in = dispatch::acquire(&ground, &waiting).await.unwrap().unwrap();

  assert_eq!(let_in.seat.as_deref(), Some(agents[0].name.as_str()));
}

// A stage that names its agent waits for that agent alone, however many other seats of its role stand free
// (docs/role-agents.md, 「Which agent a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_naming_a_seat_waits_for_that_seat_alone() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;

  deepseek_balance(&ground, 5.0).await;
  let agents = agency_server::role_agents::of_role(&ground.db, "worker").await.unwrap();
  let named = agents[0].name.clone();

  kept_busy(&scratch, "busy-named", &named).await;

  let asked = stage_ask(62, Some(named.as_str()));
  let request = dispatch::enqueue(&ground, &asked, dispatch::JOB, async |_, _| Ok(())).await.unwrap();

  assert!(
    dispatch::acquire(&ground, &request).await.unwrap().is_none(),
    "it waits for the seat it names alone though another seat of its role is free"
  );

  scratch
    .run(
      r#"UPDATE "role_slot_requests" SET "state" = 'released' WHERE "token" = 'busy-named'"#,
      vec![],
    )
    .await;

  let waiting = dispatch::request(&ground.db, &request.token).await.unwrap().unwrap();
  let let_in = dispatch::acquire(&ground, &waiting).await.unwrap().unwrap();

  assert_eq!(let_in.seat.as_deref(), Some(named.as_str()));
}

// A stage that settles on the seat the job already holds is kept under its own number all the same, so a plan
// whose stages run on one agent still answers each stage with its own seat (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_keeps_the_seat_it_holds_records_it_as_its_own() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('stage-one', 'worker', 'registered', 'example-one')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-k", 53, 113, &["one", "two", "three"]).await;
  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": "stage-one", "model": null, "role": "worker" },
      "implementation": { "agent": "stage-one", "model": null, "role": "worker" },
      "verification": { "agent": "stage-one", "model": null, "role": "worker" }
    }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work', "review_stages" = $1,
           "stage_seats" = $2, "item_agent" = 'stage-one', "role" = 'worker',
           "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 53"#,
      vec![json!(fixed_plan()).to_string().into(), seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    53,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  assert_eq!(
    taken(&scratch, 53).await,
    json!({
      "2": { "role": "worker", "agent": "stage-one", "provider": "registered", "model": "example-one" }
    }),
    "the stage moved onto no new agent, yet its own seat stands kept under its own number"
  );
}

// A read of the job answers each stage of the plan, in its order, with the seat its own send took; the stage
// under way, which settled its seat before the job kept them one by one, is answered from the seat its row
// still holds (docs/job-review.md, 「Stages」, `docs/api.md`, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_answers_each_stage_with_the_seat_its_own_send_took() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-r", 54, 114, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = 'verifier-a', "role" = 'verifier', "item_provider" = 'registered',
           "item_model" = 'check-model', "stage_taken" = $1 WHERE "id" = 54"#,
      vec![
        json!({
          "1": { "role": "scout", "agent": "scout-a", "provider": "registered", "model": "find-model" },
          "2": { "role": "coder", "agent": "coder-a", "provider": "registered", "model": "work-model" },
        })
        .to_string()
        .into(),
      ],
    )
    .await;

  assert_eq!(
    read(port, 54).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": "scout-a", "provider": "registered",
        "model": "find-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "implementation", "role": "coder", "agent": "coder-a", "provider": "registered",
        "model": "work-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "verification", "role": "verifier", "agent": "verifier-a", "provider": "registered",
        "model": "check-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
    ]),
    "each stage answers with the seat its own send took, and the stage under way with the seat its row holds"
  );
}

// A stage the job has not reached is answered too: the role its plan names, no seat, and `taken` false
// (`docs/api.md`, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_the_job_has_not_reached_answers_with_its_role_alone() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-u", 55, 115, &fixed_plan(), 1).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = 'scout-a', "role" = 'scout', "item_provider" = 'registered',
           "item_model" = 'find-model' WHERE "id" = 55"#,
      vec![],
    )
    .await;

  assert_eq!(
    read(port, 55).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": "scout-a", "provider": "registered",
        "model": "find-model", "taken": true, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "implementation", "role": "coder", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": null
      },
      {
        "key": "verification", "role": "verifier", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": null
      },
    ]),
    "the stages behind the one under way name no seat yet"
  );
}

// Where the investigation divided the work, every stage of the plan says how many parts there are, and each
// implementation names the part it works and its place among them; the investigation divided the work and the
// verification checks the whole, so neither works a part (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_names_the_part_each_stage_works() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let parts = ["The road in", "The road out"];
  let review = &policy::job_review::JOB_REVIEW;
  let mut stages: Vec<String> = vec![review.pipeline.node[0].instruction.clone()];

  for (at, part) in parts.iter().enumerate() {
    let index = (at + 1).to_string();
    let count = parts.len().to_string();
    let fills = [("index", index.as_str()), ("count", count.as_str()), ("part", part)];

    stages.push(policy::fill_marks(&review.part_work, &fills));
  }

  stages.push(review.pipeline.node[2].instruction.clone());

  running_at(&scratch, "worker-p", 56, 116, &stages.iter().map(String::as_str).collect::<Vec<_>>(), 2)
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $1, "item_agent" = 'coder-a', "role" = 'coder',
           "item_provider" = 'registered', "item_model" = 'work-model' WHERE "id" = 56"#,
      vec![json!(parts).to_string().into()],
    )
    .await;

  assert_eq!(
    read(port, 56).await["review"]["stageSeats"],
    json!([
      {
        "key": "investigation", "role": "scout", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": 2
      },
      {
        "key": "implementation", "role": "coder", "agent": "coder-a", "provider": "registered",
        "model": "work-model", "taken": true, "part": "The road in", "partIndex": 1, "parts": 2
      },
      {
        "key": "implementation", "role": "coder", "agent": null, "provider": null, "model": null,
        "taken": false, "part": "The road out", "partIndex": 2, "parts": 2
      },
      {
        "key": "verification", "role": "verifier", "agent": null, "provider": null, "model": null,
        "taken": false, "part": null, "partIndex": null, "parts": 2
      },
    ]),
    "each stage names the part it works, and the stage under way the seat its row holds"
  );
}

// The nodes of the interleaved plan in the order a job of two parts reaches them, the investigation, each part's
// implementation and review in turn, and the verification.
const INTERLEAVED: [&str; 6] = [
  "investigation",
  "implementation",
  "part_review",
  "implementation",
  "part_review",
  "verification",
];

// A job of two parts on `worker` whose row names the interleaved plan, standing at `stage`.
async fn interleaved_job(scratch: &Scratch, worker: &str, job: i64, item: i64, stage: i64) {
  agency_jobs::pipeline_graph::install(crate::server::pipeline_graph::interleaved()).unwrap();
  running_at(scratch, worker, job, item, &INTERLEAVED, stage).await;

  let node = |state: &str, part: i64| json!({ "state": state, "part": part, "loops": 0, "run": null });
  let nodes = json!({ "pipeline": "Interleaved test", "version": 1, "nodes": {
    "investigation": node("done", 1),
    "implementation": node("done", 1),
    "part_review": node("running", 1),
    "verification": node("waiting", 1),
  } });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $2, "review_nodes" = $3 WHERE "id" = $1"#,
      vec![
        job.into(),
        json!(["The road in", "The road out"]).to_string().into(),
        nodes.to_string().into(),
      ],
    )
    .await;
}

// A plan whose parts take turns with their reviews names, for each stage, the role of the node whose seat its sends
// run on and the part its place in the line is, not a part counted from the plan's length
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_read_names_the_seat_and_the_part_of_each_stage_of_an_interleaved_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  interleaved_job(&scratch, "worker-il", 57, 117, 3).await;
  scratch.run(r#"UPDATE "jobs" SET "role" = 'coder' WHERE "id" = 57"#, vec![]).await;

  let seats = read(port, 57).await["review"]["stageSeats"].clone();
  let stages: Vec<Value> = seats
    .as_array()
    .unwrap()
    .iter()
    .map(|seat| json!([seat["key"], seat["role"], seat["part"], seat["partIndex"], seat["parts"]]))
    .collect();

  assert_eq!(
    stages,
    vec![
      json!(["investigation", "scout", null, null, 2]),
      json!(["implementation", "coder", "The road in", 1, 2]),
      json!(["part_review", "coder", "The road in", 1, 2]),
      json!(["implementation", "coder", "The road out", 2, 2]),
      json!(["part_review", "coder", "The road out", 2, 2]),
      json!(["verification", "verifier", null, null, 2]),
    ],
    "{seats}"
  );
}

// The stage of a review runs on the seat of the node it examines: its sends take the implementation's seat and
// keep it under the review's own number (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_review_stage_settles_the_seat_of_the_node_it_examines() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('coder-seat', 'worker', 'registered', 'example-one')"#,
      vec![],
    )
    .await;
  interleaved_job(&scratch, "worker-is", 58, 118, 3).await;

  let seats = json!({
    "place": "todo",
    "account": null,
    "stages": { "implementation": { "agent": "coder-seat", "model": null, "role": "worker" } }
  });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'work', "stage_seats" = $1, "item_agent" = 'coder-seat',
           "role" = 'worker', "item_provider" = 'registered', "item_model" = 'example-one' WHERE "id" = 58"#,
      vec![seats.to_string().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    58,
    agency_jobs::job_review::ReviewSend {
      words: "Review the part.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  assert_eq!(
    taken(&scratch, 58).await,
    json!({
      "3": { "role": "worker", "agent": "coder-seat", "provider": "registered", "model": "example-one" }
    }),
    "the review took the seat of the implementation it examines, which its own node names none of"
  );
}

// A job of two parts running the interleaved plan, standing at `stage` with `loops` of the review's `fail` edge taken.
async fn interleaved_at(scratch: &Scratch, worker: &str, job: i64, item: i64, stage: i64, loops: i64) {
  let pipeline = crate::server::pipeline_graph::interleaved();
  let mut nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(stage), 6).unwrap();

  nodes.nodes.get_mut("part_review").unwrap().loops = loops;
  agency_jobs::pipeline_graph::install(pipeline).unwrap();
  running_at(scratch, worker, job, item, &INTERLEAVED, stage).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parts" = $2, "review_nodes" = $3,
           "review_session" = '{"provider":"registered","model":"narrow","session":"s-part"}'
         WHERE "id" = $1"#,
      vec![
        job.into(),
        json!(["The road in", "The road out"]).to_string().into(),
        serde_json::to_string(&nodes).unwrap().into(),
      ],
    )
    .await;
}

// The nodes the job's row keeps standing as running, with the part each runs.
async fn running_nodes(scratch: &Scratch, job: i64) -> Vec<(String, i64)> {
  let row = store::one(
    scratch.db(),
    r#"SELECT "review_nodes" AS "n" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let nodes: Value = serde_json::from_str(&row.try_get::<String>("", "n").unwrap()).unwrap();

  nodes["nodes"]
    .as_object()
    .unwrap()
    .iter()
    .filter(|(_, at)| at["state"] == "running")
    .map(|(key, at)| (key.clone(), at["part"].as_i64().unwrap()))
    .collect()
}

// A part's implementation that ends with a review node behind it hands its report to that review: the report
// stands under the implementation's stage, the job stands at the review's stage with the check due and the
// supervisor told, and the session the part's send left is kept for the rework (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_ending_at_a_review_node_stands_the_job_at_its_check() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(171, item(171, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv1", 71, 171, 2, 0).await;
  said_done(&ground, 71, &[]).await;
  agency_jobs::job_review::reported(&ground, 71, "The road in is written.", None, true).await;

  let member = read(port, 71).await;

  assert_eq!(member["state"], "reviewing", "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["check"], &member["review"]["round"]),
    (&json!(3), &json!("promises"), &json!(1)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 71).await, [("part_review".to_owned(), 1)]);

  let entries = peers.lock().unwrap().reviews[&171].clone();
  let report = entries.iter().find(|entry| entry["kind"] == "report").expect("the report is entered");

  assert_eq!((&report["stage"], &report["body"]), (&json!(2), &json!("The road in is written.")));

  assert_eq!(
    last_order(&peers).as_deref(),
    Some("Job#171 review: job 71, stage 3/6, round 1, check promises")
  );

  let kept =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 71"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert!(
    kept.is_some_and(|session| session.contains("s-part")),
    "the part's session stays for the rework"
  );
}

// A part reworked after a rejection, whose report comes back to the review node, stands at the review in round 1:
// the round the rework ran in is the implementation's, not the review's.
#[tokio::test(flavor = "multi_thread")]
async fn a_reworked_part_reaches_its_review_node_in_the_first_round() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(179, item(179, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv9", 79, 179, 2, 1).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_round" = 2, "rejections" = 1 WHERE "id" = 79"#, vec![])
    .await;
  said_done(&ground, 79, &[]).await;
  agency_jobs::job_review::reported(&ground, 79, "The road in is mended.", None, true).await;

  let member = read(port, 79).await;

  assert_eq!(
    (&member["review"]["stage"], &member["review"]["round"], &member["review"]["rejections"]),
    (&json!(3), &json!(1), &json!(1)),
    "{member}"
  );
  assert_eq!(
    last_order(&peers).as_deref(),
    Some("Job#179 review: job 79, stage 3/6, round 1, check promises")
  );
}

// A report that said nothing and left files outside a commit still ends at the review node, the review told what
// was found with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_that_did_not_say_its_step_done_still_goes_to_the_review_node_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(172, item(172, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv2", 72, 172, 2, 0).await;
  agency_jobs::job_review::reported(&ground, 72, "The road in is half written.", None, true).await;

  assert_eq!(read(port, 72).await["review"]["stage"], json!(3));
  assert!(
    last_entry(&peers, 172).contains(&policy::job_review::JOB_REVIEW.run_on_unsaid),
    "{}",
    last_entry(&peers, 172)
  );
}

// A rejection at a review node goes back along its `fail` edge to the implementation of the same part, and the send
// that carries it works that stage, which the job's row stands at; the count of rejections moves on.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_at_a_review_node_sends_the_part_back_to_its_implementation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-review-agent";

  peers.lock().unwrap().items.insert(173, item(173, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv3", 73, 173, 2, 0).await;
  said_done(&ground, 73, &[]).await;
  agency_jobs::job_review::reported(&ground, 73, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 73, "reject", Some("The road in has no test.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["rejections"], &member["review"]["round"]),
    (&json!(2), &json!(1), &json!(2)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 73).await, [("implementation".to_owned(), 1)]);
  assert_eq!(stands(&scratch, 73).await["step"], "work");

  // This ground stands no places, so the rework's send fails as it goes out; that it went out is what is read.
  until_state(port, 73, "stopped").await;
}

// A pass at a review node hands the next part's implementation over, with the review's report as its content.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_at_a_review_node_hands_the_next_part_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-pass-agent";

  peers.lock().unwrap().items.insert(174, item(174, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv4", 74, 174, 2, 0).await;
  said_done(&ground, 74, &[]).await;
  agency_jobs::job_review::reported(&ground, 74, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 74, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["rejections"]),
    (&json!(4), &json!(0)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 74).await, [("implementation".to_owned(), 2)]);

  until_state(port, 74, "stopped").await;
}

// A rejection at a review node whose `fail` edge was taken its most is put to the supervisor as a question, and the
// work is not sent back.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_past_the_most_of_a_review_node_s_edge_is_put_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-bounded-agent";

  peers
    .lock()
    .unwrap()
    .items
    .insert(175, item(175, "leased", json!({ "scope": "-1750" })));
  interleaved_at(&scratch, "worker-rv5", 75, 175, 2, 2).await;
  said_done(&ground, 75, &[]).await;
  agency_jobs::job_review::reported(&ground, 75, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 75, "reject", Some("The road in still has no test.")).await;

  assert_eq!(
    (status, &member["review"]["stage"], &member["review"]["rejections"]),
    (200, &json!(3), &json!(0)),
    "{member}"
  );
  assert_eq!(member["review"]["question"], json!(1), "{member}");
  assert_eq!(stands(&scratch, 75).await["stage"], 3);

  let held = peers.lock().unwrap();
  let asked = held
    .calls
    .iter()
    .find(|call| call.method.as_str() == "POST" && call.path == "/questions")
    .expect("the question asked");

  assert_eq!(asked.body["addressee"], "supervisor");
}

// A verification that fails sends the work back to the last part's implementation, whose report goes to that part's
// review node again: the job stands at the stage of the second review.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_verification_sends_the_last_part_back_and_its_report_returns_to_its_review() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(176, item(176, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv6", 76, 176, 6, 0).await;
  agency_jobs::job_review::reported(&ground, 76, "The change does not pass.", None, true).await;

  assert_eq!(stands(&scratch, 76).await["stage"], 4, "back to the second part's implementation");
  assert_eq!(running_nodes(&scratch, 76).await, [("implementation".to_owned(), 2)]);

  said_done(&ground, 76, &[]).await;
  agency_jobs::job_review::reported(&ground, 76, "The second part is mended.", None, true).await;

  let member = read(port, 76).await;

  assert_eq!(
    (&member["state"], &member["review"]["stage"]),
    (&json!("reviewing"), &json!(5)),
    "{member}"
  );
  assert_eq!(running_nodes(&scratch, 76).await, [("part_review".to_owned(), 2)]);
}

// A question and a correction at a review node's stage work the seat of the node it examines, and a stage that calls
// a tool takes neither (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_question_at_a_review_node_is_carried_and_a_tool_stage_takes_none() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "part-ask-agent";

  peers.lock().unwrap().items.insert(177, item(177, "leased", json!({ "roomId": -5 })));
  interleaved_at(&scratch, "worker-rv7", 77, 177, 2, 0).await;
  said_done(&ground, 77, &[]).await;
  agency_jobs::job_review::reported(&ground, 77, "The road in is written.", None, true).await;

  let (status, member) = review(port, agent, 77, "ask", Some("Why this road?")).await;

  assert_eq!((status, &member["review"]["stage"]), (200, &json!(3)), "{member}");
  assert_eq!(stands(&scratch, 77).await["step"], "question");
  until_state(port, 77, "stopped").await;

  // A tool node's stage: nothing is asked of it.
  let tooled = crate::server::pipeline_graph::with_tool_and_instruction();
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&tooled, Some(2), 5).unwrap();

  agency_jobs::pipeline_graph::install(tooled).unwrap();
  running_at(&scratch, "worker-rv8", 78, 178, &["a", "b", "c", "d", "e"], 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_check" = 'promises', "review_step" = NULL,
           "review_nodes" = $2 WHERE "id" = $1"#,
      vec![78.into(), serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;

  for action in ["ask", "correct"] {
    let (status, refused) = review(port, agent, 78, action, Some("A word.")).await;

    assert_eq!((status, refused["code"].as_str()), (409, Some("tool-node")), "{action}: {refused}");
  }
}

// A check told while the receiver is cut — nothing listening at its address — stays owed with its line whole, and
// once the receiver stands again and agency starts again the line is told: one line naming the item, the job, the
// stage, the round and the check (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_check_owed_across_a_cut_receiver_and_a_restart_is_told_as_its_one_line() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, live) = stand().await;
  // The receiver cut: its address holds nothing that listens, so the first try is refused at the connection.
  let cut = {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();

    format!("http://{}", listener.local_addr().unwrap())
  };
  let mut vars = live.clone();

  vars.insert("BMO_RECEIVER_URL".to_owned(), cut);

  let machine = Machine::with_env(
    vars.iter().map(|(name, value)| (name.clone(), value.clone())).chain([
      ("HOME".to_owned(), home.path().to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
    ]),
    home.path().join("data"),
  );
  let service = Service::new(
    scratch.db().clone(),
    Config::read(|name| HashMap::<String, String>::new().get(name).cloned()).unwrap(),
  );
  let ground = Ground::new(&service, &machine, None);

  peers.lock().unwrap().items.insert(67, item(67, "leased", json!({ "roomId": -5 })));
  scratch
    .run(
      r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
            "thinking", "walked", "added_at", "keeps_research", "languages")
         VALUES ('narrow', 'Narrow', 'served', 200000, 8000, 1, 1, 1, 0, '["English"]')"#,
      vec![],
    )
    .await;
  running(&scratch, "worker-l", 27, 67, &[]).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = '{"provider":"registered","model":"narrow","session":"s-27"}'
         WHERE "id" = 27"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 27, "The work is done, reported in English.", None, true)
    .await;

  assert!(peers.lock().unwrap().instructed().is_empty(), "nothing reached a receiver that was cut");
  assert_eq!(owed(scratch.db(), "job-review:67").await.unwrap().len(), 1, "the check stays owed");

  // The receiver stands again and agency starts again: the owed check is told then, its line whole.
  restarted(scratch.db()).await.unwrap();
  assert_eq!(send_due(scratch.db(), &live).await.unwrap(), 1);

  let told = peers.lock().unwrap().instructed();
  let last = told.last().unwrap();

  assert_eq!(last["kind"], "job-review:67");
  assert_eq!(last["said"]["order"], "Job#67 review: job 27, stage 2/3, round 1, check promises");
}

// A pass may carry the report written again for the person it is for: it stands beside the worker's own words in
// the item's review, moves onto the job's own line and is what the job ends with, and overwrites nothing
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_may_carry_the_report_written_again_for_the_person_it_is_for() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "rewording-chat-agent";

  running_at(&scratch, "worker-w", 41, 81, &fixed_plan(), 2).await;
  agency_jobs::job_review::reported(&ground, 41, "Done. The guard refuses it now.", None, true).await;

  let (status, member) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 41,
      "action": "pass",
      "report": "The work is done: the guard refuses a good command.",
    })),
  )
  .await;

  assert_eq!(status, 200, "{member}");

  let entries = peers.lock().unwrap().reviews[&81].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();
  let of = |kind: &str| -> Vec<&Value> { entries.iter().filter(|entry| entry["kind"] == kind).collect() };

  assert!(kinds.ends_with(&["correction", "pass"]), "{kinds:?}");
  assert_eq!(kinds.iter().filter(|kind| **kind == "correction").count(), 1, "{kinds:?}");
  assert_eq!(of("correction")[0]["body"], "The work is done: the guard refuses a good command.");
  assert_eq!(of("correction")[0]["labels"]["corrects"], "report");
  assert_eq!(
    of("report")[0]["body"],
    "Done. The guard refuses it now.\n\n## What was found\n\n- Its send did not say with `bmo job done` that the \
     step is done, so the step is not taken as done whole.",
    "the worker's own words stand, with what was found beside them"
  );
  assert_eq!(read(port, 41).await["review"]["stage"], json!(3));
}

// A correction hands the job the sentences and moves the round on, and the count of times the work was sent back
// does not move with it (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_correction_goes_to_the_job_and_sends_the_work_back_no_further() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "correcting-chat-agent";

  running(&scratch, "worker-k", 42, 82, &[]).await;
  agency_jobs::job_review::reported(&ground, 42, "Done, with the row saying its words.", None, true).await;

  let (status, member) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 42,
      "action": "correct",
      "text": "i18n/locales/ko.yaml todo.state.awaiting: the row is to say the words of the queue, not its own.",
    })),
  )
  .await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["rejections"], &member["review"]["round"]), (&json!(0), &json!(2)));

  // The sentences go out as a send of the job. This ground stands no places, so the send fails as it goes out;
  // that it went out is what is read.
  until_state(port, 42, "stopped").await;

  let entries = peers.lock().unwrap().reviews[&82].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(kinds.ends_with(&["correction"]), "{kinds:?}");
  assert!(!kinds.contains(&"rejection"), "{kinds:?}");
  assert_eq!(
    entries
      .iter()
      .rev()
      .find(|entry| entry["kind"] == "correction")
      .expect("the correction")["labels"]["corrects"],
    "sentences"
  );
}

// A job of one stage under agency's own review, its report standing and the question agency asks about it out
// at `round`, answered with `answer`, its send having said that the work is done where `said` names the checks owed
// once it is live; agency's own review then makes its move.
async fn answered_to_agency(
  scratch: &Scratch,
  ground: &Arc<Ground>,
  job: i64,
  item: i64,
  round: i64,
  answer: &str,
  said: Option<&[&str]>,
) {
  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(scratch, &format!("worker-{job}"), job, item, &fixed_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'The guard is written.', "review_round" = $2
         WHERE "id" = $1"#,
      vec![job.into(), round.into()],
    )
    .await;

  if let Some(live_checks) = said {
    said_done(ground, job, live_checks).await;
  }

  agency_jobs::job_review::reported(ground, job, answer, None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;
}

// The body of the last report written into an item's review record, where one was written.
fn last_report(peers: &Peers, item: i64) -> Option<String> {
  peers
    .lock()
    .unwrap()
    .reviews
    .get(&item)?
    .iter()
    .rev()
    .find(|entry| entry["kind"] == "report")
    .and_then(|entry| entry["body"].as_str().map(str::to_owned))
}

// The order the orderer was last told, where it was told one.
fn last_order(peers: &Peers) -> Option<String> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .last()
    .and_then(|told| told["said"]["order"].as_str().map(str::to_owned))
}

// The body of the last entry written onto an item's review: the report as it was written, with what was found beside it.
fn last_entry(peers: &Peers, item: i64) -> String {
  peers.lock().unwrap().reviews[&item]
    .last()
    .and_then(|entry| entry["body"].as_str().map(str::to_owned))
    .unwrap_or_default()
}

// An answer whose send did not say with `bmo job done` that the work is done goes to the orderer, told why above it:
// no send goes out and the round stands. Nothing is read off the words, so an answer ending on the old done mark goes
// the same road (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_send_did_not_say_the_work_is_done_goes_to_the_orderer() {
  let why = &policy::job_review::JOB_REVIEW.self_handed_unsaid;

  for (job, item_id, answer) in
    [(43, 83, "The guard's test is still to write."), (44, 84, "Nothing is left.\n\nDone.")]
  {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

    peers
      .lock()
      .unwrap()
      .items
      .insert(item_id, item(item_id, "leased", json!({ "roomId": -5 })));
    answered_to_agency(&scratch, &ground, job, item_id, 1, answer, None).await;

    let order = last_order(&peers).expect("the orderer told");

    assert!(order.ends_with(&format!("check promises{why}")), "{order}");
    assert_eq!(owed_send(&scratch, job).await[0], Value::Null, "no send goes out");

    let round = scratch
      .count(
        r#"SELECT "review_round" + 10 * "rejections" FROM "jobs" WHERE "id" = $1"#,
        vec![job.into()],
      )
      .await;

    assert_eq!(round, 1, "the round stands and no sending back was counted");

    let entries = peers.lock().unwrap().reviews[&item_id].clone();

    assert!(entries.iter().all(|entry| entry["kind"] != "question"), "{entries:?}");
  }
}

// An answer whose send said the work is done passes it, which ends the job on its report
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_whose_send_said_the_work_is_done_passes_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  answered_to_agency(&scratch, &ground, 44, 84, 1, "Nothing is left.", Some(&[])).await;

  let member = read(port, 44).await;

  assert_eq!(member["review"]["stage"], json!(3), "{member}");

  let entries = peers.lock().unwrap().reviews[&84].clone();

  assert!(entries.iter().all(|entry| entry["kind"] != "question"), "{entries:?}");

  let checks: Vec<Value> = peers
    .lock()
    .unwrap()
    .instructed()
    .into_iter()
    .filter(|told| told["kind"].as_str().is_some_and(|kind| kind.starts_with("job-review:")))
    .collect();

  assert!(checks.is_empty(), "no orderer was told of a check: {checks:?}");
}

// A report whose send said the work is done passes with no question asked: agency asks only where the send did not
// say it (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_report_whose_send_said_the_work_is_done_passes_with_no_question() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(&scratch, "worker-47", 47, 87, &fixed_plan(), 2).await;
  said_done(&ground, 47, &[]).await;
  agency_jobs::job_review::reported(&ground, 47, "The guard is written and its test passes.", None, true)
    .await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let member = read(port, 47).await;

  assert_eq!(member["review"]["stage"], json!(3), "{member}");

  let entries = peers.lock().unwrap().reviews[&87].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(!kinds.contains(&"question"), "{kinds:?}");
}

// A send that said the work is done and named checks owed once it is live goes to the orderer, whose line names the
// checks owed once it is live (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_naming_checks_owed_once_live_goes_to_the_orderer_with_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Open the console's job page and read the new column.";

  peers.lock().unwrap().items.insert(85, item(85, "leased", json!({ "roomId": -5 })));
  answered_to_agency(&scratch, &ground, 45, 85, 1, "Nothing is left.", Some(&[check])).await;

  let order = last_order(&peers).expect("the orderer told");

  assert!(order.starts_with("Job#85 review: job 45, "), "{order}");
  assert!(
    order.ends_with(&format!(", its send named checks owed once it is live: {check}")),
    "{order}"
  );
  assert_eq!(owed_send(&scratch, 45).await[0], Value::Null, "no send goes out");
}

// A word that the work is done stands only over the commits it was said on: a checkout that moved after it leaves it
// behind, and the answer goes to the orderer, told so (docs/job-review.md, 「The worker's word that the work is
// done」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_left_behind_by_a_checkout_that_moved_does_not_stand() {
  use crate::support::git::git;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(86, item(86, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-46", 46, 86, &[]).await;

  let base = checkout_of(&scratch, home.path(), "worker-46", false, false).await;

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'The guard is written.' WHERE "id" = 46"#,
      vec![],
    )
    .await;
  said_done(&ground, 46, &[]).await;
  std::fs::write(home.path().join("worker-46").join("late.txt"), "late\n").unwrap();
  git(&["-C", &base, "add", "late.txt"]);
  git(&["-C", &base, "commit", "-q", "-m", "late"]);
  agency_jobs::job_review::reported(&ground, 46, "Nothing is left.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let order = last_order(&peers).expect("the orderer told");
  let why = &policy::job_review::JOB_REVIEW.self_handed_moved;

  assert!(order.ends_with(why.as_str()), "{order}");
  assert_eq!(owed_send(&scratch, 46).await[0], Value::Null, "no send goes out");
}

// `POST /work-done` keeps a running job's word that its work is done, named by its run, with where its checkout
// stands and the checks it names, for the send's end to take; it refuses a word it cannot keep
// (docs/api.md, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn the_route_keeps_a_running_job_s_word_and_refuses_what_it_cannot_keep() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running(&scratch, "worker-48", 48, 88, &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-48' WHERE "id" = 48"#, vec![]).await;

  let too_many: Vec<String> = (0..=review.live_checks_most).map(|n| format!("Check {n}.")).collect();
  let too_long = "x".repeat(review.live_check_chars + 1);

  for (body, status, code) in [
    (json!({ "runName": " " }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": ["  "] }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": too_many }), 400, "bad-request"),
    (json!({ "runName": "job-48", "liveChecks": [too_long] }), 400, "bad-request"),
    (json!({ "runName": "job-nobody" }), 404, "no-job"),
  ] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body.clone())).await;

    assert_eq!((said, answered["code"].as_str()), (status, Some(code)), "{body}: {answered}");
  }

  let base = checkout_of(&scratch, home.path(), "worker-48", true, false).await;
  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-48", "liveChecks": [" Read the new column on the live console. "] })),
  )
  .await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(answered["jobId"], 48, "{answered}");
  assert_eq!(
    answered["liveChecks"],
    json!(["Read the new column on the live console."]),
    "{answered}"
  );
  assert_eq!(
    answered["heads"]["worker-48"].as_str().map(str::len),
    Some(40),
    "where the checkout stands: {answered} ({base})"
  );

  std::fs::write(home.path().join("worker-48").join("its guard note.txt"), "left out\n").unwrap();

  let (said, answered) =
    call(port, reqwest::Method::POST, "/work-done", Some(json!({ "runName": "job-48" }))).await;

  assert_eq!((said, answered["code"].as_str()), (409, Some("uncommitted")), "{answered}");
  assert!(
    answered["error"].as_str().unwrap_or_default().contains("its guard note.txt"),
    "{answered}"
  );
}

// The close's send says that its close merged naming no check: the checks owed once the change is live were named as
// the work ended, so a check the close names is refused rather than handed to the orderer a second time
// (docs/job-review.md, 「The worker's word that the work is done」).
#[tokio::test]
async fn the_close_s_send_says_it_merged_and_names_no_check() {
  let review = &policy::job_review::JOB_REVIEW;
  let words = agency_jobs::job_review::close_words("web at 0a8e69ab539a");

  assert!(words.contains("web at 0a8e69ab539a"), "{words}");
  assert!(words.contains(review.close_done_ask.trim()), "{words}");
  assert!(!words.contains(review.done_ask.trim()), "the close is not asked for checks: {words}");

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running(&scratch, "worker-49", 49, 89, &[]).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_step" = 'close' WHERE "id" = 49"#, vec![])
    .await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    49,
    None,
    vec!["Read the live column.".to_owned()],
    Vec::new(),
    None,
  )
  .await
  .expect_err("a check named in the close's send is refused");

  assert_eq!(refused.code.as_deref(), Some("close-names-no-check"), "{}", refused.error);
  said_done(&ground, 49, &[]).await;
}

// A report handed with any other action is refused before anything is written: the verdict that lets the worker's
// words stand as they were is the pass's alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_written_again_belongs_to_a_pass_and_to_no_other_action() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "repeating-report-chat-agent";

  running(&scratch, "worker-m", 43, 83, &[]).await;
  agency_jobs::job_review::reported(&ground, 43, "Done.", None, true).await;

  let (status, body) = call(
    port,
    reqwest::Method::POST,
    "/job-reviews",
    Some(json!({
      "agentName": agent,
      "jobId": 43,
      "action": "reject",
      "text": "Go on: the checks are not run.",
      "report": "The work is whole.",
    })),
  )
  .await;

  assert_eq!(status, 400, "{body}");
  assert_eq!(body["code"], "bad-request");
  assert!(
    body["error"].as_str().is_some_and(|said| said.contains("only `pass` carries")),
    "{body}"
  );

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&83].iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, ["report"], "a refusal writes nothing: {kinds:?}");
  drop(held);
}

#[tokio::test]
async fn a_cut_between_a_stage_and_its_send_leaves_the_job_where_it_stood() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-stage-chat-agent";

  peers.lock().unwrap().items.insert(75, item(75, "leased", json!({ "roomId": -5 })));
  peers.lock().unwrap().work_orders.insert(
    75,
    json!({
      "state": "saved",
      "steps": ["Investigate", "Implement", "Verify it whole"],
      "open": false,
      "liveStage": null
    }),
  );
  running(&scratch, "worker-a", 35, 75, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 35, "Investigated.", None, true).await;

  // The store refuses the one writing that hands the next stage over with its send: the stage, the plan, the
  // round, the wait and the check let go and the send going out stand or fall together (docs/job-review.md,
  // 「The checks」).
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_carry CHECK
           (NOT ("review_stage" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 35, "pass", None).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 35).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("reviewing"), &json!(1), &json!("promises")),
    "the job stands where it did, its report still owed its verdict: {stood}"
  );
  assert_eq!(
    kept(&scratch, 35).await,
    json!(["Investigate", "Implement"]),
    "the plan the job keeps did not move without its stage"
  );
  assert_eq!(owed(scratch.db(), "job-review:75").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it: the next verdict carries the stage, the plan and the send out together.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_carry"#, vec![]).await;

  let (status, member) = review(port, agent, 35, "pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!((&member["review"]["stage"], &member["review"]["stages"]), (&json!(2), &json!(3)));
  assert_eq!(
    kept(&scratch, 35).await,
    json!(fixed_plan()),
    "the plan it runs on is the fixed one, carried with the stage"
  );

  until_state(port, 35, "stopped").await;
}

// The round a sending back moves on goes out with its rework's send in one writing (docs/job-review.md,
// 「The checks」): the store refusing that writing leaves the count of times the work went back, the round and the
// stage where they stood, the report still owed its verdict and the orderer told the check again. The making again
// carries all of them out together.
#[tokio::test]
async fn a_cut_between_a_sending_back_and_its_send_leaves_the_count_and_the_round_unmoved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-reject-chat-agent";

  peers.lock().unwrap().items.insert(87, item(87, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-y", 47, 87, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 47, "Investigated, but on no ground.", None, true).await;

  // The store refuses the writing that carries the round, the count and the stage out with the rework's send.
  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_sending CHECK
           (NOT ("review_round" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) =
    review(port, agent, 47, "reject", Some("Name the ground the finding stands on.")).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 47).await;

  assert_eq!(
    (&stood["review"]["round"], &stood["review"]["rejections"], &stood["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the round, the count and the check stand where they did: {stood}"
  );
  assert_eq!(stands(&scratch, 47).await["step"], Value::Null, "no rework went out");
  assert_eq!(owed(scratch.db(), "job-review:87").await.unwrap().len(), 1, "the orderer is told again");

  // The store takes it: the rework's send goes out with the round it moved on and the sending back counted.
  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_sending"#, vec![]).await;

  let (status, member) =
    review(port, agent, 47, "reject", Some("Name the ground the finding stands on.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(2), &json!(1), &Value::Null),
    "{member}"
  );
  assert_eq!(stands(&scratch, 47).await["step"], json!("work"), "the rework's send stands with them");

  until_state(port, 47, "stopped").await;
}

// A correction moves the round on and counts no sending back, and the round goes out with its send in the one
// writing too: refused, the round stands where it did with its check still due, and the same verdict made again
// hands the sentences over (docs/job-review.md, 「The checks」).
#[tokio::test]
async fn a_cut_between_a_correction_and_its_send_leaves_the_round_unmoved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "atomic-correct-chat-agent";

  peers.lock().unwrap().items.insert(88, item(88, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-z", 48, 88, &["Investigate", "Implement"]).await;
  agency_jobs::job_review::reported(&ground, 48, "Done, with the row saying its own words.", None, true)
    .await;

  let sentences = "i18n/locales/ko.yaml todo.state.awaiting: the row is to say the words of the queue.";

  scratch
    .run(
      r#"ALTER TABLE "jobs" ADD CONSTRAINT refuse_correcting CHECK
           (NOT ("review_round" = 2 AND "owed_words" <> ''))"#,
      vec![],
    )
    .await;

  let (status, refused) = review(port, agent, 48, "correct", Some(sentences)).await;

  assert_eq!(status, 400, "{refused}");
  let stood = read(port, 48).await;

  assert_eq!(
    (&stood["review"]["round"], &stood["review"]["rejections"], &stood["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the round did not move without the send that carries the sentences: {stood}"
  );
  assert_eq!(stands(&scratch, 48).await["step"], Value::Null, "no send went out");

  scratch.run(r#"ALTER TABLE "jobs" DROP CONSTRAINT refuse_correcting"#, vec![]).await;

  let (status, member) = review(port, agent, 48, "correct", Some(sentences)).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(2), &json!(0), &Value::Null),
    "{member}"
  );
  assert_eq!(
    stands(&scratch, 48).await["step"],
    json!("work"),
    "the sentences went out with the round"
  );

  until_state(port, 48, "stopped").await;
}

// A question's send is the one verdict that leaves the check due standing: the same report is examined again once
// its answer comes back, and nothing else of the review's position moves with it (docs/job-review.md,
// 「The checks」).
#[tokio::test]
async fn a_question_goes_out_with_its_check_still_due_and_no_round_moved() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "asking-chat-agent";

  peers.lock().unwrap().items.insert(89, item(89, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-j", 49, 89, &[]).await;
  agency_jobs::job_review::reported(&ground, 49, "Done, on the road the brief names.", None, true).await;

  let (status, member) = review(port, agent, 49, "ask", Some("Which road answered the send?")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["round"], &member["review"]["rejections"], &member["review"]["check"]),
    (&json!(1), &json!(0), &json!("promises")),
    "the same check stays due under the answer: {member}"
  );
  assert_eq!(
    stands(&scratch, 49).await,
    json!({ "stage": 2, "waits": null, "step": "question" }),
    "the question's send goes out with the round and the stage standing where they were"
  );

  until_state(port, 49, "stopped").await;
}

// The plan of an item whose stages run on: its stages, each with whether the orderer examines its work as it
// ends. The item, its work order and its tasks stand as the job service holds them.
fn running_on(peers: &Peers, item: i64, worker: &str, steps: &[(&str, bool)]) {
  let over: Vec<(&str, bool, &str)> =
    steps.iter().map(|(words, examined)| (*words, *examined, "")).collect();

  running_over(peers, item, worker, &over);
}

// The same plan, each step naming the one repository its work changes: none where the words leave it open.
fn running_over(peers: &Peers, item: i64, worker: &str, steps: &[(&str, bool, &str)]) {
  let mut held = peers.lock().unwrap();

  held.items.insert(item, item_row_of(item));
  held.work_orders.insert(
    item,
    json!({
      "itemId": item,
      "state": "saved",
      "steps": steps.iter().map(|(words, _, _)| *words).collect::<Vec<_>>(),
      "open": false,
      "liveStage": null,
    }),
  );
  held.tasks.insert(
    item,
    steps
      .iter()
      .enumerate()
      .map(|(place, (words, examined, repository))| {
        json!({
          "id": place as i64 + 1,
          "itemId": item,
          "stage": place as i64 + 1,
          "title": words,
          "repository": if repository.is_empty() { Value::Null } else { json!(repository) },
          "examined": examined,
          "state": if place == 0 { "current" } else { "waiting" },
          "assigneeName": worker,
          "after": null,
        })
      })
      .collect(),
  );
}

// An item row of a leased item worked in its room.
fn item_row_of(item: i64) -> Value {
  json!({ "id": item, "title": "Mend the guard", "brief": "The guard refuses a good command.", "state": "leased" })
}

// A checkout of `worker` on a remote of its own, holding `committed` and, where asked, a file no commit took.
pub(super) async fn checkout_of(
  scratch: &Scratch,
  home: &std::path::Path,
  worker: &str,
  committed: bool,
  open: bool,
) -> String {
  use crate::support::git::{at, git};

  let base = at(&home.join(worker));
  let remote = at(&home.join(format!("{worker}.git")));

  git(&["init", "-q", "-b", "main", &base]);
  git(&["-C", &base, "commit", "-q", "--allow-empty", "-m", "start"]);
  git(&["clone", "-q", "--bare", &base, &remote]);
  git(&["-C", &base, "remote", "add", "origin", &remote]);
  git(&["-C", &base, "fetch", "-q", "origin"]);
  git(&["-C", &base, "branch", "-q", "-u", "origin/main", "main"]);

  if committed {
    std::fs::write(home.join(worker).join("work.txt"), "done\n").unwrap();
    git(&["-C", &base, "add", "work.txt"]);
    git(&["-C", &base, "commit", "-q", "-m", "work"]);
  }

  if open {
    std::fs::write(home.join(worker).join("its guard note.txt"), "left out\n").unwrap();
  }

  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = $2"#,
      vec![base.clone().into(), worker.into()],
    )
    .await;

  base
}

// The job's send says that its work is done, as `bmo job done` says it, naming `live_checks`.
async fn said_done(ground: &Arc<Ground>, job: i64, live_checks: &[&str]) {
  said_done_in(ground, job, live_checks, &[]).await;
}

// The same, naming the parts the investigation divided the work into.
async fn said_done_in(ground: &Arc<Ground>, job: i64, live_checks: &[&str], parts: &[&str]) {
  agency_jobs::job_review::say_done(
    ground,
    job,
    None,
    live_checks.iter().map(|check| (*check).to_owned()).collect(),
    parts.iter().map(|part| (*part).to_owned()).collect(),
    None,
  )
  .await
  .expect("the word that the work is done is kept");
}

// A stage whose work is not examined runs on once its send said it is done: its report stands on the item's review
// with no verdict beside it, its task is done, and the next stage goes out in a fresh session carrying that report
// and nothing else of the stage before, with nothing told to the orderer (docs/job-review.md, 「A stage that is not
// examined runs on」).
#[tokio::test]
async fn a_step_that_is_not_examined_runs_the_next_stage_out_with_no_word_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(
    &peers,
    101,
    "worker-r",
    &[("Cut the guard", false), ("Mend its test", false), ("Verify the guard", true)],
  );
  running(&scratch, "worker-r", 61, 101, &["Cut the guard", "Mend its test", "Verify the guard"]).await;
  // The stage ran on a session of its own: the next stage lets it go rather than continuing it.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = 61"#,
      vec![json!({ "provider": "p", "model": "m", "session": "s-old" }).to_string().into()],
    )
    .await;
  said_done(&ground, 61, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 61, "The guard is cut to size.", None, true)
    .await
    .expect("the stage ran on to the next one");
  let review = &policy::job_review::JOB_REVIEW;

  assert!(handed.words.contains("stage 2 of 3"), "the next stage is handed over: {}", handed.words);
  assert!(
    handed.words.contains(review.run_on_ask.trim()) && !handed.words.contains(review.done_ask.trim()),
    "the implementation handed over is not examined either, so it is asked for the word that its step is done: {}",
    handed.words
  );
  assert!(
    !handed.words.contains(review.part_ask.trim()),
    "the parts are the investigation's alone, so no later stage is asked to name them: {}",
    handed.words
  );

  let stood = read(port, 61).await;
  assert_eq!(stood["state"], json!("running"), "the job keeps running over its own report: {stood}");
  assert_eq!(
    (&stood["review"]["stage"], &stood["review"]["check"]),
    (&json!(2), &Value::Null),
    "the next stage stands under way with nothing owed on it: {stood}",
  );
  assert_eq!(waits(&scratch, 61).await, Value::Null, "no wait is written where a stage ran on");
  assert_eq!(owed_send(&scratch, 61).await[0], json!("work"), "the send that went out is a work send");
  assert_eq!(
    stood["report"],
    json!("The guard is cut to size."),
    "the report of the send that ended stands in the job's own words: {stood}"
  );

  let kept = owed_send(&scratch, 61).await[1].as_str().unwrap_or_default().to_owned();

  assert!(kept.contains("stage 2 of 3"), "the next stage's words are what its send keeps: {kept}");
  assert!(
    kept.contains("The guard is cut to size."),
    "the stage that ran on is handed its report: {kept}"
  );
  let heading = review.stage_report.trim_start().split('{').next().unwrap_or_default().trim();

  assert!(kept.contains(heading), "the report stands under its own heading: {kept}");

  let session: Option<String> =
    store::one(scratch.db(), r#"SELECT "review_session" AS "s" FROM "jobs" WHERE "id" = 61"#, vec![])
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "s").ok().flatten());

  assert_eq!(session, None, "the next stage opens a fresh session");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&101].iter().filter_map(|one| one["kind"].as_str()).collect();
  assert_eq!(kinds, ["report"], "the report stands with no verdict beside it: {kinds:?}");
  assert_eq!(
    held.reviews[&101][0]["labels"],
    json!({ "ran_on": "whole" }),
    "the record says it ran on"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// The implementation is not examined either: its send saying with `bmo job done` that the step is done hands the
// verification over with its report and the diff of the job's branch against its main, asked to rule on the change,
// with no check due and nothing told to the orderer (docs/job-review.md, 「Stages」 and 「The sends the review asks
// for」).
#[tokio::test]
async fn the_implementation_runs_on_to_the_verification_with_its_report_and_the_diff() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running(&scratch, "worker-rn", 62, 102, &["Investigate", "Implement", "Verify"]).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 62"#, vec![]).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-rn", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/102"]);
  std::fs::write(std::path::Path::new(&base).join("guard.txt"), "cut\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "guard.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);

  said_done(&ground, 62, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 62, "The guard is cut to size.", None, true)
    .await
    .expect("the implementation ran on to the verification");

  assert!(
    handed.words.contains("stage 3 of 3"),
    "the verification is handed over: {}",
    handed.words
  );
  assert!(
    handed.words.contains(review.verifier_ask.trim()),
    "the verifier is asked to rule on the change: {}",
    handed.words
  );
  assert!(
    handed.words.contains("The guard is cut to size."),
    "the implementation's own report goes with it: {}",
    handed.words
  );
  assert!(handed.words.contains("guard.txt"), "the change's diff goes with it: {}", handed.words);
  let heading = review.stage_diff.trim_start().split('{').next().unwrap_or_default().trim();

  assert!(
    handed.words.contains(heading),
    "the diff stands under its own heading: {}",
    handed.words
  );

  let stood = read(port, 62).await;

  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("running"), &json!(3), &Value::Null),
    "the stage ran on with nothing owed on it: {stood}"
  );
  assert_eq!(waits(&scratch, 62).await, Value::Null, "no wait is written where a stage ran on");
  assert_eq!(owed_send(&scratch, 62).await[0], json!("work"), "the send that went out is a work send");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&102].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(kinds, ["report"], "the report stands with no verdict beside it: {kinds:?}");
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A job taken up again at its implementation is told the words of a step that runs on and asked for no parts: the
// parts are the investigation's alone, and its route refuses a part named at any later stage
// (docs/job-review.md, 「Parts」).
#[tokio::test]
async fn a_job_taken_up_at_the_implementation_is_asked_for_no_parts() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running_at(&scratch, "worker-rp", 71, 111, &fixed_plan(), 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 71)
    .await
    .expect("the review keeps the stage the job stands at");

  assert!(
    opening.contains(review.run_on_ask.trim()),
    "the step runs on on the worker's word: {opening}"
  );
  assert!(!opening.contains(review.part_ask.trim()), "no parts are asked of it: {opening}");
  assert!(!opening.contains(review.done_ask.trim()), "no supervisor reads its report: {opening}");
}

// Where the send did not say the step is done the orderer is told at once, with what was found, and the report keeps
// the worker's own words; a report ending on the old run-on mark says nothing of it.
#[tokio::test]
async fn a_step_whose_send_did_not_say_it_is_done_is_told_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 103, "worker-u", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-u", 63, 103, &["Cut the guard", "Verify the guard"]).await;

  let handed = agency_jobs::job_review::reported(
    &ground,
    63,
    "The guard is cut, though its test still fails.\nRun on.",
    None,
    true,
  )
  .await;

  assert!(handed.is_none(), "a send that did not say it is done hands nothing over");

  let stood = read(port, 63).await;
  assert_eq!(stood["state"], json!("reviewing"), "{stood}");
  assert_eq!(
    stood["review"]["check"],
    json!("promises"),
    "the report is owed its examination: {stood}"
  );
  assert_eq!(
    stood["report"], "The guard is cut, though its test still fails.\nRun on.",
    "the worker's own words stand in its report: {stood}"
  );

  let told = peers.lock().unwrap().instructed().pop().expect("the orderer was told");

  assert!(
    told["said"]["order"]
      .as_str()
      .unwrap_or_default()
      .starts_with("Job#103 review: job 63, "),
    "{told}"
  );

  let text = last_entry(&peers, 103);

  assert!(text.contains("## What was found"), "the finding goes with the report: {text}");
  assert!(
    text.contains(&policy::job_review::JOB_REVIEW.run_on_unsaid),
    "it says the send did not say the step is done: {text}"
  );
}

// Files no commit took stop the run-on: the work is not whole, and the orderer is told with what was found.
#[tokio::test]
async fn a_step_running_on_over_files_no_commit_took_is_told_with_what_was_found() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 104, "worker-o", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-o", 64, 104, &["Cut the guard", "Verify the guard"]).await;
  checkout_of(&scratch, home.path(), "worker-o", false, true).await;

  let refused = agency_jobs::job_review::say_done(&ground, 64, None, Vec::new(), Vec::new(), None)
    .await
    .expect_err("work left outside a commit is not said to be done");

  assert_eq!(refused.code.as_deref(), Some("uncommitted"), "{}", refused.error);
  assert!(
    refused.error.contains("its guard note.txt"),
    "the refusal names the file: {}",
    refused.error
  );

  let handed = agency_jobs::job_review::reported(&ground, 64, "Cut to size.", None, true).await;

  assert!(handed.is_none(), "work left outside a commit runs on nothing");

  let stood = read(port, 64).await;
  assert_eq!(stood["review"]["check"], json!("promises"), "{stood}");

  assert!(peers.lock().unwrap().instructed().pop().is_some(), "the orderer was told");

  let text = last_entry(&peers, 104);

  assert!(text.contains("files no commit took"), "{text}");
  assert!(text.contains("its guard note.txt"), "the whole name is told, space and all: {text}");
}

// Work left outside a commit never ends a job: its report is told with the files, and the orderer's pass over the
// last stage sends the work back as agency's own rejection naming them, with no pass entered
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_files_no_commit_took_sends_the_work_back_naming_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(105, item(105, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-l", 65, 105, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-l", true, true).await;
  agency_jobs::job_review::reported(&ground, 65, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 65).await;
  let words = send[1].as_str().unwrap_or_default();

  assert_eq!(send[0], "work", "{send}");
  assert!(words.contains("holds files no commit took"), "{words}");
  assert!(words.contains("its guard note.txt"), "{words}");
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 65"#, vec![]).await,
    1,
    "the verifier's fail is counted as a sending back"
  );

  let entries = peers.lock().unwrap().reviews[&105].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, ["report", "rejection"], "{kinds:?}");
  assert_eq!(entries[1]["labels"]["uncommitted"], "files");
}

// A job on a support checkout — one named `<repository>-w<n>`, standing beside the repository's own — is held to the
// same: its pass over files no commit took sends the work back rather than ending the job.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_files_a_support_checkout_left_open_sends_the_work_back() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(108, item(108, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-s-w3", 68, 108, &fixed_plan(), 3).await;
  scratch.run(r#"DELETE FROM "repositories" WHERE "name" = 'worker-s-w3'"#, vec![]).await;

  let base = at(&home.path().join("worker-s"));
  let support = at(&home.path().join("worker-s-w3"));

  for path in [&base, &support] {
    git(&["init", "-q", "-b", "main", path]);
    git(&["-C", path, "commit", "-q", "--allow-empty", "-m", "start"]);
  }
  std::fs::write(home.path().join("worker-s-w3").join("its guard note.txt"), "left out\n").unwrap();
  repository(scratch.db(), "worker-s", &base, &[]).await;
  agency_jobs::job_review::reported(&ground, 68, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 68).await;

  assert_eq!(send[0], "work", "{send}");
  assert!(send[1].as_str().unwrap_or_default().contains("its guard note.txt"), "{send}");

  let _ = support;
}

// A checkout that stands but cannot be read for its open files sends the work back too, naming why: a reading that
// failed never lets a job end over work it may still hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_checkout_that_cannot_be_read_sends_the_work_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let unread = home.path().join("worker-u");

  // A checkout whose git cannot be read: its `.git` names a folder that does not stand.
  std::fs::create_dir_all(&unread).unwrap();
  std::fs::write(unread.join(".git"), "gitdir: /nonexistent/worker-u.git\n").unwrap();
  peers.lock().unwrap().items.insert(109, item(109, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-u", 69, 109, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = 'worker-u'"#,
      vec![unread.to_string_lossy().into_owned().into()],
    )
    .await;
  agency_jobs::job_review::reported(&ground, 69, "The guard is mended.", None, true).await;

  let send = owed_send(&scratch, 69).await;

  assert!(send[1].as_str().unwrap_or_default().contains("could not be read"), "{send}");
}

// A folder no git checkout stands in, such as a host worker's empty folder, holds nothing a commit could take: a pass
// over it is no pass over files left open.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_folder_no_git_checkout_stands_in_is_not_sent_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let plain = home.path().join("host-work-w2");

  std::fs::create_dir_all(&plain).unwrap();
  peers.lock().unwrap().items.insert(110, item(110, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "host-work-w2", 70, 110, &fixed_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "path" = $1 WHERE "name" = 'host-work-w2'"#,
      vec![plain.to_string_lossy().into_owned().into()],
    )
    .await;
  // The folder holds no git checkout, so nothing stands outside a commit and the verifier passes the change.
  said_done(&ground, 70, &[]).await;
  agency_jobs::job_review::reported(&ground, 70, "The host work is done.", None, true).await;

  // Nothing stands to merge, so the verifier's report is the final one, examined and not sent back.
  assert_eq!(waits(&scratch, 70).await, Value::Null, "no close is owed and no rework went back");
  assert_eq!(read(port, 70).await["review"]["check"], "promises");
  assert_eq!(read(port, 70).await["review"]["stage"], Value::Null);
}

// Agency's own review goes the same road: an answer whose send said the work is done, over files no commit took
// after it, sends the work back rather than ending the job.
#[tokio::test(flavor = "multi_thread")]
async fn agency_s_own_pass_over_files_no_commit_took_sends_the_work_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  running_at(&scratch, "worker-m", 66, 106, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-m", false, false).await;
  said_done(&ground, 66, &[]).await;
  std::fs::write(home.path().join("worker-m").join("its guard note.txt"), "left out\n").unwrap();

  agency_jobs::job_review::reported(&ground, 66, "Nothing is left.", None, true).await;

  let send = owed_send(&scratch, 66).await;

  assert_eq!(send[0], "work", "{send}");
  assert!(send[1].as_str().unwrap_or_default().contains("its guard note.txt"), "{send}");
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 66"#, vec![]).await,
    1,
    "the sending back is counted"
  );
}

// Where no places stand to carry the next stage's send on, the report waits for its examination rather than
// standing handed to nobody (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test]
async fn a_step_running_on_without_places_to_carry_its_next_stage_is_told_instead() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 106, "worker-p", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-p", 66, 106, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 66, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 66, "Cut to size.", None, false).await;

  assert!(handed.is_none(), "no send went out");

  let stood = read(port, 66).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"]),
    (&json!("reviewing"), &json!(1)),
    "{stood}"
  );

  assert!(peers.lock().unwrap().instructed().pop().is_some(), "the orderer was told");

  let text = last_entry(&peers, 106);

  assert!(text.contains("no places of its own"), "{text}");
}

// A job stopped between its send's end and the run-on's writing is handed nothing: no task moves, no report of a
// run-on stands on the record, and no send goes out (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test]
async fn a_job_stopped_while_its_stage_ran_on_is_handed_no_next_stage() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  running_on(&peers, 107, "worker-k", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-k", 67, 107, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 67, &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" = 67"#, vec![]).await;

  let handed = agency_jobs::job_review::reported(&ground, 67, "Cut to size.", None, true).await;

  assert!(handed.is_none(), "a job stopped meanwhile is handed no send");

  let stood = read(port, 67).await;
  assert_eq!(
    (&stood["state"], &stood["review"]["stage"], &stood["review"]["check"]),
    (&json!("stopped"), &json!(1), &Value::Null),
    "the stop stands as it was, with no check raised: {stood}"
  );

  let held = peers.lock().unwrap();
  assert!(
    held.reviews.get(&107).is_none_or(|entries| entries.is_empty()),
    "nothing was written of a run-on that never happened: {:?}",
    held.reviews.get(&107)
  );
  assert_eq!(
    held.tasks[&107].iter().map(|one| one["state"].clone()).collect::<Vec<_>>(),
    vec![json!("current"), json!("waiting")],
    "no task moved for a job that was stopped",
  );
}

// What a send that ran on cost stands on the job, as it does for a report that came due for examination.
#[tokio::test]
async fn a_stage_that_ran_on_keeps_what_its_send_cost() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running_on(&peers, 108, "worker-c", &[("Cut the guard", false), ("Verify the guard", true)]);
  running(&scratch, "worker-c", 68, 108, &["Cut the guard", "Verify the guard"]).await;
  said_done(&ground, 68, &[]).await;

  let spent = agency_server::run_ledger::Spent {
    input_tokens: Some(100),
    output_tokens: Some(50),
    cache_read_tokens: Some(0),
    cache_write_tokens: Some(0),
    cost_micros: 4000,
  };

  agency_jobs::job_review::reported(&ground, 68, "Cut to size.", Some(spent), true)
    .await
    .expect("the stage ran on");

  let kept = store::one(
    scratch.db(),
    r#"SELECT "cost_micros" AS "cost", "token_count" AS "tokens" FROM "jobs" WHERE "id" = $1"#,
    vec![68.into()],
  )
  .await
  .unwrap()
  .map(|row| {
    json!({
      "cost": row.try_get::<Option<i64>>("", "cost").ok().flatten(),
      "tokens": row.try_get::<Option<i64>>("", "tokens").ok().flatten(),
    })
  })
  .unwrap_or(Value::Null);

  assert_eq!(kept["tokens"], json!(150), "the send's tokens stand: {kept}");
  assert_eq!(kept["cost"], json!(4000), "and so does what it cost: {kept}");
}

// One head, made in one place, opens every word agency hands out, and no text under it says the item's number or
// numbers the step again. The head's own pieces are the only texts that carry them, beside the sentences a refusal
// answers a caller with, which stand alone with no head above them
// (docs/job-review.md, 「The head every word opens with」).
#[test]
fn no_text_of_the_review_repeats_the_head_it_opens_with() {
  let said =
    std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../agency/policy/job-review.toml"))
      .unwrap();
  let texts: Vec<&str> = said.lines().filter(|line| line.contains(" = \"")).collect();
  const ONCE: &[&str] = &[
    "job_head",
    "job_head_untitled",
    "stage_one",
    "stage_of",
    "stage_final",
    "work_order_unread",
    "work_order_wait",
    "plan_open",
    "unheld_pass",
    "agent_unnamed",
    "no_candidate",
    "no_candidate_untaken",
    // The lines told to an orderer name their item as their own first word: no head stands before them.
    "review_order",
    "parked_order",
  ];

  assert!(texts.len() > 40, "the policy's texts were read: {}", texts.len());

  for line in texts {
    let (key, text) = line.split_once(" = \"").expect("a key and its text");
    let key = key.trim();

    if ONCE.contains(&key) {
      continue;
    }

    for marker in ["#{item}", "Job#{item}", "Item #", "item #", "of {stages}"] {
      assert!(!text.contains(marker), "`{key}` says the head's `{marker}` again: {text}");
    }
  }
}

// The head names the item by its number and what its work is to reach, and where the work stands; with
// no goal to read it names the number alone, and a job of one stage is at its one stage.
#[test]
fn the_head_names_the_item_and_where_the_work_stands() {
  let fills = [
    ("item", "4541"),
    ("goal", "The road reads nothing again."),
    ("stage", "stage 3 of 11 (Verify the guard)"),
  ];

  let head = policy::fill_marks(
    &policy::job_review::JOB_REVIEW.job_head,
    &fills.iter().map(|(name, value)| (*name, *value)).collect::<Vec<_>>(),
  );

  assert_eq!(head, "Job#4541 (The road reads nothing again.), stage 3 of 11 (Verify the guard).");

  let stands = policy::fill_marks(
    &policy::job_review::JOB_REVIEW.job_head_untitled,
    &[("item", "4541"), ("stage", &policy::job_review::JOB_REVIEW.stage_one)],
  );

  assert_eq!(stands, "Job#4541, its one stage.");
}

// The owner's own pass from the console (docs/job-review.md, 「The owner's pass」): it carries no send of his, it
// passes the stage due as the orderer would and ends a job at its last stage, and a job no longer under review takes
// none.
#[tokio::test(flavor = "multi_thread")]
async fn the_owner_s_pass_from_the_console_ends_a_job_at_its_last_stage_with_no_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;

  running_at(&scratch, "worker-o", 31, 71, &fixed_plan(), 3).await;
  // A report standing under the orderer's check at the plan's last stage, as the close is reached.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_step" = NULL, "review_check" = 'promises',
           "review_words" = 'The branch is ready.', "report" = 'The branch is ready.' WHERE "id" = 31"#,
      vec![],
    )
    .await;

  let (status, refused) = call(port, reqwest::Method::POST, "/jobs/nothing/owner-pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/31/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["state"], "ended", "{member}");
  assert_eq!(read(port, 31).await["report"], "The branch is ready.");

  let (status, refused) = call(port, reqwest::Method::POST, "/jobs/31/owner-pass", None).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("not-reviewing")), "{refused}");
}

// The plan's three stages run as the scout, the coder and the verifier: the investigation and the implementation
// name no examiner and run on, and the verifier alone rules on the change the coder made
// (docs/job-review.md, 「Stages」).
#[test]
fn the_policy_runs_its_three_stages_as_scout_coder_and_verifier() {
  use policy::job_review::Examiner;

  let nodes = &agency_jobs::pipeline_graph::default().node;

  assert_eq!(
    nodes
      .iter()
      .map(|node| (node.key.as_str(), node.agent.as_str(), node.examiner()))
      .collect::<Vec<_>>(),
    vec![
      ("investigation", "scout", Examiner::None),
      ("implementation", "coder", Examiner::None),
      ("verification", "verifier", Examiner::Verifier),
    ]
  );
}

// A stage naming nothing runs as its role; the item's own `agent` and `model` name the first stage alone, and a
// stage's own labels stand over them (docs/repositories.md, 「An agent an item names」).
#[test]
fn each_stage_takes_its_role_and_the_first_stage_takes_the_item_s_own_agent() {
  use agency_server::repositories::stage_seat;

  let none = json!({});
  let first = stage_seat(&none, "investigation", "scout", true);
  let second = stage_seat(&none, "implementation", "coder", false);
  let last = stage_seat(&none, "verification", "verifier", false);

  assert_eq!((first.role.as_deref(), first.agent, first.model), (Some("scout"), None, None));
  assert_eq!((second.role.as_deref(), second.agent, second.model), (Some("coder"), None, None));
  assert_eq!((last.role.as_deref(), last.agent, last.model), (Some("verifier"), None, None));

  let labels = json!({
    "agent": "first",
    "model": "item-model",
    "agent-implementation": "implementer",
    "model-verification": "checking-model",
  });

  assert_eq!(stage_seat(&labels, "investigation", "scout", true).agent.as_deref(), Some("first"));
  assert_eq!(
    stage_seat(&labels, "implementation", "coder", false).agent.as_deref(),
    Some("implementer")
  );
  assert_eq!(
    stage_seat(&labels, "verification", "verifier", false).model.as_deref(),
    Some("checking-model")
  );
  // The item's own model reaches the first stage alone.
  assert!(stage_seat(&labels, "implementation", "coder", false).model.is_none());
  assert!(stage_seat(&labels, "verification", "verifier", false).agent.is_none());
}

// The queue offers an item naming nothing to the investigation's role, the scout, and a later stage's label to
// that stage's seat alone (docs/repositories.md, 「An agent an item names」).
#[test]
fn the_queue_offers_an_unlabelled_item_to_the_scout() {
  use agency_jobs::watches::queue_idle::open_of;

  let item = json!({ "id": 1, "title": "A change", "queueName": "todo", "labels": {} });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.role.as_deref(), Some("scout"));
  assert_eq!((open.agent, open.model), (None, None));

  let item = json!({ "id": 2, "title": "A change", "queueName": "todo",
    "labels": { "agent-implementation": "implementer" } });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.role.as_deref(), Some("scout"), "a later stage's label does not move the first");
  assert_eq!((open.agent, open.model), (None, None));

  let item = json!({ "id": 3, "title": "A change", "queueName": "todo",
    "labels": { "agent": "first" } });
  let open = open_of(&item, false).unwrap();

  assert_eq!(open.agent.as_deref(), Some("first"));
}

// The verifier's pass is the stage's ruling: the close is owed, not a rework (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_passes_the_change_and_the_close_is_owed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(120, item(120, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vp", 80, 120, &fixed_plan(), 3).await;
  let base = checkout_of(&scratch, home.path(), "worker-vp", false, false).await;
  commit_ahead(&base, home.path(), "worker-vp", "work/120");
  said_done(&ground, 80, &[]).await;

  agency_jobs::job_review::reported(&ground, 80, "The change passes every check.", None, true).await;

  assert_eq!(
    stands(&scratch, 80).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "the verifier passed, so the close is owed and no rework went back"
  );

  let entries = peers.lock().unwrap().reviews[&120].clone();

  assert_eq!(entries.last().unwrap()["kind"], "report", "{entries:?}");
}

// A verifier's pass over a checkout holding nothing its main does not leaves nothing to merge, so no close send can
// bring a report: the verifier's own is the final report, told to the orderer as the close's would be, and the job
// ends with the orderer's pass, giving its seat back (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_s_report_is_the_final_one_where_there_is_nothing_to_merge() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(123, item(123, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-nm", 83, 123, &fixed_plan(), 3).await;
  seated(&scratch, 83).await;
  checkout_of(&scratch, home.path(), "worker-nm", false, false).await;
  said_done(&ground, 83, &[]).await;

  agency_jobs::job_review::reported(&ground, 83, "The change passes every check.", None, true).await;

  let member = read(port, 83).await;

  assert_eq!(member["state"], "reviewing", "the final report waits for its examination: {member}");
  assert_eq!(member["review"]["waits"], Value::Null, "no close is owed: {member}");
  assert_eq!(member["review"]["check"], "promises", "{member}");
  assert_eq!(seat_state(&scratch, 83).await, 1, "the job holds its seat until the orderer passed");

  let order = last_order(&peers).expect("the orderer was told the final report");

  assert_eq!(order, "Job#123 review: job 83, stage final, round 1, check promises");
  assert_eq!(
    last_report(&peers, 123).as_deref(),
    Some("The change passes every check."),
    "the report stands in the record, and no check was named"
  );

  // Nothing is left for the close's pass to wait on, so the pass that reads the waiting reviews ends nothing.
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(read(port, 83).await["state"], "reviewing");

  let (status, ended) = call(port, reqwest::Method::POST, "/jobs/83/owner-pass", None).await;

  assert_eq!(status, 200, "{ended}");

  let member = read(port, 83).await;

  assert_eq!(member["state"], "ended", "{member}");
  assert_eq!(member["report"], "The change passes every check.", "the end keeps the report: {member}");
  assert_eq!(seat_state(&scratch, 83).await, 0, "the seat is given back with the end");
  assert_eq!(
    call(port, reqwest::Method::GET, "/assignments/83", None).await.1["state"],
    "released",
    "the assignment is released with the end"
  );
}

// Where nothing is left to merge, the checks the implementation named ride the verifier's final report to the
// orderer, under their heading, as they ride the close's report (docs/job-review.md, 「The worker's word that the work
// is done」).
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_a_running_stage_named_ride_the_final_report_where_nothing_is_left_to_merge() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Read the new column on the live console.";

  peers.lock().unwrap().items.insert(141, item(141, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pb", 95, 141, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-pb", false, false).await;

  said_done(&ground, 95, &[check]).await;
  agency_jobs::job_review::reported(&ground, 95, "Nothing in the repository needed to change.", None, true)
    .await;
  said_done(&ground, 95, &[]).await;
  agency_jobs::job_review::reported(&ground, 95, "The result passes.", None, true).await;

  let order = last_order(&peers).expect("the orderer was told the final report");

  assert_eq!(
    order,
    format!(
      "Job#141 review: job 95, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 141).as_deref(),
    Some(format!("The result passes.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the final report in the record"
  );
}

// Under agency's own review, a final report whose checks the implementation named goes to the orderer with them, and
// one that names none is passed: the close's report is read as the word naming the checks the work kept
// (docs/job-review.md, 「The checks」).
#[tokio::test(flavor = "multi_thread")]
async fn agency_s_own_review_hands_the_final_report_the_work_named_checks_for_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let check = "Open the console's job page on the live system and read the new column.";

  settings::set(scratch.db(), agency_server::notice_settings::ORDERER_EXAMINES_ROW, "false")
    .await
    .unwrap();
  peers.lock().unwrap().items.insert(140, item(140, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pa", 94, 140, &fixed_plan(), 2).await;

  let base = checkout_of(&scratch, home.path(), "worker-pa", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/140"]);
  std::fs::write(std::path::Path::new(&base).join("guard.txt"), "cut\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "guard.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);

  said_done(&ground, 94, &[check]).await;
  agency_jobs::job_review::reported(&ground, 94, "The guard is cut and its test passes.", None, true).await;
  said_done(&ground, 94, &[]).await;
  agency_jobs::job_review::reported(&ground, 94, "The change passes every check.", None, true).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'close', "state" = 'running' WHERE "id" = 94"#,
      vec![],
    )
    .await;
  said_done(&ground, 94, &[]).await;
  agency_jobs::job_review::reported(&ground, 94, "The close merged its commit.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let order = last_order(&peers).expect("the orderer was handed the final report");

  assert_eq!(
    order,
    format!(
      "Job#140 review: job 94, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 140).as_deref(),
    Some(format!("The close merged its commit.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the close's report in the record"
  );
  assert_eq!(read(port, 94).await["state"], "reviewing", "the orderer files the checks and passes");

  // The same, where nothing is left to merge, and a report that names no check is passed by agency itself.
  peers.lock().unwrap().items.insert(142, item(142, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pc", 96, 142, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-pc", false, false).await;
  said_done(&ground, 96, &[check]).await;
  agency_jobs::job_review::reported(&ground, 96, "Nothing needed to change.", None, true).await;
  said_done(&ground, 96, &[]).await;
  agency_jobs::job_review::reported(&ground, 96, "The result passes.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let order = last_order(&peers).expect("the orderer was handed the final report");

  assert_eq!(
    order,
    format!(
      "Job#142 review: job 96, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 142).as_deref(),
    Some(format!("The result passes.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the verifier's final report in the record"
  );
  assert_eq!(read(port, 96).await["state"], "reviewing");

  peers.lock().unwrap().items.insert(143, item(143, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pd", 97, 143, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-pd", false, false).await;
  said_done(&ground, 97, &[]).await;
  agency_jobs::job_review::reported(&ground, 97, "Nothing needed to change.", None, true).await;
  said_done(&ground, 97, &[]).await;
  agency_jobs::job_review::reported(&ground, 97, "The result passes.", None, true).await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  assert_eq!(
    read(port, 97).await["state"],
    "ended",
    "no check was named, so agency passed the report"
  );
}

// The job's checkout stands busy under another assignment, so a send its review hands over never goes out to fail
// on a ground with no places: it stands as handed, with the permission it was handed under.
async fn sends_held(scratch: &Scratch, job: i64, worker: &str) {
  scratch
    .run(r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = $1"#, vec![job.into()])
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, 0, 'harness', $2, 'held', 0, 0)"#,
      vec![(job + 1000).into(), worker.into()],
    )
    .await;
}

// A close the merge refused leaves its send's word unsaid and the work goes back. The rework's pass comes after the
// verifier's, when no stage is kept, and hands the close again over the new commit rather than ending the job
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_that_passes_after_a_refused_close_is_handed_the_close_again() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "refused-close-chat-agent";

  peers
    .lock()
    .unwrap()
    .items
    .insert(126, item(126, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-rc", 86, 126, &fixed_plan(), 3).await;
  seated(&scratch, 86).await;

  let base = checkout_of(&scratch, home.path(), "worker-rc", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  commit_ahead(&base, home.path(), "worker-rc", "work/126");
  sends_held(&scratch, 86, "worker-rc").await;
  said_done(&ground, 86, &[]).await;
  agency_jobs::job_review::reported(&ground, 86, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;
  assert_eq!(owed_send(&scratch, 86).await[0], json!("close"));

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  agency_jobs::job_review::reported(&ground, 86, "The close was refused.", None, true).await;

  let (status, member) = review(port, agent, 86, "reject", Some("Rebase on main and commit again.")).await;

  assert_eq!(status, 200, "{member}");

  crate::support::git::git(&["-C", &at, "commit", "-q", "--allow-empty", "-m", "rebased"]);

  let head = crate::support::git::git(&["-C", &at, "rev-parse", "HEAD"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  said_done(&ground, 86, &[]).await;
  agency_jobs::job_review::reported(&ground, 86, "The commit stands on main again.", None, true).await;

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/86/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(owed_send(&scratch, 86).await[0], json!("close"), "the close is handed again");
  assert_ne!(read(port, 86).await["state"], "ended");

  let held = peers.lock().unwrap();
  let record = &held.items[&126]["closeRecord"];

  assert_eq!((&record[0]["phase"], &record[0]["commit"]), (&json!("open"), &json!(head)), "{record}");
  assert!(
    held.reviews[&126].iter().all(|one| one["kind"] != "accepted"),
    "{:?}",
    held.reviews[&126]
  );
}

// Another merge may move main past a close before its report is examined: the checkout does not hold that main, so
// it is fetched before anything counts as unmerged, and the close that merged is not handed again
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_passed_close_report_ends_the_job_even_where_main_moved_on() {
  use crate::support::git::{at, git};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(127, item(127, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-mm", 87, 127, &fixed_plan(), 3).await;
  seated(&scratch, 87).await;

  let base = checkout_of(&scratch, home.path(), "worker-mm", false, false).await;

  commit_ahead(&base, home.path(), "worker-mm", "work/127");
  sends_held(&scratch, 87, "worker-mm").await;
  said_done(&ground, 87, &[]).await;
  agency_jobs::job_review::reported(&ground, 87, "The change passes every check.", None, true).await;
  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  // The close merges, and another merge lands on main from elsewhere.
  git(&["-C", &at(std::path::Path::new(&base)), "push", "-q", "origin", "HEAD:main"]);

  let other = at(&home.path().join("other"));

  git(&["clone", "-q", &at(&home.path().join("worker-mm.git")), &other]);
  git(&["-C", &other, "commit", "-q", "--allow-empty", "-m", "another merge"]);
  git(&["-C", &other, "push", "-q", "origin", "HEAD:main"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 87"#, vec![]).await;
  said_done(&ground, 87, &[]).await;
  agency_jobs::job_review::reported(&ground, 87, "The close merged its commit.", None, true).await;

  let (status, member) = call(port, reqwest::Method::POST, "/jobs/87/owner-pass", None).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(read(port, 87).await["state"], "ended");
  assert_eq!(owed_send(&scratch, 87).await[0], Value::Null, "no close send is owed");

  let held = peers.lock().unwrap();
  let accepted = held.reviews[&127].iter().filter(|one| one["kind"] == "accepted").count();

  assert_eq!(accepted, 1, "{:?}", held.reviews[&127]);
}

// A stop that lands while the review writes the permission of its close ends the job and reads the item's record
// before the entry stands, so the review takes the entry back once it finds the job no longer under review
// (docs/job-review.md, 「The close's send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_landing_as_the_close_is_permitted_has_the_permission_taken_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers
    .lock()
    .unwrap()
    .items
    .insert(124, item(124, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-sp", 84, 124, &fixed_plan(), 3).await;
  seated(&scratch, 84).await;
  checkout_of(&scratch, home.path(), "worker-sp", true, false).await;
  said_done(&ground, 84, &[]).await;
  agency_jobs::job_review::reported(&ground, 84, "The change passes every check.", None, true).await;

  let reached = Arc::new(tokio::sync::Notify::new());
  let release = Arc::new(tokio::sync::Notify::new());

  peers.lock().unwrap().pausing = Some((reached.clone(), release.clone()));

  let send = tokio::spawn({
    let ground = ground.clone();

    async move { agency_jobs::job_review::owed_sends(ground, None).await }
  });

  tokio::time::timeout(Duration::from_secs(30), reached.notified())
    .await
    .expect("the permission was written");
  assert_eq!(
    peers.lock().unwrap().items[&124]["closeRecord"][0]["phase"],
    "open",
    "the entry stands while the stop lands"
  );

  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 84"#, vec![]).await;
  release.notify_one();
  tokio::time::timeout(Duration::from_secs(30), send)
    .await
    .expect("the pass ended")
    .unwrap();

  assert_eq!(
    peers.lock().unwrap().items[&124]["closeRecord"],
    json!([]),
    "the permission no job can use is taken back"
  );
  assert_eq!(
    owed_send(&scratch, 84).await[0],
    Value::Null,
    "no close send went out for a job that is no longer reviewing"
  );
}

// A job raised again on an item whose record still holds a permission its earlier job left opens its review by
// taking the open and the testing entry back, so only its own review's close permits a commit; an entry waiting
// for its deployment stays, and a review already opened leaves the record alone (docs/job-review.md, 「The close's
// send」).
#[tokio::test(flavor = "multi_thread")]
async fn a_review_opening_takes_back_the_permission_an_earlier_job_left() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let record = json!([
    { "repository": "web", "phase": "open", "commit": "0a8e69ab539a" },
    { "repository": "api", "phase": "testing", "commit": "1b9f7ac640be" },
    { "repository": "docs", "phase": "waiting-batch", "commit": "2c0a8bd751cf" },
  ]);

  peers
    .lock()
    .unwrap()
    .items
    .insert(125, item(125, "leased", json!({ "roomId": -5, "closeRecord": record })));
  running_at(&scratch, "worker-ro", 85, 125, &fixed_plan(), 1).await;

  // The review of the job is opened already: its send stands, so the record is not touched.
  agency_jobs::job_review::opened(&ground, 85)
    .await
    .expect("the opened review answers its words");

  assert_eq!(
    peers.lock().unwrap().items[&125]["closeRecord"],
    record,
    "an opened review leaves the record"
  );

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_step" = NULL, "review_stages" = NULL WHERE "id" = 85"#,
      vec![],
    )
    .await;
  agency_jobs::job_review::opened(&ground, 85).await.expect("the review opens");

  assert_eq!(
    peers.lock().unwrap().items[&125]["closeRecord"],
    json!([{ "repository": "docs", "phase": "waiting-batch", "commit": "2c0a8bd751cf" }]),
    "only the entry waiting for its deployment stays"
  );
}

// The verifier's fail is the stage's ruling too: the implementation is handed the work again with the verifier's
// grounds (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verifier_fails_the_change_and_hands_the_implementation_the_work() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(121, item(121, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vf", 81, 121, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-vf", false, false).await;

  agency_jobs::job_review::reported(&ground, 81, "The guard still refuses a good command.", None, true)
    .await;

  assert_eq!(
    stands(&scratch, 81).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  let send = owed_send(&scratch, 81).await;
  let words = send[1].as_str().unwrap_or_default();
  let review = &policy::job_review::JOB_REVIEW;

  assert!(words.contains("The verifier checked the change and it does not pass"), "{words}");
  assert!(words.contains("The guard still refuses a good command."), "{words}");
  assert!(
    words.contains(review.run_on_ask.trim()) && !words.contains(review.done_ask.trim()),
    "the rework works a stage that is not examined, so it is asked for the word that runs it on: {words}"
  );
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 81"#, vec![]).await,
    1,
    "the verifier's fail is counted"
  );

  let entries = peers.lock().unwrap().reviews[&121].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert!(kinds.ends_with(&["report", "rejection"]), "{kinds:?}");

  // The work going back is a send its job carries, not a review waiting: the row says running at once, and the
  // log keeps the move with its code.
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 81 AND "state" = 'running'"#, vec![])
      .await,
    1,
    "a verifier's fail is the job's next send, not a review"
  );
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "agent_log" WHERE "job_id" = 81 AND "kind" = 'note'
             AND "metadata" LIKE '%"code":"verifier-rejected"%'"#,
        vec![],
      )
      .await,
    1,
    "the verifier's fail is one note in the job's log, carrying its code"
  );
}

// The rework a failed verification hands back works a stage that is not examined, so it is closed with that stage's
// own word: the send saying it runs the change on to the verification again, with the rework's report and the diff
// beside it, and nothing told to the orderer (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_after_a_failed_verification_runs_on_to_the_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;

  peers.lock().unwrap().items.insert(125, item(125, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vw", 85, 125, &fixed_plan(), 3).await;

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-vw", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/125"]);
  std::fs::write(std::path::Path::new(&base).join("guard.txt"), "cut\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "guard.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);

  agency_jobs::job_review::reported(&ground, 85, "The guard still refuses a good command.", None, true)
    .await;

  assert_eq!(
    stands(&scratch, 85).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  // The rework's send went out, which is what stands the job running again as the send is carried.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 85"#, vec![]).await;
  said_done(&ground, 85, &[]).await;

  let handed =
    agency_jobs::job_review::reported(&ground, 85, "The guard now takes a good command.", None, true)
      .await
      .expect("the rework ran on to the verification");

  assert!(
    handed.words.contains("stage 3 of 3"),
    "the verification is handed over again: {}",
    handed.words
  );
  assert!(
    handed.words.contains(review.verifier_ask.trim()),
    "the verifier is asked to rule on the change: {}",
    handed.words
  );
  assert!(
    handed.words.contains("The guard now takes a good command."),
    "the rework's own report goes with it: {}",
    handed.words
  );
  assert!(handed.words.contains("guard.txt"), "the change's diff goes with it: {}", handed.words);
  assert!(
    !handed.words.contains("The review passed"),
    "nothing examined the rework, so the verifier is told of no passing: {}",
    handed.words
  );

  assert_eq!(
    stands(&scratch, 85).await,
    json!({ "stage": 3, "waits": null, "step": "work" }),
    "the rework ran on, with its send going out"
  );
  assert_eq!(waits(&scratch, 85).await, Value::Null, "no wait is written where a stage ran on");

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&125].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(
    kinds,
    ["report", "rejection", "report"],
    "the rework's report stands with no verdict: {kinds:?}"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A verification handed back to its implementation and run on again writes the change's files anew from what the
// branches hold then: a repository whose diff is mended has the new content in its file, and one whose change is
// gone leaves no file in the folder and no name in the instruction, the rest still passing the bound
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_after_a_failed_verification_hands_the_change_over_again_as_files_written_anew() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(133, item(133, "leased", json!({ "roomId": -5 })));
  running(&scratch, "worker-rw", 86, 133, &fixed_plan()).await;
  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 86"#, vec![]).await;

  let kept = changed_repository(&scratch, home.path(), "worker-rw", 133, 3_000).await;
  let gone = changed_repository(&scratch, home.path(), "other-rw", 133, 3_000).await;
  let folder = change_files(&ground, "worker-rw", 133);

  said_done(&ground, 86, &[]).await;

  let first = agency_jobs::job_review::reported(&ground, 86, "The change is made.", None, true)
    .await
    .expect("the implementation ran on to the verification");

  assert!(first.words.contains("stage 3 of 3"), "{}", first.words);
  assert!(folder.join("worker-rw.diff").exists() && folder.join("other-rw.diff").exists());
  assert!(first.words.contains("other-rw.diff"), "{}", first.words);

  // The verifier's report fails the change: it goes back to the implementation.
  agency_jobs::job_review::reported(&ground, 86, "The change does not hold.", None, true).await;

  assert_eq!(
    stands(&scratch, 86).await,
    json!({ "stage": 2, "waits": null, "step": "work" }),
    "the failed change went back to the implementation"
  );

  // The rework mends one repository and takes the other's change away.
  let at = crate::support::git::at(std::path::Path::new(&kept));

  std::fs::OpenOptions::new()
    .append(true)
    .open(std::path::Path::new(&kept).join("big.txt"))
    .and_then(|mut file| std::io::Write::write_all(&mut file, b"mended line\n"))
    .unwrap();
  crate::support::git::git(&["-C", &at, "commit", "-q", "-a", "-m", "mend"]);
  crate::support::git::git(&["-C", &gone, "checkout", "-q", "main"]);
  crate::support::git::git(&["-C", &gone, "branch", "-q", "-D", "work/133"]);

  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 86"#, vec![]).await;
  said_done(&ground, 86, &[]).await;

  let again = agency_jobs::job_review::reported(&ground, 86, "The change is mended.", None, true)
    .await
    .expect("the rework ran on to the verification again");

  assert!(again.words.contains("stage 3 of 3"), "{}", again.words);

  let mended = std::fs::read_to_string(folder.join("worker-rw.diff")).unwrap();

  assert!(mended.contains("+mended line"), "the file holds the new content");
  assert!(
    mended.len() > policy::job_review::JOB_REVIEW.stage_diff_most,
    "the rest still passes the bound"
  );
  assert!(again.words.contains("worker-rw.diff"), "{}", again.words);
  assert!(!folder.join("other-rw.diff").exists(), "a repository with no change leaves no file");
  assert!(
    !again.words.contains("other-rw"),
    "its name stands nowhere in the instruction: {}",
    again.words
  );
}

// Where a stage that is not examined could not run on and its report reached the orderer, the rework the orderer
// sends back is closed with that stage's own word as well, so the mended work runs on to the stage behind it instead
// of coming back for a second examination of a report nobody is asked to read
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_rework_of_a_stage_that_is_not_examined_is_asked_for_the_word_that_runs_it_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "reworking-chat-agent";
  let asked = &policy::job_review::JOB_REVIEW;

  // The implementation's send did not say its step is done, so its report is told with what was found.
  running(&scratch, "worker-rw", 86, 126, &[]).await;
  agency_jobs::job_review::reported(
    &ground,
    86,
    "The guard is cut, though its test still fails.",
    None,
    true,
  )
  .await;

  let (status, member) = review(port, agent, 86, "reject", Some("Mend its test before you end.")).await;

  assert_eq!(status, 200, "{member}");

  let words = owed_send(&scratch, 86).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("Mend its test before you end."), "{words}");
  assert!(
    words.contains(asked.run_on_ask.trim()) && !words.contains(asked.done_ask.trim()),
    "the rework works a stage that is not examined, so it is asked for the word that runs it on: {words}"
  );

  // The rework goes out as a send of the job; this ground stands no places, so it fails as it goes out.
  until_state(port, 86, "stopped").await;
}

// The checks owed once the change is live that the word running the implementation on named are kept on the job
// and ride its final report to the orderer: the implementation is asked for them with the word that runs it on,
// the verifier's own word keeps what stood before, and the close's report carries them under their heading
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_a_running_stage_named_ride_the_final_report_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let check = "Open the console's job page on the live system and read the new column.";

  peers.lock().unwrap().items.insert(130, item(130, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-lc", 90, 130, &fixed_plan(), 2).await;

  let opening = agency_jobs::job_review::opened(&ground, 90)
    .await
    .expect("the review keeps the stage the job stands at");

  assert!(
    opening.contains("--live-check"),
    "the step that runs on is asked for the checks owed once the change is live: {opening}"
  );

  // A checkout standing on the item's branch, one commit ahead of its main.
  let base = checkout_of(&scratch, home.path(), "worker-lc", false, false).await;
  let at = crate::support::git::at(std::path::Path::new(&base));

  crate::support::git::git(&["-C", &at, "checkout", "-q", "-b", "work/130"]);
  std::fs::write(std::path::Path::new(&base).join("guard.txt"), "cut\n").unwrap();
  crate::support::git::git(&["-C", &at, "add", "guard.txt"]);
  crate::support::git::git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);

  // The implementation's send says its step is done, naming the check owed once the change is live.
  said_done(&ground, 90, &[check]).await;
  agency_jobs::job_review::reported(&ground, 90, "The guard is cut and its test passes.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 90).await,
    json!({ "2": [check] }),
    "the run-on keeps its stage's check on the job"
  );

  // The verifier's send rules the change passed, naming no check of its own.
  said_done(&ground, 90, &[]).await;
  agency_jobs::job_review::reported(&ground, 90, "The change passes every check.", None, true).await;

  assert_eq!(
    stands(&scratch, 90).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "the verifier passed, so the close is owed"
  );
  assert_eq!(
    kept_checks(&scratch, 90).await,
    json!({ "2": [check] }),
    "the verifier's word names no checks and clears none of the implementation's"
  );

  // The close's send merges and ends, naming no check.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'close', "state" = 'running' WHERE "id" = 90"#,
      vec![],
    )
    .await;
  said_done(&ground, 90, &[]).await;
  agency_jobs::job_review::reported(&ground, 90, "The close merged its commit.", None, true).await;

  let order = last_order(&peers).expect("the orderer told the close's report");

  assert_eq!(
    order,
    format!(
      "Job#130 review: job 90, stage final, round 1, check promises, its send named checks owed once it is live: {check}"
    )
  );
  assert_eq!(
    last_report(&peers, 130).as_deref(),
    Some(format!("The close merged its commit.\n\n## Checks owed once it is live\n\nThe worker named these with `bmo job done`:\n- {check}").as_str()),
    "the check rides the close's report in the record"
  );
}

// The word that runs a stage on is the latest word of its checks owed once the change is live: a rework's own
// word stands in place of what the stage's first send named (docs/job-review.md, 「A stage that is not examined
// runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn the_latest_running_word_keeps_the_checks_owed_once_live() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let first = "Read the new column on the live console.";
  let later = "Watch the mail go out on the live system.";

  running_at(&scratch, "worker-lw", 91, 131, &fixed_plan(), 2).await;

  said_done(&ground, 91, &[first]).await;
  agency_jobs::job_review::reported(&ground, 91, "The guard is cut.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 91).await,
    json!({ "2": [first] }),
    "the run-on keeps its own word"
  );

  // The verifier fails the change, and the rework's word names a different check.
  agency_jobs::job_review::reported(&ground, 91, "The guard still refuses a good command.", None, true)
    .await;
  scratch.run(r#"UPDATE "jobs" SET "state" = 'running' WHERE "id" = 91"#, vec![]).await;
  said_done(&ground, 91, &[later]).await;
  agency_jobs::job_review::reported(&ground, 91, "The guard now takes a good command.", None, true).await;

  assert_eq!(
    kept_checks(&scratch, 91).await,
    json!({ "2": [later] }),
    "the latest whole word of the stage stands"
  );
}

// Once the verifier has sent the work back as often as the review's ceiling, its failed report goes to the orderer
// as an examined one, with the ceiling reached, so the orderer may put it to the owner (docs/job-review.md,
// 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_loop_taken_its_most_stops_at_a_question_to_the_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let rejection = review.verifier_rejection.split('{').next().unwrap_or_default().trim();

  peers.lock().unwrap().items.insert(122, item(122, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vc", 82, 122, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-vc", false, false).await;

  commit_ahead(&base, home.path(), "worker-vc", "work/122");

  let looped = dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 8)).to_string();

  // The job-wide count bounds no loop.
  scratch
    .run(
      r#"UPDATE "jobs" SET "rejections" = 20, "review_nodes" = $1 WHERE "id" = 82"#,
      vec![looped.into()],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 82, "The guard still refuses a good command.", None, true)
    .await;

  let words = owed_send(&scratch, 82).await[1].as_str().unwrap_or_default().to_owned();

  assert!(
    words.contains(rejection) && words.contains("The guard still refuses a good command."),
    "{words}"
  );
  assert_eq!(
    nodes(&scratch, 82).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("failed", 1, 9))
  );

  said_done(&ground, 82, &[]).await;
  agency_jobs::job_review::reported(&ground, 82, "The guard is mended.", None, true)
    .await
    .expect("the rework ran on to the verification");
  agency_jobs::job_review::reported(&ground, 82, "The guard still bites.", None, true).await;

  assert_eq!(stands(&scratch, 82).await, json!({ "stage": 3, "waits": null, "step": null }));

  let row =
    store::one(scratch.db(), r#"SELECT "state", "review_question" FROM "jobs" WHERE "id" = 82"#, vec![])
      .await
      .unwrap()
      .unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(row.try_get::<Option<i64>>("", "review_question").unwrap(), Some(1));
  assert_eq!(
    review_moves(&scratch, 82).await,
    [
      json!(["verifier-rejected", 3, "verifier"]),
      json!(["ran-on", 2, "agency"]),
      json!(["verifier-handed", 3, "verifier"]),
      json!(["escalated", 3, "agency"]),
    ]
  );

  let held = peers.lock().unwrap();
  let asked: Vec<_> = held
    .calls
    .iter()
    .filter(|call| call.method.as_str() == "POST" && call.path == "/questions")
    .collect();

  assert_eq!(asked.len(), 1);
  assert_eq!(asked[0].body["addressee"], "supervisor");

  let text = asked[0].body["text"].as_str().unwrap_or_default();

  assert!(text.contains("The guard still bites."), "{text}");
  assert!(held.instructed().is_empty(), "the question is the one telling: {:?}", held.instructed());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spent_loop_whose_question_cannot_be_put_is_told_to_the_orderer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  {
    let mut held = peers.lock().unwrap();

    held.items.insert(123, item(123, "leased", json!({ "roomId": -5 })));
    held.failing.insert("/questions".to_owned());
  }

  running_at(&scratch, "worker-vq", 83, 123, &fixed_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-vq", false, false).await;

  let looped = dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 9)).to_string();

  scratch
    .run(r#"UPDATE "jobs" SET "review_nodes" = $1 WHERE "id" = 83"#, vec![looped.into()])
    .await;

  agency_jobs::job_review::reported(&ground, 83, "The guard still bites.", None, true).await;

  let order = peers
    .lock()
    .unwrap()
    .instructed()
    .into_iter()
    .find(|body| body["kind"] == "job-review:123")
    .expect("the orderer was told")["said"]["order"]
    .as_str()
    .unwrap_or_default()
    .to_owned();

  assert!(order.ends_with("check promises"), "{order}");
}

// One failed verification, the rework it sends back and that rework running on to the verification again.
async fn failed_and_reworked(ground: &Arc<Ground>, job: i64) {
  agency_jobs::job_review::reported(ground, job, "The guard still bites.", None, true).await;
  said_done(ground, job, &[]).await;
  agency_jobs::job_review::reported(ground, job, "The guard is mended.", None, true)
    .await
    .expect("the rework ran on to the verification");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loop_s_count_holds_across_a_restart_and_a_resumed_job() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(124, item(124, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-vr", 84, 124, &fixed_plan(), 3).await;

  let base = checkout_of(&scratch, home.path(), "worker-vr", false, false).await;

  commit_ahead(&base, home.path(), "worker-vr", "work/124");

  for _ in 0..4 {
    failed_and_reworked(&ground, 84).await;
  }

  drop(ground);

  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(124, item(124, "leased", json!({ "roomId": -5 })));

  for loops in 5..=9 {
    failed_and_reworked(&ground, 84).await;
    assert_eq!(nodes(&scratch, 84).await["nodes"]["verification"]["loops"], json!(loops));
  }

  assert!(peers.lock().unwrap().questions.is_empty());

  agency_jobs::job_review::reported(&ground, 84, "The guard still bites.", None, true).await;

  assert_eq!(peers.lock().unwrap().questions.len(), 1);
  assert_eq!(stands(&scratch, 84).await, json!({ "stage": 3, "waits": null, "step": null }));

  scratch.run(r#"UPDATE "jobs" SET "state" = 'stopped' WHERE "id" = 84"#, vec![]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "resumed_from")
         VALUES (86, 124, 0, 'harness', 86, 'worker-vr', 'starting', $1, '# Mend the guard', 'worker-01', 84)"#,
      vec![now_ms().into()],
    )
    .await;

  agency_jobs::job_review::opened(&ground, 86)
    .await
    .expect("the review opens on the verification");

  assert_eq!(nodes(&scratch, 86).await, dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 9)));
}

// The plan of work an investigation divided into parts: the investigation, an implementation for each part, and
// one verification of the whole after the last.
fn part_plan() -> [&'static str; 4] {
  ["The work divides.", "Implement one", "Implement two", "Check the whole"]
}

// An investigation that names parts runs on to the first part's implementation, its report kept as the finding
// every part is handed, and the division written onto the record (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn an_investigation_that_names_parts_hands_the_first_part_its_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;

  peers.lock().unwrap().items.insert(130, item(130, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt1", 90, 130, &fixed_plan(), 1).await;
  said_done_in(&ground, 90, &[], &["Mend the guard", "Mend its test"]).await;

  let handed = agency_jobs::job_review::reported(&ground, 90, "The work divides in two.", None, true)
    .await
    .expect("the investigation ran on to the first part");

  assert!(handed.words.contains("stage 2 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 1 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend the guard"), "{}", handed.words);
  assert!(handed.words.contains("The work divides in two."), "{}", handed.words);

  let member = read(port, 90).await;

  assert_eq!(member["review"]["stage"], json!(2), "{member}");
  assert_eq!(member["review"]["stages"].as_array().map(Vec::len), Some(4), "{member}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "review_finding" AS "f", "review_parts" AS "p" FROM "jobs" WHERE "id" = 90"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "f").unwrap().as_deref(),
    Some("The work divides in two."),
    "the investigation's report is kept as the finding"
  );
  assert_eq!(
    row.try_get::<Option<String>>("", "p").unwrap().as_deref(),
    Some(r#"["Mend the guard","Mend its test"]"#),
    "the parts stand on the job"
  );

  let entries = peers.lock().unwrap().reviews[&130].clone();
  let kinds: Vec<&str> = entries.iter().filter_map(|entry| entry["kind"].as_str()).collect();

  assert_eq!(kinds, vec!["report", "plan"], "{entries:?}");
}

// The verification checks the whole work once, so its fail sends back the last part's implementation, not the
// plan's first one (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_verification_sends_back_the_last_part_s_implementation() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(131, item(131, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt2", 91, 131, &part_plan(), 4).await;
  checkout_of(&scratch, home.path(), "worker-pt2", false, false).await;

  agency_jobs::job_review::reported(&ground, 91, "Part two still bites.", None, true).await;

  assert_eq!(
    stands(&scratch, 91).await,
    json!({ "stage": 3, "waits": null, "step": "work" }),
    "the failed whole went back to the last part's implementation"
  );

  let send = owed_send(&scratch, 91).await;
  let words = send[1].as_str().unwrap_or_default();

  assert!(words.contains("stage 3 of 4"), "{words}");
  assert!(words.contains("Part two still bites."), "{words}");
  assert_eq!(
    scratch.count(r#"SELECT "rejections" FROM "jobs" WHERE "id" = 91"#, vec![]).await,
    1,
    "the verifier's fail is counted"
  );
}

// Where the job's row keeps each node of its pipeline to stand, or null where it keeps none.
async fn nodes(scratch: &Scratch, job: i64) -> Value {
  store::one(
    scratch.db(),
    r#"SELECT "review_nodes" AS "n" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .and_then(|row| row.try_get::<Option<String>>("", "n").ok().flatten())
  .and_then(|text| serde_json::from_str(&text).ok())
  .unwrap_or(Value::Null)
}

// The default pipeline's nodes as a row keeps them: each node's state, which of its runs that is of, and how many
// times its fail edge was taken.
fn dev_nodes(
  investigation: (&str, usize, i64),
  implementation: (&str, usize, i64),
  verification: (&str, usize, i64),
) -> Value {
  let node =
    |(state, part, loops): (&str, usize, i64)| json!({ "state": state, "part": part, "loops": loops });

  json!({ "pipeline": "AHAS Dev", "version": 1, "nodes": {
    "investigation": node(investigation),
    "implementation": node(implementation),
    "verification": node(verification),
  } })
}

// The moves the job's review wrote into its log, in order: each with its code, the stage it was made at and who
// made it.
async fn review_moves(scratch: &Scratch, job: i64) -> Vec<Value> {
  store::all(
    scratch.db(),
    r#"SELECT "metadata" AS "m" FROM "agent_log" WHERE "job_id" = $1 AND "kind" = 'note' ORDER BY "id""#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .iter()
  .filter_map(|row| row.try_get::<Option<String>>("", "m").ok().flatten())
  .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
  .filter_map(|metadata| {
    let made = metadata.get("jobReview")?;

    Some(json!([made["code"], made["stage"], made["actor"]]))
  })
  .collect()
}

// The default pipeline from a job's first send to its close, over work divided in two whose first verification
// fails: the investigation, each part's implementation, the verification, the last part again and the
// verification again, with the row keeping where each node stands at every send (docs/job-review.md, 「Stages」 and
// 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_default_pipeline_runs_two_parts_through_a_failed_verification_to_the_close() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let fixed = fixed_plan();
  let rejection = review.verifier_rejection.split('{').next().unwrap_or_default().trim();

  peers
    .lock()
    .unwrap()
    .items
    .insert(144, item(144, "leased", json!({ "roomId": -5, "closeRecord": [] })));
  running_at(&scratch, "worker-dp", 99, 144, &fixed, 1).await;
  // The row as a job's launch leaves it, before its review opened.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stages" = NULL, "review_stage" = NULL, "review_step" = NULL
         WHERE "id" = 99"#,
      vec![],
    )
    .await;

  let base = checkout_of(&scratch, home.path(), "worker-dp", false, false).await;

  commit_ahead(&base, home.path(), "worker-dp", "work/144");

  let first = agency_jobs::job_review::opened(&ground, 99).await.expect("the review opened");

  assert!(first.contains("stage 1 of 3") && first.contains(fixed[0]), "{first}");
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("running", 1, 0), ("waiting", 0, 0), ("waiting", 0, 0))
  );

  said_done_in(&ground, 99, &[], &["Mend the guard", "Mend its test"]).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "The work divides in two.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 2 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 1 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend the guard"), "{}", handed.words);
  assert!(handed.words.contains("The work divides in two."), "{}", handed.words);
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("waiting", 0, 0))
  );

  said_done(&ground, 99, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "Part one is built.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 3 of 4"), "{}", handed.words);
  assert!(handed.words.contains("part 2 of 2"), "{}", handed.words);
  assert!(handed.words.contains("Mend its test"), "{}", handed.words);
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 2, 0), ("waiting", 0, 0))
  );

  said_done(&ground, 99, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "Part two is built.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 4 of 4"), "{}", handed.words);
  assert!(handed.words.contains(review.verifier_ask.trim()), "{}", handed.words);
  assert!(handed.words.contains("Part two is built."), "{}", handed.words);
  assert!(handed.words.contains("guard.txt"), "{}", handed.words);
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("running", 1, 0)));

  agency_jobs::job_review::reported(&ground, 99, "The guard still bites.", None, true).await;

  let words = owed_send(&scratch, 99).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("stage 3 of 4"), "{words}");
  assert!(words.contains(rejection) && words.contains("The guard still bites."), "{words}");
  assert!(words.contains(review.run_on_ask.trim()), "{words}");
  assert_eq!(
    nodes(&scratch, 99).await,
    dev_nodes(("done", 1, 0), ("running", 2, 0), ("failed", 1, 1))
  );

  said_done(&ground, 99, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 99, "The guard is mended.", None, true)
    .await
    .unwrap();

  assert!(handed.words.contains("stage 4 of 4"), "{}", handed.words);
  assert!(handed.words.contains("The guard is mended."), "{}", handed.words);
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("running", 1, 1)));

  sends_held(&scratch, 99, "worker-dp").await;
  said_done(&ground, 99, &[]).await;
  agency_jobs::job_review::reported(&ground, 99, "The change passes every check.", None, true).await;

  assert_eq!(stands(&scratch, 99).await, json!({ "stage": null, "waits": "close", "step": null }));
  assert_eq!(nodes(&scratch, 99).await, dev_nodes(("done", 1, 0), ("done", 2, 0), ("done", 1, 1)));

  agency_jobs::job_review::owed_sends(ground.clone(), None).await;

  assert_eq!(owed_send(&scratch, 99).await[0], json!("close"), "the close is handed over");
  assert_eq!(
    review_moves(&scratch, 99).await,
    [
      json!(["ran-on", 1, "agency"]),
      json!(["ran-on", 2, "agency"]),
      json!(["ran-on", 3, "agency"]),
      json!(["verifier-rejected", 4, "verifier"]),
      json!(["ran-on", 3, "agency"]),
      json!(["verifier-passed", 4, "verifier"]),
      json!(["close-handed", null, "agency"]),
    ]
  );

  let held = peers.lock().unwrap();
  let kinds: Vec<&str> = held.reviews[&144].iter().filter_map(|one| one["kind"].as_str()).collect();

  assert_eq!(
    kinds,
    [
      "opened",
      "report",
      "plan",
      "report",
      "report",
      "report",
      "rejection",
      "report",
      "report"
    ],
    "{kinds:?}"
  );
  assert!(held.instructed().is_empty(), "nothing was told to the orderer: {:?}", held.instructed());
}

// A job that was running before its row kept any node holds its stage number alone: it is read as the node of the
// default pipeline at that stage and goes on from there, its row keeping the nodes from its next move on.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_keeping_only_its_stage_number_goes_on_from_the_node_of_that_stage() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let review = &policy::job_review::JOB_REVIEW;
  let fixed = fixed_plan();

  peers.lock().unwrap().items.insert(145, item(145, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ls", 101, 145, &fixed, 2).await;
  checkout_of(&scratch, home.path(), "worker-ls", false, false).await;
  assert_eq!(nodes(&scratch, 101).await, Value::Null);

  said_done(&ground, 101, &[]).await;

  let handed = agency_jobs::job_review::reported(&ground, 101, "The guard is mended.", None, true)
    .await
    .unwrap();

  assert!(
    handed.words.contains("stage 3 of 3") && handed.words.contains(fixed[2]),
    "{}",
    handed.words
  );
  assert!(handed.words.contains(review.verifier_ask.trim()), "{}", handed.words);
  assert!(handed.words.contains("The guard is mended."), "{}", handed.words);
  assert_eq!(stands(&scratch, 101).await, json!({ "stage": 3, "waits": null, "step": "work" }));
  assert_eq!(nodes(&scratch, 101).await, dev_nodes(("done", 1, 0), ("done", 1, 0), ("running", 1, 0)));

  peers.lock().unwrap().items.insert(146, item(146, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-lv", 102, 146, &fixed, 3).await;
  checkout_of(&scratch, home.path(), "worker-lv", false, false).await;
  assert_eq!(nodes(&scratch, 102).await, Value::Null);

  agency_jobs::job_review::reported(&ground, 102, "The guard still bites.", None, true).await;

  let words = owed_send(&scratch, 102).await[1].as_str().unwrap_or_default().to_owned();

  assert!(words.contains("stage 2 of 3") && words.contains("The guard still bites."), "{words}");
  assert_eq!(stands(&scratch, 102).await, json!({ "stage": 2, "waits": null, "step": "work" }));
  assert_eq!(
    nodes(&scratch, 102).await,
    dev_nodes(("done", 1, 0), ("running", 1, 0), ("failed", 1, 1))
  );
}

// A verification that finds no change to the code can make the work pass says so, and the work goes to the orderer
// at once with what stands in its way, never back to its implementation to come round again (docs/job-review.md,
// 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_verification_that_finds_the_work_cannot_pass_hands_it_to_the_orderer_at_once() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(137, item(137, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt8", 97, 137, &part_plan(), 4).await;
  checkout_of(&scratch, home.path(), "worker-pt8", false, false).await;

  agency_jobs::job_review::say_done(
    &ground,
    97,
    None,
    Vec::new(),
    Vec::new(),
    Some("The nodes answer images:false, so the live check cannot pass whatever the code does.".to_owned()),
  )
  .await
  .expect("the verification's word is kept");
  agency_jobs::job_review::reported(&ground, 97, "The live check cannot pass on these nodes.", None, true)
    .await;

  assert_eq!(
    stands(&scratch, 97).await,
    json!({ "stage": 4, "waits": null, "step": null }),
    "the work stays at its verification, examined by the orderer, and is not sent back"
  );

  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_check", "review_words" FROM "jobs" WHERE "id" = 97"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();
  let words = row.try_get::<Option<String>>("", "review_words").unwrap().unwrap_or_default();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "reviewing");
  assert!(
    row.try_get::<Option<String>>("", "review_check").unwrap().is_some(),
    "a check is owed the orderer"
  );
  assert!(words.contains("images:false, so the live check cannot pass"), "{words}");
  assert!(
    words.contains("The live check cannot pass on these nodes."),
    "the report rides under it: {words}"
  );
}

// Only the verification rules on the work, so a word from any other stage that the work cannot pass is refused,
// and that stage puts what stands in its way to its supervisor instead (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn only_the_verification_says_the_work_cannot_pass() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(138, item(138, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt9", 98, 138, &part_plan(), 3).await;
  checkout_of(&scratch, home.path(), "worker-pt9", false, false).await;

  let refused = agency_jobs::job_review::say_done(
    &ground,
    98,
    None,
    Vec::new(),
    Vec::new(),
    Some("The nodes cannot read pictures.".to_owned()),
  )
  .await
  .expect_err("an implementation does not rule that its work cannot pass");

  assert_eq!(refused.code.as_deref(), Some("not-verification"), "{}", refused.error);
  assert!(refused.error.contains("bmo job ask"), "{}", refused.error);
}

// The verification stands after the last part and checks the whole: its pass owes the close
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verification_s_pass_after_the_last_part_owes_the_close() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(133, item(133, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt4", 93, 133, &part_plan(), 4).await;
  let base = checkout_of(&scratch, home.path(), "worker-pt4", false, false).await;
  commit_ahead(&base, home.path(), "worker-pt4", "work/133");
  said_done(&ground, 93, &[]).await;

  agency_jobs::job_review::reported(&ground, 93, "Part two passes every check.", None, true).await;

  assert_eq!(
    stands(&scratch, 93).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "the whole passed, so the close is owed"
  );
}

// A part may commit in a checkout lent to the job, and the verification passes on that commit: every checkout the
// job holds is its own work (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_committed_in_a_lent_checkout_passes_the_verification() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(136, item(136, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt7", 96, 136, &part_plan(), 4).await;
  checkout_of(&scratch, home.path(), "worker-pt7", false, false).await;

  // A checkout of another repository, lent to the job and committed there.
  let lent = checkout_of(&scratch, home.path(), "lent-pt7", true, false).await;

  repository(scratch.db(), "lent-pt7", &lent, &[]).await;
  let now = now_ms();
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (4001, $1, 'job:96', 'lent-pt7', 'held', $2, $2)"#,
      vec![136.into(), now.into()],
    )
    .await;

  said_done(&ground, 96, &[]).await;
  agency_jobs::job_review::reported(&ground, 96, "Part one is in both repositories.", None, true).await;

  assert_eq!(
    stands(&scratch, 96).await,
    json!({ "stage": null, "waits": "close", "step": null }),
    "a committed lent checkout is the job's own work, so the verification passes"
  );
}

// The orderer's pass over one part keeps the whole plan and hands the next part's implementation the
// investigation's report, not the report of the part before it (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_one_part_keeps_the_whole_plan_and_hands_the_next_part_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parts-reviewing-agent";

  peers.lock().unwrap().items.insert(134, item(134, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt5", 94, 134, &part_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'The investigation found two things.',
           "review_parts" = '["Mend the guard","Mend its test"]' WHERE "id" = 94"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 94, "Part one is built.", None, true).await;

  let (status, member) = review(port, agent, 94, "pass", Some("It is built.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(
    (&member["review"]["stage"], &member["review"]["stages"]),
    (&json!(3), &json!(4)),
    "the pass keeps the whole plan: {member}"
  );

  let send = owed_send(&scratch, 94).await;
  let words = send[1].as_str().unwrap_or_default();

  assert!(words.contains("stage 3 of 4"), "{words}");
  assert!(words.contains("The investigation found two things."), "{words}");
  assert!(!words.contains("Part one is built."), "{words}");
}

// The verification is handed what the supervisor said of the work since the plan, its sendings back and corrections
// in order with the latest standing, and not agency's own sendings back, so a verifier does not fail work that
// followed the supervisor's newer word (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn the_verification_is_handed_what_the_supervisor_said_since_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "said-reviewing-agent";

  peers.lock().unwrap().items.insert(138, item(138, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ps", 98, 138, &fixed_plan(), 2).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'Leave the chat repository alone.' WHERE "id" = 98"#,
      vec![],
    )
    .await;

  {
    let mut held = peers.lock().unwrap();
    let entries = held.reviews.entry(138).or_default();

    for (at, kind, actor, text) in [
      (1, "rejection", "bmo", "Borrow the chat repository and move the pin here."),
      (2, "rejection", "agency", "The verifier checked the change and it does not pass."),
      (3, "correction", "bmo", "Keep the old pin in the compatible list."),
    ] {
      entries.push(json!({
        "id": at, "itemId": 138, "kind": kind, "body": text, "actorName": actor,
        "ref": "job:98", "stage": 2, "round": at, "labels": {},
      }));
    }
  }

  agency_jobs::job_review::reported(&ground, 98, "The pin is moved.", None, true).await;

  let (status, member) = review(port, agent, 98, "pass", Some("It is done.")).await;

  assert_eq!(status, 200, "{member}");

  let send = owed_send(&scratch, 98).await;
  let words = send[1].as_str().unwrap_or_default();
  let said = words
    .split("## What the supervisor said of the work since the plan")
    .nth(1)
    .unwrap_or_default();

  assert!(words.contains("Leave the chat repository alone."), "the plan: {words}");
  assert!(said.contains("1. Borrow the chat repository and move the pin here."), "{words}");
  assert!(said.contains("2. Keep the old pin in the compatible list."), "{words}");
  assert!(
    !said.contains("The verifier checked the change"),
    "agency's own sending back is no word of the supervisor's: {words}"
  );
}

// What the supervisor said of the work cannot be read: the pass that would hand the verification over is refused
// naming the item, and the job stands under review at its stage with no send owed, rather than handing the
// verification over as though nothing was said.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_whose_supervisor_s_words_cannot_be_read_hands_no_verification_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "unsaid-reviewing-agent";

  peers.lock().unwrap().items.insert(139, item(139, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pu", 99, 139, &fixed_plan(), 2).await;

  agency_jobs::job_review::reported(&ground, 99, "The pin is moved.", None, true).await;
  peers.lock().unwrap().failing.insert("/items/139/reviews".to_owned());

  let (status, member) = review(port, agent, 99, "pass", Some("It is done.")).await;

  assert_eq!(status, 400, "{member}");
  assert!(
    member["error"]
      .as_str()
      .unwrap_or_default()
      .contains("item 139: what its supervisor said of the work could not be read"),
    "{member}"
  );

  let row =
    store::one(scratch.db(), r#"SELECT "state", "review_stage" FROM "jobs" WHERE "id" = 99"#, vec![])
      .await
      .unwrap()
      .unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(row.try_get::<Option<i64>>("", "review_stage").unwrap(), Some(2));
  assert_eq!(owed_send(&scratch, 99).await[0], Value::Null, "no verification send is owed");
}

// The same where the stage runs on by its own word: what the supervisor said of the work cannot be read, so the
// verification is handed over with nothing of it, and the report is examined as an examined stage's would be
// (docs/job-review.md, 「A stage that is not examined runs on」).
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_that_runs_on_whose_supervisor_s_words_cannot_be_read_hands_no_verification_over() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  peers.lock().unwrap().items.insert(144, item(144, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-ro", 100, 144, &fixed_plan(), 2).await;
  checkout_of(&scratch, home.path(), "worker-ro", false, false).await;
  said_done(&ground, 100, &[]).await;
  peers.lock().unwrap().failing.insert("/items/144/reviews".to_owned());

  let handed = agency_jobs::job_review::reported(&ground, 100, "The pin is moved.", None, true).await;

  assert!(
    handed.as_ref().is_none_or(|handed| !handed.words.contains("stage 3 of 3")),
    "no verification is handed over: {:?}",
    handed.map(|handed| handed.words)
  );

  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_stage", "review_check" FROM "jobs" WHERE "id" = 100"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    row.try_get::<Option<i64>>("", "review_stage").unwrap(),
    Some(2),
    "the job stays at its stage"
  );
  assert!(
    row.try_get::<Option<String>>("", "review_check").unwrap().is_some(),
    "the report is examined as an examined stage's would be"
  );
  assert_ne!(owed_send(&scratch, 100).await[0], json!("work"), "no verification send is owed");
}

// The checks a job's stages named that its row keeps unreadable refuse the word that the work is done, naming the
// job and the column, rather than going on as though no stage named any.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_kept_live_checks_cannot_be_read_is_refused_naming_the_column() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;

  running_at(&scratch, "worker-lk", 101, 145, &fixed_plan(), 2).await;
  scratch
    .run(r#"UPDATE "jobs" SET "review_live_checks" = 'not json' WHERE "id" = 101"#, vec![])
    .await;

  let refused = agency_jobs::job_review::say_done(&ground, 101, None, Vec::new(), Vec::new(), None)
    .await
    .expect_err("a job whose live checks cannot be read is refused");

  assert!(
    refused.error.contains("job 101") && refused.error.contains("review_live_checks"),
    "{}",
    refused.error
  );
}

// The orderer's pass over the last part hands the verification the report before it and the plan itself, so the
// verifier checks the work against the plan and not only against what the coder's report says of it
// (docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_the_last_part_hands_the_verification_the_plan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let agent = "parts-last-reviewing-agent";

  peers.lock().unwrap().items.insert(137, item(137, "leased", json!({ "roomId": -5 })));
  running_at(&scratch, "worker-pt8", 97, 137, &part_plan(), 3).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_finding" = 'The investigation found two things.',
           "review_parts" = '["Mend the guard","Mend its test"]' WHERE "id" = 97"#,
      vec![],
    )
    .await;

  agency_jobs::job_review::reported(&ground, 97, "Part two is built.", None, true).await;

  let (status, member) = review(port, agent, 97, "pass", Some("It is built.")).await;

  assert_eq!(status, 200, "{member}");
  assert_eq!(member["review"]["stage"], json!(4), "{member}");

  let send = owed_send(&scratch, 97).await;
  let words = send[1].as_str().unwrap_or_default();

  assert!(words.contains("stage 4 of 4"), "{words}");
  assert!(words.contains("Part two is built."), "the report before it: {words}");
  assert!(words.contains("## The plan"), "{words}");
  assert!(words.contains("The investigation found two things."), "the plan itself: {words}");
}

// The parts are the investigation's alone, and the route refuses what it cannot keep
// (docs/job-review.md, 「Parts」).
#[tokio::test(flavor = "multi_thread")]
async fn the_route_keeps_the_parts_only_from_an_investigation_and_refuses_what_it_cannot_keep() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground.clone()).await;
  let review = &policy::job_review::JOB_REVIEW;

  running_at(&scratch, "worker-pt6", 95, 135, &fixed_plan(), 1).await;
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-95' WHERE "id" = 95"#, vec![]).await;
  checkout_of(&scratch, home.path(), "worker-pt6", true, false).await;

  let too_many: Vec<String> = (0..=review.parts_most).map(|n| format!("Part {n}")).collect();
  let too_long = "x".repeat(review.part_chars + 1);

  for (body, status, code) in [
    (json!({ "runName": "job-95", "parts": [" "] }), 400, "bad-request"),
    (json!({ "runName": "job-95", "parts": too_many }), 400, "bad-request"),
    (json!({ "runName": "job-95", "parts": [too_long] }), 400, "bad-request"),
    (
      json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend the guard"] }),
      400,
      "bad-request",
    ),
  ] {
    let (said, answered) = call(port, reqwest::Method::POST, "/work-done", Some(body.clone())).await;

    assert_eq!((said, answered["code"].as_str()), (status, Some(code)), "{body}: {answered}");
  }

  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-95", "parts": ["Mend the guard", "Mend its test"] })),
  )
  .await;

  assert_eq!(said, 201, "{answered}");
  assert_eq!(answered["parts"], json!(["Mend the guard", "Mend its test"]), "{answered}");

  scratch.run(r#"UPDATE "jobs" SET "review_stage" = 2 WHERE "id" = 95"#, vec![]).await;

  let (said, answered) = call(
    port,
    reqwest::Method::POST,
    "/work-done",
    Some(json!({ "runName": "job-95", "parts": ["Another part"] })),
  )
  .await;

  assert_eq!((said, answered["code"].as_str()), (409, Some("not-investigation")), "{answered}");
}

// A commit the checkout holds beyond its main on the item's branch, so the close is owed over it.
fn commit_ahead(base: &str, home: &std::path::Path, worker: &str, branch: &str) {
  use crate::support::git::{at, git};

  let at = at(std::path::Path::new(base));

  git(&["-C", &at, "checkout", "-q", "-b", branch]);
  std::fs::write(home.join(worker).join("guard.txt"), "cut\n").unwrap();
  git(&["-C", &at, "add", "guard.txt"]);
  git(&["-C", &at, "commit", "-q", "-m", "cut the guard"]);
}
