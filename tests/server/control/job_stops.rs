//! A job stopped (docs/api.md, 「assignments and jobs」): the supervisor's stop whoever or whatever its send was
//! answering, asked by the supervisor the call names; a stop cutting the job's send short and
//! answering once that send has ended, the job stopped with the stop's reason; and the job's checkout
//! read as held by the job while its send goes on, and free, taking the next item, once the stop has answered;
//! and the job's slot given back with its stop, so the next job of its role is let in.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::{Front, router};
use agency_server::door::execution::cancelled;
use agency_server::lines::place::Place;
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::run_pickup::{InFlight, at_start, keep};
use harness_providers::Machine;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::assert_answers_the_job_schema;
use crate::support::grounds::{deepseek_balance, job_slot, seeded, slot_now};
use crate::support::program;
use crate::support::rows::{repository, supports};
use crate::support::scratch::Scratch;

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

  crate::piped::piped(Ground::new(&service, &machine, None))
}

// The server's control front on the ground, served on a loopback port of its own.
async fn front(ground: Arc<Ground>) -> u16 {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  port
}

async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// A repository's checkout with one running job on an item, its assignment running; the job's send under `run`
// where it names one.
async fn running(scratch: &Scratch, worker: &str, job: i64, item: i64, run: Option<&str>) {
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
           "run_name", "state", "started_at", "prompt")
         VALUES ($1, $2, 0, 'harness', $1, $3, $4, 'running', $5, 'work')"#,
      vec![job.into(), item.into(), worker.into(), run.map(str::to_owned).into(), now.into()],
    )
    .await;
}

// The job holding a checkout of a repository, as the repository's view answers it; null where none does.
async fn holding(port: u16, repository: &str, checkout: &str) -> Value {
  let (_, view) = call(port, reqwest::Method::GET, &format!("/repositories/{repository}"), None).await;
  let checkouts = view["checkouts"].as_array().cloned().unwrap_or_default();

  checkouts
    .into_iter()
    .find(|one| one["name"] == checkout)
    .map_or(Value::Null, |one| one["job"].clone())
}

async fn job_stop(port: u16, body: Value) -> (u16, Value) {
  call(port, reqwest::Method::POST, "/job-stops", Some(body)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_needs_no_send_of_its_own_and_names_exactly_one_job() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let port = front(ground(&scratch, home.path())).await;
  let agent = "stopping-chat-agent";
  let stop = |reason: &str| json!({ "agentName": agent, "itemId": 8411, "reason": reason });

  running(&scratch, "worker-a", 7201, 8411, None).await;

  // A stop naming no job, or two, and an item with no running job are refused.
  let (status, refused) = job_stop(port, json!({ "agentName": agent, "reason": "which one" })).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, refused) =
    job_stop(port, json!({ "agentName": agent, "jobId": 7201, "itemId": 8411, "reason": "both" })).await;

  assert_eq!((status, refused["code"].as_str()), (400, Some("bad-request")), "{refused}");

  let (status, refused) =
    job_stop(port, json!({ "agentName": agent, "itemId": 99, "reason": "none" })).await;

  assert_eq!((status, refused["code"].as_str()), (404, Some("no-job")), "{refused}");

  // The supervisor carries no send at all: the stop is made as its own word, the job stopped with the stop's
  // reason and its assignment released.
  let (status, stopped) = job_stop(port, stop("The owner called it off.")).await;

  assert_eq!(status, 200, "{stopped}");
  assert_eq!(
    (&stopped["state"], &stopped["outcome"], &stopped["report"]),
    (&json!("stopped"), &json!("stopped"), &json!("The owner called it off."))
  );
  assert_answers_the_job_schema("stop_job", &stopped);
  assert_eq!(call(port, reqwest::Method::GET, "/assignments/7201", None).await.1["state"], "released");

  let (status, refused) =
    job_stop(port, json!({ "agentName": agent, "jobId": 7201, "reason": "again" })).await;

  assert_eq!(status, 409, "a job already stopped is refused: {refused}");

  // Another supervisor stops its own job, its send answering a room's messages rather than its owner's word.
  running(&scratch, "worker-b", 7202, 8412, None).await;

  let (status, stopped) = job_stop(
    port,
    json!({ "agentName": "second-stopping-supervisor", "itemId": 8412, "reason": "The room asked." }),
  )
  .await;

  assert_eq!(status, 200, "{stopped}");
  assert_eq!(stopped["report"], "The room asked.", "{stopped}");
  assert_answers_the_job_schema("stop_job", &stopped);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_job_s_send_is_cut_short_first_and_its_checkout_takes_the_next_item() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = ground(&scratch, home.path());
  let port = front(ground.clone()).await;
  let place = Place::of(&ground.roots.data, "worker-a");
  let append = |line: Value| {
    use std::io::Write as _;

    std::fs::create_dir_all(&place.path).unwrap();
    let mut file = std::fs::OpenOptions::new()
      .create(true)
      .append(true)
      .open(place.path.join("loop.jsonl"))
      .unwrap();

    writeln!(file, "{line}").unwrap();
  };

  // The job's send goes on in the worker's program across agency's restart, picked up and waited on.
  let _program = program::running(&place);
  running(&scratch, "worker-a", 8, 42, Some("job-8")).await;
  // It works in the repository's support checkout, as every launch does.
  supports(scratch.db(), "worker-a", 1).await;
  scratch
    .run(r#"UPDATE "assignments" SET "worker_name" = 'worker-a-w2' WHERE "id" = 8"#, vec![])
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "worker_name" = 'worker-a-w2' WHERE "id" = 8"#, vec![])
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@worker".into(),
      run: "job-8".into(),
      key: None,
      agent: "worker-a".into(),
      chat_id: None,
      ledger: None,
      job: Some(8),
      seat: None,
      started_at: now_ms() - 1_000,
    },
  )
  .await;
  append(
    json!({ "kind": "start", "id": "j", "name": "job-8", "title": "a send", "at": 1, "typed": false }),
  );
  at_start(&ground).await.unwrap();

  let view = holding(port, "worker-a", "worker-a-w2").await;

  assert_eq!(view["jobId"], json!(8), "{view}");

  // The program: its send goes on until the stop's cancellation reaches it, and is then cut short.
  let db = scratch.db().clone();
  let program = tokio::spawn({
    let place = place.path.clone();
    async move {
      for _ in 0..200 {
        if cancelled(&db, &["job-8"]).await.unwrap() {
          use std::io::Write as _;

          let mut file = std::fs::OpenOptions::new().append(true).open(place.join("loop.jsonl")).unwrap();

          writeln!(file, "{}", json!({ "kind": "interrupted", "id": "j" })).unwrap();
          writeln!(file, "{}", json!({ "kind": "end", "id": "j" })).unwrap();
          return true;
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
      }

      false
    }
  });

  // The stop answers only once the send has ended, the job stopped with the stop's reason, not the send's.
  let (status, stopped) = call(
    port,
    reqwest::Method::PATCH,
    "/jobs/8",
    Some(json!({ "state": "stopped", "report": "Stopped for the bench." })),
  )
  .await;

  assert!(program.await.unwrap(), "the stop reached the job's send");
  assert_eq!(status, 200, "{stopped}");
  assert_eq!(
    (&stopped["state"], &stopped["outcome"], &stopped["report"]),
    (&json!("stopped"), &json!("stopped"), &json!("Stopped for the bench."))
  );
  assert_answers_the_job_schema("stop_job", &stopped);
  assert!(
    !cancelled(scratch.db(), &["job-8"]).await.unwrap(),
    "the stop takes its cancellation back"
  );

  // Its checkout reads free and is held for the next item at once.
  assert_eq!(holding(port, "worker-a", "worker-a-w2").await, Value::Null);

  let (status, assignment) = call(
    port,
    reqwest::Method::POST,
    "/assignments",
    Some(json!({ "itemId": 43, "holderName": "harness", "assigneeName": "worker-a",
                 "item": { "title": "The next item", "goal": "Carry on." } })),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");
  assert_eq!(assignment["workerName"], "worker-a-w2", "{assignment}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_stopped_through_the_route_gives_its_slot_back_and_the_next_waiting_job_is_let_in() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let port = front(ground.clone()).await;

  deepseek_balance(&ground, 5.0).await;
  scratch
    .run(r#"UPDATE "roles" SET "max_concurrent" = 1 WHERE "name" = 'worker'"#, vec![])
    .await;
  crate::support::rows::reseated(scratch.db()).await;
  running(&scratch, "worker-a", 9, 44, Some("job-9")).await;

  // The job holds the worker role's one slot, its lease bound to its run, and the next job waits for it.
  let held = job_slot(&ground, 9, true).await;
  let next = job_slot(&ground, 10, false).await;

  assert_eq!(held.child_id.as_deref(), Some("job-9"));

  let (status, stopped) = call(
    port,
    reqwest::Method::PATCH,
    "/jobs/9",
    Some(json!({ "state": "stopped", "report": "Stopped for the line." })),
  )
  .await;

  assert_eq!(status, 200, "{stopped}");
  assert_eq!(stopped["state"], "stopped");

  // The job's end gave its slot back as its owner's, with the reason the end carries.
  let given = slot_now(&ground, &held.token).await;

  assert_eq!(
    (given.state.as_str(), given.ended_by.as_deref()),
    ("released", Some(dispatch::BY_OWNER)),
    "{given:?}"
  );
  assert!(
    given.outcome.as_deref().is_some_and(|why| why.contains("Stopped for the line.")),
    "{given:?}"
  );

  // The next waiting job of the role is let in at its next ask.
  assert!(
    dispatch::acquire(&ground, &slot_now(&ground, &next.token).await)
      .await
      .unwrap()
      .is_some()
  );
}

// "a session's interrupt cuts a job still at work and stops one whose stop stands, whose item moves on or that ended"
#[tokio::test(flavor = "multi_thread")]
async fn an_interrupt_cuts_a_job_at_work_and_stops_one_whose_stop_stands_whose_item_moves_or_that_ended() {
  use agency_server::queue::stops::{InterruptReach, interrupt_reach, mark_job_stopped};

  let scratch = Scratch::new().await;
  let db = scratch.db();

  running(&scratch, "w-cut", 7101, 8101, Some("job-7101")).await;
  running(&scratch, "w-stop", 7102, 8102, Some("job-7102")).await;
  running(&scratch, "w-moved", 7103, 8103, Some("job-7103")).await;
  running(&scratch, "w-ended", 7104, 8104, Some("job-7104")).await;
  mark_job_stopped(db, 7102, "Stopped on the owner's word").await.unwrap();
  // An item moved to another coder stops its job with the stop mark `bmo job reassign` asks for.
  mark_job_stopped(db, 7103, "Moved on the owner's word").await.unwrap();
  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 7104"#, vec![]).await;

  assert_eq!(
    interrupt_reach(db, "job-7101").await.unwrap(),
    InterruptReach::Cut,
    "a job still at work is cut"
  );
  assert_eq!(
    interrupt_reach(db, "job-7102").await.unwrap(),
    InterruptReach::Stop,
    "a job whose stop stands"
  );
  assert_eq!(
    interrupt_reach(db, "job-7103").await.unwrap(),
    InterruptReach::Stop,
    "a job whose item moves on"
  );
  assert_eq!(interrupt_reach(db, "job-7104").await.unwrap(), InterruptReach::Stop, "a job that ended");
  assert_eq!(
    interrupt_reach(db, "chat-round-9").await.unwrap(),
    InterruptReach::Stop,
    "a run that is no job's"
  );
}
