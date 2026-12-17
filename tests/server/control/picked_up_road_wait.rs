//! A job's send picked up across agency's restart that ends on its road unable to serve now (docs/sessions.md,
//! 「A restart hands the session over」): a refused connection or a server error, as while agency's gateway
//! restarts, leaves the job running with its next send's words and the road blocked, while a refusal of the
//! request itself still ends the job failed. A road through the gateway is closed while the gateway cannot
//! serve it (docs/provider-order.md, 「A road that fails」).

use std::collections::HashMap;
use std::path::Path;

use agency_jobs::control::work::job_send_ended;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::queue::routes::JOB_WORK_KEY;
use agency_server::road;
use agency_server::road::Road;
use agency_server::road::continued;
use agent_session::SendEnd;
use axum::http::StatusCode;
use axum::routing::get;
use harness_providers::Machine;

use crate::support::scratch::Scratch;

const REFUSED: &str =
  "API Error: Connection refused — a firewall or proxy may be blocking it (ECONNREFUSED)";
const NO_TABLE: &str = "API Error: 503 the gateway has no table to serve yet";
const CARRIED: &str = "the words the picked-up send carried";

// A gateway address nothing listens on.
async fn closed_port() -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());

  drop(listener);
  base
}

// A gateway stand-in whose model list answers `status`.
async fn gateway_answering(status: StatusCode) -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().route("/v1/models", get(move || async move { status }));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  base
}

fn ground_on(scratch: &Scratch, home: &Path, gateway: &str) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service =
    Service::new(scratch.db().clone(), Config::read(|name| variables.get(name).cloned()).unwrap());
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), home.to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("BMO_LLM_GATEWAY_URL".to_owned(), gateway.to_owned()),
    ],
    home.join("data"),
  );

  Ground::new(&service, &machine, None)
}

fn registered_road() -> Road {
  Road {
    provider: "registered".to_owned(),
    model: "example-q4".to_owned(),
    account: None,
  }
}

// A running job 41 on the registered road whose picked-up send is run 100, carrying `CARRIED`.
async fn running_job(scratch: &Scratch) {
  let began = now_ms();
  let roads = r#"[{"provider":"registered","model":"example-q4","account":null}]"#;

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt", "roads", "owed_words")
         VALUES (41, 7, 9, 'harness', 10, 'worker', 100, 'job-41', 5, 'running', $1, 'work', $2, $3)"#,
      vec![began.into(), roads.into(), CARRIED.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "runs" ("id", "agent", "work_unit", "depth", "started_at")
         VALUES (100, 'worker', 'job-41', 0, $1)"#,
      vec![began.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (10, 7, 'harness', 'worker', 'running', $1, $1)"#,
      vec![began.into()],
    )
    .await;
}

// The job's state, outcome and kept send words, and whether its send's run is closed in the ledger.
async fn read_job(scratch: &Scratch) -> (String, Option<String>, Option<String>, bool) {
  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "outcome", "owed_words" FROM "jobs" WHERE "id" = 41"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();
  let run = store::one(scratch.db(), r#"SELECT "finished_at" FROM "runs" WHERE "id" = 100"#, vec![])
    .await
    .unwrap()
    .unwrap();

  (
    row.try_get("", "state").unwrap(),
    row.try_get("", "outcome").unwrap(),
    row.try_get("", "owed_words").unwrap(),
    run.try_get::<Option<i64>>("", "finished_at").unwrap().is_some(),
  )
}

async fn picked_up_send_ending_on(reason: &str) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path(), &closed_port().await);

  running_job(&scratch).await;
  job_send_ended(&ground, 41, SendEnd::failed("job-41", reason, None)).await;

  let (state, outcome, words, closed) = read_job(&scratch).await;
  let words = words.expect("the job keeps the words of its next send");

  assert_eq!(state, "running", "the job waits for its road rather than ending");
  assert_eq!(outcome, None);
  assert!(closed, "the send's run is closed in the ledger");
  assert!(words.ends_with(CARRIED), "the next send carries the words the send carried: {words}");
  assert!(
    words.contains(&registered_road().words()),
    "the next send names the road that stopped: {words}"
  );
  let why = road::stopped_answering(&SendEnd::failed("job-41", reason, None), JOB_WORK_KEY).unwrap();

  assert_eq!(words, continued(&registered_road(), &why, CARRIED));
  assert!(road::block_until(&ground, &registered_road()).await.is_some(), "the road stays blocked");
}

#[tokio::test]
async fn a_picked_up_send_refused_its_connection_waits_for_its_road() {
  picked_up_send_ending_on(REFUSED).await;
}

#[tokio::test]
async fn a_picked_up_send_the_gateway_had_no_table_for_waits_for_its_road() {
  picked_up_send_ending_on(NO_TABLE).await;
}

#[tokio::test]
async fn a_picked_up_send_whose_request_was_refused_still_ends_failed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path(), &closed_port().await);

  running_job(&scratch).await;
  job_send_ended(&ground, 41, SendEnd::failed("job-41", "API Error: 400 the request is malformed", None))
    .await;

  let (state, outcome, _, _) = read_job(&scratch).await;

  assert_ne!(state, "running");
  assert_eq!(outcome.as_deref(), Some("failed"));
}

#[tokio::test]
async fn a_picked_up_send_on_a_road_no_failure_blocks_still_ends_failed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path(), &closed_port().await);

  running_job(&scratch).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "roads" = '[{"provider":"claude-code","model":"opus","account":"tester"}]'
         WHERE "id" = 41"#,
      vec![],
    )
    .await;
  job_send_ended(&ground, 41, SendEnd::failed("job-41", REFUSED, None)).await;

  let (state, outcome, _, _) = read_job(&scratch).await;

  assert_ne!(state, "running", "nothing would hold the job on a road no block closes");
  assert_eq!(outcome.as_deref(), Some("failed"));
}

#[tokio::test]
async fn a_gateway_road_is_down_while_the_gateway_cannot_serve() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let off_gateway = Road {
    provider: "claude-code".to_owned(),
    model: "opus".to_owned(),
    account: None,
  };

  for (gateway, down) in [
    (closed_port().await, true),
    (gateway_answering(StatusCode::SERVICE_UNAVAILABLE).await, true),
    (gateway_answering(StatusCode::OK).await, false),
  ] {
    let ground = ground_on(&scratch, home.path(), &gateway);

    assert_eq!(road::gateway_down(&ground, &registered_road()).await, down, "the gateway at {gateway}");
    assert!(
      !road::gateway_down(&ground, &off_gateway).await,
      "a road off the gateway is never down by it"
    );
  }
}
