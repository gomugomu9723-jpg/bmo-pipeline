//! A job asked of a running server in the shapes the harness sends (docs/api.md, 「assignments and jobs」): a
//! launch taken while nothing in the order can answer, the job waiting `starting` with every provider's reason
//! and holding no slot, and going out once a login reopens; a send that fails ending the job with why, written
//! into its log; the end releasing the assignment, so the worker is held again for the next item; and a job
//! whose first ask for a slot would wait written waiting, its launch answered with that wait.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::assert_answers_the_job_schema;
use crate::support::grounds::{OrderEntry, set_provider_order, signed_in};
use axum::http::StatusCode;
use harness_providers::ARCHIVE_PROVIDERS;
use serde_json::{Value, json};

use crate::support::binary;
use crate::support::rows::{checkout_at, repository, supports};
use crate::support::scratch::Scratch;
use crate::support::standing;

async fn get(port: u16, token: &str, path: &str) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .get(format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(token)
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

async fn post(port: u16, token: &str, path: &str, body: Value) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(token)
    .json(&body)
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

async fn patch(port: u16, token: &str, path: &str, body: Value) -> (u16, Value) {
  let answer = reqwest::Client::new()
    .patch(format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(token)
    .json(&body)
    .send()
    .await
    .unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// Every job's item names its agent (docs/repositories.md, 「An agent an item names」): the worker role's first, as
// the store seeds it, where a test names no other.
const AGENT: &str = "worker-01";

fn item() -> Value {
  item_of(AGENT)
}

fn item_of(agent: &str) -> Value {
  json!({
    "title": "A harmless item",
    "goal": "Answer that nothing is to be done.",
    "labels": { "agent": agent },
  })
}

async fn assigned(port: u16, token: &str, item_id: i64) -> i64 {
  let (status, assignment) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": item_id, "holderName": "harness", "assigneeName": "helper", "item": item() }),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");
  assignment["id"].as_i64().unwrap()
}

// A tool host on the socket given, issuing one token to every record and taking every token back: a run's
// program waits for its token until the host answers.
fn tool_host(socket: &std::path::Path) {
  let listener = tokio::net::UnixListener::bind(socket).unwrap();
  let app = axum::Router::new()
    .route(
      "/tool-sessions",
      axum::routing::post(|| async { (StatusCode::CREATED, axum::Json(json!({ "token": "job-token" }))) }),
    )
    .fallback(|| async { StatusCode::NO_CONTENT });

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

async fn run_job(port: u16, token: &str, assignment: i64, item_id: i64, item: Value) -> (u16, Value) {
  post(
    port,
    token,
    "/jobs",
    json!({
      "assignmentId": assignment,
      "itemId": item_id,
      "leaseId": 1,
      "holderName": "harness",
      "item": item,
    }),
  )
  .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_waits_for_a_login_ends_with_why_and_frees_its_worker() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let login = home.path().join("login-a");
  let host = home.path().join("mcp-host.sock");
  let token = "secret";
  let resting = chrono::Utc::now().timestamp() + 3600;

  std::fs::create_dir_all(&data).unwrap();

  // The server is handed the receiver's address and token as a test names them, as a worker's environment
  // would have handed it a live one. A test ground still makes no call: a job ending here must not post a
  // real job-ended instruction into a room.
  let heard: Arc<AtomicUsize> = Arc::default();
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let leaked_address = format!("http://{}", listener.local_addr().unwrap());
  let counted = heard.clone();

  tokio::spawn(async move {
    let routes = axum::Router::new().fallback(move || {
      let counted = counted.clone();

      async move {
        counted.fetch_add(1, Ordering::SeqCst);

        StatusCode::NO_CONTENT
      }
    });

    axum::serve(listener, routes).await.unwrap();
  });

  signed_in(&login);
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  tool_host(&host);
  // The repository is the person's whose supervisor launches the work.
  repository(
    scratch.db(),
    "helper",
    &home.path().join("helper").to_string_lossy(),
    &[("owner_account", crate::support::rows::OWNER.into())],
  )
  .await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;
  scratch
    .run(
      r#"INSERT INTO "claude_accounts"
           ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at", "owner_account")
         VALUES ('login-a', 'login-a', 1, 1, 'directory', $1, 0, $2)"#,
      vec![login.to_string_lossy().into_owned().into(), crate::support::rows::OWNER.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:login-a', $1)"#,
      vec![resting.to_string().into()],
    )
    .await;
  // Claude Code is the one provider of the order the owner has on, so its logins are the whole order.
  set_provider_order(
    scratch.db(),
    &ARCHIVE_PROVIDERS
      .iter()
      .map(|name| OrderEntry {
        name: (*name).to_owned(),
        enabled: *name == "claude-code",
      })
      .collect::<Vec<_>>(),
  )
  .await
  .unwrap();

  // The account service's relations, which judge whether the launching supervisor's person may take the seat.
  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  let server = standing::stand_server_with(
    home.path(),
    &data,
    &scratch.address(),
    token,
    &[
      ("BMO_RECEIVER_URL", leaked_address.as_str()),
      ("BMO_RECEIVER_TOKEN", "leaked"),
      ("BMO_MCP_HOST_SOCKET", &host.to_string_lossy()),
      ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer"),
    ],
  );
  let port = server.port;

  // The worker's agents stand one on each road of its row, Claude Code's among them, once the server has
  // settled the store, the seats and the seeded login one person's.
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  crate::support::grounds::own_seeded(scratch.db()).await;
  // The launches are the person's supervisor's, which takes that person's seats.
  crate::support::rows::supervisor(scratch.db(), "harness", &[]).await;
  // The job's item names the agent on Claude Code's road, the one provider of the order the owner has on.
  let on_claude = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'claude-code'"#,
    vec![],
  )
  .await
  .unwrap()
  .expect("an agent of the worker role stands on Claude Code")
  .try_get::<String>("", "name")
  .unwrap();

  // An item naming a role the store does not hold is refused, and nothing is held for it.
  let (status, refused) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 40, "holderName": "harness", "assigneeName": "helper", "roleName": "nobody", "item": item() }),
  )
  .await;

  assert_eq!(status, 422, "{refused}");
  assert_eq!(refused["code"], "unknown-role", "{refused}");

  // An assignee no repository holds a checkout by is no busy worker: it is refused as an unknown repository,
  // naming it and the repositories to choose from.
  let (status, refused) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 40, "holderName": "harness", "assigneeName": "help", "item": item() }),
  )
  .await;

  assert_eq!((status, refused["code"].as_str()), (422, Some("unknown-repository")), "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("named help;"), "{refused}");
  assert!(refused["error"].as_str().unwrap().ends_with(": helper"), "{refused}");

  let assignment = assigned(port, token, 41).await;

  // An item naming an agent the agency does not register, or a role the store does not hold, is refused the same
  // way (docs/repositories.md, 「An agent an item names」).
  for (labels, code, quoted) in [
    (json!({ "agent": "nobody-07" }), "unknown-agent", "agent=nobody-07"),
    (json!({ "role": "nothing" }), "unknown-role", "role=nothing"),
  ] {
    let (status, refused) = post(
      port,
      token,
      "/jobs",
      json!({
        "assignmentId": assignment,
        "itemId": 41,
        "leaseId": 1,
        "holderName": "harness",
        "item": { "title": "A harmless item", "goal": "Nothing.", "labels": labels },
      }),
    )
    .await;

    assert_eq!((status, refused["code"].as_str()), (422, Some(code)), "{refused}");
    assert!(refused["error"].as_str().unwrap().contains(quoted), "{refused}");
  }

  assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "jobs""#, vec![]).await, 0);
  assert_eq!(get(port, token, &format!("/assignments/{assignment}")).await.1["state"], "held");

  // Nothing in the order can answer: the job is taken all the same and waits `starting`, held with every
  // provider's reason and the moment the first login reopens, its assignment running and no slot held. It is
  // written so: the launch's own answer already names the wait.
  let (status, job) = run_job(port, token, assignment, 41, item_of(&on_claude)).await;

  assert_eq!(status, 201, "{job}");
  assert_eq!(job["state"], "starting", "{job}");

  let id = job["id"].as_i64().unwrap();
  let why = job["heldFor"].as_str().unwrap_or_default();

  assert!(why.contains("login-a is at its limit"), "{job}");

  let mut held = get(port, token, &format!("/jobs/{id}")).await.1;

  assert_eq!(held["state"], "starting", "{held}");
  // The launch keeps the seat it took under the first stage's number, so a read of the job answers each stage
  // with its own seat rather than with the last seat the job took (docs/job-review.md, 「Stages」).
  let row = store::one(
    scratch.db(),
    r#"SELECT "stage_taken" AS "t", "role", "item_agent", "item_provider", "item_model"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let kept: Value = serde_json::from_str(&row.try_get::<String>("", "t").unwrap()).unwrap();

  assert_eq!(
    kept,
    json!({
      "1": {
        "role": row.try_get::<String>("", "role").unwrap(),
        "agent": row.try_get::<Option<String>>("", "item_agent").unwrap(),
        "provider": row.try_get::<Option<String>>("", "item_provider").unwrap(),
        "model": row.try_get::<Option<String>>("", "item_model").unwrap(),
      }
    }),
    "the first stage's seat is the one this launch took, road and all"
  );
  assert_eq!(get(port, token, &format!("/assignments/{assignment}")).await.1["state"], "running");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = $1"#,
        vec![format!("job-{id}").into()],
      )
      .await,
    0,
    "a job waiting for a road holds no slot"
  );

  // The agent the item names carries another run, so once the login reopens and the rest's change wakes the
  // job, it is not let in on a slot: it still stands `starting`, its hold now naming the agent it waits for
  // (docs/api.md, 「assignments and jobs」).
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         SELECT 'busy-' || "name", 'busy-' || "name", 'busy', 'job', "role", '/elsewhere/', "provider", "model", '',
           1, 'active', 0, 'foreground', "name"
         FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'claude-code'"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:login-a'"#, vec![])
    .await;

  let (status, _) = post(port, token, "/events", json!({ "kind": "rest.changed", "data": {} })).await;

  assert_eq!(status, 201);

  for _ in 0..600 {
    held = get(port, token, &format!("/jobs/{id}")).await.1;

    if held["heldFor"].as_str().is_some_and(|why| why == "worker slot") {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(held["state"], "starting", "{held}");
  assert_eq!(held["heldFor"], "worker slot", "{held}");
  // The same wait as a kind and its facts: the sentence is for the job's log and its notices, and a consumer
  // words the wait off this (docs/api.md, 「assignments and jobs」).
  assert_eq!(held["jobWaiting"]["for"], "seat", "{held}");
  assert_eq!(held["jobWaiting"]["seat"], on_claude, "{held}");
  assert!(held["jobWaiting"]["since"].is_number(), "the hold marked its own moment: {held}");

  // The agents are free again: the job is let in, its hold is let go, and its send, with no herdr to stand
  // it in, fails: the job ends saying why, in its report and in its log.
  scratch.run(r#"DELETE FROM "role_slot_requests" WHERE "owner" = 'busy'"#, vec![]).await;

  // A job's end is written in steps, its state first and its assignment's release last, its slot given back
  // between them, so the reads below wait for the release rather than for the state alone.
  let mut ended = Value::Null;

  for _ in 0..600 {
    ended = get(port, token, &format!("/jobs/{id}")).await.1;

    let over = ended["state"] != "starting" && ended["state"] != "running";

    if over && get(port, token, &format!("/assignments/{assignment}")).await.1["state"] == "released" {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(ended["state"], "ended", "{ended}");
  assert_eq!(ended["outcome"], "failed", "{ended}");
  assert!(!ended["report"].as_str().unwrap_or_default().is_empty(), "{ended}");
  assert_eq!(ended["heldFor"], Value::Null, "{ended}");
  assert_eq!(ended["jobWaiting"], Value::Null, "a job whose send went out waits on nothing: {ended}");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "agent_log" WHERE "job_id" = $1 AND "kind" = 'note' AND "text" LIKE 'The job ended failed:%'"#,
        vec![id.into()],
      )
      .await,
    1
  );

  // The send was a run of the ledger under the job's run name, closed as it failed, with nothing spent.
  let run = ended["runId"].as_i64().expect("the job carries its run");
  let (_, kept) = get(port, token, &format!("/runs/{run}")).await;

  assert_eq!(kept["unitName"], "job-1", "{kept}");
  assert_eq!(kept["state"], "closed", "{kept}");
  assert_eq!(kept["outcome"], "failed", "{kept}");
  assert_eq!(ended["usage"], Value::Null, "{ended}");
  assert_eq!(ended["tokenCount"], 0, "{ended}");

  // The job ran as its assignment's role, `worker` where the item named none, holding a slot of that role
  // keyed by its checkout, which its end gave back.
  assert_eq!(ended["roleName"], "worker", "{ended}");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "role" = 'worker' AND "source" = 'job'
             AND "place_key" = 'helper-w2' AND "owner" = $1 AND "state" = 'released'"#,
        vec![format!("job-{id}").into()],
      )
      .await,
    1
  );

  // The end released the assignment, so the checkout it gave back is held for the next item.
  assert_eq!(get(port, token, &format!("/assignments/{assignment}")).await.1["state"], "released");

  let (status, next) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 42, "holderName": "harness", "assigneeName": "helper", "item": item() }),
  )
  .await;

  assert_eq!((status, next["workerName"].as_str()), (201, Some("helper-w2")), "{next}");

  let next = next["id"].as_i64().unwrap();

  // The agent is free and its road answers, but a request of the same person ahead in the line asks for that agent: the
  // next job
  // is written waiting for it, and its launch's answer names the wait before its first send has asked
  // (docs/api.md, 「assignments and jobs」).
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "agent_wanted", "account")
         VALUES ('ahead', 'ahead', 'ahead', 'job', 'worker', '/elsewhere/', 'claude-code', '', '', 1, 'waiting', 0,
           'foreground', $1, $2)"#,
      vec![on_claude.clone().into(), crate::support::rows::OWNER.to_string().into()],
    )
    .await;

  let (status, waiting) = run_job(port, token, next, 42, item_of(&on_claude)).await;
  let waits = "worker slot";

  assert_eq!((status, waiting["state"].as_str()), (201, Some("starting")), "{waiting}");
  assert_eq!(waiting["heldFor"], waits, "{waiting}");

  // The request ahead asks no more, so the line lets the job in: its hold is let go as its send goes out.
  let id = waiting["id"].as_i64().unwrap();
  let mut ended = Value::Null;

  for _ in 0..100 {
    ended = get(port, token, &format!("/jobs/{id}")).await.1;

    if ended["state"] == "ended" {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!((ended["state"].as_str(), &ended["heldFor"]), (Some("ended"), &Value::Null), "{ended}");

  assert_eq!(heard.load(Ordering::SeqCst), 0, "the test server posted to the leaked receiver");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_assignment_whose_job_ended_is_released_as_the_assignments_are_read() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (7, 41, 'harness', 'helper', 'running', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
              "outcome", "token_count", "input_tokens", "output_tokens", "cache_read_tokens",
              "cache_write_tokens", "started_at", "ended_at", "prompt")
         VALUES (41, 1, 'harness', 7, 'helper', 'ended', 'failed', 1111, 1, 10, 1000, 100, 0, 1, '# A harmless item')"#,
      vec![],
    )
    .await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;

  assert_eq!(get(port, token, "/assignments/7").await.1["state"], "released");

  // The job answers what its send spent, apart and together.
  let (_, jobs) = get(port, token, "/jobs").await;
  let job = &jobs["items"][0];

  assert_eq!(
    job["usage"],
    json!({ "inputTokens": 1, "outputTokens": 10, "cacheReadTokens": 1000, "cacheWriteTokens": 100 })
  );
  assert_eq!(job["tokenCount"], 1111);

  // A job and an assignment name the repository their checkout is of beside the checkout, and narrow by it.
  assert_eq!((&job["workerName"], &job["repositoryName"]), (&json!("helper"), &json!("helper")));
  assert_eq!(get(port, token, "/assignments/7").await.1["repositoryName"], "helper");
  assert_eq!(
    get(port, token, "/jobs?repositoryName=helper").await.1["items"]
      .as_array()
      .unwrap()
      .len(),
    1
  );
  assert_eq!(get(port, token, "/jobs?repositoryName=elsewhere").await.1["items"], json!([]));
  assert_eq!(get(port, token, "/jobs?roleName=nobody").await.1["items"], json!([]));
  assert_eq!(
    get(port, token, "/assignments?repositoryName=helper").await.1["items"]
      .as_array()
      .unwrap()
      .len(),
    1
  );
  assigned(port, token, 42).await;
}

// A job whose agent names no road follows the road of the supervisor that ordered the job, which asks its stage
// (docs/repositories.md, 「An agent an item names」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_agent_names_no_road_follows_the_orderer_s_road() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;

  // The worker's agents are switched on and name no road.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL WHERE "role" = 'worker'"#,
      vec![],
    )
    .await;

  let assignment = assigned(port, token, 60).await;
  // The server seeds its own seats as it starts, which the launch takes as its account's.
  crate::support::rows::harness(scratch.db()).await;
  let (status, job) = post(
    port,
    token,
    "/jobs",
    json!({
      "assignmentId": assignment,
      "itemId": 60,
      "leaseId": 1,
      "holderName": "harness",
      "item": item(),
    }),
  )
  .await;

  assert_eq!(status, 201, "{job}");
  assert_eq!(job["agentName"].as_str(), Some(AGENT), "{job}");
  assert_eq!(job["state"], json!("starting"), "{job}");
  assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "jobs""#, vec![]).await, 1);
  assert_eq!(get(port, token, &format!("/assignments/{assignment}")).await.1["state"], "running");
}

// A job's small-model instruction (docs/worker-bench.md, 「A small-model instruction」): refused naming the
// field it lacks, kept and answered whole, rendered under the item's title ahead of what the item says of its work, and
// composed into the one line a work-order step is written as.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_carries_its_instruction_whole_into_its_prompt_and_a_step_s_line() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";
  let instruction = json!({
    "repository": "services/area",
    "documents": ["docs/area.md"],
    "sentences": ["A refused call names the field it lacks."],
    "checks": ["cargo test --test area"],
  });

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let assignment = assigned(port, token, 43).await;
  let job = |instruction: Value| {
    json!({
      "assignmentId": assignment,
      "itemId": 43,
      "leaseId": 1,
      "holderName": "harness",
      "item": item(),
      "instruction": instruction,
    })
  };

  let mut lacking = instruction.clone();
  lacking["sentences"] = json!([]);
  // The server seeds its own seats as it starts, which the launch takes as its account's.
  crate::support::rows::harness(scratch.db()).await;
  let (status, refused) = post(port, token, "/jobs", job(lacking)).await;

  assert_eq!(status, 400, "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("instruction.sentences"), "{refused}");

  let (status, created) = post(port, token, "/jobs", job(instruction.clone())).await;

  assert_eq!(status, 201, "{created}");
  assert_eq!(created["instruction"], instruction);
  assert_answers_the_job_schema("run_job", &created);

  let id = created["id"].as_i64().unwrap();
  let prompt = get(port, token, &format!("/jobs/{id}/prompt")).await.1["text"]
    .as_str()
    .unwrap()
    .to_owned();
  let rendered = prompt.find("## Instruction").expect("the prompt renders the instruction");

  assert!(prompt.starts_with("# A harmless item\n\n## Instruction"), "{prompt}");
  assert!(rendered < prompt.find("Answer that nothing is to be done.").unwrap(), "{prompt}");
  assert!(prompt.contains("Repository: `services/area`"), "{prompt}");
  assert!(prompt.contains("- docs/area.md\n"), "{prompt}");
  assert!(prompt.contains("- A refused call names the field it lacks.\n"), "{prompt}");
  assert!(prompt.contains("- `cargo test --test area`\n"), "{prompt}");
}

// A tool host on the socket given that knows two session tokens, answering each one's record to the issuer token
// alone: the job's own, held by the checkout it runs in, and a neighbour's, held by another checkout.
fn session_host(socket: &std::path::Path) {
  let listener = tokio::net::UnixListener::bind(socket).unwrap();
  let app = axum::Router::new().route(
    "/tool-sessions/{token}",
    axum::routing::get(
      |headers: axum::http::HeaderMap, axum::extract::Path(token): axum::extract::Path<String>| async move {
        let issuer = headers.get("authorization").and_then(|value| value.to_str().ok()) == Some("Bearer issuer");
        let holder = match token.as_str() {
          "job-token" => Some("helper"),
          "neighbour-token" => Some("other"),
          _ => None,
        };

        match holder.filter(|_| issuer) {
          Some(holder) => (
            StatusCode::OK,
            axum::Json(json!({
              "id": "record", "holderName": holder, "namespaces": [], "capabilities": [], "grants": [],
              "shown": [], "variables": [], "labels": {}, "expiresAt": null, "createdAt": 0, "connected": [],
            })),
          ),
          None => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "code": "not-found", "error": "no session stands for that token" })),
          ),
        }
      },
    ),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

// A job's program holds no control token and no port: it borrows with its own session token, the server reading
// whose it is from the tool host, on the port the deployment's settings under its data root name. The loan is a
// support checkout of the repository, held in the job's name until the job no longer runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_borrows_a_support_checkout_with_its_session_token_until_it_no_longer_runs() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let host = home.path().join("mcp-host.sock");
  let token = "secret";
  let other = home.path().join("other").to_string_lossy().into_owned();

  std::fs::create_dir_all(&data).unwrap();
  session_host(&host);
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  repository(scratch.db(), "other", &other, &[]).await;
  crate::support::grounds::standalone(&data);
  let server = standing::stand_server_with(
    home.path(),
    &data,
    &scratch.address(),
    token,
    &[
      ("BMO_MCP_HOST_SOCKET", &host.to_string_lossy()),
      ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer"),
    ],
  );
  let port = server.port;

  // The job runs from here on: one standing as the server starts, with no run behind it, is reaped.
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (7, 41, 'harness', 'helper', 'running', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
              "run_name", "token_count", "started_at", "prompt")
         VALUES (3, 41, 1, 'harness', 7, 'helper', 'running', 'job-3', 0, 0, 'work')"#,
      vec![],
    )
    .await;

  // The verb run as a job's shell runs it: the job's run and session token and the data root, and no port, no
  // store and no control token, which `held` adds where a case names them. The port is the deployment's, in the
  // data root's `env/agency.env`, which the server's own environment came from.
  std::fs::create_dir_all(data.join("env")).unwrap();
  std::fs::write(data.join("env").join("agency.env"), format!("AGENCY_CONTROL_PORT={port}\n")).unwrap();

  let borrow = |run: Option<&str>, repository: &str, held: &[(&str, &str)]| {
    let mut command = std::process::Command::new(binary::path("bmo-agency"));

    command
      .env_clear()
      .env("PATH", std::env::var("PATH").unwrap_or_default())
      .env("HOME", home.path())
      .env("BMO_DATA_DIR", &data)
      .args(["job", "borrow", repository])
      .envs(held.iter().copied());

    if let Some(run) = run {
      command.env("BMO_RUN_NAME", run);
    }

    let output = command.output().unwrap();

    (
      output.status.code(),
      String::from_utf8_lossy(&output.stdout).into_owned(),
      String::from_utf8_lossy(&output.stderr).into_owned(),
    )
  };
  let own = [("BMO_MCP_TOKEN", "job-token")];
  let (code, _, said) = borrow(None, "other", &own);

  assert_eq!(code, Some(1), "outside a job: {said}");

  let (code, _, said) = borrow(Some("job-3"), "other", &[]);

  assert_eq!(code, Some(1), "holding neither token: {said}");
  assert!(said.contains("AGENCY_CONTROL_TOKEN") && said.contains("BMO_MCP_TOKEN"), "{said}");

  let (code, _, said) = borrow(Some("job-3"), "other", &[("BMO_MCP_TOKEN", "forged")]);

  assert_eq!(code, Some(1), "a token the tool host does not know: {said}");
  assert!(said.contains("unauthorized"), "{said}");

  let (code, _, said) = borrow(Some("job-3"), "other", &[("BMO_MCP_TOKEN", "neighbour-token")]);

  assert_eq!(code, Some(1), "another checkout's token: {said}");
  assert!(said.contains("runs in helper"), "{said}");

  let (code, _, said) = borrow(Some("job-3"), "helper", &own);

  assert_eq!(code, Some(1), "its own repository: {said}");
  assert!(said.contains("own repository"), "{said}");

  let (code, out, said) = borrow(Some("job-3"), "other", &own);

  assert_eq!(code, Some(0), "{said}");
  assert!(
    out.contains(&checkout_at(scratch.db(), "other-w2").await),
    "it prints where the support checkout stands: {out}"
  );

  let (code, out, said) = borrow(Some("job-3"), "other", &[("AGENCY_CONTROL_TOKEN", token)]);

  assert_eq!(code, Some(0), "{said}");
  assert!(
    out.contains("already has"),
    "asked twice, with the control token, the same checkout: {out}"
  );

  let ask =
    json!({ "itemId": 50, "holderName": "harness", "assigneeName": "other-w2", "item": { "id": 50 } });
  let (status, _) = post(port, "job-token", "/assignments", ask.clone()).await;

  assert_eq!(status, 401, "a session token reaches no route that does not take one");

  let (status, refused) = post(port, token, "/assignments", ask.clone()).await;

  assert_eq!(
    (status, refused["code"].as_str()),
    (422, Some("checkout-held")),
    "held while the job runs: {refused}"
  );

  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 3"#, vec![]).await;

  let (status, taken) = post(port, token, "/assignments", ask).await;

  assert_eq!(
    (status, taken["workerName"].as_str()),
    (201, Some("other-w2")),
    "the loan ended with the job: {taken}"
  );
}

// A job a harness ends with nothing to say frees its worker as surely as one that left a report: the end
// releases its assignment, and the repository's checkout is held again for the next item.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ends_with_no_report_frees_its_worker() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (7, 41, 'harness', 'helper', 'running', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
              "token_count", "started_at", "prompt")
         VALUES (3, 41, 1, 'harness', 7, 'helper', 'running', 0, $1, '# A harmless item')"#,
      vec![agency_server::now_ms().into()],
    )
    .await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let (status, ended) = patch(port, token, "/jobs/3", json!({ "state": "ended" })).await;

  assert_eq!(status, 200, "{ended}");
  assert_eq!((ended["state"].as_str(), ended["outcome"].as_str()), (Some("ended"), None), "{ended}");
  assert_eq!(ended["report"], Value::Null, "the end carried no report: {ended}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "assignments" WHERE "id" = 7 AND "state" = 'released'"#, vec![])
      .await,
    1,
    "the end released the assignment"
  );
  assigned(port, token, 42).await;
}

// An ask for the same item by the same holder answers the hold it already stands in, so a lost answer
// asked again opens no second hold.
#[tokio::test(flavor = "multi_thread")]
async fn an_assign_for_the_same_item_and_holder_answers_the_standing_hold() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let ask = json!({ "itemId": 41, "holderName": "harness", "assigneeName": "helper", "item": item() });
  let (status, first) = post(port, token, "/assignments", ask.clone()).await;

  assert_eq!(status, 201, "{first}");

  let (status, again) = post(port, token, "/assignments", ask).await;

  assert_eq!(status, 200, "the standing hold is answered: {again}");
  assert_eq!(again["id"], first["id"]);
  assert_eq!(again["state"], "held");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "assignments" WHERE "item_id" = 41 AND "state" = 'held'"#,
        vec![]
      )
      .await,
    1
  );
}

// An assignment naming one checkout takes that checkout alone, even with a lower one free, and is refused,
// naming it, while something holds it.
#[tokio::test(flavor = "multi_thread")]
async fn an_assign_naming_a_checkout_takes_that_one_alone_and_is_refused_while_it_is_held() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  supports(scratch.db(), "helper", 2).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let ask = |id: i64, assignee: &str| json!({ "itemId": id, "holderName": "harness", "assigneeName": assignee, "item": item() });
  let (status, named) = post(port, token, "/assignments", ask(61, "helper-w3")).await;

  assert_eq!(
    (status, named["workerName"].as_str()),
    (201, Some("helper-w3")),
    "the checkout named, though a lower one is free: {named}"
  );

  let (status, refused) = post(port, token, "/assignments", ask(62, "helper-w3")).await;

  assert_eq!(
    (status, refused["code"].as_str()),
    (422, Some("checkout-held")),
    "the named checkout held: {refused}"
  );
  assert!(refused["error"].as_str().unwrap_or_default().contains("helper-w3"), "{refused}");
}

// An assignment naming no assignee goes where its item goes: the repository the item it hands over names, else the
// repository marked to take host work, and never a checkout of another repository, even one standing first.
#[tokio::test(flavor = "multi_thread")]
async fn an_assign_naming_no_assignee_goes_where_its_item_goes() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();

  for (name, host) in [("alpha", 0i64), ("helper", 0), ("tree", 1)] {
    repository(scratch.db(), name, &home.path().join(name).to_string_lossy(), &[("host", host.into())])
      .await;
    crate::support::rows::harness(scratch.db()).await;
  }

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let going_to = |id: i64, assignee: Option<&str>| {
    let mut item = item();

    if let Some(assignee) = assignee {
      item["assigneeName"] = json!(assignee);
    }

    json!({ "itemId": id, "holderName": "harness", "item": item })
  };
  let (status, held) = post(port, token, "/assignments", going_to(81, Some("helper"))).await;

  assert_eq!((status, held["repositoryName"].as_str()), (201, Some("helper")), "{held}");

  let (status, again) = post(port, token, "/assignments", going_to(81, Some("helper"))).await;

  assert_eq!((status, &again["id"]), (200, &held["id"]), "the standing hold answered: {again}");

  let (status, held) = post(port, token, "/assignments", going_to(82, None)).await;

  assert_eq!((status, held["repositoryName"].as_str()), (201, Some("tree")), "{held}");
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "assignments" WHERE "worker_name" LIKE 'alpha%'"#, vec![])
      .await,
    0,
    "no ask took another repository's checkout"
  );
}

// An item is held on one checkout at a time: a hold another holder left on an item goes as the item is asked for
// again, and one a newer assignment of its item follows goes as the assignments are read.
#[tokio::test(flavor = "multi_thread")]
async fn a_hold_its_item_was_asked_for_again_after_is_released() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();

  for name in ["helper", "other"] {
    repository(scratch.db(), name, &home.path().join(name).to_string_lossy(), &[]).await;
    crate::support::rows::harness(scratch.db()).await;
    supports(scratch.db(), name, 1).await;
  }

  scratch
    .run(
      r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (70, 'left', 'helper-w2', 'held', 0, 0), (72, 'left', 'other-w2', 'held', 0, 0),
                (72, 'harness', 'helper-w2', 'released', 1, 1)"#,
      vec![],
    )
    .await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let (status, held) = get(port, token, "/assignments?state=held").await;
  let ids: Vec<i64> =
    held["items"].as_array().unwrap().iter().filter_map(|one| one["id"].as_i64()).collect();

  assert_eq!(
    (status, ids),
    (200, vec![1]),
    "the hold its item was assigned again after is gone: {held}"
  );

  let ask = |id: i64, assignee: &str| json!({ "itemId": id, "holderName": "harness", "assigneeName": assignee, "item": item() });
  // Each repository's one recorded checkout is taken again, its stale hold let go, rather than a new one made.
  let (status, taken) = post(port, token, "/assignments", ask(70, "helper")).await;

  assert_eq!((status, taken["workerName"].as_str()), (201, Some("helper-w2")), "{taken}");

  let (status, taken) = post(port, token, "/assignments", ask(73, "other")).await;

  assert_eq!((status, taken["workerName"].as_str()), (201, Some("other-w2")), "{taken}");
}

// A hold given back frees the worker for the next item.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_frees_the_worker_for_the_next_item() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let assignment = assigned(port, token, 41).await;
  let (status, released) =
    patch(port, token, &format!("/assignments/{assignment}"), json!({ "state": "released" })).await;

  assert_eq!(status, 200, "{released}");
  assert_eq!(released["state"], "released", "{released}");
  assigned(port, token, 42).await;
}

// A session's end gives back the holds it took for sends that never started their jobs, and leaves a job's
// own assignment standing for that job's end.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_s_end_frees_the_holds_it_took_and_leaves_a_running_job_s() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::supervisor(scratch.db(), "supervisor-a", &[("session_id", "s-1".into())]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (7, 41, 'supervisor-a', 'helper', 'held', 0, 0),
                (8, 42, 'supervisor-a', 'helper', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
              "token_count", "started_at", "prompt")
         VALUES (3, 42, 1, 'supervisor-a', 8, 'helper', 'running', 0, $1, '# A harmless item')"#,
      vec![agency_server::now_ms().into()],
    )
    .await;

  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let answer = reqwest::Client::new()
    .delete(format!("http://127.0.0.1:{port}/sessions/supervisor-a"))
    .bearer_auth(token)
    .send()
    .await
    .unwrap();

  assert_eq!(answer.status().as_u16(), 204);
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "assignments" WHERE "id" = 7 AND "state" = 'released'"#, vec![])
      .await,
    1,
    "the session's own hold ended with it"
  );
  assert_eq!(
    scratch
      .count(r#"SELECT COUNT(*) FROM "assignments" WHERE "id" = 8 AND "state" = 'held'"#, vec![])
      .await,
    1,
    "a running job's assignment is left to that job's end"
  );
}

// Agency starts no job by itself (docs/role-agents.md, 「Which agent a run takes」): a launch onto an agent that
// carries a job, or any other run, is refused at once naming what it carries, with nothing written and nothing
// left waiting to start it later; once the agent is free, or the job on it under review, the launch goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_onto_an_agent_that_carries_a_run_is_refused_and_nothing_waits_to_start_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  repository(scratch.db(), "helper", &home.path().join("helper").to_string_lossy(), &[]).await;
  crate::support::rows::harness(scratch.db()).await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;

  // Another job stands on the agent in its work send.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt", "item_agent")
         VALUES (900, 80, 0, 'harness', 0, 'elsewhere', 'running', 0, 'work', $1)"#,
      vec![AGENT.into()],
    )
    .await;

  let assignment = assigned(port, token, 81).await;
  // The server seeds its own seats as it starts, which the launch takes as its account's.
  crate::support::rows::harness(scratch.db()).await;
  let launch = || run_job(port, token, assignment, 81, item());
  let (status, refused) = launch().await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("agent-busy")), "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("job 900 of Job#80"), "{refused}");

  let nothing_started = async || {
    assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "jobs" WHERE "item_id" = 81"#, vec![]).await, 0);
    assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "role_slot_requests""#, vec![]).await, 0);
    assert_eq!(get(port, token, &format!("/assignments/{assignment}")).await.1["state"], "held");
  };

  nothing_started().await;

  // Its review parked, that job answers for the agent no longer; a run let in on the agent refuses the launch as
  // well.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_parked" = true WHERE "id" = 900"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat", "title")
         VALUES ('busy', 'busy', 'owner:x', 'cowork', 'worker', '/elsewhere/', 'p', 'm', '', 1, 'active', 0,
           'foreground', $1, 'a co-work branch')"#,
      vec![AGENT.into()],
    )
    .await;

  let (status, refused) = launch().await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("agent-busy")), "{refused}");
  assert!(
    refused["error"].as_str().unwrap().contains("a cowork run, a co-work branch"),
    "{refused}"
  );
  scratch.run(r#"DELETE FROM "role_slot_requests""#, vec![]).await;
  nothing_started().await;

  // The agent free, two launches onto it at once: one goes and the other is refused.
  std::fs::create_dir_all(home.path().join("helper-two")).unwrap();
  repository(scratch.db(), "helper-two", &home.path().join("helper-two").to_string_lossy(), &[]).await;

  let (status, other) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 82, "holderName": "harness", "assigneeName": "helper-two", "item": item() }),
  )
  .await;

  assert_eq!(status, 201, "{other}");

  let other = other["id"].as_i64().unwrap();
  let (first, second) = tokio::join!(launch(), run_job(port, token, other, 82, item()));
  let mut statuses = [first.0, second.0];

  statuses.sort_unstable();
  assert_eq!(statuses, [201, 409], "{} {}", first.1, second.1);

  // The job that went has its commit merged: its agent is free, and the next launch onto it goes through
  // (docs/role-agents.md, 「When an agent is busy」).
  scratch.run(r#"UPDATE "jobs" SET "close_merged" = true"#, vec![]).await;
  std::fs::create_dir_all(home.path().join("helper-three")).unwrap();
  repository(scratch.db(), "helper-three", &home.path().join("helper-three").to_string_lossy(), &[]).await;

  let (status, third) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 83, "holderName": "harness", "assigneeName": "helper-three", "item": item() }),
  )
  .await;

  assert_eq!(status, 201, "{third}");

  let (status, launched) = run_job(port, token, third["id"].as_i64().unwrap(), 83, item()).await;

  assert_eq!(status, 201, "{launched}");
}

// A checkout of a repository of its own, and an assignment held on it for the item.
async fn assigned_in(
  port: u16,
  token: &str,
  home: &std::path::Path,
  db: &sea_orm::DatabaseConnection,
  item_id: i64,
) -> i64 {
  let name = format!("helper-{item_id}");

  std::fs::create_dir_all(home.join(&name)).unwrap();
  repository(db, &name, &home.join(&name).to_string_lossy(), &[]).await;

  let (status, assignment) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": item_id, "holderName": "harness", "assigneeName": name, "item": item() }),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");
  assignment["id"].as_i64().unwrap()
}

fn item_labelled(labels: Value) -> Value {
  json!({ "title": "A harmless item", "goal": "Answer that nothing is to be done.", "labels": labels })
}

// An item naming a model and a role takes, at its launch, the first free agent of that role on that model, two
// launches at once taking two different agents; with every such agent busy it is refused and nothing waits to
// start it, an agent whose jobs all rest counting as free; an `agent` label stands over
// the model; and a model no agent of the role runs is refused with the role's agents (docs/repositories.md, 「An
// agent an item names」).
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_naming_a_model_takes_a_free_agent_of_its_role_on_that_model() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;
  crate::support::rows::seats(
    scratch.db(),
    "scout",
    &[
      ("claude-code", "claude-opus-5"),
      ("claude-code", "claude-opus-5"),
      ("claude-code", "claude-sonnet-5"),
    ],
  )
  .await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let db = scratch.db();
  let on_model = |model: &str| item_labelled(json!({ "model": model, "role": "scout" }));
  let jobs_of = async |item: i64| {
    scratch
      .count(r#"SELECT COUNT(*) FROM "jobs" WHERE "item_id" = $1"#, vec![item.into()])
      .await
  };

  // A model no agent of the role runs: refused, naming the role's agents and their roads, nothing written.
  let lacking = assigned_in(port, token, home.path(), db, 70).await;
  let (status, refused) = run_job(port, token, lacking, 70, on_model("gpt-5.6-sol")).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (422, Some("no-candidate")), "{refused}");
  assert!(why.contains("model=gpt-5.6-sol") && why.contains("the scout role"), "{why}");
  assert!(why.contains("- scout-03: claude-code/claude-sonnet-5"), "{why}");
  assert_eq!(jobs_of(70).await, 0);
  assert_eq!(get(port, token, &format!("/assignments/{lacking}")).await.1["state"], "held");

  // A project's item on a model only global seats run is refused naming them as another place's, never as a
  // model no agent runs.
  let mut elsewhere = on_model("claude-opus-5");
  elsewhere["queueName"] = json!("project-3");
  let (status, refused) = run_job(port, token, lacking, 70, elsewhere).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (422, Some("no-candidate")), "{refused}");
  assert!(
    why.contains(
      "- scout-01: claude-code/claude-opus-5, of the place todo, which takes no run of project-3"
    ),
    "{why}"
  );
  assert_eq!(jobs_of(70).await, 0);

  // Two launches at once on a model two agents run, no Claude login open so each job waits on its agent: each
  // takes one.
  let (first, second) = (
    assigned_in(port, token, home.path(), db, 71).await,
    assigned_in(port, token, home.path(), db, 72).await,
  );
  let (one, two) = tokio::join!(
    run_job(port, token, first, 71, on_model("claude-opus-5")),
    run_job(port, token, second, 72, on_model("claude-opus-5")),
  );

  assert_eq!((one.0, two.0), (201, 201), "{} {}", one.1, two.1);

  let mut taken = [one.1["agentName"].clone(), two.1["agentName"].clone()];

  taken.sort_by_key(|name| name.to_string());
  assert_eq!(taken, [json!("scout-01"), json!("scout-02")]);

  // Every agent on the model busy, in its provider's spelling too: refused naming each, nothing waits.
  let third = assigned_in(port, token, home.path(), db, 73).await;
  let (status, refused) = run_job(port, token, third, 73, on_model("claude-code/claude-opus-5")).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (409, Some("agent-busy")), "{refused}");
  assert!(
    why.contains("scout-01, which carries job") && why.contains("scout-02, which carries job"),
    "{why}"
  );
  assert_eq!(jobs_of(73).await, 0);
  assert_eq!(get(port, token, &format!("/assignments/{third}")).await.1["state"], "held");

  // An agent label stands over the model: the agent it names is taken though no agent on the model is free.
  let named = item_labelled(json!({ "agent": "scout-03", "model": "claude-opus-5", "role": "scout" }));
  let (status, launched) = run_job(port, token, third, 73, named).await;

  assert_eq!((status, launched["agentName"].as_str()), (201, Some("scout-03")), "{launched}");

  // An agent whose every job has its commit merged is free for the model's next item.
  scratch
    .run(r#"UPDATE "jobs" SET "close_merged" = true WHERE "item_agent" = 'scout-02'"#, vec![])
    .await;

  let fourth = assigned_in(port, token, home.path(), db, 74).await;
  let (status, launched) = run_job(port, token, fourth, 74, on_model("claude-opus-5")).await;

  assert_eq!((status, launched["agentName"].as_str()), (201, Some("scout-02")), "{launched}");

  // A free agent on the model filed under an account the launch's own account may not take: refused naming that
  // agent and why, never as a model no agent runs; once the agent is filed under the launch's account, its seat is
  // that account's own and the launch takes it.
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "owner_account")
         VALUES ('scout-09', 'scout', 'registered', 'example-q38fn', 7)"#,
      vec![],
    )
    .await;
  crate::support::rows::settled(db).await;

  let fifth = assigned_in(port, token, home.path(), db, 75).await;
  let (status, refused) = run_job(port, token, fifth, 75, on_model("example-q38fn")).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (422, Some("no-candidate")), "{refused}");
  assert!(
    why
      .contains("- scout-09: registered/example-q38fn, filed under account 7, which a launch of account 1")
      && !why.contains("no agent of that role that is switched on runs that model"),
    "{why}"
  );

  // Naming that agent widens no seat: the launch is refused on the same judgement, naming whose seat it is.
  let named = item_labelled(json!({ "agent": "scout-09", "role": "scout" }));
  let (status, refused) = run_job(port, token, fifth, 75, named).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (422, Some("seat-refused")), "{refused}");
  assert!(why.contains("agent=scout-09") && why.contains("filed under account 7"), "{why}");

  scratch
    .run(r#"UPDATE "role_agents" SET "owner_account" = 1 WHERE "name" = 'scout-09'"#, vec![])
    .await;

  let (status, launched) = run_job(port, token, fifth, 75, on_model("example-q38fn")).await;

  assert_eq!((status, launched["agentName"].as_str()), (201, Some("scout-09")), "{launched}");

  // An agent is named by its label too, case aside, among the seats the launch may take; a label two of those
  // seats read alike names neither.
  scratch
    .run(r#"UPDATE "role_agents" SET "label" = 'Night Shift' WHERE "name" = 'scout-02'"#, vec![])
    .await;
  // Every job so far has its commit merged, so each agent is free for the launches below.
  scratch.run(r#"UPDATE "jobs" SET "close_merged" = true"#, vec![]).await;
  crate::support::rows::settled(db).await;

  let sixth = assigned_in(port, token, home.path(), db, 76).await;
  let (status, launched) =
    run_job(port, token, sixth, 76, item_labelled(json!({ "agent": "night shift" }))).await;

  assert_eq!((status, launched["agentName"].as_str()), (201, Some("scout-02")), "{launched}");

  scratch
    .run(
      r#"UPDATE "role_agents" SET "label" = 'Twin' WHERE "name" IN ('scout-01', 'scout-09')"#,
      vec![],
    )
    .await;
  crate::support::rows::settled(db).await;

  let seventh = assigned_in(port, token, home.path(), db, 77).await;
  let (status, refused) =
    run_job(port, token, seventh, 77, item_labelled(json!({ "agent": "Twin" }))).await;
  let why = refused["error"].as_str().unwrap_or_default();

  assert_eq!((status, refused["code"].as_str()), (422, Some("agent-ambiguous")), "{refused}");
  assert!(why.contains("scout-01") && why.contains("scout-09"), "{why}");
}

// The queue's own take names the seat it launches on as the job's holder: that launch acts for the seat's owner, the
// account the take offered the seat to an item of, and takes the seat rather than being refused as a launch of no
// account (docs/role-agents.md, 「Which agent a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_held_by_a_seat_acts_for_the_seat_s_owner_and_takes_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let db = scratch.db();

  // The seats are a person's, the item's checkout their repository's, and no supervisor holds the launch.
  crate::support::grounds::own_seeded(db).await;
  crate::support::rows::taking_work(db).await;
  std::fs::create_dir_all(home.path().join("helper-95")).unwrap();
  repository(
    db,
    "helper-95",
    &home.path().join("helper-95").to_string_lossy(),
    &[("owner_account", crate::support::rows::OWNER.into())],
  )
  .await;

  let (status, assignment) = post(
    port,
    token,
    "/assignments",
    json!({ "itemId": 95, "holderName": AGENT, "assigneeName": "helper-95", "item": item() }),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, launched) = post(
    port,
    token,
    "/jobs",
    json!({
      "assignmentId": assignment["id"].as_i64().unwrap(),
      "itemId": 95,
      "leaseId": 1,
      "holderName": AGENT,
      "item": item(),
    }),
  )
  .await;

  assert_eq!(status, 201, "the launch takes its holder's own seat: {launched}");
  assert_eq!(launched["agentName"], AGENT, "{launched}");
}

// The queue's standing, the idle agent's notice and the launch read an agent's room by one rule from the same
// rows (docs/role-agents.md, 「When an agent is busy」): with no job on it, and with its only job on another
// checkout standing resting, all three find it free and the launch goes; with a job at work on
// another checkout it carries the one run an agent carries at once, and all three find it busy, the refusal
// naming the rule and its limit.
#[tokio::test(flavor = "multi_thread")]
async fn the_standing_the_idle_notice_and_the_launch_judge_an_agent_s_room_alike() {
  use agency_jobs::watches::queue_idle::{Open, held, idle_agents};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;

  // The account service's relations, which judge whether the launching supervisor's person may take the seat.
  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let db = scratch.db();

  // The seats, the launching supervisor and the items are one person's.
  crate::support::grounds::own_seeded(db).await;
  crate::support::rows::supervisor(db, "harness", &[]).await;

  // One case: the item's checkout made, the agent judged by the standing and its notice, then launched there.
  let judged = async |item_id: i64| {
    let name = format!("helper-{item_id}");

    // The seat judged here is on duty: the store lays a fresh seat to rest, which is a person's switch and not
    // what a test of an agent's room means (docs/role-agents.md, 「A seat at rest」).
    crate::support::rows::taking_work(db).await;

    std::fs::create_dir_all(home.path().join(&name)).unwrap();
    repository(
      db,
      &name,
      &home.path().join(&name).to_string_lossy(),
      &[("owner_account", crate::support::rows::OWNER.into())],
    )
    .await;
    crate::support::rows::harness(db).await;

    let open = Open {
      id: item_id,
      title: format!("item {item_id}"),
      assignee: Some(name.clone()),
      agent: Some(AGENT.to_owned()),
      queue: "todo".to_owned(),
      account: Some(crate::support::rows::OWNER),
      ..Open::default()
    };
    let standing = held(db, &agency_server::peers::node::NoNodeService, vec![open]).await.unwrap();
    let agent = standing.agents.iter().find(|agent| agent.name == AGENT).unwrap();
    let free = standing.free_agent(agent);
    let offered = idle_agents(&standing)
      .iter()
      .any(|idle| idle.agent.name == AGENT && idle.items.iter().any(|item| item.id == item_id));
    let (status, assignment) = post(
      port,
      token,
      "/assignments",
      json!({ "itemId": item_id, "holderName": "harness", "assigneeName": name, "item": item() }),
    )
    .await;

    assert_eq!(status, 201, "{assignment}");

    let launched = run_job(port, token, assignment["id"].as_i64().unwrap(), item_id, item()).await;

    (free, offered, launched)
  };

  // No job on the agent.
  let (free, offered, (status, launched)) = judged(91).await;

  assert_eq!((free, offered, status), (true, true, 201), "{launched}");

  // Its only job, on another checkout, has its commit merged and counts for none.
  scratch.run(r#"UPDATE "jobs" SET "close_merged" = true"#, vec![]).await;

  let (free, offered, (status, launched)) = judged(92).await;

  assert_eq!((free, offered, status), (true, true, 201), "{launched}");

  // A job at work on another checkout, its send off the model: the agent is at its limit.
  scratch.run(r#"UPDATE "jobs" SET "close_merged" = true"#, vec![]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt", "item_agent")
         VALUES (900, 80, 0, 'harness', 0, 'elsewhere', 'running', 0, 'work', $1)"#,
      vec![AGENT.into()],
    )
    .await;

  let (free, offered, (status, refused)) = judged(93).await;

  assert_eq!((free, offered, status), (false, false, 409), "{refused}");
  assert_eq!(refused["code"], "agent-busy", "{refused}");

  let sentence = refused["error"].as_str().unwrap();

  assert!(sentence.contains("which carries job 900 of Job#80"), "{sentence}");
  assert!(sentence.contains("an agent carries at most 1 run at work at a time"), "{sentence}");
}

// A launch keeps the supervisor that ordered its item on the job's row, beside the holder that launched it: the
// ordered take launches on its own seat, and the seat ordered nothing. An item naming no orderer leaves the job
// naming none, which stands as its holder (docs/agent-control.md, 「Words for a running job」).
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_keeps_the_supervisor_that_ordered_the_item_on_its_job() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";

  std::fs::create_dir_all(&data).unwrap();
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;
  crate::support::rows::seats(
    scratch.db(),
    "scout",
    &[("claude-code", "claude-sonnet-5"), ("claude-code", "claude-sonnet-5")],
  )
  .await;

  crate::support::grounds::standalone(&data);
  let server = standing::stand_server(home.path(), &data, &scratch.address(), token);
  let port = server.port;
  let db = scratch.db();
  let orderer_of = move |id: i64| async move {
    store::one(db, r#"SELECT "ordered_by" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .unwrap()
      .map(|row| row.try_get::<Option<String>>("", "ordered_by").ok().flatten())
  };

  let held = assigned_in(port, token, home.path(), db, 90).await;
  let (status, job) = run_job(
    port,
    token,
    held,
    90,
    item_labelled(json!({ "model": "claude-sonnet-5", "role": "scout", "ordered-by": "orderer-sup" })),
  )
  .await;

  assert_eq!(status, 201, "{job}");
  assert_eq!(job["holderName"], json!("harness"), "the launcher stands as the holder");
  assert_eq!(
    orderer_of(job["id"].as_i64().unwrap()).await,
    Some(Some("orderer-sup".to_owned())),
    "the item's orderer is kept beside it"
  );

  let plain = assigned_in(port, token, home.path(), db, 91).await;
  let (status, job) = run_job(
    port,
    token,
    plain,
    91,
    item_labelled(json!({ "model": "claude-sonnet-5", "role": "scout" })),
  )
  .await;

  assert_eq!(status, 201, "{job}");
  assert_eq!(orderer_of(job["id"].as_i64().unwrap()).await, Some(None), "the item named no orderer");

  drop(server);
}
