//! A running job's stage moved to another seat (docs/api.md, 「assignments and jobs」): the supervisor's move
//! whoever or whatever its send was answering, judged as a launch judges a seat, kept on the job's own record of
//! its stages' seats and written to the item's labels through the job's lease.

use std::sync::Arc;

use agency_server::control::{Front, router};
use agency_server::door::execution::cancelled;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::queue::stops::job_move_reason;
use agency_server::run_pickup::{InFlight, keep};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::grounds::seeded_with;
use crate::support::peers::{Peers, stand};
use crate::support::rows::{repository, seats_of_no_owner, stage_roles};
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";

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

async fn job_move(port: u16, body: Value) -> (u16, Value) {
  call(port, reqwest::Method::POST, "/job-moves", Some(body)).await
}

fn code(answer: &Value) -> Option<&str> {
  answer["code"].as_str()
}

// The seats the launch kept: the implementation stage on the first coder agent, the others naming nothing.
fn seats() -> Value {
  json!({
    "place": "todo",
    "account": null,
    "stages": {
      "investigation": { "agent": null, "model": null, "role": "scout" },
      "implementation": { "agent": "coder-01", "model": null, "role": "coder" },
      "verification": { "agent": null, "model": null, "role": "verifier" }
    }
  })
}

async fn kept(scratch: &Scratch, job: i64) -> Value {
  let row =
    store::one(scratch.db(), r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
      .await
      .unwrap()
      .unwrap();

  serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap()
}

// A running job at `stage` of a plan of three, on a checkout of its own, its seats as `seats` keeps them.
async fn running(scratch: &Scratch, job: i64, item: i64, lease: i64, stage: Option<i64>) {
  let now = now_ms();
  let worker = format!("worker-{job}");

  repository(scratch.db(), &worker, &format!("/checkouts/{worker}"), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', $3, 'running', $4, $4)"#,
      vec![job.into(), item.into(), worker.clone().into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "role", "item_agent", "review_stage", "review_stages", "stage_seats")
         VALUES ($1, $2, $3, 'harness', $1, $4, 'running', $5, 'work', 'coder', 'coder-01', $6, $7, $8)"#,
      vec![
        job.into(),
        item.into(),
        lease.into(),
        worker.into(),
        now.into(),
        stage.into(),
        json!(["plan one", "plan two", "plan three"]).to_string().into(),
        seats().to_string().into(),
      ],
    )
    .await;
}

// An item as the job service reads it whole, which the merge of labels answers.
fn held_item(id: i64, labels: Value) -> Value {
  json!({
    "id": id, "title": "item", "brief": "", "state": "leased", "queueName": "todo", "position": 0,
    "priority": 0, "assigneeName": null, "requesterName": null, "scope": null, "labels": labels,
    "approvals": [], "mergedInto": null, "raisedBy": null, "leaseId": 9, "createdAt": 0, "changedAt": 0,
    "endedAt": null
  })
}

async fn stood() -> (Scratch, Peers, u16) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (peers, vars) = stand().await;
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  stage_roles(scratch.db()).await;
  seats_of_no_owner(scratch.db(), "coder", &[("deepseek", "deepseek-flash"), ("deepseek", "deepseek-pro")])
    .await;
  seats_of_no_owner(scratch.db(), "scout", &[("deepseek", "deepseek-flash")]).await;
  seats_of_no_owner(scratch.db(), "verifier", &[("deepseek", "deepseek-flash")]).await;

  let port = front(ground).await;

  // Kept for the test's life: the home holds the ground's machine.
  std::mem::forget(home);

  (scratch, peers, port)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_needs_no_send_of_its_own_and_names_one_job_and_one_seat() {
  let (scratch, peers, port) = stood().await;
  let agent = "moving-chat-agent";
  let ask = |extra: Value| {
    let mut body = json!({ "agentName": agent, "itemId": 41, "agent": "coder-02" });

    body.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
    body
  };

  running(&scratch, 7, 41, 9, Some(2)).await;
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(41, held_item(41, json!({ "agent-implementation": "coder-01" })));
    held.leases.insert(9);
  }

  // The supervisor carries no send at all: the stage under way is moved as its own word, and the seat is kept.
  let (status, moved) = job_move(port, ask(json!({}))).await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!(
    kept(&scratch, 7).await["stages"]["implementation"],
    json!({ "agent": "coder-02", "model": null, "role": "coder" }),
    "{moved}"
  );

  // Another supervisor moves a stage still to come, its send answering a room's messages rather than its owner's
  // word: the move is made just the same.
  let (status, moved) = job_move(
    port,
    json!({
      "agentName": "second-moving-supervisor", "jobId": 7, "stage": "verification",
      "model": "deepseek-flash",
    }),
  )
  .await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!(
    kept(&scratch, 7).await["stages"]["verification"],
    json!({ "agent": null, "model": "deepseek-flash", "role": "verifier" }),
    "{moved}"
  );

  for (why, body) in [
    ("an agent and a model", ask(json!({ "model": "deepseek-pro" }))),
    ("neither", json!({ "agentName": agent, "itemId": 41 })),
    ("auto", ask(json!({ "agent": "auto" }))),
    ("a job and an item", ask(json!({ "jobId": 7 }))),
    ("neither job nor item", json!({ "agentName": agent, "agent": "coder-02" })),
    ("a stage the plan lacks", ask(json!({ "stage": "polishing" }))),
  ] {
    let (status, refused) = job_move(port, body).await;

    assert_eq!((status, code(&refused)), (400, Some("bad-request")), "{why}: {refused}");
  }

  let (status, refused) = job_move(port, ask(json!({ "itemId": 99 }))).await;

  assert_eq!((status, code(&refused)), (404, Some("no-job")), "{refused}");
  assert_eq!(
    kept(&scratch, 7).await,
    json!({
      "place": "todo", "account": null,
      "stages": {
        "investigation": { "agent": null, "model": null, "role": "scout" },
        "implementation": { "agent": "coder-02", "model": null, "role": "coder" },
        "verification": { "agent": null, "model": "deepseek-flash", "role": "verifier" }
      }
    }),
    "a refused move changes nothing of the seats the two moves made"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seat_is_judged_as_a_launch_judges_it_and_a_passed_stage_is_not_moved() {
  let (scratch, _peers, port) = stood().await;
  let agent = "judging-chat-agent";
  let ask = |extra: Value| {
    let mut body = json!({ "agentName": agent, "jobId": 7 });

    body.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
    body
  };

  running(&scratch, 7, 41, 0, Some(2)).await;

  for (why, body, status, expected) in [
    ("an agent of another role", ask(json!({ "agent": "scout-01" })), 422, "wrong-role"),
    ("an agent nobody registers", ask(json!({ "agent": "nobody-01" })), 422, "unknown-agent"),
    (
      "a model no agent of the role runs",
      ask(json!({ "model": "no-such-model" })),
      422,
      "no-candidate",
    ),
    (
      "a passed stage",
      ask(json!({ "stage": "investigation", "agent": "scout-01" })),
      409,
      "stage-passed",
    ),
  ] {
    let (got, refused) = job_move(port, body).await;

    assert_eq!((got, code(&refused)), (status, Some(expected)), "{why}: {refused}");
  }

  assert_eq!(kept(&scratch, 7).await, seats(), "a refused move changes nothing");

  scratch.run(r#"UPDATE "jobs" SET "review_stage" = NULL WHERE "id" = 7"#, vec![]).await;

  let (status, refused) = job_move(port, ask(json!({ "agent": "coder-02" }))).await;

  assert_eq!(
    (status, code(&refused)),
    (409, Some("stage-passed")),
    "a job at its final report: {refused}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_rewrites_the_stage_s_seat_and_the_item_s_labels_through_the_lease() {
  let (scratch, peers, port) = stood().await;
  let agent = "writing-chat-agent";

  running(&scratch, 7, 41, 9, Some(2)).await;
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(41, held_item(41, json!({ "agent-implementation": "coder-01" })));
    held.leases.insert(9);
  }

  // The stage under way, by the default, onto another agent of its role.
  let (status, moved) =
    job_move(port, json!({ "agentName": agent, "itemId": 41, "agent": "coder-02" })).await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!(
    moved,
    json!({
      "jobId": 7, "itemId": 41, "stage": "implementation", "role": "coder", "agent": "coder-02",
      "model": null, "previousAgent": "coder-01", "previousModel": null, "underWay": true
    })
  );
  assert_eq!(
    kept(&scratch, 7).await["stages"]["implementation"],
    json!({ "agent": "coder-02", "model": null, "role": "coder" })
  );
  assert_eq!(
    kept(&scratch, 7).await["stages"]["investigation"]["role"],
    "scout",
    "no other stage changes"
  );

  {
    let held = peers.lock().unwrap();
    let heard: Vec<(String, String)> =
      held.calls.iter().map(|call| (call.method.to_string(), call.path.clone())).collect();

    assert_eq!(
      heard,
      [("PATCH", "/leases/9"), ("PATCH", "/items"), ("PATCH", "/leases/9")]
        .map(|(method, path)| (method.to_owned(), path.to_owned())),
      "the lease lets the labels go, the labels are written, and the lease holds them again"
    );

    let loosened = held.calls[0].body["frozen"]["labels"].as_array().unwrap().clone();
    let tightened = held.calls[2].body["frozen"]["labels"].as_array().unwrap().clone();

    assert!(
      !loosened.contains(&json!("agent-implementation"))
        && !loosened.contains(&json!("model-implementation"))
    );
    assert!(loosened.contains(&json!("agent-verification")) && loosened.contains(&json!("agent")));
    assert!(
      tightened.contains(&json!("agent-implementation"))
        && tightened.contains(&json!("model-implementation"))
    );
    assert_eq!(held.calls[1].body["ids"], json!([41]));
    assert_eq!(
      held.calls[1].body["labels"],
      json!({ "agent-implementation": "coder-02", "model-implementation": null })
    );
    assert_eq!(held.items[&41]["labels"], json!({ "agent-implementation": "coder-02" }));
  }

  // A stage still to come, onto a model: the agent it named goes, the model comes.
  let (status, moved) = job_move(
    port,
    json!({ "agentName": agent, "jobId": 7, "stage": "verification", "model": "deepseek-flash" }),
  )
  .await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!(
    (&moved["agent"], &moved["model"], &moved["underWay"]),
    (&Value::Null, &json!("deepseek-flash"), &json!(false))
  );
  assert_eq!(
    kept(&scratch, 7).await["stages"]["verification"],
    json!({ "agent": null, "model": "deepseek-flash", "role": "verifier" })
  );
  assert_eq!(
    peers.lock().unwrap().items[&41]["labels"],
    json!({ "agent-implementation": "coder-02", "model-verification": "deepseek-flash" })
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_the_job_service_refuses_leaves_the_job_as_it_stood() {
  let (scratch, peers, port) = stood().await;
  let agent = "refused-chat-agent";

  running(&scratch, 7, 41, 9, Some(2)).await;
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(41, held_item(41, json!({})));
    held.leases.insert(9);
    held.failing.insert("/items".to_owned());
  }

  let (status, refused) =
    job_move(port, json!({ "agentName": agent, "jobId": 7, "agent": "coder-02" })).await;

  assert_eq!((status, code(&refused)), (502, Some("upstream-failed")), "{refused}");
  assert_eq!(kept(&scratch, 7).await, seats());
}

// A send of job 7 kept in flight under the run `job-7`, as a program carrying it across agency's restart is.
async fn carried_by_a_program(scratch: &Scratch) {
  scratch.run(r#"UPDATE "jobs" SET "run_name" = 'job-7' WHERE "id" = 7"#, vec![]).await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-7@worker".into(),
      run: "job-7".into(),
      key: None,
      agent: "worker-7".into(),
      chat_id: None,
      ledger: None,
      job: Some(7),
      seat: None,
      started_at: now_ms() - 1_000,
    },
  )
  .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_of_the_stage_under_way_asks_the_send_carrying_it_to_end_and_no_other_move_does() {
  let (scratch, peers, port) = stood().await;
  let agent = "send-moving-chat-agent";

  running(&scratch, 7, 41, 9, Some(2)).await;
  {
    let mut held = peers.lock().unwrap();

    held.items.insert(41, held_item(41, json!({ "agent-implementation": "coder-01" })));
    held.leases.insert(9);
  }

  // No send carries the job: the seat is written and nothing is asked to end.
  let (status, moved) =
    job_move(port, json!({ "agentName": agent, "jobId": 7, "agent": "coder-02" })).await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!((&moved["underWay"], &moved["runningWork"]), (&json!(true), &Value::Null));
  assert_eq!(job_move_reason(scratch.db(), 7).await.unwrap(), None);
  assert!(!cancelled(scratch.db(), &["job-7"]).await.unwrap());

  carried_by_a_program(&scratch).await;

  // A stage still to come, a send at work on another: that send goes on.
  let (status, moved) = job_move(
    port,
    json!({ "agentName": agent, "jobId": 7, "stage": "verification", "model": "deepseek-flash" }),
  )
  .await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!((&moved["underWay"], &moved["runningWork"]), (&json!(false), &Value::Null));
  assert_eq!(job_move_reason(scratch.db(), 7).await.unwrap(), None);
  assert!(!cancelled(scratch.db(), &["job-7"]).await.unwrap());

  // The stage under way: its send is asked to end, marked moved and its run cancelled, the call not waiting on it.
  let (status, moved) =
    job_move(port, json!({ "agentName": agent, "jobId": 7, "agent": "coder-01" })).await;

  assert_eq!(status, 200, "{moved}");
  assert_eq!((&moved["underWay"], &moved["runningWork"]), (&json!(true), &json!("graceful-resume")));
  assert!(
    job_move_reason(scratch.db(), 7)
      .await
      .unwrap()
      .is_some_and(|why| why.contains("coder-01")),
    "the move mark says where the stage goes"
  );
  assert!(cancelled(scratch.db(), &["job-7"]).await.unwrap(), "the send's run is cancelled");

  let row = store::one(scratch.db(), r#"SELECT "state" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "running", "a move ends no job");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_kept_stage_seats_cannot_be_read_is_refused_naming_the_column() {
  let (scratch, _peers, port) = stood().await;
  let agent = "unreadable-chat-agent";

  running(&scratch, 7, 41, 0, Some(2)).await;
  scratch
    .run(r#"UPDATE "jobs" SET "stage_seats" = 'not json' WHERE "id" = 7"#, vec![])
    .await;

  let (status, refused) =
    job_move(port, json!({ "agentName": agent, "jobId": 7, "agent": "coder-02" })).await;

  assert_eq!((status, code(&refused)), (409, Some("no-seats")), "{refused}");
  assert!(
    refused["error"]
      .as_str()
      .is_some_and(|why| why.contains("job 7") && why.contains("stage_seats")),
    "{refused}"
  );
}
