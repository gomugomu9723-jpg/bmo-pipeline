//! The agent a pipeline's node names (docs/job-review.md, 「Stages」): a launch's stage and a stage of a graph
//! installed after it take the seat the node references or the seat given of the declaration it holds, and an
//! item's own labels stand over the node's agent.

use std::sync::Arc;

use agency_jobs::control::work;
use agency_jobs::node_agents::declaration_name;
use agency_jobs::pipeline_graph::{Progress, stand};
use agency_server::control::{Front, router};
use agency_server::places::Ground;
use policy::job_review::{NodeAgent, Pipeline};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::job_reviews::running_at;
use crate::support::grounds::{deepseek_balance, seeded_with, standalone};
use crate::support::peers::Peers;
use crate::support::peers::stand as stand_peers;
use crate::support::rows::{OWNER, holders, repository, seats_of_no_owner, stage_roles, taking_work};
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;

const TOKEN: &str = "secret";
const CODER: &str = "implementation";
const PLAN: [&str; 3] = ["plan one", "plan two", "plan three"];

// The default graph under `name`, its implementation node naming `seat` or declaring `declare`.
fn graph(name: &str, seat: Option<&str>, declare: Option<NodeAgent>) -> Pipeline {
  let mut graph = agency_jobs::pipeline_graph::default().as_ref().clone();

  graph.name = name.to_owned();
  graph.node.iter_mut().filter(|node| node.key == CODER).for_each(|node| {
    node.seat = seat.map(str::to_owned);
    node.declare = declare.clone();
  });

  graph
}

fn declares(model: &str) -> NodeAgent {
  NodeAgent {
    prompt: "Work in small steps.".to_owned(),
    provider: "deepseek".to_owned(),
    model: model.to_owned(),
    effort: None,
  }
}

// A ground whose roles hold seats of no owner on a road that answers, with the coder's role's seat `pinned-coder`
// and the job service it names.
pub(super) async fn ground_with_seats(scratch: &Scratch, home: &std::path::Path) -> (Arc<Ground>, Peers) {
  standalone(&home.join("data"));
  let (peers, vars) = stand_peers().await;
  let ground = Arc::new(seeded_with(scratch.db(), home, &vars).await);

  deepseek_balance(&ground, 5.0).await;
  stage_roles(scratch.db()).await;

  for role in ["scout", "coder", "verifier"] {
    seats_of_no_owner(scratch.db(), role, &[("deepseek", "deepseek-flash")]).await;
  }

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "label", "provider", "model", "owner_account")
         VALUES ('pinned-coder', 'coder', 'The Pinned One', 'deepseek', 'deepseek-flash', $1)"#,
      vec![OWNER.into()],
    )
    .await;
  taking_work(scratch.db()).await;

  (ground, peers)
}

// A job of item 51 stopped in its implementation, on a graph standing under `graph`, resumed by `holder`: the
// job the launch wrote and what it kept of its seats.
async fn resumed_on(
  scratch: &Scratch,
  home: &std::path::Path,
  (ground, peers): (Arc<Ground>, Peers),
  graph: &Pipeline,
  holder: &str,
  labels: Value,
) -> (Value, Value, Value) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));
  let call = async |path: &str, body: Value| {
    let answer = reqwest::Client::new()
      .post(format!("http://127.0.0.1:{port}{path}"))
      .bearer_auth(TOKEN)
      .json(&body)
      .send()
      .await
      .unwrap();

    (answer.status().as_u16(), answer.json::<Value>().await.unwrap_or(Value::Null))
  };

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  peers.lock().unwrap().leases.insert(1);
  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.join("helper")).unwrap();
  holders(scratch.db(), &[holder]).await;

  let nodes = Progress::from_stage(graph, Some(2), PLAN.len()).unwrap();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "role", "review_stage", "review_stages", "review_nodes")
         VALUES (5, 51, 1, $1, 5, 'helper', 'stopped', 0, 'work', 'coder', 2, $2, $3)"#,
      vec![
        holder.to_owned().into(),
        json!(PLAN).to_string().into(),
        serde_json::to_string(&nodes).unwrap().into(),
      ],
    )
    .await;

  let item = json!({ "title": "item 51", "goal": "Carry on.", "labels": labels });
  let (status, assignment) = call(
    "/assignments",
    json!({ "itemId": 51, "holderName": holder, "assigneeName": "helper", "item": item }),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, resumed) = call(
    "/jobs",
    json!({
      "assignmentId": assignment["id"], "itemId": 51, "leaseId": 1, "holderName": holder, "item": item,
      "resume": true,
    }),
  )
  .await;

  assert_eq!(status, 201, "{resumed}");

  let job = resumed["id"].as_i64().unwrap();
  let row = store::one(
    scratch.db(),
    r#"SELECT "stage_taken", "stage_seats" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let read =
    |column: &str| serde_json::from_str::<Value>(&row.try_get::<String>("", column).unwrap()).unwrap();
  let (taken, seats) = (read("stage_taken"), read("stage_seats"));

  // The launch ends the job itself where no session can carry it; it is waited out, so nothing of it still holds
  // the store when the test's database is dropped.
  for _ in 0..100 {
    let ended = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "state" IN ('stopped', 'ended')"#;

    if scratch.count(ended, vec![job.into()]).await == 1 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
  }

  (resumed, taken, seats)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launched_stage_whose_node_names_an_agent_by_its_key_runs_on_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Node key test", Some("pinned-coder"), None);

  agency_jobs::pipeline_graph::install(graph.clone()).unwrap();

  let (resumed, taken, seats) =
    resumed_on(&scratch, home.path(), grounded, &graph, "node-key-holder", json!({})).await;

  assert_eq!(resumed["roleName"], "coder", "{resumed}");
  assert_eq!(taken["2"]["agent"], "pinned-coder", "{taken}");
  assert_eq!(seats["stages"][CODER]["agent"], "pinned-coder", "{seats}");
  assert!(
    seats["stages"]["verification"]["agent"].is_null(),
    "a node naming none runs as its role: {seats}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launched_stage_whose_node_names_an_agent_by_its_label_runs_on_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Node label test", Some("the pinned one"), None);

  agency_jobs::pipeline_graph::install(graph.clone()).unwrap();

  let (_resumed, taken, seats) =
    resumed_on(&scratch, home.path(), grounded, &graph, "node-label-holder", json!({})).await;

  assert_eq!(
    taken["2"]["agent"], "pinned-coder",
    "the label reads as the item's agent= label does: {taken}"
  );
  assert_eq!(seats["stages"][CODER]["agent"], "the pinned one", "{seats}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launched_stage_whose_node_declares_an_agent_runs_on_the_seat_given_of_the_declaration() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Node declare test", None, Some(declares("deepseek-flash")));
  let name = declaration_name(&graph.name, graph.find(CODER).unwrap());
  let seat = format!("{name}-u{OWNER}");

  stand(&grounded.0, graph.clone()).await.unwrap();

  let (resumed, taken, seats) =
    resumed_on(&scratch, home.path(), grounded, &graph, "node-declare-holder", json!({})).await;

  assert_eq!(resumed["roleName"], "coder", "{resumed}");
  assert_eq!(taken["2"]["agent"], seat.as_str(), "{taken}");
  assert_eq!(taken["2"]["model"], "deepseek-flash", "{taken}");
  assert_eq!(seats["stages"][CODER]["agent"], seat.as_str(), "{seats}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_s_own_label_stands_over_the_node_s_agent() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Node label over test", Some("pinned-coder"), None);

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "owner_account")
         VALUES ('other-coder', 'coder', 'deepseek', 'deepseek-flash', $1)"#,
      vec![OWNER.into()],
    )
    .await;
  taking_work(scratch.db()).await;
  agency_jobs::pipeline_graph::install(graph.clone()).unwrap();

  let labels = json!({ "agent-implementation": "other-coder" });
  let (_resumed, taken, seats) =
    resumed_on(&scratch, home.path(), grounded, &graph, "node-over-holder", labels).await;

  assert_eq!(taken["2"]["agent"], "other-coder", "{taken}");
  assert_eq!(seats["stages"][CODER]["agent"], "other-coder", "{seats}");
}

// A job whose launch kept no seat for its stage, a graph installed after it, with its row naming `graph`, at its
// implementation and asking for its send: the row once the send is carried.
async fn carried_on(
  scratch: &Scratch,
  ground: Arc<Ground>,
  graph: &Pipeline,
  job: i64,
  account: Option<i64>,
) -> Value {
  running_at(scratch, &format!("worker-{job}"), job, job + 100, &PLAN, 2).await;

  let nodes = Progress::from_stage(graph, Some(2), PLAN.len()).unwrap();
  let seats = json!({ "place": "todo", "account": account, "stages": {} });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'work', "stage_seats" = $2, "role" = 'scout', "item_agent" = NULL,
           "review_nodes" = $3 WHERE "id" = $1"#,
      vec![job.into(), seats.to_string().into(), serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;

  let sessions = StandIn::answering(&[("The stage is done.", "s-1")]);

  work::carry_review_send(
    ground,
    Some(sessions),
    job,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  )
  .await;

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_agent", "role", "item_provider", "item_model" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let text = |column: &str| row.try_get::<Option<String>>("", column).unwrap();

  json!({
    "agent": text("item_agent"), "role": text("role"), "provider": text("item_provider"),
    "model": text("item_model"),
  })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_of_a_graph_installed_after_the_launch_takes_the_agent_its_node_references() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Late key test", Some("pinned-coder"), None);

  agency_jobs::pipeline_graph::install(graph.clone()).unwrap();

  let row = carried_on(&scratch, ground, &graph, 861, Some(OWNER)).await;

  assert_eq!(row["agent"], "pinned-coder", "{row}");
  assert_eq!(
    (&row["provider"], &row["model"]),
    (&json!("deepseek"), &json!("deepseek-flash")),
    "{row}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_of_a_graph_installed_after_the_launch_takes_the_seat_given_of_its_node_s_declaration() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Late declare test", None, Some(declares("deepseek-flash")));
  let name = declaration_name(&graph.name, graph.find(CODER).unwrap());

  stand(&ground, graph.clone()).await.unwrap();

  let row = carried_on(&scratch, ground, &graph, 862, None).await;

  assert_eq!(row["agent"], format!("{name}-p"), "{row}");
  assert_eq!(row["role"], "coder", "{row}");
  assert_eq!(row["model"], "deepseek-flash", "{row}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_of_a_graph_installed_after_the_launch_whose_node_names_none_waits_for_its_supervisor() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers) = ground_with_seats(&scratch, home.path()).await;
  let graph = graph("Late none test", None, None);
  let job = 863;
  let item = 963;

  agency_jobs::pipeline_graph::install(graph.clone()).unwrap();
  running_at(&scratch, &format!("worker-{job}"), job, item, &PLAN, 2).await;

  let nodes = Progress::from_stage(&graph, Some(2), PLAN.len()).unwrap();
  let seats = json!({ "place": "todo", "account": null, "stages": {} });

  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'work', "stage_seats" = $2, "role" = 'scout', "item_agent" = NULL,
           "review_nodes" = $3 WHERE "id" = $1"#,
      vec![job.into(), seats.to_string().into(), serde_json::to_string(&nodes).unwrap().into()],
    )
    .await;

  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground.clone()).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  let sessions = StandIn::holding();
  let carried = tokio::spawn(work::carry_review_send(
    ground.clone(),
    Some(sessions.clone()),
    job,
    agency_jobs::job_review::ReviewSend {
      words: "Do this stage now.".into(),
      resume: None,
      fresh: false,
    },
  ));

  let wait_key = format!("stage_seat_wait:{job}:implementation");
  let (held, text) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
    loop {
      let held = store::one(
        scratch.db(),
        r#"SELECT "held_for", "held_kind", "held_of" FROM "jobs" WHERE "id" = $1"#,
        vec![job.into()],
      )
      .await
      .unwrap()
      .unwrap();
      let kind = held.try_get::<Option<String>>("", "held_kind").unwrap();

      if kind.as_deref() == Some("seat")
        && let Some(kept) = agency_server::queue::settings::get(scratch.db(), &wait_key).await.unwrap()
      {
        return (held, kept);
      }

      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the stage waits for its supervisor");

  assert_eq!(
    held.try_get::<Option<String>>("", "held_for").unwrap().as_deref(),
    Some("stage implementation waits for the supervisor to give it a seat")
  );
  assert_eq!(held.try_get::<Option<String>>("", "held_of").unwrap().as_deref(), Some("coder"));

  let wait: Value = serde_json::from_str(&text).unwrap();

  assert_eq!(wait["job"], json!(job), "{wait}");
  assert_eq!(wait["item"], json!(item), "{wait}");
  assert_eq!(wait["key"], "implementation", "{wait}");
  assert_eq!(wait["role"], "coder", "{wait}");
  assert_eq!(wait["model"], Value::Null, "{wait}");
  assert_eq!(wait["place"], "todo", "{wait}");
  assert_eq!(wait["account"], Value::Null, "{wait}");
  assert_eq!(wait["node"], Value::Null, "{wait}");
  assert!(wait["since"].as_i64().is_some_and(|since| since > 0), "{wait}");
  assert_eq!(wait["question"], Value::Null, "{wait}");
  assert_eq!(wait["waited_at"], Value::Null, "{wait}");

  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "owner" = $1"#,
        vec![format!("job-{job}").into()],
      )
      .await,
    0,
    "no slot is asked while the stage waits for its supervisor"
  );
  assert!(sessions.started.lock().unwrap().is_empty(), "no send goes out while the stage waits");

  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}/job-moves"))
    .bearer_auth(TOKEN)
    .json(&json!({ "agentName": "seat-giver", "jobId": job, "agent": "coder-01" }))
    .send()
    .await
    .unwrap();
  let status = answer.status().as_u16();
  let moved = answer.json::<Value>().await.unwrap();

  assert_eq!(status, 200, "{moved}");
  assert_eq!(moved["agent"], "coder-01", "{moved}");

  tokio::time::timeout(std::time::Duration::from_secs(30), async {
    loop {
      if !sessions.started.lock().unwrap().is_empty() && !sessions.sent.lock().unwrap().is_empty() {
        return;
      }

      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
  })
  .await
  .expect("the stage goes out once its supervisor names its agent");

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_agent", "stage_seats", "held_for", "held_kind" FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "item_agent").unwrap().as_deref(),
    Some("coder-01"),
    "the named agent stands on the row"
  );
  assert_eq!(row.try_get::<Option<String>>("", "held_for").unwrap(), None, "the seat hold is let go");
  assert_eq!(row.try_get::<Option<String>>("", "held_kind").unwrap(), None);
  let kept: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();
  assert_eq!(kept["stages"]["implementation"]["agent"], "coder-01", "{kept}");
  assert_eq!(
    agency_server::queue::settings::get(scratch.db(), &wait_key).await.unwrap(),
    None,
    "the wait is gone once the supervisor named the agent"
  );

  let started = sessions.started.lock().unwrap().clone();

  assert_eq!(started.len(), 1, "one send goes out");
  assert_eq!(sessions.sent.lock().unwrap().len(), 1, "the send is handed to its session");

  let asked = store::all(
    scratch.db(),
    r#"SELECT "role", "seat" FROM "role_slot_requests" WHERE "owner" = $1"#,
    vec![format!("job-{job}").into()],
  )
  .await
  .unwrap();

  assert_eq!(asked.len(), 1, "the send asks the line once, by the named agent");
  assert_eq!(asked[0].try_get::<String>("", "role").unwrap(), "coder");
  assert_eq!(asked[0].try_get::<Option<String>>("", "seat").unwrap().as_deref(), Some("coder-01"));

  carried.abort();
  let _ = carried.await;
}
