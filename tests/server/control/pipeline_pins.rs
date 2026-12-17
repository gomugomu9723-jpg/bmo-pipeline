//! The pipeline a launch runs (docs/api.md, 「Pipelines」): the one the item's `pipeline` label names, else the
//! default, kept by name and version on the job so an edit made while it runs never reaches it.

use std::sync::Arc;

use agency_jobs::job_review::pipeline_kept;
use agency_jobs::pipeline_graph::Progress;
use agency_jobs::pipeline_store::{current, install_default, save};
use agency_server::control::{Front, router};
use policy::job_review::{JOB_REVIEW, Pipeline};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::node_stages::ground_with_seats;
use crate::support::rows::{holders, repository};
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";
const SCOUT: &str = "investigation";
const HOLDER: &str = "pins-holder";
const ITEM: i64 = 61;

fn worded(pipeline: &Pipeline, words: &str) -> Pipeline {
  let mut pipeline = pipeline.clone();

  pipeline
    .node
    .iter_mut()
    .filter(|node| node.key == SCOUT)
    .for_each(|node| node.instruction = words.to_owned());
  pipeline
}

// The most the verification's fail edge back to the implementation may be taken, as the graph a job reads has it.
fn most_back(pipeline: &Pipeline) -> Option<i64> {
  pipeline
    .edge
    .iter()
    .find(|edge| edge.from == "verification" && edge.to == "implementation")
    .and_then(|edge| edge.max)
}

fn kept_of(pinned: &Progress) -> Arc<Pipeline> {
  pipeline_kept(Some(serde_json::to_string(pinned).unwrap())).unwrap()
}

// A launch of item `ITEM` carrying `labels` on `ground`: the answer's status and body, and the `review_nodes` its
// job kept.
async fn launched(
  scratch: &Scratch,
  home: &std::path::Path,
  (ground, peers): (Arc<agency_server::places::Ground>, crate::support::peers::Peers),
  labels: Value,
) -> (u16, Value, Option<String>) {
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
  holders(scratch.db(), &[HOLDER]).await;

  let item = json!({ "title": "item 61", "goal": "Carry on.", "labels": labels });
  let (status, assignment) = call(
    "/assignments",
    json!({ "itemId": ITEM, "holderName": HOLDER, "assigneeName": "helper", "item": item }),
  )
  .await;

  assert_eq!(status, 201, "{assignment}");

  let (status, job) = call(
    "/jobs",
    json!({
      "assignmentId": assignment["id"], "itemId": ITEM, "leaseId": 1, "holderName": HOLDER, "item": item,
    }),
  )
  .await;
  let Some(id) = job["id"].as_i64() else {
    return (status, job, None);
  };
  let row =
    store::one(scratch.db(), r#"SELECT "review_nodes" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .unwrap()
      .unwrap();

  // The launch ends the job itself where no session can carry it; it is waited out, so nothing of it still holds
  // the store when the test's database is dropped.
  for _ in 0..100 {
    let ended = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "state" IN ('stopped', 'ended')"#;

    if scratch.count(ended, vec![id.into()]).await == 1 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
  }

  (status, job, row.try_get::<Option<String>>("", "review_nodes").unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_launched_on_a_labelled_pipeline_runs_the_version_it_began_on_through_an_edit() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;
  let db = scratch.db();
  let mut one = worded(&JOB_REVIEW.pipeline, "Version one reads the code and says what it finds.");

  one.name = "Labelled flow".to_owned();
  install_default(db).await.unwrap();
  save(db, &one.name, one.node.clone(), one.edge.clone(), "tester").await.unwrap();

  let (status, job, nodes) =
    launched(&scratch, home.path(), grounded, json!({ "pipeline": one.name })).await;

  assert_eq!(status, 201, "{job}");

  let pinned: Progress =
    serde_json::from_str(&nodes.expect("the job keeps the pipeline it began on")).unwrap();

  assert_eq!((pinned.pipeline.as_str(), pinned.version), ("Labelled flow", 1));
  assert!(pinned.nodes.is_empty(), "no node stands before the job's first send");

  let kept = kept_of(&pinned);

  assert_eq!(kept.find(SCOUT).unwrap().instruction, one.find(SCOUT).unwrap().instruction);
  assert_eq!(most_back(&kept), Some(9));

  let mut two = worded(&one, "Version two reads only the tests.");

  two
    .edge
    .iter_mut()
    .filter(|edge| edge.from == "verification" && edge.to == "implementation")
    .for_each(|edge| edge.max = Some(2));

  let version = save(db, &two.name, two.node.clone(), two.edge.clone(), "tester").await.unwrap();

  assert_eq!(version, 2);

  let after = kept_of(&pinned);

  assert_eq!(after.version, 1, "the job's graph stays the version it began on");
  assert_eq!(after.find(SCOUT).unwrap().instruction, one.find(SCOUT).unwrap().instruction);
  assert_eq!(most_back(&after), Some(9), "an edge of the edit never reaches the job");

  let latest = current(db, &two.name).await.unwrap().unwrap();

  assert_eq!((latest.version, most_back(&latest)), (2, Some(2)));
  assert_eq!(latest.find(SCOUT).unwrap().instruction, two.find(SCOUT).unwrap().instruction);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_launched_with_no_label_runs_the_default_pipeline_at_its_first_version() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;

  install_default(scratch.db()).await.unwrap();

  let (status, job, nodes) = launched(&scratch, home.path(), grounded, json!({})).await;

  assert_eq!(status, 201, "{job}");

  let pinned: Progress =
    serde_json::from_str(&nodes.expect("the job keeps the pipeline it began on")).unwrap();

  assert_eq!((pinned.pipeline.as_str(), pinned.version), (JOB_REVIEW.pipeline.name.as_str(), 1));
  assert_eq!(
    serde_json::to_value(kept_of(&pinned).as_ref()).unwrap(),
    serde_json::to_value(agency_jobs::pipeline_graph::default().as_ref()).unwrap(),
    "the default pipeline's reviews stand aside, so the job runs its three nodes as before"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_naming_a_pipeline_nobody_defined_is_refused_and_no_other_runs_in_its_place() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let grounded = ground_with_seats(&scratch, home.path()).await;

  install_default(scratch.db()).await.unwrap();

  let (status, refused, nodes) =
    launched(&scratch, home.path(), grounded, json!({ "pipeline": "No such flow" })).await;

  assert_eq!(status, 409, "{refused}");
  assert_eq!(refused["code"], "no-pipeline", "{refused}");
  assert!(refused["error"].as_str().unwrap().contains("No such flow"), "{refused}");
  assert_eq!(nodes, None);
  assert_eq!(scratch.count(r#"SELECT COUNT(*) FROM "jobs""#, vec![]).await, 0);
}
