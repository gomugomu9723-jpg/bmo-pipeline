//! A background run a job's round rests on, whose own log keeps reporting failures while it goes, told to its
//! item's orderer before that run ends (docs/agent-control.md, 「A command the round rests on is held to the same
//! clock」): one instruction a command, naming the job, its worker, the command, how long it has run, which log
//! says so and when it last grew, its last lines and what the runner counted; two commands of one job told apart;
//! nothing owed for a job with no item, and every copy let go as the send ends.

use agency_jobs::job_run_failing::{tell, withdraw};
use agency_server::door::tool_clock::{Counts, FailingCommand, LogRead};
use agency_server::job_listener;
use agency_server::job_listener::Moment;
use serde_json::json;

use crate::piped::piped;
use crate::support::grounds::ground_with;
use crate::support::peers::{item, stand};
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

const GREW: i64 = 1_795_000_900_000;

fn failing(minutes: i64, task: &str) -> FailingCommand {
  FailingCommand {
    task: task.to_owned(),
    command: "bmo-testbed cargo test --workspace".to_owned(),
    minutes,
    log: LogRead {
      path: "/tmp/runs/cargo-suite.log".to_owned(),
      grew_at: GREW,
      lines: vec![
        "test result: FAILED. 122 passed; 1 failed; 0 ignored".to_owned(),
        "error: some tests failed".to_owned(),
      ],
      counts: Some(Counts {
        passed: 122,
        failed: 1,
      }),
    },
  }
}

#[tokio::test]
async fn a_run_that_keeps_failing_is_told_whole_before_it_ends_and_let_go_as_the_send_ends() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 913, "itemId": 56, "workerName": "w1", "roomId": null, "state": "running" });

  peers.lock().unwrap().items.insert(56, item(56, "leased", json!({ "scope": "-560" })));

  tell(scratch.db(), &vars, &member, &failing(9, "bcheck")).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (
      &json!("job-run-failing:56:bcheck"),
      &json!(["job-run-failing:#56"]),
      &json!(-560),
      &json!("job")
    )
  );

  let order = told[0]["said"]["order"].as_str().unwrap();

  assert_eq!(
    order,
    "Job#56 run failing: bmo-testbed cargo test --workspace, 9m, 1 failed, 122 passed, log /tmp/runs/cargo-suite.log"
  );
  assert!(!order.contains('\n'), "the notice is one line: {order}");
  assert_no_instruction(order);

  // A second command of the same job is a notice of its own, not one already owed.
  tell(scratch.db(), &vars, &member, &failing(11, "bsuite")).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "two commands are told apart: {told:?}");
  assert_eq!(told[1]["kind"], json!("job-run-failing:56:bsuite"));

  withdraw(scratch.db(), &vars, 56).await;

  let gone = peers.lock().unwrap().withdrawn();

  assert_eq!(gone.len(), 2, "both copies told are withdrawn as the send ends: {gone:?}");
}

// The failing run of a job whose send is watched: the job's row read once from the store, its command told to the
// item's orderer however often the rest finds it failing, and the notice let go as the send ends.
#[tokio::test]
async fn a_resting_job_s_watch_tells_its_failing_run_from_its_row_once() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(57, item(57, "leased", json!({ "scope": "-570" })));
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "room_id",
                             "state", "started_at", "prompt")
         VALUES (914, 57, 1, 'harness-a', 1, 'w2', NULL, 'running', $1, 'work')"#,
      vec![GREW.into()],
    )
    .await;

  let home = tempfile::tempdir().unwrap();
  let ground = piped(ground_with(scratch.db().clone(), home.path(), &vars));
  let hear = async |moment| assert_eq!(job_listener::tell(&ground, Some(914), moment).await, None);

  hear(Moment::RunFailing(failing(14, "bcheck"))).await;
  hear(Moment::RunFailing(failing(20, "bcheck"))).await;

  // The row stands by the item and the task, so a command told twice over is one row written over rather than
  // two notices the orderer reads.
  let owed = agency_server::outbox::owed(scratch.db(), "job-run-failing:").await.unwrap();

  assert_eq!(
    owed.keys().map(String::as_str).collect::<Vec<_>>(),
    ["57:bcheck"],
    "one row a command: {owed:?}"
  );

  let told = peers.lock().unwrap().instructed();

  assert_eq!(
    (&told[0]["kind"], &told[0]["room"]),
    (&json!("job-run-failing:57:bcheck"), &json!(-570))
  );
  assert!(told[0]["said"]["order"].as_str().unwrap().starts_with("Job#57 run failing:"));

  hear(Moment::Ended).await;

  assert_eq!(peers.lock().unwrap().withdrawn().len(), 1, "withdrawn once");
}

#[tokio::test]
async fn a_failing_run_of_a_job_with_no_item_is_told_to_nobody() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 915, "itemId": 0, "workerName": "w1", "state": "running" });

  tell(scratch.db(), &vars, &member, &failing(9, "bcheck")).await;

  assert!(peers.lock().unwrap().instructed().is_empty(), "no orderer holds the item");
}
