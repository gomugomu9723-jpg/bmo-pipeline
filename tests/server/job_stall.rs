//! A job's send that makes no progress told to its item's orderer (docs/agent-control.md, 「A run's tool calls are
//! held to a clock」): one instruction a stall, naming the job, the item, how long, and what it waits on with its
//! last lines; none owed twice while one stands for the item; withdrawn once the send moves, and told again for
//! the next stall. A command the round rests on is named by its age and by the log its output really reaches,
//! which is what its reader has to look at.

use agency_jobs::job_stall::{tell, withdraw};
use agency_server::door::stall::{RestingWait, StallChange, Stalled, Waits};
use agency_server::door::tool_clock::{Counts, LogRead};
use agency_server::job_listener;
use agency_server::job_listener::Moment;
use serde_json::json;

use crate::piped::piped;
use crate::support::grounds::ground_with;
use crate::support::peers::{item, stand};
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

const SINCE: i64 = 1_795_000_000_000;

fn stall(minutes: i64, waits: Vec<Waits>) -> Stalled {
  Stalled {
    since: SINCE,
    at: SINCE + minutes * 60_000,
    waits,
  }
}

fn clip_step() -> Vec<Waits> {
  vec![Waits {
    tool: "Bash until rg -q '^exit ' /tmp/run-clip.txt; do sleep 30; done".to_owned(),
    lines: vec!["every card it may use is taken; asking again every minute".to_owned()],
    resting: None,
  }]
}

#[tokio::test]
async fn a_stalled_job_is_told_once_withdrawn_as_it_moves_and_told_again_as_it_stalls_again() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 908, "itemId": 51, "workerName": "w1", "roomId": null, "state": "running" });

  peers.lock().unwrap().items.insert(51, item(51, "leased", json!({ "scope": "-510" })));

  tell(scratch.db(), &vars, &member, &stall(16, clip_step())).await;
  tell(scratch.db(), &vars, &member, &stall(30, clip_step())).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "a stall that stands is not told twice: {told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (&json!("job-stalled:51"), &json!(["job-stalled:#51"]), &json!(-510), &json!("job"))
  );

  let order = told[0]["said"]["order"].as_str().unwrap();

  assert_eq!(
    order,
    "Job#51 stalled 16m since 20:06:40: tool call Bash until rg -q '^exit ' /tmp/run-clip.txt; do sleep 30; done"
  );
  assert!(!order.contains('\n'), "the notice is one line: {order}");
  assert_no_instruction(order);

  withdraw(scratch.db(), &vars, 51).await;
  assert_eq!(peers.lock().unwrap().withdrawn(), ["1"], "the copy told is withdrawn as the send moves");

  tell(scratch.db(), &vars, &member, &stall(15, vec![])).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "the next stall is told again: {told:?}");
  assert!(
    told[1]["said"]["order"]
      .as_str()
      .unwrap()
      .contains("no tool call, the model's own send wrote nothing new"),
    "a stall with no call running says the model's send stands: {}",
    told[1]["said"]["order"]
  );
}

/// A round resting on a command of its own is told with what its reader has to check: how long the command has
/// run, the log its output really reaches, when that last grew, its last lines and what the runner counted. Where
/// its tree writes no log the notice says so and claims nothing about counts.
#[tokio::test]
async fn a_round_at_rest_is_told_with_the_log_its_command_really_writes() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 911, "itemId": 54, "workerName": "w1", "roomId": null, "state": "running" });

  peers.lock().unwrap().items.insert(54, item(54, "leased", json!({ "scope": "-540" })));

  let running = Waits {
    tool: "bmo-testbed cargo test --workspace".to_owned(),
    lines: vec![],
    resting: Some(RestingWait {
      minutes: 26,
      log: Some(LogRead {
        path: "/tmp/runs/cargo-suite.log".to_owned(),
        grew_at: SINCE,
        lines: vec!["test result: FAILED. 122 passed; 1 failed".to_owned()],
        counts: Some(Counts {
          passed: 122,
          failed: 1,
        }),
      }),
    }),
  };

  tell(scratch.db(), &vars, &member, &stall(20, vec![running])).await;

  let told = peers.lock().unwrap().instructed();
  let order = told[0]["said"]["order"].as_str().unwrap();

  assert_eq!(
    order,
    "Job#54 stalled 20m since 20:06:40: background bmo-testbed cargo test --workspace 26m, log /tmp/runs/cargo-suite.log grew 20:06:40 (122 passed, 1 failed)"
  );

  // The same command where its tree writes no log of its own: its age is all the notice can tell of it.
  let bare = Waits {
    tool: "bmo wait log /tmp/never-printed.log --for READY".to_owned(),
    lines: vec![],
    resting: Some(RestingWait {
      minutes: 12,
      log: None,
    }),
  };
  let other = json!({ "id": 912, "itemId": 55, "workerName": "w1", "roomId": null, "state": "running" });

  peers.lock().unwrap().items.insert(55, item(55, "leased", json!({ "scope": "-550" })));

  tell(scratch.db(), &vars, &other, &stall(20, vec![bare])).await;

  let told = peers.lock().unwrap().instructed();
  let order = told[1]["said"]["order"].as_str().unwrap();

  assert!(
    order.contains("background bmo wait log /tmp/never-printed.log --for READY 12m, no log of its own"),
    "{order}"
  );
  assert!(!order.contains("passed"), "no counts are claimed where none were read: {order}");
}

#[tokio::test]
async fn a_job_with_no_item_is_told_to_nobody() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 9, "itemId": 0, "workerName": "w1", "state": "running" });

  tell(scratch.db(), &vars, &member, &stall(20, clip_step())).await;
  assert!(peers.lock().unwrap().instructed().is_empty());
}

// A job's send's changes as its runner hands them: the job's row read from the store, its stall told once to the
// item's orderer however often the call clock says it, and let go as the send moves, the send's end then
// withdrawing nothing more.
#[tokio::test]
async fn a_job_s_send_watch_reads_its_job_tells_its_stall_once_and_lets_it_go_as_it_moves() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(52, item(52, "leased", json!({ "scope": "-520" })));
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "room_id",
                             "state", "started_at", "prompt")
         VALUES (908, 52, 1, 'harness-a', 1, 'w2', NULL, 'running', $1, 'work')"#,
      vec![SINCE.into()],
    )
    .await;

  let home = tempfile::tempdir().unwrap();
  let ground = piped(ground_with(scratch.db().clone(), home.path(), &vars));
  let hear = async |moment| assert_eq!(job_listener::tell(&ground, Some(908), moment).await, None);

  hear(Moment::Stall(StallChange::Stalled(stall(16, clip_step())))).await;
  hear(Moment::Stall(StallChange::Stalled(stall(40, clip_step())))).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!((&told[0]["kind"], &told[0]["room"]), (&json!("job-stalled:52"), &json!(-520)));
  assert!(told[0]["said"]["order"].as_str().unwrap().starts_with("Job#52 stalled 16m since"));

  hear(Moment::Stall(StallChange::Resumed)).await;
  hear(Moment::Ended).await;
  assert_eq!(peers.lock().unwrap().withdrawn(), ["1"], "withdrawn once");
}

/// A job's send told of with nobody keeping the jobs goes on as any other, and a send of no job tells nobody.
#[tokio::test]
async fn a_moment_of_a_send_nobody_follows_is_answered_with_nothing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::support::grounds::ground_on(scratch.db().clone(), home.path());

  assert_eq!(job_listener::tell(&ground, Some(908), Moment::Ended).await, None);
  assert_eq!(job_listener::tell(&ground, None, Moment::Ended).await, None);
}

/// A job its send's loop ended keeps the loop as its cause.
#[tokio::test]
async fn a_loop_that_ended_a_job_is_kept_as_its_cause() {
  let scratch = Scratch::new().await;
  let (_, vars) = stand().await;

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "room_id",
                             "state", "started_at", "prompt")
         VALUES (909, 53, 1, 'harness-a', 1, 'w2', NULL, 'stopped', $1, 'work')"#,
      vec![SINCE.into()],
    )
    .await;

  let home = tempfile::tempdir().unwrap();
  let ground = piped(ground_with(scratch.db().clone(), home.path(), &vars));

  job_listener::tell(&ground, Some(909), Moment::Looped).await;

  let kept = scratch
    .count(
      r#"SELECT COUNT(*) AS "count" FROM "jobs" WHERE "id" = 909 AND "end_cause" = 'loop'"#,
      vec![],
    )
    .await;

  assert_eq!(kept, 1);
}
