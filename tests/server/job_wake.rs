//! A job woken to take up the notice of its background work, and one whose session was ended for writing
//! nothing after such a wake, told to its item's orderer (docs/agent-control.md, 「What a round owes, read off
//! the record」): one instruction, naming the job, its item, how long it rested and what its record counted,
//! with the second telling standing in the first's place; withdrawn once the send ends.

use agency_jobs::job_wake::{Telling, tell, withdraw};
use agency_server::door::resident::RoundStanding;
use agency_server::job_listener;
use agency_server::job_listener::Moment;
use serde_json::json;

use crate::piped::piped;
use crate::support::grounds::ground_with;
use crate::support::peers::{item, stand};
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

fn stood(minutes: u64) -> RoundStanding {
  RoundStanding {
    waited: minutes * 60,
    sends_owed: 2,
    queued: 1,
  }
}

#[tokio::test]
async fn a_job_woken_to_take_its_notice_up_is_told_with_what_its_record_counted() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 908, "itemId": 51, "workerName": "w1", "roomId": null, "state": "running" });

  peers.lock().unwrap().items.insert(51, item(51, "leased", json!({ "scope": "-510" })));

  tell(scratch.db(), &vars, &member, &stood(30), Telling::Woken).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (&json!("job-woken:51"), &json!(["job-woken:#51"]), &json!(-510), &json!("job"))
  );

  let order = told[0]["said"]["order"].as_str().unwrap();

  assert_eq!(
    order,
    "Job#51 woken after 30m on a background notice no send took: sends owed 2, queued 1"
  );
  assert_no_instruction(order);

  // The silence past the wake is told again under the same kind, in the wake's place.
  tell(scratch.db(), &vars, &member, &stood(15), Telling::Killed).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "the second telling goes out on its own: {told:?}");
  assert_eq!(&told[1]["kind"], &json!("job-woken:51"));

  let order = told[1]["said"]["order"].as_str().unwrap();

  assert!(order.starts_with("Job#51 silent 15m since its wake:"), "{order}");

  withdraw(scratch.db(), &vars, 51).await;
  assert_eq!(
    peers.lock().unwrap().withdrawn(),
    ["2"],
    "the silence's telling stands in the wake's place, so it is that copy withdrawn"
  );
}

#[tokio::test]
async fn a_job_with_no_item_is_woken_in_telling_nobody() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 9, "itemId": 0, "workerName": "w1", "state": "running" });

  tell(scratch.db(), &vars, &member, &stood(30), Telling::Woken).await;
  assert!(peers.lock().unwrap().instructed().is_empty());
}

// A job's send's wake as its watch hands it over: the job's row read from the store, its wake told to the
// item's orderer, and the notice let go as the send ends.
#[tokio::test]
async fn a_job_s_send_watch_reads_its_job_tells_its_wake_and_lets_it_go_as_the_send_ends() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;

  peers.lock().unwrap().items.insert(52, item(52, "leased", json!({ "scope": "-520" })));
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "room_id",
                             "state", "started_at", "prompt")
         VALUES (908, 52, 1, 'harness-a', 1, 'w2', NULL, 'running', $1, 'work')"#,
      vec![1_795_000_000_000_i64.into()],
    )
    .await;

  let home = tempfile::tempdir().unwrap();
  let ground = piped(ground_with(scratch.db().clone(), home.path(), &vars));
  let hear = async |moment| assert_eq!(job_listener::tell(&ground, Some(908), moment).await, None);

  hear(Moment::Woken(stood(30))).await;
  hear(Moment::Killed(stood(15))).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 2, "{told:?}");
  assert_eq!((&told[0]["kind"], &told[0]["room"]), (&json!("job-woken:52"), &json!(-520)));
  assert!(told[0]["said"]["order"].as_str().unwrap().starts_with("Job#52 woken after"));

  hear(Moment::Ended).await;
  assert_eq!(peers.lock().unwrap().withdrawn(), ["2"], "the standing copy is withdrawn once");
}
