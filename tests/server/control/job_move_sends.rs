//! A job whose stage was moved to another seat while its send was carried (docs/job-review.md, 「A stage moved to
//! another seat」): the cut send hands the same stage back instead of ending the job, its answer dropped, and the
//! new session opens on the words the cut send went out with.

use std::collections::HashMap;
use std::path::Path;

use agency_jobs::control::work::job_send_ended;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::door::execution::cancelled;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::queue::running::EXECUTION_CANCEL_PREFIX;
use agency_server::queue::{settings, stops};
use agent_session::SendEnd;
use harness_providers::Machine;

use crate::support::scratch::Scratch;

const CARRIED: &str = "the words the moved send went out with";
const HANDOFF: &str = "The schema is migrated; the handler tests are what is left.";

fn ground_on(scratch: &Scratch, home: &Path) -> Ground {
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

  Ground::new(&service, &machine, None)
}

// A running job 41 at its second stage, its send run 100 carrying `CARRIED`.
async fn running_job(scratch: &Scratch, session: Option<&str>) {
  let began = now_ms();

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt", "owed_words", "review_stage",
           "review_stages", "review_session")
         VALUES (41, 7, 9, 'harness', 10, 'worker', 100, 'job-41', 5, 'running', $1, 'work', $2, 2,
           '["a","b","c"]', $3)"#,
      vec![began.into(), CARRIED.into(), session.map(str::to_owned).into()],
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

async fn kept(scratch: &Scratch) -> (String, Option<String>, Option<String>) {
  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "outcome", "owed_words" FROM "jobs" WHERE "id" = 41"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  (
    row.try_get("", "state").unwrap(),
    row.try_get("", "outcome").unwrap(),
    row.try_get("", "owed_words").unwrap(),
  )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_ended_for_a_move_drops_its_answer_and_resumes_on_the_words_it_went_out_with() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path());

  running_job(&scratch, None).await;
  stops::mark_job_moved(
    scratch.db(),
    41,
    "The owner moved the implementation stage to the agent coder-02.",
  )
  .await
  .unwrap();
  settings::set(scratch.db(), &format!("{EXECUTION_CANCEL_PREFIX}job-41"), "1")
    .await
    .unwrap();
  assert!(cancelled(scratch.db(), &["job-41"]).await.unwrap());

  job_send_ended(&ground, 41, SendEnd::answered("job-41", HANDOFF)).await;

  let (state, outcome, words) = kept(&scratch).await;
  let words = words.expect("the stage's send keeps its words for the new seat");

  assert_eq!((state.as_str(), outcome), ("running", None), "a move ends no job");
  assert_eq!(words, CARRIED, "the new seat opens on the words the cut send went out with");
  assert!(!words.contains(HANDOFF), "the cut send's answer is dropped: {words}");
  assert_eq!(
    stops::job_move_reason(scratch.db(), 41).await.unwrap(),
    None,
    "the move mark is consumed"
  );
  assert!(
    !cancelled(scratch.db(), &["job-41"]).await.unwrap(),
    "the cancellation over the ended send is taken back, or the next send's name would be refused"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_over_a_send_asked_to_move_ends_the_job_stopped_as_a_stop_does() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(&scratch, home.path());

  running_job(&scratch, None).await;
  stops::mark_job_moved(scratch.db(), 41, "The owner moved the implementation stage.")
    .await
    .unwrap();
  stops::mark_job_stopped(scratch.db(), 41, "Stopped for the bench.").await.unwrap();

  job_send_ended(&ground, 41, SendEnd::answered("job-41", HANDOFF)).await;

  let (state, outcome, _) = kept(&scratch).await;

  assert_eq!((state.as_str(), outcome.as_deref()), ("stopped", Some("stopped")));
  assert_eq!(
    stops::job_move_reason(scratch.db(), 41).await.unwrap(),
    None,
    "no mark outlives the send"
  );
}
