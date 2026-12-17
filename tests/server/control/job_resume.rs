//! A job whose send had not gone out when agency restarted (docs/api.md, 「assignments and jobs」): the start
//! launches again every job still `starting`, every `running` job that keeps the words of a send that never came
//! back, and every `reviewing` job whose review's send was still taking its checkout back, and leaves the rest to
//! the pass that ends a job left running; a job's slot request still waiting in the line is taken up again
//! rather than asked anew; and a work order whose job service drops the connection or answers an error is asked
//! again, the job held meanwhile, never read as none, and the review it opens is opened once (docs/job-review.md,
//! 「Stages」).

use std::sync::Arc;

use agency_jobs::control::work::{REAPED, RESUMED, job_seat, reap_stale, resume_launches};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::{Asked, Wanted};
use agency_server::places::Ground;
use harness_providers::Machine;

use crate::support::grounds::{let_in_seat, seeded};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

// A ground on a scratch store with the variables given. A test ground reaches no peer, so one that calls a stand-in
// is not marked as one.
fn ground(scratch: &Scratch, home: &std::path::Path, more: &[(&str, String)]) -> Arc<Ground> {
  let service = Service::new(scratch.db().clone(), Config::read(|_| None).unwrap());
  let mut env = vec![
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
  ];

  env.extend(more.iter().map(|(name, value)| ((*name).to_owned(), value.clone())));

  Arc::new(Ground::new(&service, &Machine::with_env(env, home.join("data")), None))
}

// A test ground, which tells no one and reaches no peer.
fn test_ground(scratch: &Scratch, home: &std::path::Path) -> Arc<Ground> {
  ground(scratch, home, &[("BMO_TEST_GROUND", "1".to_owned())])
}

async fn state_of(scratch: &Scratch, id: i64) -> (String, String) {
  let row =
    store::one(scratch.db(), r#"SELECT "state", "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .unwrap()
      .unwrap();

  (
    row.try_get("", "state").unwrap(),
    row.try_get::<Option<String>>("", "report").unwrap().unwrap_or_default(),
  )
}

async fn resumed_in_log(scratch: &Scratch, id: i64) -> bool {
  scratch
    .count(
      r#"SELECT COUNT(*) AS "n" FROM "agent_log" WHERE "run" = $1 AND "text" = $2"#,
      vec![format!("job-{id}").into(), RESUMED.into()],
    )
    .await
    > 0
}

#[tokio::test]
async fn the_start_launches_again_every_job_whose_send_had_not_gone_out_and_leaves_the_rest_to_the_reap() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = test_ground(&scratch, home.path());
  let old = now_ms() - 20 * 60 * 1000;

  repository(scratch.db(), "bmo-cli", "/checkouts/bmo-cli", &[]).await;

  // The jobs are numbered apart from every other test's, since the jobs this process carries are one set for
  // the whole test binary. 7101 waits for its first send; 7102 keeps the words of a send that never came back; 7103 keeps none; 7104 is under
  // review with the send its review asked for still taking its checkout back; 7105 keeps words but its send is
  // kept in flight for the pickup; 7106 is under review with no send asked for.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "room_id", "state", "started_at", "prompt", "owed_words", "report", "review_step")
         VALUES
           (7101, 1, 0, 'harness', 0, 'bmo-cli', NULL, 7, 'starting', $1, 'one', NULL, NULL, NULL),
           (7102, 2, 0, 'harness', 0, 'bmo-cli', 'job-7102', 7, 'running', $1, 'two', 'the work', NULL, 'work'),
           (7103, 3, 0, 'harness', 0, 'bmo-cli', 'job-7103', 7, 'running', $1, 'three', NULL, NULL, 'work'),
           (7104, 4, 0, 'harness', 0, 'bmo-cli', 'job-7104', 7, 'reviewing', $1, 'four', 'stage two', 'stage one done',
              'work'),
           (7105, 5, 0, 'harness', 0, 'bmo-cli', 'job-7105', 7, 'running', $1, 'five', 'the work', NULL, 'work'),
           (7106, 6, 0, 'harness', 0, 'bmo-cli', 'job-7106', 7, 'reviewing', $1, 'six', 'stale', 'a report', NULL)"#,
      vec![old.into()],
    )
    .await;
  agency_server::run_pickup::keep(
    scratch.db(),
    &agency_server::run_pickup::InFlight {
      session: "bmo-cli~1".into(),
      key: None,
      run: "job-7105".into(),
      agent: "bmo-cli".into(),
      chat_id: Some(7),
      ledger: None,
      job: Some(7105),
      seat: None,
      started_at: old,
    },
  )
  .await;

  assert_eq!(resume_launches(&ground, None::<agency_server::herdr_backend::Shared>).await, 3);
  reap_stale(&ground).await.unwrap();

  for id in [7101, 7102, 7104] {
    assert!(resumed_in_log(&scratch, id).await, "job {id} says it was launched again");
  }

  for id in [7103, 7105, 7106] {
    assert!(!resumed_in_log(&scratch, id).await, "job {id} is not launched again");
  }

  // The job that kept nothing is reaped as before; the one the pickup holds and the one under review stand.
  let (state, report) = state_of(&scratch, 7103).await;

  assert_eq!(state, "stopped");
  assert!(report.contains(REAPED));
  assert_eq!(state_of(&scratch, 7105).await.0, "running");
  assert_eq!(state_of(&scratch, 7106).await.0, "reviewing");

  // Each job launched again goes out as its launch would have; this ground stands no places, so each ends
  // failed saying so rather than reaped. Each launch is a task of its own, which a loaded machine may run
  // late, so the wait is bounded wide.
  for id in [7101, 7102, 7104] {
    for _ in 0..1500 {
      if matches!(state_of(&scratch, id).await.0.as_str(), "stopped" | "ended") {
        break;
      }

      tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let (state, report) = state_of(&scratch, id).await;

    assert_eq!(state, "stopped", "job {id}");
    assert!(report.contains("agency stands no places"), "job {id} went out again: {report}");
  }
}

#[tokio::test]
async fn a_job_s_slot_request_still_waiting_in_the_line_is_taken_up_again_rather_than_asked_anew() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;

  repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;

  let asked = |key: &str| Asked {
    request_key: key.to_owned(),
    owner: format!("{}77", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some("/checkouts/worker"),
      fixed: None,
      agent: None,
    },
    ..Asked::default()
  };

  // The launch of the process before asked, and its request waits in the line as that process went away.
  let waiting = dispatch::enqueue(&ground, &asked("job-77-1-1"), dispatch::JOB, async |_, _| Ok(()))
    .await
    .unwrap();

  assert_eq!(waiting.state, "waiting");

  // The launch again asks under a key of its own, and is let in on the request that waited.
  let seat = let_in_seat(job_seat(&ground, 77, &asked("job-77-2-1"))).await;

  assert_eq!(seat.token, waiting.token, "the request that waited is the one let in");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) AS "n" FROM "role_slot_requests" WHERE "owner" = $1"#,
        vec![format!("{}77", dispatch::JOB_OWNER).into()],
      )
      .await,
    1,
    "no second request is asked"
  );
}

#[tokio::test]
async fn a_request_an_ended_job_still_holds_is_given_back_with_the_reason_its_job_ended_with() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;

  repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "room_id", "state", "outcome", "started_at", "prompt")
         VALUES
           (7201, 1, 0, 'harness', 0, 'bmo-cli', 7, 'ended', 'done', 0, 'one'),
           (7202, 2, 0, 'harness', 0, 'bmo-cli', 7, 'reviewing', NULL, 0, 'two')"#,
      vec![],
    )
    .await;

  let mut tokens = Vec::new();

  for id in [7201, 7202] {
    let asked = Asked {
      request_key: format!("job-{id}-1-0"),
      owner: format!("{}{id}", dispatch::JOB_OWNER),
      wanted: Wanted {
        role: "worker",
        path: Some("/checkouts/worker"),
        fixed: None,
        agent: None,
      },
      ..Asked::default()
    };
    let held = dispatch::enqueue(&ground, &asked, dispatch::JOB, async |_, _| Ok(())).await.unwrap();

    tokens.push(held.token);
  }

  reap_stale(&ground).await.unwrap();

  let ended = dispatch::request(&ground.db, &tokens[0]).await.unwrap().unwrap();
  let open = dispatch::request(&ground.db, &tokens[1]).await.unwrap().unwrap();

  assert_eq!(
    (ended.state.as_str(), ended.outcome.as_deref()),
    ("cancelled", Some("its job ended: ended, done"))
  );
  assert_eq!(open.state, "waiting", "a job under review keeps its request");
}
