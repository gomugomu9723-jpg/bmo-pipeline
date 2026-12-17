//! What a job under way waits on, told as one kind and its facts and never as a sentence (docs/api.md,
//! 「assignments and jobs」, 「item states」): the six waits written before a send goes out, the answer a person
//! owes, and the two parts of resting, each with what it stands on, from when, how far it has come and
//! when it last wrote. A shell command younger than the span the policy names is a step of the work going on, and
//! a wait held of a place this machine cannot see is told with its kind and no facts.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use agency_jobs::agency::RunWaits;
use agency_jobs::control::work::hold_job;
use agency_jobs::job_waits;
use agency_jobs::job_waits::{Held, Job};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::job_hold::Hold;
use agency_server::places::Ground;
use agency_server::run_waits::RestRun;
use harness_providers::Machine;
use serde_json::{Value, json};

use crate::support::scratch::Scratch;

fn now() -> i64 {
  chrono::Utc::now().timestamp_millis()
}

const MINUTE: i64 = 60_000;

/// A send's record holding one shell call open, made `ago` milliseconds before now and answered nowhere.
fn open_command(run: &str, command: &str, said: Option<&str>, ago: i64) -> Vec<Value> {
  let stamp = chrono::DateTime::from_timestamp_millis(now() - ago)
    .expect("a moment near now")
    .to_rfc3339();
  let mut input = json!({ "command": command });

  if let Some(said) = said {
    input["description"] = json!(said);
  }

  vec![json!({
    "type": "assistant",
    "timestamp": stamp,
    "message": {
      "content": [ { "type": "tool_use", "id": format!("{run}-call"), "name": "Bash", "input": input } ]
    }
  })]
}

/// A job under way, on its own run and its agent's seat, held by `held` where a hold stands on its row.
fn job(state: &str, run: &str, held: Option<Held>) -> Job {
  Job {
    state: state.to_owned(),
    run: Some(run.to_owned()),
    agent: Some("worker-01".to_owned()),
    held,
    run_wait: RunWaits::here().run(run).cloned(),
    ..Job::default()
  }
}

/// A shell command the round rests on, moved into the background `ago` milliseconds ago.
fn rest(id: &str, said: &str, command: &str, ago: i64) -> RestRun {
  RestRun {
    task: id.to_owned(),
    command: command.to_owned(),
    description: Some(said.to_owned()).filter(|said| !said.is_empty()),
    at: now() - ago,
  }
}

#[test]
fn a_round_resting_on_its_own_work_says_each_task_and_how_far_it_has_come() {
  let run = "job-waits-rest";
  let resting = rest("t1", "the suite of bmo-agency", "bmo test suite", 40 * MINUTE);
  let another_run = rest("t2", "another job's own work", "make other", MINUTE);
  let wrote_at = now() - MINUTE;

  agency_server::run_waits::park(run, true);
  agency_server::run_waits::note_rests(run, vec![resting]);
  agency_server::run_waits::park("job-of-another", true);
  agency_server::run_waits::note_rests("job-of-another", vec![another_run]);
  agency_server::run_waits::note_logs(
    run,
    BTreeMap::from([(
      "t1".to_owned(),
      agency_server::run_waits::LogFacts {
        wrote_at,
        passed: Some(2_228),
        failed: Some(0),
      },
    )]),
  );

  let waiting = job_waits::read(&job("running", run, None)).expect("a resting round waits");

  assert_eq!(waiting.kind, agency_server::job_hold::BACKGROUND_WORK);
  assert_eq!(waiting.resting, Some(true), "its program rests while its round waits");
  assert_eq!(waiting.waits.len(), 1, "only the tasks of its own run stand on it: {:?}", waiting.waits);
  assert_eq!(waiting.waits[0].id.as_deref(), Some("t1"));
  assert_eq!(waiting.waits[0].description.as_deref(), Some("the suite of bmo-agency"));
  assert_eq!(waiting.waits[0].command.as_deref(), Some("bmo test suite"));
  assert_eq!(waiting.waits[0].passed, Some(2_228), "how far the runner counted is told");
  assert_eq!(waiting.waits[0].failed, Some(0));
  assert_eq!(waiting.waits[0].wrote_at, Some(wrote_at), "and when its log last grew");
  assert_eq!(waiting.since, Some(waiting.waits[0].since), "the wait began with its oldest task");

  agency_server::run_waits::released(run);
  agency_server::run_waits::released("job-of-another");
}

#[test]
fn a_task_whose_runner_prints_no_counts_is_told_as_printing_none() {
  let run = "job-waits-nocounts";
  let quiet = rest("t9", "a run that prints no summary", "make check", 10 * MINUTE);

  agency_server::run_waits::park(run, true);
  agency_server::run_waits::note_rests(run, vec![quiet]);

  let waiting = job_waits::read(&job("running", run, None)).expect("a resting round waits");

  assert_eq!(
    waiting.waits[0].passed, None,
    "a runner that prints none is no run with nothing failing"
  );
  assert_eq!(waiting.waits[0].failed, None);
  assert_eq!(waiting.waits[0].wrote_at, None, "and nothing was read of a log the watch never saw");

  agency_server::run_waits::released(run);
}

#[test]
fn a_round_resting_on_no_command_its_record_names_still_says_when_it_began_resting() {
  let run = "job-waits-node";

  agency_server::run_waits::park(run, true);

  let waiting = job_waits::read(&job("running", run, None)).expect("a resting round waits on something");

  assert_eq!(waiting.kind, agency_server::job_hold::BACKGROUND_WORK);
  assert_eq!(
    waiting.since,
    agency_server::run_waits::resting_since(run),
    "the rest's own moment stands for it"
  );
  assert!(waiting.since.is_some_and(|since| (now() - since).abs() < 5_000), "{waiting:?}");
  assert!(waiting.waits.is_empty(), "{waiting:?}");

  agency_server::run_waits::released(run);
}

#[test]
fn a_short_shell_command_of_a_send_is_a_step_of_the_work_and_no_wait() {
  let run = "job-waits-short";

  agency_server::run_waits::read_calls(
    run,
    &open_command(run, "git status", Some("the working tree"), 10_000),
    0,
  );

  assert!(
    job_waits::read(&job("running", run, None)).is_none(),
    "a command younger than the span is no wait a person is told"
  );

  agency_server::run_waits::released(run);
}

#[test]
fn a_command_stood_past_the_span_says_what_it_runs_its_own_words_and_from_when() {
  let run = "job-waits-long";
  let began = now() - 20 * MINUTE;

  agency_server::run_waits::read_calls(
    run,
    &open_command(run, "bmo check", Some("the change's check"), 20 * MINUTE),
    0,
  );

  let waiting = job_waits::read(&job("running", run, None)).expect("a long command is a wait");

  assert_eq!(waiting.kind, agency_server::job_hold::COMMAND);
  assert_eq!(waiting.resting, Some(false), "its send holds the command open itself");
  assert_eq!(waiting.waits[0].command.as_deref(), Some("bmo check"));
  assert_eq!(waiting.waits[0].description.as_deref(), Some("the change's check"));
  assert!(
    waiting.since.is_some_and(|since| (since - began).abs() < 5_000),
    "{since:?}",
    since = waiting.since
  );

  agency_server::run_waits::released(run);
}

#[test]
fn a_command_waiting_on_the_jobs_own_question_is_told_as_waiting_for_an_answer() {
  let run = "job-waits-answer";

  agency_server::run_waits::park(run, true);
  agency_server::run_waits::note_answer(run, 91, now() - 10 * MINUTE);

  let waiting = job_waits::read(&job("running", run, None)).expect("a command waits on its question");

  assert_eq!(
    waiting.kind,
    agency_server::job_hold::ANSWER,
    "whoever owes the answer is the wait, not the command"
  );
  assert_eq!(waiting.question, Some(91));
  assert_eq!(waiting.parked, Some(false), "it holds its checkout while it waits");

  agency_server::run_waits::released(run);
}

#[test]
fn a_review_that_gave_its_checkout_up_waits_on_the_owners_word() {
  let mut review = job("reviewing", "job-waits-parked", None);

  review.parked = true;
  review.question = Some(91);
  review.review_since = Some(1_000);

  let waiting = job_waits::read(&review).expect("a parked review waits on a word");

  assert_eq!(waiting.kind, agency_server::job_hold::ANSWER);
  assert_eq!(waiting.question, Some(91));
  assert_eq!(waiting.parked, Some(true), "it gave its checkout up while it waited");
  assert_eq!(waiting.since, Some(1_000), "and the moment its question was put is told");
}

#[test]
fn a_report_before_its_orderer_is_a_review_wait_with_its_check_orderer_and_moment() {
  let mut review = job("reviewing", "job-waits-check", None);

  review.check = Some("promises".to_owned());
  review.orderer = Some("bmo".to_owned());
  review.review_since = Some(2_000);

  let waiting = job_waits::read(&review).expect("a report before its orderer waits");

  assert_eq!(waiting.kind, agency_server::job_hold::REVIEW);
  assert_eq!(waiting.check.as_deref(), Some("promises"));
  assert_eq!(waiting.orderer.as_deref(), Some("bmo"));
  assert_eq!(waiting.owes, None);
  assert_eq!(waiting.since, Some(2_000));
  assert_eq!(waiting.carried()["for"], "review");

  // The send it asked for is going out: the review waits on nothing of its own while the send is carried.
  review.step = Some("work".to_owned());
  assert!(job_waits::read(&review).is_none(), "a send going out is the job's own work");
}

#[test]
fn a_review_that_owes_the_close_or_the_live_stage_says_the_send_it_owes() {
  for owed in ["close", "live"] {
    let mut review = job("reviewing", "job-waits-owes", None);

    review.owes = Some(owed.to_owned());
    review.review_since = Some(3_000);

    let waiting = job_waits::read(&review).expect("a review owing a send waits");

    assert_eq!(
      (waiting.kind, waiting.owes.as_deref(), waiting.check),
      (agency_server::job_hold::REVIEW, Some(owed), None)
    );
    assert_eq!(waiting.since, Some(3_000));
  }
}

#[test]
fn each_hold_names_its_own_wait_and_the_one_thing_it_names() {
  let since = 400;
  let cases = [
    (agency_server::job_hold::SEAT, Some("worker-01")),
    (agency_server::job_hold::CHECKOUT, Some("bmo-web")),
    (agency_server::job_hold::CARD, Some("arbiter")),
    (agency_server::job_hold::ROAD, None),
    (agency_server::job_hold::SUPPLY, None),
  ];

  for (kind, named) in cases {
    let held = Held {
      kind: kind.to_owned(),
      of: named.map(str::to_owned),
      since: Some(since),
    };
    let waiting = job_waits::read(&job("running", "job-waits-held", Some(held))).expect("a hold is a wait");

    assert_eq!((kind, waiting.kind), (kind, kind), "each hold is told as the wait it is");
    assert_eq!(waiting.since, Some(since));
    assert_eq!(
      waiting.seat.as_deref(),
      (kind == agency_server::job_hold::SEAT).then_some("worker-01"),
      "{kind}"
    );
    assert_eq!(
      waiting.checkout.as_deref(),
      (kind == agency_server::job_hold::CHECKOUT).then_some("bmo-web"),
      "{kind}"
    );
    assert_eq!(
      waiting.service.as_deref(),
      (kind == agency_server::job_hold::CARD).then_some("arbiter"),
      "{kind}"
    );
    assert!(waiting.waits.is_empty(), "a hold names no task of its own: {waiting:?}");
  }

  // A seat wait naming a role says the queue it waits in; one naming the job's own agent says none.
  for (named, place) in [("worker", Some("project-3")), ("worker-01", None)] {
    let held = Held {
      kind: agency_server::job_hold::SEAT.to_owned(),
      of: Some(named.to_owned()),
      since: Some(since),
    };
    let waiting = job_waits::read(&Job {
      place: Some("project-3".to_owned()),
      ..job("running", "job-waits-held", Some(held))
    })
    .expect("a hold is a wait");

    assert_eq!(waiting.place.as_deref(), place, "{named}");
  }
}

#[test]
fn a_hold_naming_no_kind_that_is_known_tells_no_wait() {
  let held = Held {
    kind: "something-new".to_owned(),
    of: None,
    since: Some(400),
  };

  assert_eq!(job_waits::read(&job("running", "job-waits-unknown", Some(held))).map(|w| w.kind), None);
}

#[test]
fn a_job_whose_send_goes_out_and_whose_row_names_nothing_waits_on_nothing() {
  assert!(job_waits::read(&job("running", "job-waits-clear", None)).is_none());
  assert!(job_waits::read(&job("reviewing", "job-waits-reviewing", None)).is_none());
}

#[test]
fn a_send_released_from_resting_tells_no_wait_of_its_commands() {
  let run = "job-waits-released";

  agency_server::run_waits::read_calls(
    run,
    &open_command(run, "bmo check", Some("the change's check"), 20 * MINUTE),
    0,
  );
  assert_eq!(
    job_waits::read(&job("running", run, None)).map(|w| w.kind),
    Some(agency_server::job_hold::COMMAND)
  );

  agency_server::run_waits::released(run);

  assert!(
    job_waits::read(&job("running", run, None)).is_none(),
    "its send ended, so nothing stands"
  );
}

/// A ground over the scratch store, telling nothing anywhere: enough for a hold to be written on a row.
fn writing_ground(db: &sea_orm::DatabaseConnection, home: &std::path::Path) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service = Service::new(db.clone(), Config::read(|name| variables.get(name).cloned()).unwrap());
  let env = vec![
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/nowhere".to_owned()),
  ];

  Ground::new(&service, &Machine::with_env(env, home.join("data")), None)
}

#[tokio::test]
async fn a_hold_marks_the_moment_its_wait_began_and_a_wait_of_other_words_begins_again() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::tempdir().unwrap();
  let ground = Arc::new(writing_ground(db, home.path()));

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "prompt", "held_for", "held_kind", "wait_since",
                             "wait_told_at", "wait_raised_at")
         VALUES (24, 14, 1, 'runner', 1, 'w1', 'running', 1000, 'the work',
                 'no provider of the order has quota', 'road', 1, 5, 6)"#,
      vec![],
    )
    .await;

  // The same wait written again marks nothing afresh: the moment a screen counts from is where the wait began,
  // not where it was last told.
  hold_job(
    &ground,
    24,
    Some(Hold::bare(agency_server::job_hold::ROAD, "no provider of the order has quota")),
    false,
  )
  .await;
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs"
           WHERE "id" = 24 AND "wait_since" = 1 AND "wait_told_at" = 5 AND "wait_raised_at" = 6"#,
        vec![],
      )
      .await,
    1,
    "the same wait keeps the moment it began and the clocks it had reached"
  );

  // Another kind, or the same kind with other words, is another wait: its moment begins again and its notice
  // clocks begin with it, so a wait that has only just begun is not told again at once.
  hold_job(
    &ground,
    24,
    Some(Hold::naming(agency_server::job_hold::SEAT, "worker-01", "it waits for worker-01")),
    false,
  )
  .await;
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs"
           WHERE "id" = 24 AND "held_kind" = 'seat' AND "held_of" = 'worker-01' AND "wait_since" > 1
             AND "wait_told_at" IS NULL AND "wait_raised_at" IS NULL"#,
        vec![],
      )
      .await,
    1,
    "a new wait begins with its own moment and its own clocks"
  );

  // The wait gone: the row names nothing, so the reading says no wait and the next hold marks a fresh moment.
  hold_job(&ground, 24, None, false).await;
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs"
           WHERE "id" = 24 AND "held_for" IS NULL AND "held_kind" IS NULL AND "held_of" IS NULL
             AND "wait_since" IS NULL AND "wait_told_at" IS NULL AND "wait_raised_at" IS NULL"#,
        vec![],
      )
      .await,
    1,
    "a job that waits on nothing carries no wait and no moment of one"
  );
}

/// A job row standing as `columns` say, beside the columns every row needs.
async fn row_of(scratch: &Scratch, id: i64, state: &str, columns: &str, values: &str) {
  scratch
    .run(
      &format!(
        r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                               "state", "started_at", "prompt", {columns})
           VALUES ({id}, {item}, 1, 'runner', 1, 'w1', '{state}', 1000, 'the work', {values})"#,
        item = 900 + id,
      ),
      vec![],
    )
    .await;
}

/// The invariant of what a job waits on: a live job that is not on the model never answers its wait as null, nor
/// the moment the wait began, whatever it waits on — a hold, a report before its orderer, a send the review owes,
/// the owner's question, background work it rests on or a command it stands in.
#[tokio::test]
async fn a_live_job_off_the_model_never_answers_its_wait_or_its_moment_as_null() {
  let scratch = Scratch::new().await;
  let rested = "job-invariant-rest";
  let stood = "job-invariant-command";

  row_of(
    &scratch,
    501,
    "running",
    r#""held_for", "held_kind", "held_of", "wait_since""#,
    "'w', 'seat', 'worker-01', 700",
  )
  .await;
  row_of(
    &scratch,
    502,
    "reviewing",
    r#""review_check", "review_since", "ordered_by""#,
    "'promises', 701, 'bmo'",
  )
  .await;
  row_of(&scratch, 503, "reviewing", r#""review_waits", "review_since""#, "'close', 702").await;
  row_of(
    &scratch,
    504,
    "reviewing",
    r#""review_question", "review_parked", "review_since""#,
    "91, true, 703",
  )
  .await;
  row_of(
    &scratch,
    505,
    "reviewing",
    r#""review_question", "review_parked", "review_since""#,
    "92, false, 704",
  )
  .await;
  row_of(&scratch, 506, "running", r#""run_name""#, &format!("'{rested}'")).await;
  row_of(&scratch, 507, "running", r#""run_name""#, &format!("'{stood}'")).await;
  row_of(&scratch, 508, "running", r#""run_name""#, "'job-invariant-model'").await;

  agency_server::run_waits::park(rested, true);
  agency_server::run_waits::read_calls(stood, &open_command(stood, "bmo check", None, 20 * MINUTE), 0);

  let marks = job_waits::marks(scratch.db(), &[501, 502, 503, 504, 505, 506, 507, 508])
    .await
    .expect("the rows are read");
  let mut members: Vec<Value> = (501..=508).map(|id| json!({ "id": id })).collect();

  job_waits::carry(&marks, &mut members);

  for member in &members[..7] {
    let waiting = &member["jobWaiting"];

    assert!(!waiting.is_null(), "job {} waits on something and says so: {member}", member["id"]);
    assert!(!waiting["since"].is_null(), "job {} says from when: {waiting}", member["id"]);
  }

  assert_eq!(members[1]["jobWaiting"]["for"], "review");
  assert_eq!(members[1]["jobWaiting"]["check"], "promises");
  assert_eq!(members[1]["jobWaiting"]["orderer"], "bmo");
  assert_eq!(members[2]["jobWaiting"]["owes"], "close");
  assert_eq!(members[3]["jobWaiting"]["parked"], true);
  assert_eq!(members[4]["jobWaiting"]["parked"], false);
  assert_eq!(members[5]["jobWaiting"]["for"], "background-work");
  assert_eq!(members[6]["jobWaiting"]["for"], "command");
  assert!(
    members[7]["jobWaiting"].is_null(),
    "a send on the model waits on nothing: {}",
    members[7]
  );

  agency_server::run_waits::released(rested);
  agency_server::run_waits::released(stood);
}
