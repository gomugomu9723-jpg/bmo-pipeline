//! A word said to a job whose program rests while its send waits on its own background work
//! (docs/agent-control.md, 「Words for a running job」, 「Words that arrive while a send is working」,
//! 「What a round owes, read off the record」). The resting send is carried by the watch that took it up: the
//! door's own loop, or, across a restart, the watch that attaches to the send again. Either of them puts a
//! standing offer into the program while the program works and while it rests on background work of the round's
//! own that still goes — the round goes on counting that work as before — so a word that asks the job to stop
//! the run it waits on reaches it before that run ends. A word this look cannot put in is answered as it is
//! read: `waiting` where the send stands on a person's answer, kept where it does not, and either way the
//! speaker is answered now rather than at the send's end, with when the word will be taken.
//!
//! One watch carries the rest for every provider that takes words: each of them runs a standing program in a
//! pane and reads its sends off that program's record, and none of them is carried by a watch of its own.

use std::sync::Arc;
use std::time::Duration;

use agency_jobs::job_words;
use agency_server::apart_places;
use agency_server::door::aside;
use agency_server::door::place_run::{begin_run, record_call};
use agency_server::door::resident::AsideOutcome;
use agency_server::lines::place::Place;
use agency_server::now_ms;
use agency_server::peers::gate::NoGate;
use agency_server::places::{Ground, Places};
use agency_server::run_pickup;
use agency_server::run_pickup::InFlight;
use agent_session::SessionId;
use harness_providers::{Machine, providers};
use serde_json::{Value, json};

use crate::support::common;
use crate::support::common::herdr::HerdrModel;
use crate::support::grounds::{deepseek_balance, job_slot, seeded};
use crate::support::scratch::Scratch;

/// How long a word may take to reach a program, resting or working: a few looks at the pane, and nothing like
/// the minutes a resting round waits on its background work.
const AT_ONCE: Duration = Duration::from_secs(8);
/// How long a word that cannot go in may take to be answered as kept or waiting.
const ANSWERED: Duration = Duration::from_secs(30);

fn stamp(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at).unwrap().to_rfc3339()
}

// Lines appended to a Claude Code session's transcript.
fn transcribe(transcript: &std::path::Path, lines: &[Value]) {
  use std::io::Write as _;

  let mut file = std::fs::OpenOptions::new().create(true).append(true).open(transcript).unwrap();

  for line in lines {
    writeln!(file, "{line}").unwrap();
  }
}

// A job's row, running since `started_at` under the run `job-<id>`, in a thrown-away session of its own.
async fn running_job(scratch: &Scratch, id: i64, session: &str, started_at: i64) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "session_id", "room_id", "state", "started_at", "prompt", "notes_through")
         VALUES ($1, 1, 0, 'harness', 0, 'worker-a', 'coder-01', $2, $3, 7, 'running', $4, 'work', 0)"#,
      vec![id.into(), format!("job-{id}").into(), session.into(), started_at.into()],
    )
    .await;
}

// The send's place as the process before this one left it with the round still open: its run naming the send,
// the program standing in it on the pane named, and the hooks' start and submit naming the session transcript
// that holds the prompt. Answers the transcript's path and the hooks' payload.
fn resting_place(
  place: &Place,
  run: &str,
  began: i64,
  program: u32,
  pane: &str,
) -> (std::path::PathBuf, Value) {
  use agent_host::identity::ProcessIdentity;

  let identity = ProcessIdentity::of(program as i32).unwrap();
  let transcript = place.path.join("session-s.jsonl");
  let payload = json!({ "session_id": "s", "transcript_path": transcript });

  begin_run(&place.path, run, "a job's send", began, Default::default()).unwrap();
  std::fs::write(
    place.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": began, "recent": [], "paneId": pane })
    .to_string(),
  )
  .unwrap();
  record_call(&place.path, "start", &payload, began + 1, false, None).unwrap();
  record_call(&place.path, "submit", &payload, began + 2, false, None).unwrap();
  transcribe(
    &transcript,
    &[json!({ "type": "user", "timestamp": stamp(began + 3), "message": { "content": "the work" } })],
  );

  (transcript, payload)
}

/// What the program of the taken-up send is in the middle of, as its record says.
enum Shape {
  /// A command put in its own background is still going: its send ended, and its stop was held from closing
  /// the run because the work it left still goes, so the program stands at rest.
  RestingOnWork,
  /// A shell command of the send is going: the call was asked and its result has not come, so the program
  /// works on it.
  InCommand,
  /// The model is writing the send's answer: its words are on the record and no line ends the send.
  Answering,
}

fn leave(shape: Shape, place: &Place, transcript: &std::path::Path, payload: &Value, at: i64) {
  match shape {
    Shape::RestingOnWork => {
      transcribe(
        transcript,
        &[
          bash_call(at, true),
          json!({ "type": "user", "timestamp": stamp(at + 1), "message": { "role": "user",
                  "content": [{ "type": "tool_result", "tool_use_id": "toolu_long",
                                "content": "Command running in background with ID: blongrun. Output is being \
                                            written to: /tmp/blongrun.output." }] } }),
          json!({ "type": "assistant", "timestamp": stamp(at + 2), "message": { "id": "m2", "role": "assistant",
                  "model": "claude-sonnet-5",
                  "content": [{ "type": "text", "text": "The whole suite runs; I rest on its notice." }] } }),
          json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(at + 3) }),
        ],
      );
      record_call(place.path.as_path(), "stop", payload, at + 4, true, None).unwrap();
    }
    // The call was asked and nothing answered it yet: the program works on the command of its send.
    Shape::InCommand => transcribe(transcript, &[bash_call(at, false)]),
    // An answer on the record with no line ending the send: the model is still writing it.
    Shape::Answering => transcribe(
      transcript,
      &[
        json!({ "type": "assistant", "timestamp": stamp(at), "message": { "id": "m1", "role": "assistant",
              "model": "claude-sonnet-5",
              "content": [{ "type": "text", "text": "Reading the run's log now, and then" }] } }),
      ],
    ),
  }
}

// A Bash call of the send, asked of its own background (`behind`) or run in front of the program.
fn bash_call(at: i64, behind: bool) -> Value {
  json!({ "type": "assistant", "timestamp": stamp(at), "message": { "id": "m1", "role": "assistant",
          "content": [{ "type": "tool_use", "id": "toolu_long", "name": "Bash",
                        "input": { "command": "bmo testbed run -- cargo test --workspace",
                                   "run_in_background": behind } }] } })
}

// The rows the send is taken up from: its execution, still open and standing on the place, and its liveness
// row, left by the process before this one.
async fn open_rows(scratch: &Scratch, place: &Place, name: &str, job: i64, pane: &str, program: u32) {
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ($1, $2)"#,
      vec![
        format!("door-{job}").into(),
        json!({ "id": format!("door-{job}"), "agent": name, "line": "worker", "provider": "claude-code",
                "state": "running", "startedAt": now_ms() - 60_000, "endedAt": null, "paneId": pane,
                "resident": { "place": place.path, "pid": program } })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "opened_at",
           "written_at", "ending", "ended_at")
         VALUES ($1, $2, 'worker', 's', 'working', $3, $3, 'restarted', $3)"#,
      vec![format!("door-{job}").into(), format!("job-{job}").into(), now_ms().into()],
    )
    .await;
}

/// A job whose send a restart left for this server to take up again, its program in `shape` and herdr reading
/// it as `status`. Its program is taken down with it.
struct Resting {
  scratch: Scratch,
  herdr: HerdrModel,
  pane: String,
  program: std::process::Child,
  place: std::path::PathBuf,
  _ground: Arc<Ground>,
  _home: tempfile::TempDir,
}

impl Drop for Resting {
  fn drop(&mut self) {
    let _ = self.program.kill();
    let _ = self.program.wait();
  }
}

impl Resting {
  /// The job's program ended and the watch that took its send up waited out: it hands the send back, writing
  /// into the store as it goes, and takes the send's place away last. A copy dropped before that would leave the
  /// watch writing into a database that is gone, on this test's runtime, while the next store is used.
  async fn ended(mut self) {
    let _ = self.program.kill();
    let _ = self.program.wait();

    let place = self.place.clone();

    until("the watch never let the ended send go", || !place.exists()).await;
  }

  // What the program was given, by either road words reach a pane.
  fn given(&self) -> Vec<(String, String)> {
    self.herdr.prompts().into_iter().chain(self.herdr.typed()).collect()
  }

  /// What herdr reads the program as, from here on.
  fn reads(&self, status: &str) {
    self.herdr.agent_status(&self.pane, status);
  }

  // The words said to the job, answered with what became of them.
  async fn say(&self, job: i64, words: &str) -> job_words::Said {
    let db = self.scratch.db().clone();
    let kept = job_words::named(&db, job).await.unwrap().unwrap();

    job_words::say(&db, &NoGate, &kept, words, "owner", None).await.unwrap().unwrap()
  }

  // Every word still kept for the job, as its next send would carry them.
  async fn kept_for_next(&self, job: i64) -> Option<String> {
    let db = self.scratch.db().clone();

    job_words::carried(&db, &NoGate, job).await.text
  }
}

async fn stood_up(job: i64) -> Resting {
  stood_in(job, "idle", Shape::RestingOnWork).await
}

async fn stood_in(job: i64, status: &str, shape: Shape) -> Resting {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let seeded = seeded(scratch.db(), home.path()).await;

  deepseek_balance(&seeded, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let config = home.path().join("config");

  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr = HerdrModel::stand(config.join("herdr").join("herdr.sock"));
  let at = |path: &std::path::Path| path.to_string_lossy().into_owned();
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), at(home.path())),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
      ("XDG_CONFIG_HOME".to_owned(), at(&config)),
      ("BMO_DEPLOY_DIR".to_owned(), crate::ROOT.to_owned()),
    ],
    home.path().join("data"),
  );
  let service = common::service(&scratch, &[("AGENCY_SOURCE_DIR", at(&home.path().join("source")))]);
  let places = Places::new(
    Ground::new(&service, &machine, Some(herdr::Herdr::there(herdr.socket.clone()))),
    Arc::default(),
  );

  agency_jobs::job_moments::wire(&places.ground);
  let ground = places.ground.clone();
  let session = format!("worker-a@run:{job}");
  let name = apart_places::place_name(&SessionId(session.clone()));

  apart_places::mark(&ground, &name, &SessionId(session.clone()), None).unwrap();

  let (_workspace, pane) = herdr.workspace("a job", Value::Null, None);

  herdr.agent_status(&pane, status);

  let program = std::process::Command::new("sleep").arg("600").spawn().unwrap();
  let place = Place::of(&ground.roots.data, &name);
  let began = now_ms() - 60_000;
  let (transcript, payload) = resting_place(&place, &format!("job-{job}"), began, program.id(), &pane);

  leave(shape, &place, &transcript, &payload, now_ms() - 30_000);

  running_job(&scratch, job, &session, began).await;
  job_slot(&ground, job, true).await;
  open_rows(&scratch, &place, &name, job, &pane, program.id()).await;

  run_pickup::keep(
    scratch.db(),
    &InFlight {
      session,
      run: format!("job-{job}"),
      key: None,
      agent: "worker-a".into(),
      chat_id: Some(7),
      ledger: None,
      job: Some(job),
      seat: None,
      started_at: began,
    },
  )
  .await;

  assert_eq!(run_pickup::at_start(&ground).await.unwrap(), 1, "the send is taken up again");
  assert!(run_pickup::kept(scratch.db(), &format!("job-{job}")).await, "and stays kept");

  Resting {
    scratch,
    herdr,
    pane,
    program,
    place: place.path.clone(),
    _ground: ground,
    _home: home,
  }
}

// Waited on until `done` answers true, for as long as a slow machine may take and no longer.
async fn until(label: &str, mut done: impl FnMut() -> bool) {
  for _ in 0..800 {
    if done() {
      return;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("{label}");
}

// A word said to a job whose program rests on the command it put in its own background goes into that program
// at once, and its round goes on counting that command as before: the word is not carried again by a later
// send, and the job's send still holds the round.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_said_to_a_job_resting_on_its_own_background_work_goes_in_at_once() {
  let job = 88;
  let words = "stop the long run and finish with what you have";
  let stood = stood_up(job).await;
  let run = format!("job-{job}");

  // The watch holds the send, reads its program at rest and waits on the command it left going: the job stands
  // resting, which is what the row's mark says.
  until("the send is never read resting on its own background work", || {
    agency_server::run_waits::parked().contains(&run)
  })
  .await;

  let said = tokio::time::timeout(AT_ONCE, stood.say(job, words))
    .await
    .expect("the word was not put into the resting program");

  assert_eq!(said.outcome, Some(AsideOutcome::Delivered), "the word's own answer: {:?}", said.outcome);
  assert!(said.send.is_some(), "the word went in without a send of the job to carry it");
  assert!(
    stood.given().iter().any(|(_, given)| given.contains(words)),
    "the words never reached the program: {:?}",
    stood.given()
  );

  // The round still waits on the command it left going: the program is read at rest on it all the same.
  until("the resting round stopped counting its background work", || {
    agency_server::run_waits::parked().contains(&run)
  })
  .await;
  assert_eq!(
    stood.kept_for_next(job).await,
    None,
    "a word the program took is not carried again by the job's next send"
  );
  stood.ended().await;
}

// Waited out until the pass that took the send up listens for its run. The pass starts a moment after it is
// launched, and a word said while no door of the run listens is answered as kept — true, and not what this test
// reads: the word it says is the one the watch takes on its next look, so the watch has to be standing first.
async fn listening(run: &str) {
  until("the pass listens for the run it took up", || aside::listens(run)).await;
}

// The same word goes in at once while the program works on a shell command of the send, and while the model
// writes its answer: both are sends the round still holds, and the watch takes the word on either.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_goes_in_at_once_while_the_send_sits_in_a_command_or_an_answer() {
  for (job, shape, said_as) in [
    (89, Shape::InCommand, "a shell command of the send"),
    (90, Shape::Answering, "the model's answer"),
  ] {
    let words = format!("look at {said_as} and go on");
    let stood = stood_in(job, "working", shape).await;

    listening(&format!("job-{job}")).await;

    let said = tokio::time::timeout(AT_ONCE, stood.say(job, &words))
      .await
      .unwrap_or_else(|_| panic!("the word did not go in during {said_as}"));

    assert_eq!(said.outcome, Some(AsideOutcome::Delivered), "{said_as}: {:?}", said.outcome);
    assert!(
      stood.given().iter().any(|(_, given)| given.contains(&words)),
      "{said_as}: the words never reached the program: {:?}",
      stood.given()
    );
    assert_eq!(stood.kept_for_next(job).await, None, "{said_as}: the word was kept again");
    stood.ended().await;
  }
}

// Where the program cannot take a word now — its send stands on a person's answer — the speaker is answered at
// once that it did not go in, with when it will be taken, and the word stays kept for the look that can.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_that_cannot_go_in_now_is_answered_at_once_with_when_it_will_be_taken() {
  let job = 91;
  let words = "mend the run";
  let stood = stood_up(job).await;

  until("the send is never read resting on its own background work", || {
    agency_server::run_waits::parked().contains(&format!("job-{job}"))
  })
  .await;

  // The program holds a question for a person: no word goes in, resting as it is.
  stood.reads("blocked");

  let said = tokio::time::timeout(ANSWERED, stood.say(job, words))
    .await
    .expect("the speaker was left without an answer");

  assert_eq!(said.outcome, Some(AsideOutcome::Waiting), "{:?}", said.outcome);
  assert!(
    said.note.contains("waits on a person's answer") && said.note.contains("stay kept"),
    "the answer says why and when: {}",
    said.note
  );
  assert!(
    !stood.given().iter().any(|(_, given)| given.contains(words)),
    "a word the program cannot take never reached it: {:?}",
    stood.given()
  );
  assert!(
    stood.kept_for_next(job).await.is_some(),
    "a word that did not go in stays kept for the send that takes it"
  );
  stood.ended().await;
}

// A word the send cannot take stays kept and the minute pass offers it again, but the log says what became of it
// once: passes that find the same outcome write nothing, and the outcome that changes is written when it does.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_offered_again_by_the_minute_pass_leaves_one_line_while_its_outcome_stands() {
  let job = 92;
  let words = "mend the run";
  let stood = stood_up(job).await;
  let notes = |like: &'static str| {
    let scratch = &stood.scratch;

    async move {
      scratch
        .count(
          r#"SELECT COUNT(*) FROM "agent_log" WHERE "job_id" = $1 AND "kind" = 'note' AND "text" LIKE $2"#,
          vec![job.into(), like.into()],
        )
        .await
    }
  };

  until("the send is never read resting on its own background work", || {
    agency_server::run_waits::parked().contains(&format!("job-{job}"))
  })
  .await;
  stood.reads("blocked");

  let said = tokio::time::timeout(ANSWERED, stood.say(job, words))
    .await
    .expect("the speaker was left without an answer");

  assert_eq!(said.outcome, Some(AsideOutcome::Waiting));

  for _ in 0..5 {
    job_words::offer_kept(stood.scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
  }

  assert_eq!(
    notes("The send waits on a person%").await,
    1,
    "the waiting is said once however many passes offered the word again"
  );

  // The person answers: the next pass's offer is taken, and that is the one line more.
  stood.reads("idle");

  let unhanded = || async {
    stood
      .scratch
      .count(
        r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = $1 AND "handed_at" IS NULL"#,
        vec![job.into()],
      )
      .await
  };

  for _ in 0..800 {
    if unhanded().await == 0 {
      break;
    }

    job_words::offer_kept(stood.scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(unhanded().await, 0, "the word was never taken once the send could");

  // The pass's own task claims the word before it writes the line, so the line is waited for.
  for _ in 0..800 {
    if notes("The send took the words.").await > 0 {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  tokio::time::sleep(Duration::from_millis(300)).await;
  assert_eq!(notes("The send took the words.").await, 1);
  assert_eq!(notes("The send waits on a person%").await, 1);
  stood.ended().await;
}

/// Every provider of this machine's order runs a standing program in a pane and takes words put in while a
/// send works, so each of them is carried through the one watch a resting send waits in, and none of them has
/// a watch of its own that could take a word at rest.
#[test]
fn every_provider_that_takes_words_runs_the_one_program_the_watch_carries() {
  let taking: Vec<(&str, bool)> = providers()
    .into_iter()
    .map(|one| (one.name(), one.declared().resident.as_ref().is_some_and(|one| one.words_mid_send)))
    .collect();

  assert_eq!(taking.len(), 6, "{taking:?}");

  for (name, takes) in taking {
    assert!(takes, "{name} declares no standing program that takes words mid-send");
  }
}
