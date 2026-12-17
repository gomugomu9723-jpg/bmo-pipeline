//! The session a job's review continues (docs/job-review.md, 「The sends the review asks for」; docs/sessions.md,
//! 「A role's session」) on a road other than Claude Code's own: a send answered in a place of its own ends
//! naming the session it answered on, the road, the effort and the command key it went out under, so the
//! review's next send resumes it; the kept session is named again after agency's restart; and where the named
//! session's record is gone, the road already written takes the fresh one over, while a send that keeps no
//! session of its own is as before.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;

use agency_jobs::control::work::launched;
use agency_jobs::job_review::{ReviewSend, keep_resumption, session_left};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::registry::Registration;
use agency_server::door::record::ModelSpend;
use agency_server::herdr_backend::apart_ended;
use agency_server::job_listener::Resumed;
use agency_server::lines::chat::{ChatRun, Door, RoomContext, compose_stand_in};
use agency_server::lines::standing::GatewayModel;
use agency_server::lines::worker::Reasoning;
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::road::Road;
use agency_server::stand_in::Step;
use agency_server::supervisor_run::run::Reply;
use agent_session::{Opened, Outcome, Scope, SpannedAnswer};
use harness_providers::Machine;
use harness_providers::claude_code::ClaudeCode;
use policy::resident_run::RESIDENT_RUN;
use sea_orm::{ConnectionTrait, DatabaseConnection};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::support::grounds::seeded_with;
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;

pub(super) const TAKEN: &str = "flash-next";

// The road of the deployment's own model every send of these tests goes out on.
fn taken() -> Road {
  Road {
    provider: "registered".into(),
    model: TAKEN.into(),
    account: None,
  }
}

// What a send on it answered, as the road's run read it from the program's record.
fn answered(text: &str, session: &str) -> Reply {
  Reply {
    text: text.into(),
    session_id: session.into(),
    mode: "registered".into(),
    model: TAKEN.into(),
    effort: Some("thinking".into()),
    spend: vec![ModelSpend {
      mode: "registered".into(),
      model: TAKEN.into(),
      tokens: 3_000,
      input_tokens: Some(2_500),
      output_tokens: Some(500),
      cache_read_tokens: Some(1_000),
      cache_write_tokens: Some(0),
      cost: 0.002,
    }],
    context_ratio: Some(0.25),
    context_tokens: Some(50_000),
    account: None,
    answers: vec![SpannedAnswer {
      text: text.into(),
      opened: Opened::Handed,
    }],
    compacted: false,
  }
}

// A send answered in a place of its own ends naming the session it answered on, the road and the effort it
// went out on, and its answer whole: what its job's next send resumes it by.
#[test]
fn a_send_answered_in_a_place_apart_ends_naming_the_session_it_answered_on() {
  let reply = answered("Stage one is done.", "s-1");
  let apart = agent_session::Apart {
    provider: "registered".into(),
    model: TAKEN.into(),
    effort: Some("high".into()),
    cwd: "/checkouts/helper".into(),
    ..Default::default()
  };

  let end = apart_ended("job-41", &taken(), &apart, &reply);

  assert_eq!((end.run.as_str(), end.outcome), ("job-41", Outcome::Answered));
  assert_eq!(end.answer.as_deref(), Some("Stage one is done."));
  assert_eq!(end.answers, reply.answers, "the round's answers stand on the end");

  let kept = end.reply.expect("the end carries the record its answer read");
  assert_eq!(kept.session_id.as_deref(), Some("s-1"), "the end names the session it answered on");
  assert_eq!((kept.mode.as_str(), kept.model.as_deref()), ("registered", Some(TAKEN)));
  assert_eq!((kept.context_tokens, kept.context_ratio), (Some(50_000), Some(0.25)));
  assert_eq!(kept.spend.len(), 1);
  assert_eq!((kept.spend[0].input_tokens, kept.spend[0].output_tokens), (Some(2_500), Some(500)));

  let went = end.went_out.expect("the end names the road it went out on");
  assert_eq!(
    (went.provider.as_str(), went.model.as_str(), went.effort.as_deref()),
    ("registered", TAKEN, Some("high")),
    "the effort the send's command was composed at, which its next send is asked at too"
  );
}

// An end whose reply names no session keeps none for the review. This is what let every send of a job on a
// road whose end dropped the record its answer read open a new session, whole review before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_end_that_names_no_session_keeps_none_for_the_review() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();

  standing_on_registered(&scratch, home.path(), 43, 430).await;

  session_left(
    scratch.db(),
    43,
    &taken(),
    &agent_session::SendEnd::answered_of("job-43", "done", vec![]),
  )
  .await;

  let row = store::one(scratch.db(), r#"SELECT "review_session" FROM "jobs" WHERE "id" = 43"#, vec![])
    .await
    .unwrap()
    .unwrap();

  assert_eq!(
    row.try_get::<Option<String>>("", "review_session").unwrap(),
    None,
    "an end that names no session leaves the job none to resume"
  );
}

// A job on a registered road keeps the session its send answered on, and the review's next send goes out on
// it named: the session, the road, the effort and the command key stand in the kept record (docs/job-review.md,
// 「The sends the review asks for」). Until the end names its session, every send of the job opens a new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_a_registered_road_keeps_its_session_and_the_review_resumes_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;

  standing_on_registered(&scratch, home.path(), 41, 410).await;

  // The send the job's first stage answered, in a place of its own on the registered road.
  let end = apart_ended("job-41", &taken(), &job_apart_high(), &answered("Stage one is done.", "s-1"));
  session_left(scratch.db(), 41, &taken(), &end_with_prefix(end, "key-1")).await;

  let kept = review_session(scratch.db(), 41).await;
  assert_eq!(
    (kept["provider"].as_str(), kept["model"].as_str(), kept["session"].as_str()),
    (Some("registered"), Some(TAKEN), Some("s-1")),
    "{kept}"
  );
  assert_eq!(
    (kept["effort"].as_str(), kept["prefix"].as_str()),
    (Some("high"), Some("key-1")),
    "{kept}"
  );

  // The review asks the next send: it goes out on the session the last send answered on, named and keyed,
  // never a fresh one.
  let left: Resumed = serde_json::from_value(kept.clone()).unwrap();
  let sessions = StandIn::answering(&[("Stage two is done.", "s-1")]);

  launched(
    &ground,
    Some(sessions.clone()),
    41,
    Some(ReviewSend {
      words: "Do stage two now.".into(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send went out");

  let Scope::Apart(apart) = sessions.started.lock().unwrap()[0].scope.clone() else {
    panic!("a job's send goes on an apart session")
  };
  assert_eq!((apart.provider.as_str(), apart.model.as_str()), ("registered", TAKEN));
  assert_eq!(apart.resume.as_deref(), Some("s-1"), "the review's send resumes the job's own session");
  assert_eq!(apart.resume_prefix.as_deref(), Some("key-1"), "and carries the key it was opened under");
  assert!(!apart.fresh, "the job's later send opens no fresh session");

  // The send answered on that same session: the job keeps it for its next send.
  let kept = review_session(scratch.db(), 41).await;
  assert_eq!(kept["session"].as_str(), Some("s-1"), "{kept}");
}

// A stage's send whose kept seats cannot be read ends as an error naming the job and the column, rather than going
// out on a seat the job did not take.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_whose_kept_seats_cannot_be_read_ends_naming_the_column() {
  for column in ["stage_seats", "stage_taken"] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let (_peers, vars) = crate::support::peers::stand().await;
    let ground = seeded_with(scratch.db(), home.path(), &vars).await;

    standing_on_registered(&scratch, home.path(), 43, 430).await;
    scratch
      .run(
        &format!(r#"UPDATE "jobs" SET "review_stage" = 2, "{column}" = 'not json' WHERE "id" = 43"#),
        vec![],
      )
      .await;

    let sessions = StandIn::answering(&[("Never asked.", "s-1")]);
    let why = launched(
      &ground,
      Some(sessions.clone()),
      43,
      Some(ReviewSend {
        words: "Do stage two now.".into(),
        resume: None,
        fresh: true,
      }),
    )
    .await
    .expect_err("the send is refused");

    assert!(why.contains("job 43") && why.contains(column), "{column}: {why}");
    assert!(sessions.started.lock().unwrap().is_empty(), "{column}: nothing went out");
  }
}

// A job that goes out again after agency's restart keeps the session its program worked in, read off the
// execution row and the transcript it left, and its next send names it again (docs/sessions.md, 「A restart
// hands the session over」).
#[tokio::test(flavor = "multi_thread")]
async fn a_registered_job_resumed_after_a_restart_goes_on_in_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;

  standing_on_registered(&scratch, home.path(), 42, 420).await;
  scratch
    .run(r#"UPDATE "jobs" SET "owed_words" = 'the stage''s words' WHERE "id" = 42"#, vec![])
    .await;

  // The pickup of the send whose program did not outlive the restart: the session its transcript names, on
  // the road its execution row names.
  let written = Resumed {
    account: None,
    provider: "registered".into(),
    model: TAKEN.into(),
    session: "s-9".into(),
    effort: None,
    prefix: None,
  };
  keep_resumption(scratch.db(), 42, &written, &RESIDENT_RUN.resumed_words).await;

  let kept = review_session(scratch.db(), 42).await;
  assert_eq!((kept["provider"].as_str(), kept["session"].as_str()), (Some("registered"), Some("s-9")));

  let left: Resumed = serde_json::from_value(kept).unwrap();
  let sessions = StandIn::answering(&[("Carried on.", "s-9")]);

  launched(
    &ground,
    Some(sessions.clone()),
    42,
    Some(ReviewSend {
      words: "Carry on with the stage.".into(),
      resume: Some(left),
      fresh: false,
    }),
  )
  .await
  .unwrap()
  .expect("the send went out");

  let Scope::Apart(apart) = &sessions.started.lock().unwrap()[0].scope else {
    panic!("an apart session")
  };

  assert_eq!(apart.resume.as_deref(), Some("s-9"), "the restarted job names the session it worked in");
}

fn running_plan() -> Vec<String> {
  agency_jobs::pipeline_graph::default()
    .node
    .iter()
    .map(|node| node.instruction.clone())
    .collect()
}

// A job that says its work is done in a send of its review passes once that send's end is heard: the word stands
// through the send's own end, which reads it before anything lets it go, and agency's own review passes on it
// (docs/job-review.md, 「The worker's word that the work is done」).
#[tokio::test(flavor = "multi_thread")]
async fn a_word_said_in_a_review_step_stands_through_the_send_s_end() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let review = &policy::job_review::JOB_REVIEW;

  standing_on_registered(&scratch, home.path(), 43, 430).await;
  agency_server::queue::settings::set(
    scratch.db(),
    agency_server::notice_settings::ORDERER_EXAMINES_ROW,
    "false",
  )
  .await
  .unwrap();
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'question', "review_check" = 'promises',
           "review_words" = 'Stage two is done.', "review_stages" = $1, "review_stage" = 3, "review_round" = 1
         WHERE "id" = 43"#,
      vec![json!(running_plan())
        .to_string()
        .into()],
    )
    .await;
  agency_jobs::job_review::say_done(&ground, 43, None, Vec::new(), Vec::new(), None)
    .await
    .expect("the word that the work is done is kept");

  let sessions = StandIn::answering(&[("Nothing is left.", "s-1")]);

  agency_jobs::control::work::carry_review_send(
    ground.clone(),
    Some(sessions),
    43,
    ReviewSend {
      words: review.self_question.clone(),
      resume: None,
      fresh: false,
    },
  )
  .await;
  agency_jobs::job_review::self_review(ground.clone(), None).await;

  let state = scratch
    .db()
    .query_one(sea_orm::Statement::from_string(
      sea_orm::DatabaseBackend::Postgres,
      r#"SELECT "state" FROM "jobs" WHERE "id" = 43"#.to_owned(),
    ))
    .await
    .unwrap()
    .and_then(|row| row.try_get::<String>("", "state").ok());

  assert_eq!(
    state.as_deref(),
    Some("ended"),
    "the word stood through the send's end, so the work passed"
  );
}

// Words said into a job are told by the end of the send they came in, and an answer after it carries none of them:
// each send's own end reads which words its reports already told (docs/agent-control.md, 「Words for a running
// job」).
#[tokio::test(flavor = "multi_thread")]
async fn words_said_into_a_job_are_told_by_one_send_s_end_alone() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let kept = |column: &'static str| {
    let db = scratch.db().clone();

    async move {
      db.query_one(sea_orm::Statement::from_string(
        sea_orm::DatabaseBackend::Postgres,
        format!(r#"SELECT "{column}" AS "kept" FROM "jobs" WHERE "id" = 44"#),
      ))
      .await
      .unwrap()
      .and_then(|row| row.try_get::<Option<String>>("", "kept").ok().flatten())
      .unwrap_or_default()
    }
  };

  standing_on_registered(&scratch, home.path(), 44, 440).await;
  scratch
    .run(
      r#"INSERT INTO "agent_log" ("agent", "run", "at", "kind", "name", "text", "job_id")
         VALUES ('helper', 'job-44', 1, 'prompt', 'word', 'rebase onto main before you close', 44)"#,
      vec![],
    )
    .await;

  for (send, answer) in [("work", "Stage two is done."), ("question", "Nothing is left.")] {
    scratch
      .run(
        r#"UPDATE "jobs" SET "state" = 'running', "review_step" = $1, "review_stages" = $2, "review_stage" = 2,
             "review_round" = 1, "review_check" = 'promises', "review_words" = COALESCE("review_words", '')
           WHERE "id" = 44"#,
        vec![
          send.into(),
          json!(running_plan())
            .to_string()
            .into(),
        ],
      )
      .await;
    agency_jobs::control::work::carry_review_send(
      ground.clone(),
      Some(StandIn::answering(&[(answer, "s-1")])),
      44,
      ReviewSend {
        words: "Go on.".into(),
        resume: None,
        fresh: false,
      },
    )
    .await;
  }

  assert!(
    kept("review_words").await.contains("rebase onto main before you close"),
    "the report of the send the words came in tells them"
  );

  let told: Value = serde_json::from_str(&kept("review_told").await).unwrap_or(Value::Null);

  // The review line names what was heard and not the words themselves, which the report holds whole.
  assert_eq!(told["heard"], "answer", "{told}");
  assert!(told.get("words").is_none(), "the told record carries no words: {told}");
}

// A stage moved while its handed-over send is at work goes on in a new session opened on the words the cut send
// went out with, its answer dropped, once, though the send itself ended naming a session of its own
// (docs/job-review.md, 「A stage moved to another seat」).
#[tokio::test(flavor = "multi_thread")]
async fn a_moved_stage_opens_its_new_session_on_the_words_its_send_went_out_with_once() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = std::sync::Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let handoff = "The schema is migrated; the handler tests are what is left.";
  let words = "# item 450\n\nDo the work.\n\nStage two: write the handlers.";

  standing_on_registered(&scratch, home.path(), 45, 450).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'work', "review_stages" = $1, "review_stage" = 2,
           "review_round" = 1
         WHERE "id" = 45"#,
      vec![json!(running_plan())
        .to_string()
        .into()],
    )
    .await;

  let sessions = StandIn::answering(&[(handoff, "s-1"), ("Carrying on.", "s-2")]);

  *sessions.moving.lock().unwrap() = Some((scratch.db().clone(), 45));
  agency_jobs::control::work::carry_review_send(
    ground.clone(),
    Some(sessions.clone()),
    45,
    ReviewSend {
      words: words.into(),
      resume: None,
      fresh: true,
    },
  )
  .await;

  let sends = sessions.sends();

  assert_eq!(sends.len(), 2, "the moved stage's send went out again: {sends:?}");

  let again = &sends[1];

  assert_eq!(again.1, None, "the new seat's session resumes none");
  assert!(
    again.2.contains("Stage two: write the handlers."),
    "the new session opens on its words: {}",
    again.2
  );
  assert_eq!(again.2.matches("Do the work.").count(), 1, "the job's prompt stands once: {}", again.2);
  assert_eq!(again.2.matches("Stage two: write the handlers.").count(), 1, "{}", again.2);
  assert!(!again.2.contains(handoff), "the cut send's answer is dropped: {}", again.2);
  assert!(!again.2.contains("could not be resumed"), "{}", again.2);
}

// The registration the tests' jobs run on, offered at one node, the worker role's order put on it at the
// effort its sends are composed at, and the job of the item pinned to it, under review.
pub(super) async fn standing_on_registered(scratch: &Scratch, home: &std::path::Path, id: i64, item: i64) {
  let now = now_ms();

  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  std::fs::create_dir_all(home.join("helper")).unwrap();
  crate::support::git::git(&["-C", &crate::support::git::at(&home.join("helper")), "init", "--quiet"]);
  scratch
    .run(
      r#"INSERT INTO "registered_models" ("name", "label", "model", "context_tokens", "answer_tokens",
            "thinking", "walked", "added_at", "keeps_research")
         VALUES ('flash-next', 'Flash Next', 'flash-next', 200000, 8000, 1, 0, 1, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "registered_model_addresses" ("registration", "node", "position", "url", "key_owned")
         VALUES ('flash-next', 'n1', 1, 'http://[::1]:9/v1/chat/completions', 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'registered', "model" = 'flash-next' WHERE "name" = 'worker-01'"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "roles" SET "provider_order" = $1 WHERE "name" = 'worker'"#,
      vec![
        json!([ { "provider": "registered", "model": TAKEN, "effort": "high" } ])
          .to_string()
          .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'helper', 'running', $3, $3)"#,
      vec![id.into(), item.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "state", "started_at", "prompt", "item_agent", "item_provider", "item_model")
         VALUES ($1, $2, 1, 'harness', $1, 'helper', $3, 'reviewing', $4, $5, 'worker-01', 'registered', $6)"#,
      vec![
        id.into(),
        item.into(),
        format!("job-{id}").into(),
        now.into(),
        format!("# item {item}\n\nDo the work.").into(),
        TAKEN.into(),
      ],
    )
    .await;
}

// The apart scope of a job pinned to the registered road, at the effort its order names.
fn job_apart_high() -> agent_session::Apart {
  agent_session::Apart {
    provider: "registered".into(),
    model: TAKEN.into(),
    effort: Some("high".into()),
    cwd: "/checkouts/helper".into(),
    ..Default::default()
  }
}

// The end of a send whose command stood under the key given, as the backend hands it with it.
fn end_with_prefix(mut end: agent_session::SendEnd, prefix: &str) -> agent_session::SendEnd {
  end.prefix = Some(prefix.to_owned());
  end
}

// The session the job's review keeps, as its row holds it.
async fn review_session(db: &impl ConnectionTrait, id: i64) -> Value {
  let row = store::one(db, r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .unwrap()
    .unwrap_or_else(|| panic!("the job's row"));
  let text: Option<String> = row.try_get("", "review_session").unwrap();

  serde_json::from_str(&text.expect("the session the send left")).expect("it reads")
}

// A ground on a scratch store, or a disconnected one where the road reads nothing.
fn ground_on(db: DatabaseConnection, home: &std::path::Path) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service = Service::new(db, Config::read(|name| variables.get(name).cloned()).unwrap());
  let machine = Machine::with_env(
    [
      ("HOME".to_owned(), home.to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
    ],
    home.join("data"),
  );

  Ground::new(&service, &machine, None)
}

// The registration the composed sends name.
fn registration() -> Registration {
  Registration {
    name: TAKEN.into(),
    label: "Flash Next".into(),
    model: TAKEN.into(),
    context_tokens: Some(200_000),
    answer_tokens: 8_000,
    thinking: true,
    walked: false,
    keeps_research: false,
    card_service: None,
    role_files: false,
    languages: vec![],
    owner_account: None,
    owner_unit: None,
    enabled: true,
    most_runs: None,
    reranker: false,
    addresses: vec![],
  }
}

// The send a role session in a place of its own goes out with, naming a session of its caller's and the
// words that stand where that session cannot be resumed.
fn apart_run(
  home: &std::path::Path,
  prompt: &str,
  resume: Option<&str>,
  resume_else: Option<&str>,
) -> ChatRun {
  std::fs::write(home.join("system.md"), "You work the job.\n").unwrap();
  std::fs::write(home.join("apart.mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
  let system = std::fs::read_to_string(home.join("system.md")).unwrap();

  ChatRun {
    line: "chat",
    agent: "apart-run-1".into(),
    place: "apart-run-1".into(),
    model: TAKEN.into(),
    effort: "high".into(),
    advisor: None,
    tier: None,
    reasoning: Reasoning::default(),
    thinking: true,
    thinking_budget: None,
    system_path: home.join("system.md"),
    system_hash: format!("{:x}", Sha256::digest(system.as_bytes())),
    system_parts: None,
    room: RoomContext {
      chat_id: 0,
      text: String::new(),
      mark: String::new(),
    },
    tools_shown: "Bash,Read".into(),
    tools_allowed: "Bash,Read".into(),
    tools_denied: None,
    tools_kept: None,
    mcp_config: home.join("apart.mcp.json"),
    plugin_dir: None,
    mcp_tools: None,
    prompt: prompt.into(),
    persona_unused: None,
    fold: false,
    ping: false,
    resume: resume.map(str::to_owned),
    resume_else: resume_else.map(str::to_owned),
    opens: None,
    cwd: home.to_string_lossy().into_owned(),
    env: Default::default(),
    cards: Default::default(),
    worker: None,
  }
}

// Where the named session's record stands in the road's keeps the send goes into it on its own words;
// where it is gone the fresh session opens on the words that carry what the old one held, never on the
// bare send words (docs/sessions.md, 「A role's session may continue a session its caller names」;
// docs/job-review.md, 「The sends the review asks for」).
#[tokio::test]
async fn a_gone_named_session_on_a_gateway_road_opens_the_fresh_one_on_the_words_that_carry_it() {
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let scratch = Scratch::new().await;
  let ground = ground_on(scratch.db().clone(), home.path());
  let key = ground.roots.data.join("env/llm-gateway.key");

  std::fs::create_dir_all(key.parent().unwrap()).unwrap();
  std::fs::write(&key, "sk-gateway\n").unwrap();
  std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();

  let records = home.path().join("records");
  let door = Door::Gateway {
    held: Box::new(GatewayModel {
      name: TAKEN.into(),
      label: "Flash Next".into(),
      home: records.clone(),
      context_tokens: 200_000,
      answer_tokens: 8_000,
      thinking: true,
      registration: Some(registration()),
      road: None,
    }),
    placement: None,
  };
  let step = Step {
    provider: "registered".into(),
    model: TAKEN.into(),
    effort: "high".into(),
    thinking: true,
    thinking_budget: None,
    answer_tokens: None,
  };
  let words = "Do stage two now.";
  let carried = "## The last session's handoff\n\nStage one read the field.\n\nDo stage two now.";
  let folder = home.path().to_path_buf();

  // The record stands: the send goes into the session named, on its own words.
  let kept = ClaudeCode::records_under(&records, &folder, "s-old").swap_remove(0);

  std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
  std::fs::write(&kept, "").unwrap();

  let composed = compose_stand_in(
    &ground,
    &ground.machine(),
    &apart_run(home.path(), words, Some("s-old"), Some(carried)),
    &step,
    &door,
    &[],
    1,
  )
  .await
  .unwrap();

  assert_eq!(composed.session, "s-old");
  assert_eq!(composed.prompt, words);
  assert!(
    composed.command.args.windows(2).any(|pair| pair == ["--resume", "s-old"]),
    "{:?}",
    composed.command.args
  );

  // The record gone: the same send opens a session of its own on the words that carry the old one.
  std::fs::remove_file(&kept).unwrap();

  let gone = compose_stand_in(
    &ground,
    &ground.machine(),
    &apart_run(home.path(), words, Some("s-old"), Some(carried)),
    &step,
    &door,
    &[],
    1,
  )
  .await
  .unwrap();

  assert_ne!(gone.session, "s-old");
  assert!(!gone.command.args.iter().any(|arg| arg == "s-old"), "{:?}", gone.command.args);
  assert_eq!(gone.prompt, carried, "the fresh session opens on what the old one held");
}

// The same holds on Claude Code's own road for a run placed in a node's place of its own: a named session
// whose record the login's keeps no longer hold opens the fresh one on the words that carry it.
#[tokio::test]
async fn a_gone_named_session_on_a_claude_code_road_opens_the_fresh_one_on_the_words_that_carry_it() {
  let home = tempfile::tempdir().unwrap();
  let ground = ground_on(DatabaseConnection::Disconnected, home.path());
  let carried = "## The last session's handoff\n\nStage one read the field.\n\nDo stage two now.";
  let composed = compose_stand_in(
    &ground,
    &ground.machine(),
    &apart_run(home.path(), "Do stage two now.", Some("s-gone"), Some(carried)),
    &Step {
      provider: "claude-code".into(),
      model: "claude-sonnet-5".into(),
      effort: "high".into(),
      thinking: true,
      thinking_budget: None,
      answer_tokens: None,
    },
    &Door::Claude { login: None },
    &[],
    1,
  )
  .await
  .unwrap();

  assert_ne!(composed.session, "s-gone");
  assert!(!composed.command.args.iter().any(|arg| arg == "s-gone"), "{:?}", composed.command.args);
  assert_eq!(composed.prompt, carried, "the fresh session opens on what the old one held");
}
