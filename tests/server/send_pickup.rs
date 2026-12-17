//! A send in flight across agency's own restart, picked up again (docs/sessions.md, 「A restart hands the
//! session over」): a job whose send ended in its program's record after the process that sent it went away
//! ends with its report rather than stopped, a chat send's end reaches its caller under its own run with its
//! run closed, a send its program is still working on is waited on, and one no record names ends failed; a
//! job's send adopted at start stands as seen, its slot kept while it goes and given back as it ends; a job's
//! send on a thrown-away session is read from that session's place, which the sweep at start keeps while the
//! send goes on and which is ended with the send, while a job's send no record names is reaped as before; a
//! send on a Claude Code pane, which keeps no record of agency's, is read from the place's run, the hooks'
//! calls and the session's transcript, a job's and a role session's alike; and a job's send put on
//! a thrown-away session is kept in flight while it goes, whatever run the worker's own place holds, so the
//! start after its process went away adopts the job from the row its launch wrote; a job's send in a pane
//! of its own, which no place stands for, keeps its row through every periodic pass while its round goes
//! on and is adopted at start through its execution's liveness row, ending with its round; a job's send
//! read in its hooks' place has the pane of its own it went out in closed once its end is handed back, goes on
//! across the restart while the program of that pane runs though the place records none, and, where that
//! program did not outlive the restart, is let go and its job goes out again on the session the program
//! worked in. A job's send whose end is handed back keeps that session for its review's next send, whether the
//! send answered or ended failed.

use std::collections::HashMap;
use std::sync::Arc;

use agency_jobs::control::work::reap_stale;
use agency_jobs::sessions::JobSessions;
use agency_server::Service;
use agency_server::config::Config;
use agency_server::herdr_backend::SessionChanged;
use agency_server::lines::place::Place;
use agency_server::now_ms;
use agency_server::order_run::dispatch;
use agency_server::places::Ground;
use agency_server::run_pickup::*;
use harness_providers::Machine;
use serde_json::json;

use crate::support::grounds::{deepseek_balance, job_slot, seeded, slot_now};
use crate::support::scratch::Scratch;

fn ground(scratch: &Scratch, home: &std::path::Path) -> Arc<Ground> {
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

  crate::piped::piped(Ground::new(&service, &machine, None))
}

// A line of a pane program's record, as the terminal client appends it.
fn append(place: &Place, line: serde_json::Value) {
  use std::io::Write as _;

  std::fs::create_dir_all(&place.path).unwrap();

  let mut file = std::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(place.path.join("loop.jsonl"))
    .unwrap();

  writeln!(file, "{line}").unwrap();
}

fn started(place: &Place, id: &str, name: &str) {
  append(
    place,
    json!({ "kind": "start", "id": id, "name": name, "title": "a send", "at": 1, "typed": false }),
  );
}

fn answered(place: &Place, id: &str, text: &str) {
  append(
    place,
    json!({ "kind": "answer", "id": id, "text": text, "model": "[\"deepseek\",\"deepseek-flash\"]",
            "usage": { "inputTokens": 10, "outputTokens": 5, "cacheReadTokens": 0 } }),
  );
  append(place, json!({ "kind": "end", "id": id }));
}

fn in_flight(
  run: &str,
  agent: &str,
  chat_id: Option<i64>,
  ledger: Option<i64>,
  job: Option<i64>,
) -> InFlight {
  InFlight {
    session: format!("{agent}@worker"),
    run: run.to_owned(),
    key: None,
    agent: agent.to_owned(),
    chat_id,
    ledger,
    job,
    seat: None,
    started_at: now_ms() - 1_000,
  }
}

#[test]
fn a_kept_send_stands_as_its_programs_record_says() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "agent-a");
  let send = in_flight("chat:5:1", "agent-a", Some(5), None, None);

  assert_eq!(standing(&place, &send), Standing::Lost, "no record names it");

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(
    place.path.join("inbox/000-t.json"),
    json!({ "id": "t", "name": "chat:5:1" }).to_string(),
  )
  .unwrap();
  assert_eq!(standing(&place, &send), Standing::Going, "it waits in the inbox");

  std::fs::remove_file(place.path.join("inbox/000-t.json")).unwrap();
  started(&place, "t", "chat:5:1");
  assert_eq!(standing(&place, &send), Standing::Going, "the program works on it");

  append(&place, json!({ "kind": "progress", "id": "t", "phase": "tool" }));
  answered(&place, "t", "the answer");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "the answer");
      assert_eq!(reply.mode, "deepseek");
    }
    other => panic!("{other:?}"),
  }

  // A later send under another name does not hide this one's end.
  started(&place, "u", "chat:5:2");
  assert!(matches!(standing(&place, &send), Standing::Ended(Came::Answered(_))));
}

// A node checkout's kept send ran in a thrown-away session `base@node@run:<n>`, whose name holds an `@` of
// its own: its place is read from the last one, so the send is adopted from the run's place and not from the
// checkout agent's own. A worker's send of the same checkout, no thrown-away session, still stands for the agent.
#[test]
fn a_kept_send_on_a_node_checkouts_thrown_away_session_is_read_from_its_place() {
  let data = tempfile::tempdir().unwrap();
  let checkout = "bmo-agency@node-1";
  let apart = agent_session::SessionId(format!("{checkout}@run:5"));

  assert!(
    agency_server::herdr_backend::is_apart(&apart),
    "the run marker reads after the checkout's own @"
  );

  let kept = InFlight {
    session: apart.0.clone(),
    ..in_flight("job-9", checkout, Some(7), None, Some(9))
  };

  assert_eq!(
    place_name_of(data.path(), &kept),
    agency_server::apart_places::place_name(&apart),
    "the kept send is named by its thrown-away session's place"
  );

  let worker = InFlight {
    session: format!("{checkout}@worker"),
    ..in_flight("job-9", checkout, Some(7), None, Some(9))
  };

  assert_eq!(place_name_of(data.path(), &worker), checkout, "a worker's send stands for its agent");
}

#[test]
fn a_send_put_in_after_others_under_the_same_name_stands_as_its_own_lines_say() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "search-9-rounds");

  started(&place, "a", "research-9");
  answered(&place, "a", "the first round");
  assert!(matches!(
    standing_after(&place, "research-9", 0),
    Standing::Ended(Came::Answered(reply)) if reply.text == "the first round"
  ));
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Lost, "the second never went in");

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(
    place.path.join("inbox/000-b.json"),
    json!({ "id": "b", "name": "research-9" }).to_string(),
  )
  .unwrap();
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Going, "it waits in the inbox");
  assert_eq!(standing_after(&place, "research-9", 2), Standing::Lost, "no third went in");

  std::fs::remove_file(place.path.join("inbox/000-b.json")).unwrap();
  started(&place, "b", "research-9");
  assert_eq!(standing_after(&place, "research-9", 1), Standing::Going, "the program works on it");

  answered(&place, "b", "the final round");
  assert!(matches!(
    standing_after(&place, "research-9", 1),
    Standing::Ended(Came::Answered(reply)) if reply.text == "the final round"
  ));
}

#[tokio::test]
async fn a_job_whose_send_ended_after_the_restart_ends_with_its_report_and_a_chat_send_reaches_its_caller()
{
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let old = now_ms() - 20 * 60 * 1000;
  let worker = Place::of(&ground.roots.data, "worker-a");
  let chat = Place::of(&ground.roots.data, "agent-a");
  let mut ended = ground.events.subscribe::<SessionChanged>();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_id", "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (1, 0, 'harness', 60, 'worker-a', 600, 'job-6', 7, 'running', $1, 'six')"#,
      vec![old.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "runs" ("agent", "work_unit", "depth", "started_at", "id") VALUES
           ('worker-a', 'job-6', 0, $1, 600), ('agent-a', 'chat:5:1', 0, $1, 601)"#,
      vec![old.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES (60, 1, 'harness', 'worker-a', 'running', $1, $1)"#,
      vec![now_ms().into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('job-execution', $1)"#,
      vec![
        json!({
          "id": "job-execution", "agent": "worker-a", "line": "worker", "provider": "deepseek",
          "state": "running", "startedAt": old, "endedAt": null,
          "inboxSend": { "id": "j", "name": "job-6" },
        })
        .to_string()
        .into(),
      ],
    )
    .await;

  let job_id = store::one(scratch.db(), r#"SELECT "id" FROM "jobs" WHERE "run_name" = 'job-6'"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get::<i64>("", "id")
    .unwrap();

  keep(scratch.db(), &in_flight("job-6", "worker-a", Some(7), None, Some(job_id))).await;
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-a".into(),
      ..in_flight("chat:5:1", "agent-a", Some(5), Some(601), None)
    },
  )
  .await;
  started(&worker, "j", "job-6");
  answered(&worker, "j", "The job's report.");
  started(&chat, "c", "chat:5:1");
  answered(&chat, "c", "The room's answer.");

  // The pass that ends a job left running leaves one whose send is kept to the pickup.
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(at_start(&ground).await.unwrap(), 2);

  let job = store::one(
    scratch.db(),
    r#"SELECT "state", "outcome", "report" FROM "jobs" WHERE "id" = $1"#,
    vec![job_id.into()],
  )
  .await
  .unwrap()
  .unwrap();

  // An answered send puts the job under its review with its report (docs/job-review.md).
  assert_eq!(job.try_get::<String>("", "state").unwrap(), "reviewing");
  assert_eq!(job.try_get::<Option<String>>("", "outcome").unwrap(), None);
  assert_eq!(job.try_get::<String>("", "report").unwrap(), "The job's report.");

  let run = |id: i64| {
    let db = scratch.db();
    async move {
      store::one(db, r#"SELECT "finished_at", "outcome" FROM "runs" WHERE "id" = $1"#, vec![id.into()])
        .await
        .unwrap()
        .unwrap()
    }
  };

  assert_eq!(run(600).await.try_get::<String>("", "outcome").unwrap(), "answered");
  assert_eq!(run(601).await.try_get::<String>("", "outcome").unwrap(), "answered");

  let execution = store::one(
    scratch.db(),
    r#"SELECT "body" FROM "agent_executions" WHERE "id" = 'job-execution'"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get::<String>("", "body")
  .unwrap();

  assert!(
    execution.contains("\"endedAt\":") && !execution.contains("\"endedAt\":null"),
    "{execution}"
  );

  let mut ends = vec![];

  while let Some(changed) = ended.ready() {
    if let Some(end) = changed.end {
      ends.push((changed.session, changed.run, end.answer));
    }
  }

  ends.sort();
  assert_eq!(
    ends,
    [
      ("agent-a".to_owned(), "chat:5:1".to_owned(), Some("The room's answer.".to_owned())),
      ("worker-a@worker".to_owned(), "job-6".to_owned(), Some("The job's report.".to_owned())),
    ]
  );
  assert!(
    in_flight_sends(&scratch).await.is_empty(),
    "no send stays kept once its end is handed back"
  );
}

// "a send that waited for its node's link ends failed at the start, its reason saying so, and its mark goes with it"
#[tokio::test]
async fn a_send_that_waited_for_its_node_s_link_ends_failed_at_the_start_saying_so_and_its_mark_goes_with_it()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let mut ended = ground.events.subscribe::<SessionChanged>();

  keep(
    scratch.db(),
    &InFlight {
      session: "u7".into(),
      ..in_flight("chat:7:1", "u7", Some(7), None, None)
    },
  )
  .await;
  mark_node_wait(scratch.db(), "chat:7:1", Some("pc-7")).await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  let lost = ended.next().await.unwrap();
  let lost_end = lost.end.clone().expect("an end");

  assert_eq!((lost.session.as_str(), lost.run.as_str()), ("u7", "chat:7:1"));
  assert!(lost_end.answer.is_none(), "{lost:?}");
  assert!(
    lost_end.reason.as_deref().is_some_and(|why| why.contains("waited for pc-7's link")),
    "{lost:?}"
  );
  assert!(in_flight_sends(&scratch).await.is_empty());
  assert_eq!(node_waited(scratch.db(), "chat:7:1").await, None);
}

// "a stop from the shell confirms a send gone only once agency no longer keeps it"
#[tokio::test]
async fn a_stop_from_the_shell_confirms_a_send_gone_only_once_agency_no_longer_keeps_it() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let gone = |run| agency_server::verbs::run_stop::send_gone(db, run, std::time::Duration::ZERO);

  assert!(gone("chat:7:2").await, "a send not kept is gone at once");

  keep(db, &in_flight("chat:7:2", "u7", Some(7), None, None)).await;

  let looking = {
    let db = db.clone();

    tokio::spawn(async move {
      agency_server::verbs::run_stop::send_gone(&db, "chat:7:2", std::time::Duration::ZERO).await
    })
  };

  // The stop looks again and again while the send is kept, and confirms nothing meanwhile.
  for _ in 0..3 {
    assert!(kept(db, "chat:7:2").await);
  }

  assert!(!looking.is_finished(), "a send still kept is not confirmed gone");

  forget(db, "chat:7:2", "it ended").await;

  assert!(looking.await.unwrap());
}

async fn in_flight_sends(scratch: &Scratch) -> Vec<InFlight> {
  agency_server::run_pickup::in_flight(scratch.db()).await.unwrap()
}

#[tokio::test]
async fn a_send_still_working_is_waited_on_and_one_no_record_names_ends_failed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let chat = Place::of(&ground.roots.data, "agent-b");
  let mut ended = ground.events.subscribe::<SessionChanged>();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  std::fs::create_dir_all(&chat.path).unwrap();
  std::fs::write(
    chat.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-b".into(),
      ..in_flight("chat:5:3", "agent-b", Some(5), None, None)
    },
  )
  .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "agent-c".into(),
      ..in_flight("chat:5:4", "agent-c", Some(5), None, None)
    },
  )
  .await;
  started(&chat, "w", "chat:5:3");

  assert_eq!(at_start(&ground).await.unwrap(), 2);

  let lost = ended.next().await.unwrap();
  let lost_end = lost.end.clone().expect("an end");

  assert_eq!((lost.session.as_str(), lost.run.as_str()), ("agent-c", "chat:5:4"));
  assert!(lost_end.answer.is_none() && lost_end.reason.is_some(), "{lost:?}");

  answered(&chat, "w", "Worth the wait.");

  let waited = tokio::time::timeout(std::time::Duration::from_secs(10), ended.next())
    .await
    .unwrap()
    .unwrap();
  let waited_end = waited.end.clone().expect("an end");

  assert_eq!((waited.session.as_str(), waited.run.as_str()), ("agent-b", "chat:5:3"));
  assert_eq!(waited_end.answer.as_deref(), Some("Worth the wait."));

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test]
async fn a_send_whose_program_died_is_closed_and_its_room_freed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let place = Place::of(&ground.roots.data, "agent-dead");
  let send = in_flight("chat:7:1", "agent-dead", Some(7), None, None);
  let mut ended = ground.events.subscribe::<SessionChanged>();

  std::fs::create_dir_all(&place.path).unwrap();
  std::fs::write(
    place.path.join("run.json"),
    json!({ "name": "chat:7:1", "title": "a send", "person": false,
            "startedAt": now_ms() - 1_000, "endedAt": null })
    .to_string(),
  )
  .unwrap();
  let _ = store::run(
    scratch.db(),
    r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('dead-execution', $1)"#,
    vec![
      json!({
        "id": "dead-execution", "agent": "agent-dead", "line": "chat", "provider": "deepseek",
        "startedAt": now_ms() - 1_000, "endedAt": null,
        "inboxSend": { "name": "chat:7:1" },
        "resident": { "place": place.path.to_string_lossy(), "pid": 99999999, "birth": "gone" }
      })
      .to_string()
      .into(),
    ],
  )
  .await;
  keep(scratch.db(), &send).await;

  assert_eq!(reap_dead(&ground).await, 1);
  assert!(in_flight_sends(&scratch).await.is_empty(), "the room's send is freed");
  let run = agency_server::door::place_run::read_run(&place.path).unwrap();
  assert!(run.ended_at.is_some(), "the run carries its end");
  let changed = ended.ready().expect("the send's end is published");
  let end = changed.end.expect("an end");
  assert_eq!(changed.session, "agent-dead@worker");
  assert!(matches!(end.outcome, agent_session::Outcome::Failed));
  assert!(end.reason.unwrap_or_default().contains("died silent"));
}

// A send this process still carries is its own end's to close: its walk goes from one road to the next under
// the same run, and the place's run ends between them — a failed request ending the first road's send — while
// the send goes on (docs/sessions.md, 「A send whose program dies」).
#[tokio::test]
async fn a_send_this_process_carries_is_left_to_its_own_end_though_its_place_s_run_ended() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let place = Place::of(&ground.roots.data, "agent-walking");
  let send = in_flight("chat:8:1", "agent-walking", Some(8), None, None);
  let mut ended = ground.events.subscribe::<SessionChanged>();

  agency_server::door::place_run::begin_run(
    &place.path,
    "chat:8:1",
    "a send",
    now_ms() - 1_000,
    Default::default(),
  )
  .unwrap();
  agency_server::door::place_run::record_call(
    &place.path,
    agency_server::lines::place::FAILURE_KIND,
    &json!({ "hook_event_name": "StopFailure", "error": "server_error",
             "last_assistant_message": "API Error: 503 Service is too busy" }),
    now_ms(),
    false,
    None,
  )
  .unwrap();
  assert!(agency_server::door::place_run::read_run(&place.path).unwrap().ended_at.is_some());
  keep(scratch.db(), &send).await;

  let carrying = Carrying::of("chat:8:1");

  assert_eq!(reap_dead(&ground).await, 0);
  assert!(kept(scratch.db(), "chat:8:1").await, "the send going on stays kept");
  assert!(ended.ready().is_none(), "nothing is handed back for it");

  // Once its end has gone, a run left ended in its place is no longer kept.
  drop(carrying);
  assert_eq!(reap_dead(&ground).await, 0);
  assert!(!kept(scratch.db(), "chat:8:1").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_of_a_job_s_send_adopted_at_start_stands_as_seen_and_stays_the_job_s_when_the_send_ends() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let worker = Place::of(&ground.roots.data, "worker-a");
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "room_id", "state", "started_at", "prompt")
         VALUES (31, 1, 0, 'harness', 0, 'worker-a', 'job-31', 7, 'running', $1, 'adopted')"#,
      vec![(now_ms() - 60_000).into()],
    )
    .await;

  // The process before held the job's slot, bound to its run, and left its send going in the program.
  let held = job_slot(&ground, 31, true).await;

  std::fs::create_dir_all(&worker.path).unwrap();
  std::fs::write(
    worker.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(scratch.db(), &in_flight("job-31", "worker-a", Some(7), None, Some(31))).await;
  started(&worker, "j", "job-31");

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // Adopted, its run stands as seen, and the job keeps its slot while the send goes on.
  let leases = dispatch::bound_leases(&ground.db).await.unwrap();

  assert_eq!(leases, vec![(held.token.clone(), "job-31".to_owned(), true)]);
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // The send ends in the program's record: its report goes to the job's review, and the job keeps its agent's
  // seat while it is reviewed, since its agent answers for it until it ends (docs/role-agents.md).
  answered(&worker, "j", "The adopted job's report.");

  let mut state = String::new();

  for _ in 0..80 {
    let job = store::one(scratch.db(), r#"SELECT "state" FROM "jobs" WHERE "id" = 31"#, vec![])
      .await
      .unwrap()
      .unwrap();

    state = job.try_get::<String>("", "state").unwrap();

    if state != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(state, "reviewing");

  let given = slot_now(&ground, &held.token).await;

  assert_eq!((given.state.as_str(), given.ended_by.as_deref()), ("active", None), "{given:?}");

  let _ = program.kill();
  let _ = program.wait();
}

// A job's row a test stands, running since `started_at` under the run `job-<id>` in worker-a's checkout.
async fn running_job(scratch: &Scratch, id: i64, started_at: i64) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "run_name", "room_id", "state", "started_at", "prompt")
         VALUES ($1, 1, 0, 'harness', 0, 'worker-a', $2, 7, 'running', $3, 'apart')"#,
      vec![id.into(), format!("job-{id}").into(), started_at.into()],
    )
    .await;
}

async fn job_state(scratch: &Scratch, id: i64) -> (String, Option<String>) {
  let row =
    store::one(scratch.db(), r#"SELECT "state", "report" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
      .await
      .unwrap()
      .unwrap();

  (row.try_get("", "state").unwrap(), row.try_get("", "report").unwrap())
}

// A thrown-away session's place as the process before left it, marked as the session's own.
fn apart_place(ground: &Ground, session: &str) -> (String, Place) {
  let id = agent_session::SessionId(session.to_owned());
  let name = agency_server::apart_places::place_name(&id);

  agency_server::apart_places::mark(ground, &name, &id, None).unwrap();

  (name.clone(), Place::of(&ground.roots.data, &name))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_on_a_thrown_away_session_is_adopted_from_its_place_and_its_place_ends_with_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 41, now_ms() - 20 * 60 * 1000).await;

  // The process before held the job's slot, bound to its run, and left its send going in the program of
  // the session's own place; another session's place it left carries no send.
  let held = job_slot(&ground, 41, true).await;
  let (adopted, place) = apart_place(&ground, "worker-a@run:13");
  let (idle, _) = apart_place(&ground, "worker-a@run:12");

  std::fs::write(
    place.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": now_ms(), "recent": [] })
    .to_string(),
  )
  .unwrap();
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:13".into(),
      ..in_flight("job-41", "worker-a", Some(7), None, Some(41))
    },
  )
  .await;
  started(&place, "j", "job-41");

  assert_eq!(place_name_of(&data, &in_flight_sends(&scratch).await[0]), adopted);
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The sweep at start ends the place carrying no send and keeps the adopted one.
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(!agency_server::apart_places::is_apart_place(&data, &idle), "the idle place is ended");
  assert!(
    agency_server::apart_places::is_apart_place(&data, &adopted),
    "the adopted place is kept"
  );

  // The pass ending a job left running leaves the adopted one: it stays running with its slot, seen.
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 41).await.0, "running");
  assert_eq!(
    dispatch::bound_leases(&ground.db).await.unwrap(),
    vec![(held.token.clone(), "job-41".to_owned(), true)]
  );
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // The send ends in its place's record: the job ends through its own end path, its slot is given back
  // and the session's place is ended with it.
  answered(&place, "j", "The thrown-away session's report.");

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &adopted) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &adopted),
    "the place ends with its send"
  );
  assert_eq!(
    job_state(&scratch, 41).await,
    ("reviewing".to_owned(), Some("The thrown-away session's report.".to_owned()))
  );

  // Under review the job keeps its agent's seat.
  let given = slot_now(&ground, &held.token).await;

  assert_eq!((given.state.as_str(), given.ended_by.as_deref()), ("active", None), "{given:?}");
  assert!(in_flight_sends(&scratch).await.is_empty());

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test]
async fn a_job_s_send_on_a_thrown_away_session_no_record_names_is_reaped_and_its_place_ended() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 42, now_ms() - 20 * 60 * 1000).await;

  let (name, _) = apart_place(&ground, "worker-a@run:14");

  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:14".into(),
      ..in_flight("job-42", "worker-a", Some(7), None, Some(42))
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(in_flight_sends(&scratch).await.is_empty(), "the lost job's send is left to the reap");
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(!agency_server::apart_places::is_apart_place(&data, &name), "its place is ended");
  assert_eq!(reap_stale(&ground).await.unwrap(), 1);

  let (state, report) = job_state(&scratch, 42).await;

  assert_eq!(state, "stopped");
  assert!(report.unwrap_or_default().starts_with(agency_jobs::control::work::REAPED));
}

// A job's send left in its place's inbox with no program recorded there was never taken: the process that would
// have started its program is gone, so the pickup lets it go for its job to be launched again rather than keeping
// it for a program nobody starts (docs/sessions.md, 「A restart hands the session over」).
#[tokio::test]
async fn a_job_s_send_still_in_its_inbox_with_no_program_is_let_go_at_start() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 43, now_ms() - 20 * 60 * 1000).await;

  let (_, place) = apart_place(&ground, "worker-a@run:15");
  let send = InFlight {
    session: "worker-a@run:15".into(),
    ..in_flight("job-43", "worker-a", Some(7), None, Some(43))
  };

  std::fs::create_dir_all(place.path.join("inbox")).unwrap();
  std::fs::write(place.path.join("inbox/000-w.json"), json!({ "id": "w", "name": "job-43" }).to_string())
    .unwrap();
  keep(scratch.db(), &send).await;

  assert_eq!(standing(&place, &send), Standing::Going, "it waits in the inbox");
  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(
    in_flight_sends(&scratch).await.is_empty(),
    "the send no program took is let go, not kept"
  );
}

// A moment as a Claude Code transcript stamps its lines.
fn stamp(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at).unwrap().to_rfc3339()
}

// Lines appended to a Claude Code session's transcript.
fn transcribe(transcript: &std::path::Path, lines: &[serde_json::Value]) {
  use std::io::Write as _;

  let mut file = std::fs::OpenOptions::new().create(true).append(true).open(transcript).unwrap();

  for line in lines {
    writeln!(file, "{line}").unwrap();
  }
}

// A Claude Code pane's place as the process before left it with a send going: the place's run naming the
// send, the program standing in it, the hooks' start and submit, and the session's transcript holding the
// prompt. Answers the transcript's path and the hooks' payload.
fn claude_code_send(
  place: &Place,
  run: &str,
  began: i64,
  program: u32,
) -> (std::path::PathBuf, serde_json::Value) {
  use agency_server::door::place_run::{begin_run, record_call};

  let identity = agent_host::identity::ProcessIdentity::of(program as i32).unwrap();
  let transcript = place.path.join("session-s.jsonl");
  let payload = json!({ "session_id": "s", "transcript_path": transcript });

  begin_run(&place.path, run, "a send", began, Default::default()).unwrap();
  std::fs::write(
    place.path.join("running.json"),
    json!({ "identity": "one", "pid": identity.pid, "birth": identity.birth, "loop": identity,
            "starts": 1, "startedAt": began, "recent": [], "paneId": "w1:p2" })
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

// The send's answer written to the transcript and its stop recorded by the hooks, which closes the run.
fn claude_code_answers(
  place: &Place,
  transcript: &std::path::Path,
  payload: &serde_json::Value,
  text: &str,
) {
  let at = now_ms();

  transcribe(
    transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(at),
              "message": { "id": "m1", "model": "deepseek-flash",
                           "content": [{ "type": "text", "text": text }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(at + 1) }),
    ],
  );
  agency_server::door::place_run::record_call(&place.path, "stop", payload, at + 2, false, None).unwrap();
}

#[test]
fn a_claude_code_pane_s_send_stands_as_its_place_s_run_and_hooks_say() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "apart-worker-a-run-20");
  let send = InFlight {
    session: "worker-a@run:20".into(),
    ..in_flight("job-20", "worker-a", None, None, Some(20))
  };
  let began = now_ms() - 5_000;
  let transcript = place.path.join("session-s.jsonl");
  let payload = json!({ "session_id": "s", "transcript_path": transcript });

  std::fs::create_dir_all(&place.path).unwrap();
  assert_eq!(standing(&place, &send), Standing::Lost, "no run names it");

  agency_server::door::place_run::begin_run(&place.path, "job-20", "a send", began, Default::default())
    .unwrap();
  assert_eq!(standing(&place, &send), Standing::Lost, "the program never took it");

  agency_server::door::place_run::record_call(&place.path, "submit", &payload, began + 1, false, None)
    .unwrap();
  assert_eq!(standing(&place, &send), Standing::Going, "taken and not closed");

  claude_code_answers(&place, &transcript, &payload, "The report.");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "The report.");
      assert_eq!(reply.session_id.as_deref(), Some("s"));
    }
    other => panic!("{other:?}"),
  }

  let other = InFlight {
    run: "job-21".into(),
    ..send.clone()
  };

  assert_eq!(standing(&place, &other), Standing::Lost, "the place's run is another send's");
}

/// a picked-up send whose stop closed its run before its last answer, written after a tool call, reached the
/// transcript is still going, and once the answer and the end line are there it ends on that last answer alone;
/// a transcript that never gets the end line is read as it stands past the bound
#[test]
fn a_picked_up_send_closed_by_its_stop_ends_on_the_answer_after_its_last_tool_call() {
  use agency_server::door::place_run::{begin_run, record_call};

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  let send = InFlight {
    session: "worker-a@run:40".into(),
    ..in_flight("job-40", "worker-a", None, None, Some(40))
  };
  // A place whose send spoke, called a tool and was answered, and whose stop closed its run at `stopped`.
  let stopped_early = |name: &str, stopped: i64| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-40", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[
        json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } }),
        json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "id": "m1", "content": [
          { "type": "text", "text": "Checking one more thing." },
          { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "echo done" } }] } }),
        json!({ "type": "user", "timestamp": stamp(began + 4), "message": { "content": [
          { "type": "tool_result", "tool_use_id": "t1", "content": "done" }] } }),
      ],
    );
    record_call(&place.path, "stop", &payload, stopped, false, None).unwrap();
    (place, transcript)
  };

  let (place, transcript) = stopped_early("apart-worker-a-run-40", now_ms());

  assert_eq!(
    standing(&place, &send),
    Standing::Going,
    "the last answer has not reached the transcript"
  );

  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 5),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 6) }),
    ],
  );

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => {
      assert_eq!(reply.text, "The report.");
      assert_eq!(reply.answers.last().map(|last| last.text.as_str()), Some("The report."));
    }
    other => panic!("{other:?}"),
  }

  let bound = policy::resident_run::RESIDENT_RUN.hooks_end_wait_ms as i64;
  let (place, _) = stopped_early("apart-worker-a-run-41", now_ms() - bound - 1_000);

  assert!(
    matches!(standing(&place, &send), Standing::Ended(_)),
    "past the bound the transcript is read as it stands"
  );
}

// What Claude Code's hook says of a send its failed request ended, while agency's gateway restarted.
const NO_TABLE: &str = "API Error: 503 the gateway has no table to serve yet";

/// a picked-up send its failed request ended, whose hook reported the failure before the send's steps and its
/// error reached the transcript, ends failed on that failure, never on the words of a step before it; a round one
/// of whose sends wrote its end after its answer keeps that answer whatever failure the place recorded after it
#[test]
fn a_picked_up_send_its_failed_request_ended_ends_on_the_failure_though_only_its_steps_reached_the_transcript()
 {
  use agency_server::door::place_run::{begin_run, record_call};
  use agency_server::lines::place::FAILURE_KIND;

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  let send = InFlight {
    session: "worker-a@run:42".into(),
    ..in_flight("job-42", "worker-a", None, None, Some(42))
  };
  // A place whose send's transcript holds `lines` after its prompt, and whose run the hook of its failed request
  // closed just now.
  let failed_after = |name: &str, lines: &[serde_json::Value]| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });
    let failed = json!({ "session_id": "s", "transcript_path": transcript, "hook_event_name": "StopFailure",
                         "error": "server_error", "last_assistant_message": NO_TABLE });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-42", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } })],
    );
    transcribe(&transcript, lines);
    record_call(&place.path, FAILURE_KIND, &failed, now_ms(), false, None).unwrap();
    place
  };

  let place = failed_after(
    "apart-worker-a-run-42",
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "id": "m1", "content": [
        { "type": "text", "text": "Now let me read the filter bar." },
        { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
      json!({ "type": "user", "timestamp": stamp(began + 4), "message": { "content": [
        { "type": "tool_result", "tool_use_id": "t1", "content": "" }] } }),
    ],
  );

  assert_eq!(
    standing(&place, &send),
    Standing::Ended(Came::Errored {
      error: NO_TABLE.to_owned(),
      kind: Some("server_error".to_owned()),
    }),
    "the step before the failed request is no answer"
  );

  let place = failed_after(
    "apart-worker-a-run-43",
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 3),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 4) }),
    ],
  );

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => assert_eq!(reply.text, "The report."),
    other => panic!("{other:?}"),
  }
}

/// a send in a pane of its own its failed request ended writes its error in the answer's place and no closing
/// line, and its program stands at rest on it: the send ends failed on that error rather than going on for as long
/// as the program stands
#[test]
fn a_send_in_a_pane_of_its_own_resting_on_its_program_s_error_ends_failed_on_it() {
  let home = tempfile::tempdir().unwrap();
  let transcript = home.path().join("session.jsonl");
  let began = now_ms() - 60_000;
  let pane = own_pane_of(&transcript, began);

  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } }),
      json!({ "type": "assistant", "timestamp": stamp(began + 20), "message": { "id": "m1", "content": [
        { "type": "text", "text": "Reading on." },
        { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
      json!({ "type": "user", "timestamp": stamp(began + 30), "message": { "content": [
        { "type": "tool_result", "tool_use_id": "t1", "content": "" }] } }),
    ],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Going, "a step taken, the send goes on");

  transcribe(
    &transcript,
    &[json!({ "type": "assistant", "timestamp": stamp(began + 40), "isApiErrorMessage": true,
              "error": "server_error",
              "message": { "id": "e1", "model": "<synthetic>", "content": [{ "type": "text", "text": NO_TABLE }] } })],
  );
  assert_eq!(
    standing_in_pane(&pane),
    Standing::Ended(Came::Errored {
      error: NO_TABLE.to_owned(),
      kind: Some("server_error".to_owned()),
    })
  );
}

/// a send picked up off its place's hooks, whose stop left the run open on a count expecting a send none is
/// coming for, is over once its program rests on that end over an unchanged transcript, unless background work
/// of its round still goes
#[test]
fn a_picked_up_send_whose_stop_left_its_run_open_is_over_once_its_program_rests_with_nothing_going() {
  use agency_server::door::place_run::{begin_run, record_call};
  use agency_server::door::resident::RoundRest;

  let data = tempfile::tempdir().unwrap();
  let began = now_ms() - 5_000;
  // A place whose send answered and whose stop kept its run open, the round's lines before its answer given.
  let left_open = |name: &str, before_answer: &[serde_json::Value]| {
    let place = Place::of(data.path(), name);
    let transcript = place.path.join("session-s.jsonl");
    let payload = json!({ "session_id": "s", "transcript_path": transcript });

    std::fs::create_dir_all(&place.path).unwrap();
    begin_run(&place.path, "job-30", "a send", began, Default::default()).unwrap();
    record_call(&place.path, "submit", &payload, began + 1, false, None).unwrap();
    transcribe(
      &transcript,
      &[json!({ "type": "user", "timestamp": stamp(began + 2), "message": { "content": "the work" } })],
    );
    transcribe(&transcript, before_answer);
    transcribe(
      &transcript,
      &[
        json!({ "type": "assistant", "timestamp": stamp(began + 4),
                "message": { "id": "m1", "content": [{ "type": "text", "text": "The report." }] } }),
        json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 5) }),
      ],
    );
    record_call(&place.path, "stop", &payload, began + 6, true, None).unwrap();
    place
  };
  let send = InFlight {
    session: "worker-a@run:30".into(),
    ..in_flight("job-30", "worker-a", None, None, Some(30))
  };

  let every = std::time::Duration::from_millis(250);
  let place = left_open("apart-worker-a-run-30", &[]);
  let mut rest = RoundRest::default();

  assert_eq!(standing(&place, &send), Standing::Going, "the stop kept the run open");
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), false, &mut rest, every).is_none(),
    "herdr reads the program working"
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none(),
    "one look at rest is not enough"
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_some()
  );

  let shell = [
    json!({ "type": "assistant", "timestamp": stamp(began + 3), "message": { "content": [
      { "type": "tool_use", "id": "t1", "name": "Bash",
        "input": { "command": "bmo check", "run_in_background": true } }] } }),
    json!({ "type": "user", "timestamp": stamp(began + 3), "message": { "content": [
      { "type": "tool_result", "tool_use_id": "t1", "content": "Command running in background with ID: bcheck1" }] } }),
  ];
  let place = left_open("apart-worker-a-run-31", &shell);
  let mut rest = RoundRest::default();

  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none()
  );
  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, every).is_none(),
    "its shell's notice is still to come"
  );

  // The same round read past the bound on a send that never came, on a wait with no road to the program: the
  // session is ended and its send handed back, and the line the run log carries says what the record counted.
  // A look every 450 seconds puts the silence bound at two looks.
  let place = left_open("apart-worker-a-run-32", &queued_notice());
  let mut rest = RoundRest::default();
  let pace = std::time::Duration::from_secs(450);
  let bound = agency_server::door::resident::kill_looks(pace);

  assert_eq!(bound, 2, "the bound is told in looks at the wait's own pace");

  assert!(
    hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, pace).is_none(),
    "one look of the bound's wait"
  );

  let ended = hook_round_end(&place, &send, hooked_round(&place, &send).as_ref(), true, &mut rest, pace)
    .expect("the session is ended at its bound");

  assert!(matches!(ended, HookEnd::Session(_)), "{ended:?}");
  assert!(ended.line().contains("1 waiting"), "{}", ended.line());
}

// The transcript of a round whose program rested on a notice its program never took up: the notice stands in
// its queue, and nothing else is written.
fn queued_notice() -> Vec<serde_json::Value> {
  vec![json!({
    "type": "queue-operation",
    "operation": "enqueue",
    "timestamp": stamp(now_ms()),
    "content": "<task-notification>\n<task-id>a60</task-id>\n<status>completed</status>\n</task-notification>",
  })]
}

#[test]
fn a_supervisor_s_send_on_a_node_is_read_from_the_transcript_the_link_brought_back() {
  let data = tempfile::tempdir().unwrap();
  let place = Place::of(data.path(), "a-supervisor");
  let send = InFlight {
    session: "a-supervisor@-5".into(),
    ..in_flight("chat:-5:1", "a-supervisor", Some(-5), None, None)
  };
  let began = now_ms() - 5_000;
  let config = data.path().join("env").join("a-login");
  let folder = data.path().join("supervisor-homes").join("a-supervisor");
  // The hooks run here through the home bridge with the program's own payload, which names the node's path.
  let on_node = "/node-root/data/env/a-login/projects/-node-root-folder/s.jsonl";
  let payload = json!({ "session_id": "s", "transcript_path": on_node });
  let mirrored =
    harness_providers::claude_code::ClaudeCode::records_under(&config, &folder, "s").swap_remove(0);

  std::fs::create_dir_all(mirrored.parent().unwrap()).unwrap();
  std::fs::create_dir_all(&place.path).unwrap();
  agency_server::watches::links::mark_place_on(&place.path, Some("pc-1"), &folder.to_string_lossy())
    .unwrap();
  std::fs::write(
    place.path.join("program.json"),
    json!({ "identity": "one", "restart": null, "command": {
      "args": [], "cwd": folder, "env": { "CLAUDE_CONFIG_DIR": config } } })
    .to_string(),
  )
  .unwrap();
  agency_server::door::place_run::begin_run(&place.path, "chat:-5:1", "a send", began, Default::default())
    .unwrap();
  agency_server::door::place_run::record_call(&place.path, "submit", &payload, began + 1, false, None)
    .unwrap();
  assert_eq!(
    transcript_here(&place, on_node, "s"),
    mirrored,
    "a node's path is read where the link lands it"
  );

  claude_code_answers(&place, &mirrored, &payload, "The room's answer.");

  match standing(&place, &send) {
    Standing::Ended(Came::Answered(reply)) => assert_eq!(reply.text, "The room's answer."),
    other => panic!("the answer the program wrote on the node is handed back: {other:?}"),
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_on_a_claude_code_pane_is_adopted_across_the_start_and_ends_through_the_job_s_end() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 43, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 43, true).await;
  let (name, place) = apart_place(&ground, "worker-a@run:16");
  let (transcript, payload) = claude_code_send(&place, "job-43", now_ms() - 60_000, program.id());

  // The door's row of the send, named by its liveness row, which the last process left open.
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('door-43', $1)"#,
      vec![
        json!({ "id": "door-43", "agent": name, "line": "worker", "provider": "deepseek",
                "state": "running", "startedAt": now_ms() - 60_000, "endedAt": null, "paneId": "w1:p2",
                "resident": { "place": place.path, "pid": program.id() } })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "opened_at",
           "written_at", "ending", "ended_at")
         VALUES ('door-43', 'job-43', 'worker', 's', 'working', $1, $1, 'restarted', $1)"#,
      vec![now_ms().into()],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:16".into(),
      ..in_flight("job-43", "worker-a", Some(7), None, Some(43))
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0, "the adopted place is kept");
  assert!(agency_server::apart_places::is_apart_place(&data, &name));
  assert_eq!(agency_server::queue::reconcile::pass(scratch.db(), &data).await.unwrap(), 0);
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 43).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // A sub-send of the round ends on words of its own, its stop kept from closing the run since the round still
  // owes a send, a word is submitted after it, and every pass runs again and again: the send stays kept and the
  // job running.
  let mid = now_ms();

  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(mid - 2),
              "message": { "id": "m0", "model": "deepseek-flash",
                           "content": [{ "type": "text", "text": "Leaving the check running." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(mid - 1) }),
    ],
  );
  agency_server::door::place_run::record_call(&place.path, "stop", &payload, mid, true, None).unwrap();
  agency_server::door::place_run::record_call(&place.path, "submit", &payload, mid + 1, false, None)
    .unwrap();

  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(kept_now(&scratch, "job-43").await, "no pass lets go of a send whose round goes on");
  }

  assert_eq!(job_state(&scratch, 43).await.0, "running");
  assert!(agency_server::apart_places::is_apart_place(&data, &name));

  // The program answers and its hooks close the run: the job ends with the last send's answer alone as its
  // report, the sub-send's words no part of it.
  claude_code_answers(&place, &transcript, &payload, "The Claude Code job's report.");

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &name) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &name),
    "the place ends with its send"
  );
  assert_eq!(
    job_state(&scratch, 43).await,
    ("reviewing".to_owned(), Some("The Claude Code job's report.".to_owned()))
  );
  assert_eq!(
    slot_now(&ground, &held.token).await.state,
    "active",
    "the job keeps its agent's seat under review"
  );

  let door =
    store::one(scratch.db(), r#"SELECT "body" FROM "agent_executions" WHERE "id" = 'door-43'"#, vec![])
      .await
      .unwrap()
      .unwrap()
      .try_get::<String>("", "body")
      .unwrap();

  assert!(!door.contains("\"endedAt\":null"), "the door's row is closed with the send: {door}");

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_session_s_send_on_a_claude_code_pane_is_adopted_and_its_end_reaches_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let data = ground.roots.data.clone();
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let mut ended = ground.events.subscribe::<SessionChanged>();
  let (name, place) = apart_place(&ground, "role-a@run:1");
  let (transcript, payload) = claude_code_send(&place, "role:9", now_ms() - 60_000, program.id());

  keep(
    scratch.db(),
    &InFlight {
      session: "role-a@run:1".into(),
      ..in_flight("role:9", "role-a", None, None, None)
    },
  )
  .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0);
  assert!(ended.ready().is_none(), "nothing ends while the send goes on");

  claude_code_answers(&place, &transcript, &payload, "Done.");

  let changed = tokio::time::timeout(std::time::Duration::from_secs(10), ended.next())
    .await
    .unwrap()
    .unwrap();
  let end = changed.end.expect("an end");

  assert_eq!((changed.session.as_str(), changed.run.as_str()), ("role-a@run:1", "role:9"));
  assert_eq!(end.answer.as_deref(), Some("Done."));

  for _ in 0..80 {
    if !agency_server::apart_places::is_apart_place(&data, &name) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    !agency_server::apart_places::is_apart_place(&data, &name),
    "the place ends with its send"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send's work parts as the job line names them, under the job's run name.
fn job_work(cwd: &str, run: &str) -> agent_session::WorkParts {
  agent_session::WorkParts {
    accounts: Default::default(),
    provider: "claude-code".into(),
    model: "claude-sonnet-5".into(),
    mapping: agent_session::Mapping {
      model: "claude-sonnet-5".into(),
      effort: None,
      tier: None,
      answer_tokens: None,
      thinking: None,
      thinking_budget: None,
    },
    resume: agent_session::Resume::Fresh,
    cwd: cwd.into(),
    name: run.into(),
    title: "a job".into(),
    chat: 0,
    unit: None,
    user: None,
    work_key: "worker".into(),
    hears_words: false,
    variables: Default::default(),
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_sent_is_kept_in_flight_while_it_goes_and_the_pickup_adopts_the_row_its_launch_wrote()
{
  use agency_server::herdr_backend::HerdrSessions;
  use agency_server::places::Places;
  use agent_session::{Apart, JobMark, Scope, Send, SendContext, SessionId, Sessions, Start};

  use crate::support::common;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let line = seeded(scratch.db(), home.path()).await;
  // The worker the job's sessions stand for is the test's person's, whose login its sends walk.
  crate::support::grounds::owned_session_agent(scratch.db(), "worker", "worker").await;

  deepseek_balance(&line, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;

  let config = home.path().join("config");

  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr = common::herdr::HerdrModel::stand(config.join("herdr").join("herdr.sock"));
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
  let sessions = Arc::new(HerdrSessions::new(places));

  // The worker's own place holds the run of an earlier job, long ended, which says nothing of a send on a
  // thrown-away session.
  agency_server::door::place_run::begin_run(
    &Place::of(&ground.roots.data, "worker").path,
    "job-70",
    "an earlier job",
    now_ms() - 3_600_000,
    Default::default(),
  )
  .unwrap();
  agency_server::door::place_run::end_run(
    &Place::of(&ground.roots.data, "worker").path,
    now_ms() - 3_000_000,
  )
  .unwrap();

  // A job's send as the job line sends it, on a thrown-away session of its role, on the provider named.
  let send_of = async |job: i64, provider: &str| {
    let started = sessions
      .start(Start {
        agent: "worker".into(),
        scope: Scope::Apart(Apart {
          provider: provider.into(),
          model: "claude-sonnet-5".into(),
          cwd: at(home.path()),
          role: Some("worker".into()),
          ..Apart::default()
        }),
      })
      .await
      .unwrap();
    let mut work = job_work(&at(home.path()), &format!("job-{job}"));

    work.provider = provider.into();

    let send = Send {
      session: started.id.clone(),
      prompt: "work".into(),
      context: SendContext {
        job: Some(JobMark { job, item: Some(1) }),
        work: Some(work),
        ..SendContext::default()
      },
    };

    (started.id, send)
  };

  // A job's send that ends: kept while it went, as its start's event says, and no longer kept once ended.
  let mut begun = ground.events.subscribe::<SessionChanged>();
  let (ended_session, send) = send_of(79, "codex").await;
  let ended = tokio::time::timeout(std::time::Duration::from_secs(20), sessions.send(send)).await;

  assert!(ended.is_ok(), "the send on a road that answers nothing ends");
  sessions.end(&ended_session).await.unwrap();
  assert_eq!(begun.ready().map(|started| started.run).as_deref(), Some("job-79"), "it went out");
  assert!(!kept_now(&scratch, "job-79").await, "a send that ended is no longer kept");

  // A job's send that goes on: its row stands under its run with the job, the session and no room, and the
  // queue's pass leaves it there although the worker's own place holds another run.
  running_job(&scratch, 78, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 78, true).await;
  let (session, send) = send_of(78, "claude-code").await;
  let sending = sessions.clone();
  let going = tokio::spawn(async move { sending.send(send).await });

  // The session carries the send a step before the store keeps it, so the wait is for the row.
  for _ in 0..600 {
    if kept_now(&scratch, "job-78").await || going.is_finished() {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(!going.is_finished(), "the job's send goes on");

  let kept = in_flight_sends(&scratch).await;
  let row = kept.iter().find(|send| send.run == "job-78").expect("the job's send is kept in flight");

  assert_eq!((row.job, row.chat_id, row.session.as_str()), (Some(78), None, session.0.as_str()));
  assert_eq!(row.agent, "worker");
  assert_eq!(reap_dead(&ground).await, 0);
  assert!(kept_now(&scratch, "job-78").await, "the queue's pass leaves a running job's send kept");

  // The process carrying it goes away under it, leaving the row its launch wrote; the next start adopts the
  // job from that row, its session's place standing as a Claude Code pane's with the send going.
  going.abort();
  let _ = going.await;

  let left = in_flight_sends(&scratch).await;
  let row = left
    .iter()
    .find(|send| send.run == "job-78")
    .expect("the launch's row outlives its process");
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  // The run's hooks write into a place of its own named after the program's own session, as a job's stage send
  // does, not after the session the row keeps; the place is found by the run its record names.
  let own = SessionId(format!("{}@0a1b2c3d-4e5f", row.agent));
  let name = agency_server::apart_places::place_name(&own);

  agency_server::apart_places::mark(&ground, &name, &own, None).unwrap();

  let place = Place::of(&ground.roots.data, &name);
  let (transcript, payload) = claude_code_send(&place, "job-78", now_ms() - 60_000, program.id());

  assert_eq!(place_name_of(&ground.roots.data, row), name);
  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert_eq!(agency_server::apart_places::sweep(&ground).await, 0, "the adopted place is kept");
  assert!(agency_server::apart_places::is_apart_place(&ground.roots.data, &name));
  assert_eq!(reap_stale(&ground).await.unwrap(), 0);
  assert_eq!(job_state(&scratch, 78).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  claude_code_answers(&place, &transcript, &payload, "The relaunched job's report.");

  for _ in 0..80 {
    if job_state(&scratch, 78).await.0 != "running" && !kept_now(&scratch, "job-78").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(
    job_state(&scratch, 78).await,
    ("reviewing".to_owned(), Some("The relaunched job's report.".to_owned()))
  );
  assert!(!kept_now(&scratch, "job-78").await);

  let _ = program.kill();
  let _ = program.wait();
}

async fn kept_now(scratch: &Scratch, run: &str) -> bool {
  agency_server::run_pickup::kept(scratch.db(), run).await
}

// How many lines of a run's log hold exactly this text.
async fn logged_count(scratch: &Scratch, run: &str, text: &str) -> i64 {
  scratch
    .count(
      r#"SELECT COUNT(*) AS "n" FROM "agent_log" WHERE "run" = $1 AND "text" = $2"#,
      vec![run.into(), text.into()],
    )
    .await
}

async fn logged(scratch: &Scratch, run: &str, text: &str) -> bool {
  logged_count(scratch, run, text).await > 0
}

// Every pass that runs on a clock over what sends leave, run once: the executions' reconciliation, the
// reap of dead sends, the reap of jobs left running, the run sweep, the jobs' leases and the slots' line.
async fn every_pass(ground: &Ground) {
  let running = agency_server::queue::running::Running::new(ground.db.clone(), &ground.machine(), None);

  agency_server::queue::reconcile::pass(&ground.db, &ground.roots.data).await.unwrap();
  reap_dead(ground).await;
  reap_stale(ground).await.unwrap();
  agency_server::run_sweep::pass(ground, &agency_jobs::Pipeline).await.unwrap();
  agency_jobs::job_leases::pass(&ground.db, ground.vars()).await.unwrap();
  dispatch::reclaim_bound(&ground.db, &ground.events, &running).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_in_a_pane_of_its_own_stays_kept_through_every_pass_and_is_adopted_through_its_liveness()
 {
  use agency_server::herdr_backend::HerdrSessions;
  use agency_server::places::Places;
  use agent_session::{Apart, JobMark, Scope, Send, SendContext, Sessions, Start};

  use crate::support::common;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let line = seeded(scratch.db(), home.path()).await;
  // The worker the job's sessions stand for is the test's person's, whose login its sends walk.
  crate::support::grounds::owned_session_agent(scratch.db(), "worker", "worker").await;

  deepseek_balance(&line, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker", "/checkouts/worker", &[]).await;

  let config = home.path().join("config");

  std::fs::create_dir_all(config.join("herdr")).unwrap();

  let herdr = common::herdr::HerdrModel::stand(config.join("herdr").join("herdr.sock"));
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
  let sessions = Arc::new(HerdrSessions::new(places.clone()));

  // A job's send as the job line sends it on Claude Code's own provider: a pane of its own, no place.
  running_job(&scratch, 80, now_ms() - 20 * 60 * 1000).await;

  let held = job_slot(&ground, 80, true).await;
  let started = sessions
    .start(Start {
      agent: "worker".into(),
      scope: Scope::Apart(Apart {
        provider: "claude-code".into(),
        model: "claude-sonnet-5".into(),
        cwd: at(home.path()),
        role: Some("worker".into()),
        ..Apart::default()
      }),
    })
    .await
    .unwrap();
  let send = Send {
    session: started.id.clone(),
    prompt: "work".into(),
    context: SendContext {
      job: Some(JobMark {
        job: 80,
        item: Some(1),
      }),
      work: Some(job_work(&at(home.path()), "job-80")),
      ..SendContext::default()
    },
  };
  let sending = sessions.clone();
  let going = tokio::spawn(async move { sending.send(send).await });

  // The session carries the send a step before the store keeps it, so the wait is for the row.
  for _ in 0..600 {
    if kept_now(&scratch, "job-80").await || going.is_finished() {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(!going.is_finished(), "the job's send goes on");
  assert!(kept_now(&scratch, "job-80").await, "the launch keeps the job's send in flight");

  // The pane as the door leaves it: the program in a pane of its own, the execution the run opened and its
  // liveness row under the run's name, and the session's transcript with a first send ended and a word
  // still queued, so the round goes on.
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();
  let (_, pane) = herdr.workspace("a job", serde_json::Value::Null, Some(&["claude"]));
  let began = now_ms() - 60_000;
  let transcript = home.path().join("session-80.jsonl");

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('own-80', $1)"#,
      vec![
        json!({ "id": "own-80", "agent": null, "line": "worker", "provider": "claude-code",
                "parent": "job-80", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": pane, "panePath": true, "sessionId": "session-80" })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ('own-80', 'job-80', 'worker', 'session-80', 'working', $1, $2, $3, $4, $5, $5)"#,
      vec![
        pane.clone().into(),
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } }),
      json!({ "type": "assistant", "timestamp": stamp(began + 20),
              "message": { "id": "m1", "content": [{ "type": "text", "text": "Started; a check runs." }] } }),
      json!({ "type": "queue-operation", "operation": "enqueue", "timestamp": stamp(began + 30) }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(began + 40) }),
    ],
  );

  // The process before left the first assistant line filed, as a live send's writer does.
  scratch
    .run(
      r#"INSERT INTO "agent_log" ("agent", "run", "at", "kind", "text", "job_id", "source_id", "source_block")
         VALUES ('worker', 'job-80', $1, 'text', 'Started; a check runs.', 80, 'm1', 0)"#,
      vec![(began + 20).into()],
    )
    .await;

  // Every pass, again and again, leaves the send of a round still going kept, and its job running.
  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(kept_now(&scratch, "job-80").await, "no pass lets go of a send whose round goes on");
  }

  assert_eq!(job_state(&scratch, 80).await.0, "running");

  // The process carrying it goes away; the next start adopts the job through its execution's liveness row.
  going.abort();
  let _ = going.await;

  let row = in_flight_sends(&scratch).await.into_iter().find(|send| send.run == "job-80");

  assert!(row.is_some(), "the launch's row outlives its process");
  assert_eq!(
    own_pane(scratch.db(), "job-80")
      .await
      .unwrap()
      .map(|found| (found.execution, found.pane)),
    Some(("own-80".to_owned(), Some(pane.clone())))
  );
  // A liveness row whose records cannot be read is an error naming the run, never a send with no pane.
  scratch
    .run(r#"UPDATE "run_liveness" SET "records" = 'not json' WHERE "run" = 'job-80'"#, vec![])
    .await;

  let why = own_pane(scratch.db(), "job-80").await.expect_err("the records cannot be read");

  assert!(why.contains("job-80") && why.contains("records"), "{why}");
  scratch
    .run(
      r#"UPDATE "run_liveness" SET "records" = $1 WHERE "run" = 'job-80'"#,
      vec![json!([transcript]).to_string().into()],
    )
    .await;

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The next process holds no thrown-away session of its own, and still answers the carried one's state by
  // its id while the send goes on (docs/sessions.md, 「A restart hands the session over」).
  let restarted = HerdrSessions::new(places.clone());

  assert!(
    restarted.held_scope(&started.id).await.is_err(),
    "a fresh process holds no thrown-away session of its own"
  );
  assert!(
    restarted.read_state(&started.id, None).await.is_ok(),
    "the carried session's state answers by its id"
  );

  // A word said to the job's session, which this process does not hold, takes the job's road and is never
  // refused as ended: it goes into the picked-up send while its program reads working, at once where the send
  // already listens and otherwise on the pass that offers kept words again (docs/agent-control.md, 「Words for a
  // running job」).
  scratch
    .run(
      r#"UPDATE "jobs" SET "session_id" = $1 WHERE "id" = 80"#,
      vec![started.id.0.clone().into()],
    )
    .await;
  herdr.agent_status(&pane, "working");

  let word = "check the other branch too";
  let ask = agency_jobs::words::asked(json!({ "words": word })).unwrap();
  let said = agency_jobs::words::to_session(
    ground.clone(),
    Arc::new(JobSessions::Here(Arc::new(restarted))),
    &started.id.0,
    ask,
  )
  .await
  .expect("words to a running job's session are taken");

  assert_eq!(said.job_id, Some(80));
  assert!(
    matches!(serde_json::to_value(said.said).unwrap().as_str(), Some("delivered" | "kept")),
    "{said:?}"
  );

  let typed = |herdr: &common::herdr::HerdrModel| {
    herdr.prompts().iter().any(|(target, text)| target == &pane && text == word)
  };

  for _ in 0..600 {
    if typed(&herdr) {
      break;
    }

    agency_jobs::job_words::offer_kept(scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(typed(&herdr), "the word went into the picked-up send: {:?}", herdr.prompts());

  let unhanded = || async {
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "job_words" WHERE "job_id" = 80 AND "handed_at" IS NULL"#,
        vec![],
      )
      .await
  };

  for _ in 0..600 {
    if unhanded().await == 0 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(unhanded().await, 0, "a word the send took is no longer kept for its next send");

  // A note added to the job's item while it runs reaches the same send: the job service's event pass reads its
  // `note.created`, keeps it for the job and hands it to the picked-up send behind the paragraph naming it a
  // note of the item (docs/agent-control.md, 「Words for a running job」).
  let (peers, vars) = crate::support::peers::stand().await;
  let note = "Also update the operator's guide.";

  agency_server::queue::settings::set(scratch.db(), agency_jobs::watches::job_events::CURSOR_KEY, "10")
    .await
    .unwrap();
  peers.lock().unwrap().events = vec![json!({
    "id": 11, "kind": "note.created", "at": 11,
    "data": { "id": 5, "itemId": 1, "text": note, "actorName": "chat-agent", "labels": {}, "createdAt": now_ms() },
  })];
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(scratch.db(), house.path());

  agency_jobs::watches::job_events::pass(scratch.db(), &vars, &crate::support::gates::none(), &own)
    .await
    .unwrap();

  let noted = |herdr: &common::herdr::HerdrModel| {
    herdr.prompts().iter().any(|(target, text)| {
      target == &pane
        && text.starts_with("Job#1,")
        && text.contains("A note was added to this item by chat-agent")
        && text.ends_with(note)
    })
  };

  for _ in 0..600 {
    if noted(&herdr) {
      break;
    }

    agency_jobs::job_words::offer_kept(scratch.db(), &crate::support::gates::none()).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(noted(&herdr), "the note went into the picked-up send: {:?}", herdr.prompts());

  for _ in 0..600 {
    if unhanded().await == 0 {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(unhanded().await, 0, "a note the send took is no longer kept for its next send");

  // The job's report ends with what it was told while it ran: the word and the note, each as said.
  let report = agency_jobs::words::report(scratch.db(), 80).await.unwrap().expect("a report of words");

  assert!(report.contains(word) && report.contains(note), "{report}");

  for _ in 0..3 {
    every_pass(&ground).await;
    assert!(
      kept_now(&scratch, "job-80").await,
      "the adopted send stays kept while its round goes on"
    );
  }

  assert_eq!(job_state(&scratch, 80).await.0, "running", "the job goes on across the start");
  assert_eq!(slot_now(&ground, &held.token).await.state, "active");

  // What the send writes while it is carried is filed as it goes, so the log a screen follows moves rather
  // than standing at the line the restart left, and the line the process before filed is not filed again.
  transcribe(
    &transcript,
    &[json!({ "type": "assistant", "timestamp": stamp(now_ms()),
              "message": { "id": "m-going", "content": [{ "type": "text", "text": "A look under way." }] } })],
  );

  for _ in 0..80 {
    if logged(&scratch, "job-80", "A look under way.").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert!(
    logged(&scratch, "job-80", "A look under way.").await,
    "the picked-up send's log follows it as it goes"
  );
  assert_eq!(
    logged_count(&scratch, "job-80", "Started; a check runs.").await,
    1,
    "a line the process before filed is not filed again"
  );
  assert!(kept_now(&scratch, "job-80").await, "the log follows while the send still runs");

  // The queued word is taken and answered, and the round ends: the job ends with its report.
  let now = now_ms();

  transcribe(
    &transcript,
    &[
      json!({ "type": "queue-operation", "operation": "dequeue", "timestamp": stamp(now) }),
      json!({ "type": "user", "timestamp": stamp(now + 1), "message": { "content": "the check ended" } }),
      json!({ "type": "assistant", "timestamp": stamp(now + 2),
              "message": { "id": "m2", "content": [{ "type": "text", "text": "The final report." }] } }),
      json!({ "type": "system", "subtype": "turn_duration", "timestamp": stamp(now + 3) }),
    ],
  );

  // The job's end is written as its send's end is handed back, and the send is let go after it.
  for _ in 0..80 {
    if job_state(&scratch, 80).await.0 != "running" && !kept_now(&scratch, "job-80").await {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  let (state, report) = job_state(&scratch, 80).await;

  assert_eq!(state, "reviewing");
  assert!(report.unwrap_or_default().contains("The final report."));
  assert!(!kept_now(&scratch, "job-80").await);

  for _ in 0..40 {
    if !herdr.panes().iter().any(|one| one.id == pane) {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert!(
    !herdr.panes().iter().any(|one| one.id == pane),
    "the pane of its own is closed with the send"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A pane of its own a kept send went out in, its program this test's own process, which stands while the test
// runs, and its transcript the one given.
fn own_pane_of(transcript: &std::path::Path, started_at: i64) -> OwnPane {
  let identity = agent_host::identity::ProcessIdentity::of(std::process::id() as i32).unwrap();

  OwnPane {
    execution: "own".into(),
    pane: None,
    transcript: transcript.to_path_buf(),
    session: "s".into(),
    program: Some(agency_server::door::liveness::Program {
      pid: identity.pid,
      birth: Some(identity.birth),
    }),
    started_at,
    provider: "claude-code".into(),
    model: "claude-sonnet-5".into(),
    effort: None,
    role: None,
    line: None,
    cwd: None,
  }
}

#[test]
fn a_send_in_a_pane_of_its_own_its_program_never_took_is_lost_however_long_the_program_stands() {
  let home = tempfile::tempdir().unwrap();
  let transcript = home.path().join("session.jsonl");
  let began = now_ms() - 60_000;
  let pane = own_pane_of(&transcript, began);

  // No transcript at all: the program never took the words.
  assert_eq!(standing_in_pane(&pane), Standing::Lost);

  // Words of an earlier send before the execution began say nothing of this one.
  transcribe(
    &transcript,
    &[
      json!({ "type": "user", "timestamp": stamp(began - 10_000), "message": { "content": "an older send" } }),
    ],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Lost);

  // Once the words stand in the transcript since the execution began, the send goes on while its program does.
  transcribe(
    &transcript,
    &[json!({ "type": "user", "timestamp": stamp(began + 10), "message": { "content": "the work" } })],
  );
  assert_eq!(standing_in_pane(&pane), Standing::Going);
}

#[tokio::test]
async fn an_adopted_send_no_job_holds_is_cut_at_the_bound_of_an_adopted_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let bound = policy::resident_run::RESIDENT_RUN.adopted_bound_minutes as i64 * 60_000;
  let mut send = in_flight("voyager-run", "voyager", Some(7), None, None);

  assert_eq!(over_bound(&ground, &send, send.started_at + bound - 1).await, None);

  let cut = over_bound(&ground, &send, send.started_at + bound).await.expect("cut at the bound");

  assert!(cut.contains(&(bound / 60_000).to_string()), "the reason names the bound: {cut}");

  // A job's send is held to the job's own bound, which is no shorter here, and marks its job stopped.
  send.job = Some(5);
  running_job(&scratch, 5, now_ms()).await;
  assert_eq!(over_bound(&ground, &send, send.started_at + bound - 1).await, None);
}

#[tokio::test]
async fn a_send_its_pane_of_its_own_never_took_is_ended_at_start_and_a_job_s_is_launched_again() {
  use agency_jobs::control::work::{RESUMED, resume_launches};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let began = now_ms() - 20 * 60 * 1000;

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  // Two sends in panes of their own whose programs never took their words: a research run's, which no job
  // holds, and a job's. Each program stands — this process — and each transcript holds nothing since its
  // execution began.
  let identity = agent_host::identity::ProcessIdentity::of(std::process::id() as i32).unwrap();

  for (run, agent, job) in [("research-1", "voyager", None), ("job-7191", "worker-a", Some(7191))] {
    let execution = format!("own-{run}");
    let transcript = home.path().join(format!("{run}.jsonl"));

    scratch
      .run(
        r#"INSERT INTO "agent_executions" ("id", "body") VALUES ($1, $2)"#,
        vec![
          execution.clone().into(),
          json!({ "id": execution, "agent": null, "line": "worker", "provider": "claude-code",
                  "parent": run, "state": "running", "startedAt": began, "endedAt": null })
          .to_string()
          .into(),
        ],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "program_pid",
             "program_birth", "records", "opened_at", "written_at")
           VALUES ($1, $2, 'worker', 's', 'working', $3, $4, $5, $6, $6)"#,
        vec![
          execution.into(),
          run.into(),
          i64::from(identity.pid).into(),
          identity.birth.clone().into(),
          json!([transcript]).to_string().into(),
          began.into(),
        ],
      )
      .await;

    keep(scratch.db(), &in_flight(run, agent, Some(7), None, job)).await;
  }

  running_job(&scratch, 7191, began).await;
  scratch
    .run(r#"UPDATE "jobs" SET "owed_words" = 'the work' WHERE "id" = 7191"#, vec![])
    .await;

  let mut ended = ground.events.subscribe::<SessionChanged>();

  assert_eq!(at_start(&ground).await.unwrap(), 2);

  // The research run's send ends failed for its caller, and the job's is let go: neither is kept, and each
  // execution the send opened is closed.
  assert!(!kept_now(&scratch, "research-1").await);
  assert!(!kept_now(&scratch, "job-7191").await);
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) AS "n" FROM "agent_executions" WHERE ("body"::jsonb)->>'endedAt' IS NULL"#,
        vec![],
      )
      .await,
    0
  );

  let changed = ended.ready().expect("the research run's end is published");
  let end = changed.end.expect("an end");

  assert_eq!(changed.session, "voyager@worker");
  assert!(end.reason.unwrap_or_default().contains("no record its program keeps names it"));
  assert!(ended.ready().is_none(), "the job's send publishes no end: its job goes on");

  // The job is launched again from the words it keeps, carried before the pass that ends a job left running
  // reads it, so that pass leaves it. This ground stands no places, so the launch itself ends failed saying so.
  assert_eq!(resume_launches(&ground, None::<agency_server::herdr_backend::Shared>).await, 1);
  assert!(logged(&scratch, "job-7191", RESUMED).await);
  reap_stale(&ground).await.unwrap();

  for _ in 0..100 {
    if job_state(&scratch, 7191).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
  }

  let (state, report) = job_state(&scratch, 7191).await;
  let report = report.unwrap_or_default();

  assert_eq!(state, "stopped");
  assert!(report.contains("agency stands no places"), "the launch ran again: {report}");
  assert!(!report.contains(agency_jobs::control::work::REAPED), "the job was not reaped: {report}");
}

// The place a run in a pane of its own keeps for its hooks outlives a restart while that run is a send kept in
// flight, so its stops stay held for the rest of the send, and is ended with that send's end; one whose run
// is no send in flight is ended by the sweep (docs/agent-control.md, 「What a resident send reads」).
#[tokio::test]
async fn a_hooks_place_of_a_send_kept_in_flight_outlives_the_sweep_and_ends_with_its_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let data = ground.roots.data.clone();
  let (going, going_place) = apart_place(&ground, "worker-a@3c1e0b7a-0d5e-4a4f-9a54-6f2d8f1b2c01");
  let (left, left_place) = apart_place(&ground, "worker-a@9b7d2e44-51f0-4c3a-8e1b-0a6c5d4e3f02");

  for (place, run) in [(&going_place, "job-51"), (&left_place, "job-50")] {
    agency_server::door::place_run::begin_run(&place.path, run, "a job", now_ms(), Default::default())
      .unwrap();
  }
  keep(scratch.db(), &in_flight("job-51", "worker-a", None, None, Some(51))).await;

  assert_eq!(agency_server::apart_places::sweep(&ground).await, 1);
  assert!(
    agency_server::apart_places::is_apart_place(&data, &going),
    "the running send's place is kept"
  );
  assert!(
    !agency_server::apart_places::is_apart_place(&data, &left),
    "the ended run's place is ended"
  );

  agency_server::apart_places::end_run_places(&ground, "job-51", "worker-a").await;

  assert!(!going_place.path.exists(), "the place ends with its send");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_read_in_its_hooks_place_has_its_pane_of_its_own_closed_once_its_end_is_handed_back() {
  use crate::support::common::herdr::HerdrModel;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let mut ground = seeded(scratch.db(), home.path()).await;
  let herdr = HerdrModel::stand(home.path().join("herdr.sock"));

  ground.herdr = Some(herdr::Herdr::there(herdr.socket.clone()));

  let ground = crate::piped::piped(ground);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 44, now_ms() - 20 * 60 * 1000).await;

  // The job's send as the worker line sends it: its program in a pane of its own, its hooks writing into a place
  // of the run's own, where the program wrote its end while no process carried the send.
  let (_, place) = apart_place(&ground, "worker-a@run:17");
  let (transcript, payload) = claude_code_send(&place, "job-44", now_ms() - 60_000, program.id());
  let (_, pane) = herdr.workspace("a job", serde_json::Value::Null, Some(&["program"]));

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('own-44', $1)"#,
      vec![
        json!({ "id": "own-44", "line": "worker", "provider": "claude-code", "state": "running",
                "startedAt": now_ms() - 60_000, "endedAt": null, "paneId": pane })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "records",
           "opened_at", "written_at")
         VALUES ('own-44', 'job-44', 'worker', 's', 'working', $1, $2, $3, $3)"#,
      vec![pane.clone().into(), json!([transcript]).to_string().into(), now_ms().into()],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session: "worker-a@run:17".into(),
      ..in_flight("job-44", "worker-a", None, None, Some(44))
    },
  )
  .await;
  claude_code_answers(&place, &transcript, &payload, "The job's report.");

  assert_eq!(at_start(&ground).await.unwrap(), 1);
  assert!(
    !herdr.panes().iter().any(|one| one.id == pane),
    "the pane of its own is closed with the send read in its place"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send as the worker line sends it, left going by the process before: its program, `program`, in a pane
// of its own that its execution's liveness row names, its hooks writing into a place of the run's own that
// records no program of its own, and the words of its send kept on its row. Answers the place, the transcript and
// the hooks' payload.
async fn job_in_a_pane_of_its_own(
  scratch: &Scratch,
  ground: &Ground,
  id: i64,
  program: u32,
) -> (Place, std::path::PathBuf, serde_json::Value) {
  let run = format!("job-{id}");
  let execution = format!("own-{id}");
  let session = format!("worker-a@run:{id}");
  let identity = agent_host::identity::ProcessIdentity::of(program as i32).unwrap();
  let began = now_ms() - 60_000;

  running_job(scratch, id, now_ms() - 20 * 60 * 1000).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'the stage''s words' WHERE "id" = $1"#,
      vec![id.into()],
    )
    .await;

  let (_, place) = apart_place(ground, &session);
  let (transcript, payload) = claude_code_send(&place, &run, began, program);

  std::fs::remove_file(place.path.join("running.json")).unwrap();
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ($1, $2)"#,
      vec![
        execution.clone().into(),
        json!({ "id": execution, "line": "worker", "provider": "claude-code", "model": "deepseek-flash",
                "effort": "high", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": "w9:p2" })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ($1, $2, 'worker', 's', 'working', 'w9:p2', $3, $4, $5, $6, $6)"#,
      vec![
        execution.into(),
        run.clone().into(),
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session,
      ..in_flight(&run, "worker-a", None, None, Some(id))
    },
  )
  .await;

  (place, transcript, payload)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_read_in_its_hooks_place_goes_on_across_the_restart_while_its_pane_s_program_runs() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, transcript, payload) = job_in_a_pane_of_its_own(&scratch, &ground, 91, program.id()).await;

  assert!(program_stands(&place, own_pane(scratch.db(), "job-91").await.unwrap().as_ref()));
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // The place records no program, so a wait reading it there would end the send within the looks a gone
  // program is confirmed on: the job is still running past them.
  let policy = &policy::resident_run::RESIDENT_RUN;
  let looks = std::time::Duration::from_millis(policy.inbox_poll_ms * u64::from(policy.gone_looks + 2));
  let past = std::time::Instant::now() + looks;

  while std::time::Instant::now() < past && job_state(&scratch, 91).await.0 == "running" {
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
  }

  assert_eq!(job_state(&scratch, 91).await, ("running".to_owned(), None));
  assert!(program.try_wait().unwrap().is_none(), "the program goes on");

  // The program ends its send: the job ends with its report.
  claude_code_answers(&place, &transcript, &payload, "The stage's report.");

  for _ in 0..80 {
    if job_state(&scratch, 91).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(125)).await;
  }

  assert_eq!(
    job_state(&scratch, 91).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned()))
  );

  let _ = program.kill();
  let _ = program.wait();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_whose_program_did_not_outlive_the_restart_goes_out_again_on_its_session() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let checkout = home.path().join("worker-a");

  // A git checkout on no item's branch, so the send launched again carries no preamble bundle.
  std::fs::create_dir_all(&checkout).unwrap();
  crate::support::git::git(&["-C", &crate::support::git::at(&checkout), "init", "--quiet"]);
  crate::support::rows::repository(scratch.db(), "worker-a", &checkout.to_string_lossy(), &[]).await;

  let (place, _, _) = job_in_a_pane_of_its_own(&scratch, &ground, 92, program.id()).await;

  // The program worked on the road the job takes now, so the job goes on in that session itself.
  scratch
    .run(
      r#"UPDATE "agent_executions" SET "body" = replace("body", '"claude-code"', '"deepseek"') WHERE "id" = 'own-92'"#,
      vec![],
    )
    .await;
  program.kill().unwrap();
  program.wait().unwrap();

  let mut send = in_flight_sends(&scratch).await.pop().unwrap();

  send.key = Some("job-92-worker-a@run:92".into());
  keep(scratch.db(), &send).await;

  assert!(!program_stands(&place, own_pane(scratch.db(), "job-92").await.unwrap().as_ref()));
  assert_eq!(at_start(&ground).await.unwrap(), 1);

  // A send repeated under the send's key, as a pipeline apart makes it, reads the end as let go, naming the
  // session the job goes on in.
  let end = agency_server::send_keys::kept(scratch.db(), "worker-a@run:92", "job-92-worker-a@run:92")
    .await
    .unwrap()
    .end;

  assert_eq!(
    (end.ending.as_deref(), end.continues.as_deref()),
    (Some(agency_server::run_pickup::LET_GO), Some("session-s"))
  );

  // The send is no longer kept, and the job, still running, keeps the session its program worked in and the
  // resume words ahead of its send's, for the launches after the pickup to carry it on.
  assert!(in_flight_sends(&scratch).await.is_empty());

  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_session", "owed_words" FROM "jobs" WHERE "id" = 92"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();
  let session: agency_server::job_listener::Resumed =
    serde_json::from_str(&row.try_get::<String>("", "review_session").unwrap()).unwrap();

  assert_eq!(row.try_get::<String>("", "state").unwrap(), "running");
  assert_eq!(
    (session.provider.as_str(), session.model.as_str(), session.session.as_str()),
    ("deepseek", "deepseek-flash", "session-s")
  );
  assert_eq!(
    row.try_get::<String>("", "owed_words").unwrap(),
    format!("{}\n\nthe stage's words", policy::resident_run::RESIDENT_RUN.resumed_words)
  );

  // The launches after the pickup carry the job on: its send goes out on the session its program worked in,
  // the resume words ahead of its own, and the job ends the send with its report.
  let sessions = crate::support::stand_in::StandIn::answering(&[("The stage's report.", "session-s")]);

  assert_eq!(agency_jobs::control::work::resume_launches(&ground, Some(sessions.clone())).await, 1);

  for _ in 0..400 {
    if job_state(&scratch, 92).await.0 != "running" {
      break;
    }

    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
  }

  let sends = sessions.sends();

  assert_eq!(sends.len(), 1, "{sends:?}");
  assert_eq!((sends[0].0.as_str(), sends[0].1.as_deref()), ("deepseek", Some("session-s")));
  assert_eq!(
    sends[0].2,
    format!("{}\n\nthe stage's words", policy::resident_run::RESIDENT_RUN.resumed_words)
  );
  assert_eq!(
    job_state(&scratch, 92).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned()))
  );
}

// A job's send that outlived agency's restart and ended on the new server keeps the session its program worked
// in for the review's next send, exactly as an end the launching process read itself keeps it: the session, the
// road and the effort its own record names, with the account and the command key the job's row holds carried
// over, since no record of the program states them. An earlier send's session never stands in its place, and a
// send that ends failed or cut keeps it as one that answers does
// (docs/sessions.md, 「A restart hands the session over」; docs/job-review.md, 「The sends the review asks for」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_picked_up_and_answered_keeps_its_session_for_the_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, transcript, payload) = job_in_a_pane_of_its_own(&scratch, &ground, 93, program.id()).await;

  // The program worked on the road the job takes now, and the session an earlier send left stands on the row.
  on_the_job_s_road(&scratch, 93).await;
  let earlier = json!({
    "provider": "claude-code",
    "account": "acct-1",
    "model": "claude-pro",
    "session": "an-earlier-session",
    "effort": "low",
    "prefix": "key-1",
  });
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_session" = $1 WHERE "id" = 93"#,
      vec![earlier.to_string().into()],
    )
    .await;

  // The send's answer is in its transcript when the server starts: its end is handed back there and then.
  claude_code_answers(&place, &transcript, &payload, "The stage's report.");

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  assert_eq!(
    job_state(&scratch, 93).await,
    ("reviewing".to_owned(), Some("The stage's report.".to_owned())),
    "an answered send goes to its review, however it was picked up"
  );
  assert_eq!(
    kept_session(&scratch, 93).await,
    json!({
      "provider": "deepseek",
      "account": "acct-1",
      "model": "deepseek-flash",
      "session": "session-s",
      "effort": "high",
      "prefix": "key-1",
    }),
    "the session its program worked in, on the road that send went out with"
  );

  let kept: agency_server::job_listener::Resumed =
    serde_json::from_value(kept_session(&scratch, 93).await).unwrap();

  assert!(
    kept.on(
      &agency_server::road::Road {
        provider: "deepseek".to_owned(),
        account: Some("acct-1".to_owned()),
        model: "deepseek-flash".to_owned(),
      },
      Some("high"),
    ),
    "the review's next send goes on in it rather than opening a fresh session: {kept:?}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// The same send ending failed instead of answering, with nothing standing on the row: the session it worked in is
// kept just the same, so the job's end names its reason and the next send is not thrown onto a fresh session for
// want of a name.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_picked_up_and_failed_keeps_its_session_for_the_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();

  deepseek_balance(&ground, 5.0).await;
  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;

  let (place, _, _) = job_in_a_pane_of_its_own(&scratch, &ground, 94, program.id()).await;

  on_the_job_s_road(&scratch, 94).await;

  // The send's own record says how it came out: it went in, and the failure that ended the program closed it.
  started(&place, "j", "job-94");
  append(&place, json!({ "kind": "failed", "id": "j", "text": "the engine refused the session" }));
  append(&place, json!({ "kind": "end", "id": "j" }));

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  let (state, report) = job_state(&scratch, 94).await;

  assert_eq!(state, "ended", "a send that ended failed ends its job rather than reporting");
  assert!(
    report.as_deref().is_some_and(|why| why.contains("the engine refused the session")),
    "its failure is what the job is told: {report:?}"
  );

  let kept = kept_session(&scratch, 94).await;

  assert_eq!(
    (
      kept["provider"].as_str(),
      kept["model"].as_str(),
      kept["session"].as_str(),
      kept["effort"].as_str(),
    ),
    (Some("deepseek"), Some("deepseek-flash"), Some("session-s"), Some("high")),
    "{kept}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// A job's send a standing program in its thrown-away session's place carried, as agency's restart left it while the
// gateway in front of its road restarted: the program took the send and wrote a step of it, and the hook of the
// request that failed then closed the place's run before the step and the error reached the transcript. The
// send's open row is the standing program's, which names the session it went out on and no pane of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_send_a_standing_program_carried_failing_on_its_restarting_road_keeps_its_session_and_waits()
 {
  use agency_server::door::place_run::record_call;
  use agency_server::lines::place::FAILURE_KIND;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = crate::piped::piped(seeded(scratch.db(), home.path()).await);
  let mut program = std::process::Command::new("sleep").arg("30").spawn().unwrap();
  let identity = agent_host::identity::ProcessIdentity::of(program.id() as i32).unwrap();
  let began = now_ms() - 60_000;
  let session = "worker-a@run:95".to_owned();

  crate::support::rows::repository(scratch.db(), "worker-a", "/checkouts/worker-a", &[]).await;
  running_job(&scratch, 95, now_ms() - 20 * 60 * 1000).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "owed_words" = 'the stage''s words', "roads" = $1 WHERE "id" = 95"#,
      vec![r#"[{"provider":"registered","model":"example-q4","account":null}]"#.into()],
    )
    .await;

  let (_, place) = apart_place(&ground, &session);
  let (transcript, payload) = claude_code_send(&place, "job-95", began, program.id());

  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('resident-95', $1)"#,
      vec![
        json!({ "id": "resident-95", "line": "worker", "provider": "registered", "model": "example-q4",
                "effort": "high", "sessionId": "s", "state": "running", "startedAt": began, "endedAt": null,
                "paneId": "w9:p2",
                "resident": { "place": place.path, "record": transcript, "from": 0, "pid": identity.pid,
                              "birth": identity.birth } })
        .to_string()
        .into(),
      ],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "run_liveness" ("execution", "run", "line", "session", "phase", "pane", "program_pid",
           "program_birth", "records", "opened_at", "written_at")
         VALUES ('resident-95', 'job-95', 'worker', 's', 'working', 'w9:p2', $1, $2, $3, $4, $4)"#,
      vec![
        i64::from(identity.pid).into(),
        identity.birth.clone().into(),
        json!([transcript]).to_string().into(),
        began.into(),
      ],
    )
    .await;
  keep(
    scratch.db(),
    &InFlight {
      session,
      ..in_flight("job-95", "worker-a", None, None, Some(95))
    },
  )
  .await;

  let mut failed = payload.clone();

  failed["hook_event_name"] = json!("StopFailure");
  failed["error"] = json!("server_error");
  failed["last_assistant_message"] = json!(NO_TABLE);
  transcribe(
    &transcript,
    &[
      json!({ "type": "assistant", "timestamp": stamp(began + 10), "message": { "id": "m1", "content": [
      { "type": "text", "text": "Now let me read the filter bar." },
      { "type": "tool_use", "id": "t1", "name": "Bash", "input": { "command": "true" } }] } }),
    ],
  );
  record_call(&place.path, FAILURE_KIND, &failed, now_ms(), false, None).unwrap();

  assert_eq!(at_start(&ground).await.unwrap(), 1);

  assert_eq!(
    job_state(&scratch, 95).await.0,
    "running",
    "the job waits for its road rather than going to its review on a step's words"
  );

  let kept = kept_session(&scratch, 95).await;

  assert_eq!(
    (
      kept["provider"].as_str(),
      kept["model"].as_str(),
      kept["session"].as_str(),
      kept["effort"].as_str(),
    ),
    (Some("registered"), Some("example-q4"), Some("s"), Some("high")),
    "the session the standing program worked in is kept for the job's next send: {kept}"
  );

  let _ = program.kill();
  let _ = program.wait();
}

// The send's execution row naming the road the job takes, as the job's own order puts it on it.
async fn on_the_job_s_road(scratch: &Scratch, id: i64) {
  scratch
    .run(
      r#"UPDATE "agent_executions" SET "body" = replace("body", '"claude-code"', '"deepseek"') WHERE "id" = $1"#,
      vec![format!("own-{id}").into()],
    )
    .await;
}

// The session the job's review keeps, as its row holds it; null where it keeps none.
async fn kept_session(scratch: &Scratch, id: i64) -> serde_json::Value {
  store::one(scratch.db(), r#"SELECT "review_session" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .unwrap()
    .and_then(|row| row.try_get::<Option<String>>("", "review_session").ok().flatten())
    .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
    .unwrap_or(serde_json::Value::Null)
}
