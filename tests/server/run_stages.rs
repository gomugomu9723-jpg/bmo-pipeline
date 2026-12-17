//! The stage of the item's work order a job send's run works (docs/run-records.md, 「The run ledger」): every
//! send opens its run with the stage its row stands at; the runs of one item's two jobs are read in
//! one list by their names, a send still going answers its stage with no figures yet, and a road that reported
//! none leaves the closed run's figures none; a closed run counts the tool lines written between its own start
//! and its close, so the runs of one job's unit divide the unit's lines by their spans.

use std::collections::HashMap;
use std::sync::Arc;

use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::{Front, router};
use agency_server::now_ms;
use agency_server::places::Ground;
use agency_server::run_ledger;
use agency_server::run_ledger::{Closing, Opening, Search, Spent};
use harness_providers::Machine;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::rows::repository;
use crate::support::scratch::Scratch;

const TOKEN: &str = "secret";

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

  Arc::new(Ground::new(&service, &machine, None))
}

async fn front(ground: Arc<Ground>) -> u16 {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  port
}

async fn call(port: u16, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN);

  if let Some(body) = body {
    request = request.json(&body);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}

// A repository's checkout with one running job on an item of `stages` stages, its assignment running and its
// review standing at the first stage with a work send.
async fn running(scratch: &Scratch, worker: &str, job: i64, item: i64, stages: &[&str]) {
  let now = now_ms();

  repository(scratch.db(), worker, &format!("/checkouts/{worker}"), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', $3, 'running', $4, $4)"#,
      vec![job.into(), item.into(), worker.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_step")
         VALUES ($1, $2, 0, 'harness', $1, $3, 'running', $4, 'work', $5, 1, 'work')"#,
      vec![
        job.into(),
        item.into(),
        worker.into(),
        now.into(),
        serde_json::to_string(stages).unwrap().into(),
      ],
    )
    .await;
}

// The stage the job's next send works, as its row stands: what the runner keeps on the run it opens with
// (crates/jobs/src/control/work.rs).
async fn worked(scratch: &Scratch, job: i64) -> Value {
  json!(agency_server::job_facts::stage_worked(scratch.db(), job).await.expect("the row reads"))
}

// A stage that ran on hands the next one over in the same writing, and the row stands at that stage before
// its send goes out: the handed-over send's run keeps the next stage, not the one that ran on. The standing is
// what the run-on's one writing leaves (crates/jobs/src/job_review.rs, `ran_out`), and this is what a send
// opening from it works; the running-on itself is told in `control::job_reviews`.
#[tokio::test]
async fn a_stage_that_ran_on_leaves_the_next_send_to_work_the_stage_it_handed_over() {
  let scratch = Scratch::new().await;

  running(&scratch, "worker-u", 91, 91, &["Cut the guard", "Mend its test", "Verify the guard"]).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stages" = '["Cut the guard","Mend its test","Verify the guard"]'
         WHERE "id" = 91"#,
      vec![],
    )
    .await;

  // The row alone cannot tell an unexamined stage from an examined one; the run-on writes the next stage onto
  // the row before the next send goes out, and it is that later standing a run opening now would read.
  assert_eq!(worked(&scratch, 91).await, json!(1));
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = 2, "review_step" = 'work' WHERE "id" = 91"#,
      vec![],
    )
    .await;
  assert_eq!(
    worked(&scratch, 91).await,
    json!(2),
    "the handed-over stage is the one the next send works"
  );
}

// What the row answers where no send stands going: none, and where the plan is empty, the one stage of a job
// that runs no plan of steps.
#[tokio::test]
async fn a_row_standing_at_no_send_works_no_stage_and_a_job_of_no_plan_works_its_one() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let _ground = ground(&scratch, home.path());

  running(&scratch, "worker-v", 92, 92, &[]).await;

  // A job of one stage: the plan of none is its goal whole, worked as stage 1.
  assert_eq!(worked(&scratch, 92).await, json!(1));

  // Its final report, asked with no plan kept on the row, is the one stage too.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_step" = 'final', "review_stages" = '[]'
            WHERE "id" = 92"#,
      vec![],
    )
    .await;
  assert_eq!(worked(&scratch, 92).await, json!(1));

  // A row standing at no stage and no send going out works none, and no run is opened from it.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_step" = NULL WHERE "id" = 92"#,
      vec![],
    )
    .await;
  assert_eq!(worked(&scratch, 92).await, Value::Null);

  // The final report of a plan of four works its last stage.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_step" = 'final',
           "review_stages" = '["one","two","three","four"]' WHERE "id" = 92"#,
      vec![],
    )
    .await;
  assert_eq!(worked(&scratch, 92).await, json!(4));
}

// A plan the row keeps in a form that cannot be read is no plan of one stage: the read says which column and which
// job.
#[tokio::test]
async fn a_final_report_over_an_unreadable_plan_works_no_stage() {
  let scratch = Scratch::new().await;

  running(&scratch, "worker-x", 93, 93, &[]).await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_stage" = NULL, "review_step" = 'final', "review_stages" = 'not json'
         WHERE "id" = 93"#,
      vec![],
    )
    .await;

  let why = agency_server::job_facts::stage_worked(scratch.db(), 93)
    .await
    .expect_err("it cannot be read");

  assert!(why.contains("job 93") && why.contains("review_stages"), "{why}");
}

fn opening(unit: &str, stage: Option<i64>, started_at: i64) -> Opening {
  Opening {
    agent: "worker-w".into(),
    kind: agency_server::run_log::AgentKind::Checkout,
    chat_id: None,
    work_unit: unit.into(),
    depth: 0,
    cap_ms: None,
    started_at,
    started_by: None,
    search_id: None,
    round: None,
    message_id: None,
    title: None,
    stage,
    carried: false,
  }
}

fn closing(finished_at: i64, spent: Option<Spent>) -> Closing {
  Closing {
    finished_at,
    outcome: "answered".into(),
    context_tokens: None,
    spent,
  }
}

// The runs of one item's two jobs answer their stages in one list read by their names; a send still going
// answers its stage with no figures yet; and a road that reported none leaves the closed run's figures none.
#[tokio::test(flavor = "multi_thread")]
async fn the_runs_of_one_items_two_jobs_answer_their_stages_in_one_list() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = ground(&scratch, home.path());
  let port = front(ground).await;

  // Item 93: job 93 worked stage 1 and answered figures, then its rework's send answered none; job 94 took
  // the item up again, and its stage 2 send is going now.
  let first = run_ledger::open(scratch.db(), &opening("job-93", Some(1), 1_000)).await.unwrap();
  run_ledger::close(
    scratch.db(),
    first,
    &closing(
      60_000,
      Some(Spent {
        input_tokens: Some(100),
        output_tokens: Some(40),
        cache_read_tokens: Some(900),
        cache_write_tokens: Some(10),
        cost_micros: 5_000,
      }),
    ),
  )
  .await
  .unwrap();
  let second = run_ledger::open(scratch.db(), &opening("job-93", Some(1), 70_000)).await.unwrap();
  run_ledger::close(scratch.db(), second, &closing(80_000, None)).await.unwrap();
  let going = run_ledger::open(scratch.db(), &opening("job-94", Some(2), 90_000)).await.unwrap();

  let (_, page) = call(port, reqwest::Method::GET, "/runs?names=job-93,job-94&limit=500", None).await;
  let items = page["items"].as_array().unwrap();

  assert_eq!(items.len(), 3, "{page}");
  assert_eq!(items[0]["unitName"], "job-94");
  assert_eq!(items[0]["stage"], 2, "the send still going names the stage it works");
  assert_eq!(items[0]["state"], "open");
  assert_eq!(items[0]["counts"], json!({}), "a send still going has reported no counts yet");
  assert_eq!(items[0]["usage"], Value::Null);
  assert_eq!(items[1]["stage"], 1, "the rework's send keeps the stage it reworked");
  assert_eq!(
    items[1]["usage"],
    Value::Null,
    "a road that reported none leaves the run's figures none"
  );
  assert_eq!(items[1]["spentTokens"], Value::Null);
  assert_eq!(items[1]["counts"], json!({ "tools": 0 }));
  assert_eq!(items[2]["stage"], 1);
  assert_eq!(
    items[2]["usage"],
    json!({ "inputTokens": 100, "outputTokens": 40, "cacheReadTokens": 900, "cacheWriteTokens": 10 })
  );
  assert_eq!(items[2]["spentTokens"], 1_050);

  // A run opened across the boundary names no stage, which is every run that is no job's send.
  let chat = run_ledger::open(scratch.db(), &opening("chat:-5:9", None, 1_000)).await.unwrap();

  assert_eq!(run_ledger::read(scratch.db(), chat).await.unwrap().unwrap().stage, None);
  assert_eq!(run_ledger::read(scratch.db(), going).await.unwrap().unwrap().stage, Some(2));
}

// The tool lines one job's unit leaves fall to the run whose span holds them, and the runs of one unit add up
// to the unit's whole rather than each standing at the count so far.
#[tokio::test]
async fn a_closed_run_counts_the_tools_written_between_its_start_and_its_close() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let _ground = ground(&scratch, home.path());

  let send_one = run_ledger::open(scratch.db(), &opening("job-95", Some(1), 1_000)).await.unwrap();
  let send_two = run_ledger::open(scratch.db(), &opening("job-95", Some(2), 3_000)).await.unwrap();
  scratch
    .run(
      r#"INSERT INTO "agent_log" ("agent", "run", "at", "kind", "text")
         VALUES ('worker-w', 'job-95', 800,  'tool', 'before either send'),
                ('worker-w', 'job-95', 1_500, 'tool', 'first send'),
                ('worker-w', 'job-95', 2_500, 'tool', 'first send'),
                ('seat-02', 'job-95', 3_500, 'tool', 'second send, written under the seat that worked it'),
                ('seat-02', 'job-96', 3_500, 'tool', 'another unit')"#,
      vec![],
    )
    .await;

  run_ledger::close(scratch.db(), send_one, &closing(2_800, None)).await.unwrap();
  run_ledger::close(scratch.db(), send_two, &closing(4_000, None)).await.unwrap();

  assert_eq!(
    run_ledger::read(scratch.db(), send_one).await.unwrap().unwrap().tools,
    Some(2),
    "the first send's run counts its own lines"
  );
  assert_eq!(
    run_ledger::read(scratch.db(), send_two).await.unwrap().unwrap().tools,
    Some(1),
    "the second send's run counts its unit's line written in its span, whoever wrote it: a job's lines stand \
     under the seat that worked, not under the name its run row carries, and lines of another unit count for nothing"
  );

  // Runs listed by name are what a consumer sums per stage: their tool counts and spans add to the job's
  // whole, and the search answers them together.
  let page = run_ledger::search(
    scratch.db(),
    &Search {
      limit: 50,
      names: vec!["job-95".into()],
      ..Default::default()
    },
  )
  .await
  .unwrap();

  assert_eq!(page.runs.len(), 2);
  assert_eq!(page.runs.iter().map(|run| run.tools.unwrap()).sum::<i64>(), 3);
  assert_eq!(page.runs.iter().map(|run| run.stage.unwrap()).collect::<Vec<_>>(), vec![2, 1]);
}
