//! A job whose pipeline forks into branches (docs/job-review.md, 「Stages」), over the graph its row names.

use std::sync::Arc;
use std::time::Duration;

use agency_jobs::job_branches::take_up;
use agency_jobs::job_moments::heard;
use agency_jobs::job_review::{carried_on, forget_said, reported, say_done};
use agency_jobs::node_agents::declaration_name;
use agency_jobs::pipeline_graph::{Progress, install, stage_of, stand, steps};
use agency_server::job_listener::Moment;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::queue::{cancels, settings, stops};
use agency_server::run_ledger::{self, Opening};
use agency_server::run_pickup::{self, InFlight};
use agent_session::SendEnd;
use policy::job_review::{Condition, Edge, NodeAgent, Pipeline};
use serde_json::{Value, json};

use super::job_reviews::{call, checkout_of, front, ground_on_peers, running_at, seated};
use crate::server::pipeline_graph::{forked, forked_with_tool, with_tool_and_instruction};
use crate::support::grounds::{deepseek_balance, seeded_with, standalone};
use crate::support::peers::Peers;
use crate::support::rows::{seats_of_no_owner, taking_work};
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;
use crate::support::tool_host;

// The nodes of the fork graph, in the order a job reaches them.
const NODES: [&str; 6] =
  ["investigation", "review_a", "review_b", "join", "implementation", "verification"];

// A job on `worker` whose row names the fork graph, its two branches running, each in a run of its own.
async fn forked_job(scratch: &Scratch, worker: &str, job: i64, item: i64) {
  install(forked()).unwrap();
  running_at(scratch, worker, job, item, &NODES, 4).await;

  let node = |state: &str, run: Option<String>| {
    let part = i64::from(state != "waiting");

    json!({ "state": state, "part": part, "loops": 0, "run": run })
  };
  let branch = |key: &str| node("running", Some(format!("job-{job}-branch-{key}")));
  let nodes = json!({ "pipeline": "Fork test", "version": 1, "nodes": {
    "investigation": node("done", None),
    "review_a": branch("review_a"),
    "review_b": branch("review_b"),
    "join": node("running", None),
    "implementation": node("waiting", None),
    "verification": node("waiting", None),
  } });

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_waits" = 'branches', "review_step" = NULL,
           "run_name" = $2, "review_nodes" = $3
         WHERE "id" = $1"#,
      vec![job.into(), format!("job-{job}").into(), nodes.to_string().into()],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_reads_its_stages_from_the_pipeline_its_nodes_name() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground).await;

  forked_job(&scratch, "worker-fk", 71, 111).await;

  let (status, job) = call(port, reqwest::Method::GET, "/jobs/71", None).await;
  let keys: Vec<Option<&str>> = job["review"]["stageSeats"]
    .as_array()
    .unwrap()
    .iter()
    .map(|seat| seat["key"].as_str())
    .collect();

  assert_eq!((status, keys), (200, NODES.map(Some).to_vec()), "{job}");
}

// The word of a branch's send, said under the branch's run name, stands under that branch's own key and not the
// job's, and is let go with the job's words and no other job's.
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_s_word_is_kept_apart_from_the_job_s() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, _vars) = ground_on_peers(&scratch, home.path()).await;
  let port = front(ground).await;

  forked_job(&scratch, "worker-bw", 72, 112).await;
  checkout_of(&scratch, home.path(), "worker-bw", false, false).await;

  let say = |body: Value| call(port, reqwest::Method::POST, "/work-done", Some(body));
  let kept = async |key: &str| settings::get(scratch.db(), key).await.unwrap().is_some();

  for run in ["job-72", "job-72-branch-join", "job-72-branch-implementation", "job-73-branch-review_a"] {
    let (status, answered) = say(json!({ "runName": run })).await;

    assert_eq!((status, answered["code"].as_str()), (404, Some("no-job")), "{run}: {answered}");
  }

  let (status, answered) = say(json!({ "runName": "job-72-branch-review_a", "parts": ["a", "b"] })).await;

  assert_eq!((status, answered["code"].as_str()), (409, Some("not-investigation")), "{answered}");

  let (status, answered) = say(json!({ "runName": "job-72-branch-review_a" })).await;

  assert_eq!((status, &answered["jobId"]), (201, &json!(72)), "{answered}");
  assert!(kept("job_done:72:review_a").await);
  assert!(!kept("job_done:72").await);
  assert!(!kept("job_done:72:review_b").await);

  for key in ["job_done:72", "job_done:720:review_a"] {
    settings::set(scratch.db(), key, "{}").await.unwrap();
  }

  forget_said(scratch.db(), 72).await.unwrap();

  assert!(!kept("job_done:72:review_a").await);
  assert!(!kept("job_done:72").await);
  assert!(kept("job_done:720:review_a").await);
}

// A job on `worker` at the first stage of `pipeline`, on a ground whose roles hold seats on a road that answers.
async fn forking(
  scratch: &Scratch,
  home: &std::path::Path,
  pipeline: Pipeline,
  worker: &str,
  job: i64,
) -> Arc<Ground> {
  forking_with_peers(scratch, home, pipeline, worker, job).await.0
}

// The same, with the stand-in of the job service that keeps the job's review entries.
async fn forking_with_peers(
  scratch: &Scratch,
  home: &std::path::Path,
  pipeline: Pipeline,
  worker: &str,
  job: i64,
) -> (Arc<Ground>, Peers) {
  forking_over(scratch, home, pipeline, worker, job, &[], true).await
}

// The same with every branch node naming no agent, so each branch waits for its supervisor.
const ACCOUNT: i64 = 7;

async fn forking_bare(
  scratch: &Scratch,
  home: &std::path::Path,
  pipeline: Pipeline,
  worker: &str,
  job: i64,
) -> (Arc<Ground>, Peers) {
  forking_over(scratch, home, pipeline, worker, job, &[], false).await
}

// The same, on a ground whose variables carry `more` too. With `named`, each node naming no agent of its own gets
// an agent of its role kept on its seat, so its run goes out without waiting; without, the stages keep no agent
// and wait for their supervisor.
async fn forking_over(
  scratch: &Scratch,
  home: &std::path::Path,
  pipeline: Pipeline,
  worker: &str,
  job: i64,
  more: &[(&str, String)],
  named: bool,
) -> (Arc<Ground>, Peers) {
  standalone(&home.join("data"));
  let (peers, mut vars) = crate::support::peers::stand().await;

  vars.extend(more.iter().map(|(name, value)| ((*name).to_owned(), value.clone())));
  let ground = Arc::new(seeded_with(scratch.db(), home, &vars).await);

  deepseek_balance(&ground, 5.0).await;

  for role in ["scout", "verifier", "coder"] {
    seats_of_no_owner(scratch.db(), role, &[("deepseek", "deepseek-flash"); 4]).await;
  }

  taking_work(scratch.db()).await;
  install(pipeline.clone()).unwrap();

  let stages = steps(&pipeline, &[]);
  let words: Vec<&str> = stages.iter().map(String::as_str).collect();
  let nodes = Progress::from_stage(&pipeline, Some(1), stages.len()).unwrap();

  running_at(scratch, worker, job, job + 40, &words, 1).await;

  let mut seats = serde_json::Map::new();

  if named {
    let mut branch_round: std::collections::BTreeMap<String, usize> = Default::default();

    for node in &pipeline.node {
      if node.seat.is_some() || node.declare.is_some() {
        continue;
      }

      if !matches!(node.agent.as_str(), "scout" | "verifier" | "coder") {
        continue;
      }

      let index = if node.key.starts_with("review_") {
        let at = branch_round.entry(node.agent.clone()).or_insert(0);

        *at += 1;
        *at
      } else {
        1
      };

      seats.insert(
        node.key.clone(),
        json!({ "agent": format!("{}-{:02}", node.agent, index), "model": null, "role": node.agent }),
      );
    }

    scratch
      .run(
        r#"UPDATE "jobs" SET "review_nodes" = $2, "stage_seats" = $3 WHERE "id" = $1"#,
        vec![
          job.into(),
          serde_json::to_string(&nodes).unwrap().into(),
          json!({ "place": "todo", "account": null, "stages": seats }).to_string().into(),
        ],
      )
      .await;
  } else {
    scratch
      .run(
        r#"UPDATE "jobs" SET "review_nodes" = $2, "stage_seats" = $3 WHERE "id" = $1"#,
        vec![
          job.into(),
          serde_json::to_string(&nodes).unwrap().into(),
          json!({ "place": "todo", "account": ACCOUNT, "stages": seats }).to_string().into(),
        ],
      )
      .await;
    scratch
      .run(
        r#"UPDATE "role_agents" SET "owner_account" = $1 WHERE "owner_account" IS NULL"#,
        vec![ACCOUNT.into()],
      )
      .await;
  }

  (ground, peers)
}

// The job's first stage ended whole, and the branches it forked into sent out on `sessions`.
async fn forked_out(ground: &Arc<Ground>, sessions: &Arc<StandIn>, job: i64) {
  say_done(ground, job, None, vec![], vec![], None).await.unwrap();

  let handed = reported(ground, job, "Investigated: the finding.", None, true)
    .await
    .expect("the job forks");

  assert!(handed.branches);
  carried_on(ground.clone(), sessions.clone(), job, handed).await;
}

// The runs of the sends handed, once `count` of them went out.
pub(super) async fn sent(sessions: &StandIn, count: usize) -> Vec<(String, String)> {
  for _ in 0..600 {
    if sessions.runs().len() >= count {
      return sessions.runs();
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("{count} sends never went out: {:?}", sessions.runs());
}

// The send of the branch `key` says its step is done and ends with `words`.
async fn finish(ground: &Ground, sessions: &StandIn, job: i64, key: &str, words: &str) {
  say_done(ground, job, Some(key), vec![], vec![], None).await.unwrap();
  sessions.release(&format!("job-{job}-branch-{key}"), words);
}

async fn row(scratch: &Scratch, job: i64) -> Value {
  let row = store::one(
    scratch.db(),
    r#"SELECT "state", "review_stage", "review_waits", "review_step", "review_nodes", "stage_taken"
       FROM "jobs" WHERE "id" = $1"#,
    vec![job.into()],
  )
  .await
  .unwrap()
  .unwrap();
  let text = |column: &str| row.try_get::<Option<String>>("", column).unwrap();
  let read = |column: &str| {
    text(column)
      .and_then(|text| serde_json::from_str::<Value>(&text).ok())
      .unwrap_or(Value::Null)
  };

  json!({
    "state": text("state"),
    "stage": row.try_get::<Option<i64>>("", "review_stage").unwrap(),
    "waits": text("review_waits"),
    "step": text("review_step"),
    "nodes": read("review_nodes")["nodes"],
    "taken": read("stage_taken"),
  })
}

// The seats of the job's branches that stand let in, none of them keyed by a checkout.
async fn branch_seats(scratch: &Scratch, job: i64) -> i64 {
  scratch
    .count(
      r#"SELECT COUNT(*) FROM "role_slot_requests"
         WHERE "owner" = $1 AND "state" = 'active' AND "request_key" LIKE '%-branch-%' AND "place_key" IS NULL"#,
      vec![format!("job-{job}").into()],
    )
    .await
}

// Waits until the branch at `key` stands done and holds its seat no more.
async fn done(scratch: &Scratch, job: i64, key: &str) {
  for _ in 0..600 {
    let at = row(scratch, job).await["nodes"][key].clone();
    let held = scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "token" = $1 AND "state" = 'active'"#,
        vec![at["seat"].as_str().unwrap_or_default().into()],
      )
      .await;

    if at["state"] == "done" && held == 0 {
      return;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("job {job}: its branch {key} never ended: {}", row(scratch, job).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_branches_run_side_by_side_and_the_join_hands_both_reports_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = forking(&scratch, home.path(), forked(), "worker-fj", 81).await;
  let sessions = StandIn::holding();

  seated(&scratch, 81).await;
  forked_out(&ground, &sessions, 81).await;

  // Both sends are out before either ends.
  let sends = sent(&sessions, 2).await;
  let mut runs: Vec<&str> = sends.iter().map(|(run, _)| run.as_str()).collect();

  runs.sort_unstable();
  assert_eq!(runs, ["job-81-branch-review_a", "job-81-branch-review_b"]);
  assert!(sends.iter().all(|(_, words)| words.contains("Investigated: the finding.")), "{sends:?}");

  let at = row(&scratch, 81).await;

  assert_eq!(
    [&at["state"], &at["stage"], &at["waits"], &at["step"]],
    [&json!("reviewing"), &json!(4), &json!("branches"), &Value::Null],
    "{at}"
  );
  assert_eq!(branch_seats(&scratch, 81).await, 2);
  assert!(at["taken"]["2"]["agent"].is_string() && at["taken"]["3"]["agent"].is_string(), "{at}");
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "role_slot_requests" WHERE "token" = 'seat-81' AND "state" = 'active'"#,
        vec![],
      )
      .await,
    0,
    "the fork gives the job's own seat back"
  );

  finish(&ground, &sessions, 81, "review_a", "A found nothing wrong.").await;
  done(&scratch, 81, "review_a").await;

  let at = row(&scratch, 81).await;

  assert_eq!(
    (&at["waits"], &at["nodes"]["join"]["state"]),
    (&json!("branches"), &json!("running")),
    "{at}"
  );
  assert_eq!(sessions.runs().len(), 2, "the first branch to end hands nothing on");

  finish(&ground, &sessions, 81, "review_b", "B read it all.").await;

  let sends = sent(&sessions, 3).await;
  let (run, words) = &sends[2];

  assert_eq!((sends.len(), run.as_str()), (3, "job-81"));

  for report in ["Investigated: the finding.", "A found nothing wrong.", "B read it all."] {
    assert!(words.contains(report), "{report} is not handed on: {words}");
  }

  let at = row(&scratch, 81).await;

  assert_eq!(
    [&at["stage"], &at["waits"], &at["nodes"]["implementation"]["state"]],
    [&json!(5), &Value::Null, &json!("running")],
    "{at}"
  );
}

// A branch whose node references an agent runs on it, and one whose node declares an agent runs on the seat given of
// the declaration (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_branch_runs_on_the_agent_its_node_references_or_declares() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let mut graph = forked();

  graph.name = "Branch agent test".to_owned();
  graph.node.iter_mut().for_each(|node| match node.key.as_str() {
    "review_a" => node.seat = Some("verifier-pin".to_owned()),
    "review_b" => {
      node.declare = Some(NodeAgent {
        prompt: "Read it twice.".to_owned(),
        provider: "deepseek".to_owned(),
        model: "deepseek-flash".to_owned(),
        effort: None,
      });
    }
    _ => {}
  });

  let ground = forking(&scratch, home.path(), graph.clone(), "worker-ba", 94).await;
  let sessions = StandIn::holding();

  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model")
         VALUES ('verifier-pin', 'verifier', 'deepseek', 'deepseek-flash')"#,
      vec![],
    )
    .await;
  stand(&ground, graph.clone()).await.unwrap();
  crate::support::rows::taking_work(scratch.db()).await;
  seated(&scratch, 94).await;
  forked_out(&ground, &sessions, 94).await;
  sent(&sessions, 2).await;

  let asked = store::all(
    scratch.db(),
    r#"SELECT "request_key", "seat" FROM "role_slot_requests"
       WHERE "owner" = 'job-94' AND "request_key" LIKE '%-branch-%'"#,
    vec![],
  )
  .await
  .unwrap();
  let seat_of = |key: &str| {
    asked
      .iter()
      .find(|row| row.try_get::<String>("", "request_key").unwrap().contains(&format!("-branch-{key}-")))
      .and_then(|row| row.try_get::<Option<String>>("", "seat").unwrap())
  };
  let declared = declaration_name(&graph.name, graph.find("review_b").unwrap());

  assert_eq!(seat_of("review_a").as_deref(), Some("verifier-pin"), "{}", asked.len());
  assert_eq!(seat_of("review_b"), Some(format!("{declared}-p")));
}

// The fork graph with two more read-only branches, one more than a job holds seats for.
fn wide() -> Pipeline {
  widened("Wide fork test", &["review_c", "review_d"])
}

// The fork graph under `name` with a read-only branch more for each of `keys`.
fn widened(name: &str, keys: &[&str]) -> Pipeline {
  let mut pipeline = forked();
  let like = pipeline.find("review_b").unwrap().clone();

  pipeline.name = name.to_owned();

  for &key in keys {
    let mut node = like.clone();

    node.key = key.to_owned();
    pipeline.node.push(node);
    pipeline.edge.extend([("investigation", key), (key, "join")].map(|(from, to)| Edge {
      from: from.to_owned(),
      to: to.to_owned(),
      when: Condition::Always,
      max: None,
    }));
  }

  pipeline
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_holds_no_more_seats_for_its_branches_than_its_most() {
  assert_eq!(policy::job_review::JOB_REVIEW.branch_seats_most, 3);

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers) = forking_bare(&scratch, home.path(), wide(), "worker-wd", 82).await;
  let sessions = StandIn::holding();

  peers.lock().unwrap().items.insert(
    122,
    json!({
      "id": 122,
      "title": "item 122",
      "brief": "",
      "background": null,
      "goal": "",
      "conversation": [],
      "state": "leased",
      "queueName": "todo",
      "position": 0,
      "priority": 0,
      "labels": {},
      "approvals": [],
      "createdAt": 0,
      "changedAt": 0,
      "roomId": 5,
    }),
  );
  forked_out(&ground, &sessions, 82).await;

  // A branch naming no agent waits with its own stage wait, and the cap of three branch sends still holds: the
  // fourth branch waits a send to end before it enters its wait.
  let mut named: Vec<String> = Vec::new();

  for _ in 0..600 {
    let waits = agency_jobs::queue::stage_waits::every(scratch.db()).await.unwrap();

    named = waits.iter().filter(|wait| wait.job == 82).map(|wait| wait.key.clone()).collect();

    if named.len() >= 3 {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(named.len(), 3, "three branches wait, each with its own record: {named:?}");
  named.sort();
  assert_eq!(named, ["review_a", "review_b", "review_c"]);
  assert!(sessions.runs().is_empty(), "no branch send goes out while its stage waits");
  assert_eq!(branch_seats(&scratch, 82).await, 0);

  let agents = agency_server::role_agents::every(scratch.db()).await.unwrap();
  let read = agency_jobs::watches::queue_idle::Standing {
    accounts: [ACCOUNT].into(),
    agents,
    ..agency_jobs::watches::queue_idle::Standing::default()
  };
  let front =
    Arc::new(agency_server::control::Front::new("test-front".to_owned(), ground.clone()).unwrap());

  agency_jobs::queue::take::pass(scratch.db(), ground.vars(), &front, &read, agency_server::now_ms())
    .await
    .expect("the take looked");

  let open = agency_jobs::queue::take::open(scratch.db()).await.unwrap();

  assert_eq!(open.len(), 1, "one branch's stage is asked about at a time");
  let question = open[0].question;
  let asked = agency_jobs::queue::stage_waits::every(scratch.db())
    .await
    .unwrap()
    .into_iter()
    .find(|wait| wait.question == Some(question))
    .expect("the ask belongs to a stage wait");
  let service = JobService::of(ground.vars()).expect("a job service");

  assert!(
    agency_jobs::queue::take::answered(
      scratch.db(),
      ground.vars(),
      &front,
      &service,
      question,
      agency_jobs::queue::take::START,
      None,
    )
    .await
    .expect("the answer is carried out")
  );

  let sends = sent(&sessions, 1).await;
  let (run, _) = &sends[0];

  assert_eq!(run, &format!("job-82-branch-{}", asked.key));
  assert_eq!(sessions.runs().len(), 1, "only the branch the supervisor gave a seat goes out");
  assert_eq!(branch_seats(&scratch, 82).await, 1, "the branch it went out on holds one seat");

  finish(&ground, &sessions, 82, &asked.key, "That branch read it all.").await;
  done(&scratch, 82, &asked.key).await;

  // The branch ended, so the fourth branch enters its wait, still no more than three branch sends at once.
  for _ in 0..600 {
    let named = agency_jobs::queue::stage_waits::every(scratch.db()).await.unwrap();
    let fourth = named.iter().any(|wait| wait.job == 82 && wait.key == "review_d");

    if fourth {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  let named = agency_jobs::queue::stage_waits::every(scratch.db()).await.unwrap();
  let mut keys: Vec<String> =
    named.iter().filter(|wait| wait.job == 82).map(|wait| wait.key.clone()).collect();
  let mut expected: Vec<String> = ["review_a", "review_b", "review_c"]
    .into_iter()
    .filter(|key| *key != asked.key.as_str())
    .map(str::to_owned)
    .collect();

  expected.push("review_d".to_owned());

  keys.sort_unstable();
  expected.sort_unstable();
  assert_eq!(
    keys, expected,
    "the branch given a seat forgot its wait and the fourth branch entered its own"
  );
  assert_eq!(sessions.runs().len(), 1, "still only the one branch given a seat ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_checkout_stands_on_a_node_does_not_fork() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = forking(&scratch, home.path(), forked(), "worker-nd", 83).await;

  scratch
    .run(r#"UPDATE "repositories" SET "node" = 'far' WHERE "name" = 'worker-nd'"#, vec![])
    .await;
  say_done(&ground, 83, None, vec![], vec![], None).await.unwrap();

  assert!(reported(&ground, 83, "Investigated.", None, true).await.is_none());

  let at = row(&scratch, 83).await;
  let told = scratch
    .count(
      r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 83 AND "review_words" LIKE '%stands on node far%'"#,
      vec![],
    )
    .await;

  assert_eq!((&at["stage"], &at["waits"], told), (&json!(1), &Value::Null, 1), "{at}");
}

// Whether a cancellation stands over the run of the job's branch at `key`.
async fn cancelled(scratch: &Scratch, job: i64, key: &str) -> bool {
  cancels::standing_named(scratch.db(), &format!("job-{job}-branch-{key}")).await.unwrap()
}

// Waits until the job's question to its supervisor stands on its row.
async fn asked(scratch: &Scratch, job: i64) {
  for _ in 0..600 {
    let count = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "review_question" IS NOT NULL"#;

    if scratch.count(count, vec![job.into()]).await == 1 {
      return;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("job {job} never asked: {}", row(scratch, job).await);
}

fn states(at: &Value) -> [&str; 5] {
  ["investigation", "review_a", "review_b", "join", "implementation"]
    .map(|key| at["nodes"][key]["state"].as_str().unwrap_or_default())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_branch_stops_the_other_and_takes_its_fail_edge_then_asks() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = forking(&scratch, home.path(), forked(), "worker-ff", 84).await;
  let sessions = StandIn::holding();

  forked_out(&ground, &sessions, 84).await;
  sent(&sessions, 2).await;
  // A check that says nothing of its step does not pass the work.
  sessions.release("job-84-branch-review_a", "A found a fault.");

  let sends = sent(&sessions, 3).await;
  let (run, words) = &sends[2];

  assert_eq!(run, "job-84");
  assert!(words.contains("A found a fault."), "{words}");
  assert!(cancelled(&scratch, 84, "review_b").await);
  assert_eq!(branch_seats(&scratch, 84).await, 0);

  let at = row(&scratch, 84).await;

  assert_eq!([&at["state"], &at["stage"], &at["waits"]], [&json!("running"), &json!(1), &Value::Null]);
  assert_eq!(states(&at), ["running", "failed", "waiting", "waiting", "waiting"], "{at}");

  sessions.release("job-84-branch-review_b", "B was cut short.");

  for _ in 0..600 {
    if !cancelled(&scratch, 84, "review_b").await {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert!(!cancelled(&scratch, 84, "review_b").await, "the stop is taken back once the send ended");
  assert_eq!(row(&scratch, 84).await["nodes"], at["nodes"], "a stopped branch's end changes nothing");

  say_done(&ground, 84, None, vec![], vec![], None).await.unwrap();
  sessions.release("job-84", "Investigated again.");

  let mut runs: Vec<String> = sent(&sessions, 5).await.into_iter().skip(3).map(|(run, _)| run).collect();

  runs.sort_unstable();
  assert_eq!(runs, ["job-84-branch-review_a", "job-84-branch-review_b"]);

  // The edge was taken its most, once.
  sessions.release("job-84-branch-review_a", "A still finds a fault.");
  asked(&scratch, 84).await;

  let at = row(&scratch, 84).await;

  assert_eq!(
    [&at["state"], &at["stage"], &at["waits"]],
    [&json!("reviewing"), &json!(2), &Value::Null]
  );
  assert_eq!(states(&at), ["done", "running", "waiting", "waiting", "waiting"], "{at}");
  assert!(cancelled(&scratch, 84, "review_b").await);
  assert_eq!(branch_seats(&scratch, 84).await, 0);
  assert_eq!(sessions.runs().len(), 5, "the join hands nothing on");
  sessions.release("job-84-branch-review_b", "B was cut short.");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_every_branch_and_a_move_waits_for_the_join() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = forking(&scratch, home.path(), forked(), "worker-sm", 85).await;
  let port = front(ground.clone()).await;
  let sessions = StandIn::holding();
  let agent = "branch-moving-agent";

  forked_out(&ground, &sessions, 85).await;
  sent(&sessions, 2).await;

  let moved = json!({ "agentName": agent, "jobId": 85, "agent": "coder-02", "stage": "implementation" });
  let (status, refused) = call(port, reqwest::Method::POST, "/job-moves", Some(moved)).await;

  assert_eq!((status, refused["code"].as_str()), (409, Some("branches-under-way")), "{refused}");

  let stop = json!({ "state": "stopped", "report": "The owner stops it." });
  let stopping =
    tokio::spawn(async move { call(port, reqwest::Method::PATCH, "/jobs/85", Some(stop)).await });

  for _ in 0..600 {
    if cancelled(&scratch, 85, "review_a").await && cancelled(&scratch, 85, "review_b").await {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert!(cancelled(&scratch, 85, "review_a").await && cancelled(&scratch, 85, "review_b").await);
  assert!(!stopping.is_finished(), "the stop answers once the branches' sends ended");

  for key in ["review_a", "review_b"] {
    finish(&ground, &sessions, 85, key, "Cut short.").await;
  }

  let (status, job) = stopping.await.unwrap();

  assert_eq!((status, job["state"].as_str()), (200, Some("stopped")), "{job}");
  assert_eq!(sessions.runs().len(), 2, "an end after the stop hands nothing on");
  assert_eq!(states(&row(&scratch, 85).await), ["done", "running", "running", "running", "waiting"]);
  assert_eq!(branch_seats(&scratch, 85).await, 0);
  assert!(!cancelled(&scratch, 85, "review_a").await && !cancelled(&scratch, 85, "review_b").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_branch_sent_back_goes_past_the_join_with_every_report() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = forking(&scratch, home.path(), forked(), "worker-sb", 86).await;
  let sessions = StandIn::holding();

  forked_out(&ground, &sessions, 86).await;
  sent(&sessions, 2).await;
  finish(&ground, &sessions, 86, "review_a", "A found nothing wrong.").await;
  done(&scratch, 86, "review_a").await;
  // It has no fail edge, so its failure is put to the supervisor at once.
  sessions.release("job-86-branch-review_b", "B gave up.");
  asked(&scratch, 86).await;

  let at = row(&scratch, 86).await;

  assert_eq!([&at["state"], &at["stage"]], [&json!("reviewing"), &json!(3)], "{at}");
  assert_eq!(states(&at), ["done", "done", "running", "waiting", "waiting"], "{at}");

  // The row as a rejection leaves it, the send it asks for carried.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'running', "review_step" = 'work', "review_check" = NULL,
           "review_question" = NULL, "review_words" = NULL
         WHERE "id" = 86"#,
      vec![],
    )
    .await;
  say_done(&ground, 86, None, vec![], vec![], None).await.unwrap();

  let handed = reported(&ground, 86, "B read it after all.", None, true).await.expect("past the join");

  assert!(!handed.branches);

  let at = row(&scratch, 86).await;

  assert_eq!([&at["stage"], &at["step"]], [&json!(5), &json!("work")], "{at}");
  assert_eq!(states(&at), ["done", "done", "done", "done", "running"], "{at}");

  let carried = scratch
    .count(
      r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 86 AND "owed_words" LIKE '%A found nothing wrong.%'
           AND "owed_words" LIKE '%B read it after all.%'"#,
      vec![],
    )
    .await;

  assert_eq!(carried, 1, "the implementation is handed every branch's report");
}

// The row of the job forked into `pipeline` as a process that went away left it, with its nodes as `nodes` says.
async fn left_forked(scratch: &Scratch, pipeline: &Pipeline, job: i64, at: &str, nodes: Value) {
  let count = steps(pipeline, &[]).len();
  let nodes = json!({ "pipeline": pipeline.name, "version": pipeline.version, "nodes": nodes });

  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'reviewing', "review_waits" = 'branches', "review_step" = NULL,
           "review_stage" = $2, "review_nodes" = $3, "report" = 'Investigated: the finding.',
           "review_finding" = 'Investigated: the finding.'
         WHERE "id" = $1"#,
      vec![job.into(), stage_of(pipeline, at, count).into(), nodes.to_string().into()],
    )
    .await;
}

// A node as a job's row keeps it, its send out in `session` where one is named.
fn left(state: &str, job: i64, key: &str, session: Option<&str>, ledger: Option<i64>) -> Value {
  let run = session.map(|_| format!("job-{job}-branch-{key}"));

  json!({ "state": state, "part": i64::from(state != "waiting"), "loops": 0, "session": session,
    "run": run, "ledger": ledger })
}

// The report of the node `key` kept on the job's item, as its send's end wrote it.
fn kept_report(peers: &Peers, pipeline: &Pipeline, job: i64, key: &str, words: &str) {
  let stage = stage_of(pipeline, key, steps(pipeline, &[]).len());
  let entry = json!({ "ref": format!("job:{job}"), "kind": "report", "stage": stage, "body": words });

  peers.lock().unwrap().reviews.entry(job + 40).or_default().push(entry);
}

// The end of the send of the branch `key` as agency's pickup hands it, its step said done.
async fn picked_up(ground: &Ground, job: i64, key: &str, words: &str) {
  say_done(ground, job, Some(key), vec![], vec![], None).await.unwrap();

  let end = SendEnd::answered(format!("job-{job}-branch-{key}"), words);
  let moment = Moment::PickedUpEnded {
    worked: None,
    end: Box::new(end),
    prefix: None,
  };

  heard(ground, job, moment).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_branch_is_taken_up_by_itself_after_a_restart() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let pipeline = widened("Restart fork test", &["review_c", "review_d", "review_e"]);
  let (ground, peers) = forking_with_peers(&scratch, home.path(), pipeline.clone(), "worker-rs", 87).await;
  let sessions = StandIn::holding();
  let opening = Opening {
    agent: "worker-rs".to_owned(),
    kind: agency_server::run_log::AgentKind::Checkout,
    chat_id: None,
    work_unit: "job-87".to_owned(),
    depth: 0,
    cap_ms: None,
    started_at: agency_server::now_ms(),
    started_by: None,
    search_id: None,
    round: None,
    message_id: None,
    title: None,
    stage: None,
    carried: false,
  };
  let ledger = run_ledger::open(&ground.db, &opening).await.unwrap();

  // A had ended; B's send goes on; C's ended while nothing heard it; agency let D's go; E had not gone out.
  let nodes = json!({
    "investigation": left("done", 87, "investigation", None, None),
    "review_a": left("done", 87, "review_a", None, None),
    "review_b": left("running", 87, "review_b", Some("before-b"), None),
    "review_c": left("running", 87, "review_c", Some("before-c"), None),
    "review_d": left("running", 87, "review_d", Some("before-d"), Some(ledger)),
    "review_e": left("running", 87, "review_e", None, None),
    "join": left("running", 87, "join", None, None),
  });

  left_forked(&scratch, &pipeline, 87, "join", nodes).await;
  kept_report(&peers, &pipeline, 87, "review_a", "A found nothing wrong.");
  run_pickup::keep(
    &ground.db,
    &InFlight {
      session: "before-b".to_owned(),
      run: "job-87-branch-review_b".to_owned(),
      key: None,
      agent: "worker-rs".to_owned(),
      chat_id: None,
      ledger: None,
      job: Some(87),
      seat: None,
      started_at: agency_server::now_ms(),
    },
  )
  .await;
  picked_up(&ground, 87, "review_c", "C read it.").await;
  take_up(&ground, sessions.clone()).await;

  let mut runs: Vec<String> = sent(&sessions, 2).await.into_iter().map(|(run, _)| run).collect();

  runs.sort_unstable();
  assert_eq!(runs, ["job-87-branch-review_d", "job-87-branch-review_e"]);
  done(&scratch, 87, "review_c").await;
  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "runs" WHERE "id" = $1 AND "finished_at" IS NOT NULL"#,
        vec![ledger.into()],
      )
      .await,
    1,
    "the run of the send agency let go is closed"
  );

  finish(&ground, &sessions, 87, "review_d", "D read it.").await;
  done(&scratch, 87, "review_d").await;
  finish(&ground, &sessions, 87, "review_e", "E read it.").await;
  done(&scratch, 87, "review_e").await;

  let at = row(&scratch, 87).await;

  assert_eq!(
    [&at["waits"], &at["nodes"]["review_b"]["session"], &at["nodes"]["join"]["state"]],
    [&json!("branches"), &json!("before-b"), &json!("running")],
    "{at}"
  );
  assert_eq!(sessions.runs().len(), 2, "the send that goes on is waited for, not sent again");

  picked_up(&ground, 87, "review_b", "B read it all.").await;

  let sends = sent(&sessions, 3).await;
  let (run, words) = &sends[2];

  assert_eq!(run, "job-87");

  for report in ["A found nothing wrong.", "B read it all.", "C read it.", "D read it.", "E read it."] {
    assert!(words.contains(report), "{report} is not handed on: {words}");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_hands_on_a_join_left_behind_and_carries_a_stop_through() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers) = forking_with_peers(&scratch, home.path(), forked(), "worker-jl", 88).await;
  let sessions = StandIn::holding();

  // Every branch of job 88 ended and its join was not handed on.
  let nodes = json!({
    "investigation": left("done", 88, "investigation", None, None),
    "review_a": left("done", 88, "review_a", None, None),
    "review_b": left("done", 88, "review_b", None, None),
    "join": left("done", 88, "join", None, None),
    "implementation": left("running", 88, "implementation", None, None),
  });

  left_forked(&scratch, &forked(), 88, "implementation", nodes).await;
  kept_report(&peers, &forked(), 88, "review_a", "A found nothing wrong.");
  kept_report(&peers, &forked(), 88, "review_b", "B read it all.");

  // Job 89 was asked to stop with its branches under way.
  let stages = steps(&forked(), &[]);
  let words: Vec<&str> = stages.iter().map(String::as_str).collect();

  running_at(&scratch, "worker-st", 89, 129, &words, 1).await;

  let nodes = json!({
    "investigation": left("done", 89, "investigation", None, None),
    "review_a": left("running", 89, "review_a", None, None),
    "review_b": left("running", 89, "review_b", None, None),
    "join": left("running", 89, "join", None, None),
  });

  left_forked(&scratch, &forked(), 89, "join", nodes).await;
  stops::mark_job_stopped(&ground.db, 89, "The owner stops it.").await.unwrap();
  take_up(&ground, sessions.clone()).await;

  let sends = sent(&sessions, 1).await;
  let (run, words) = &sends[0];

  assert_eq!(run, "job-88");
  assert!(words.contains("A found nothing wrong.") && words.contains("B read it all."), "{words}");

  for _ in 0..600 {
    if row(&scratch, 89).await["state"] == "stopped" {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(row(&scratch, 89).await["state"], "stopped");
  assert_eq!(sessions.runs().len(), 1, "a stopped job sends no branch out");
}

// A job on `worker` at the first stage of `pipeline`, whose ground reaches a tool host standing under `home`.
pub(super) async fn tooling(
  scratch: &Scratch,
  home: &std::path::Path,
  pipeline: Pipeline,
  worker: &str,
  job: i64,
) -> (Arc<Ground>, Peers, std::sync::Arc<std::sync::Mutex<tool_host::Kept>>) {
  let socket = home.join("mcp-host.sock");
  let host = tool_host::stand(&socket);
  let more = tool_host::vars(&socket);
  let (ground, peers) = forking_over(scratch, home, pipeline, worker, job, &more, true).await;

  (ground, peers, host)
}

// The tool the node `key` of `pipeline` calls, named `name`.
fn calling(pipeline: &mut Pipeline, key: &str, name: &str) {
  // Pipelines are installed by name for the whole process, so a graph that differs stands under a name of its own.
  pipeline.name = format!("{} calling {name}", pipeline.name);

  let node = pipeline.node.iter_mut().find(|node| node.key == key).unwrap();

  node.tool.as_mut().unwrap().name = name.to_owned();
}

// A tool node between two others calls its tool with no send and no seat, and what the tool wrote is the report the
// instruction node after it opens on (docs/job-review.md, 「Stages」).
#[tokio::test(flavor = "multi_thread")]
async fn a_tool_node_calls_its_tool_and_the_instruction_after_it_is_handed_what_it_wrote() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, peers, host) =
    tooling(&scratch, home.path(), with_tool_and_instruction(), "worker-tm", 101).await;
  let sessions = StandIn::holding();

  seated(&scratch, 101).await;
  say_done(&ground, 101, None, vec![], vec![], None).await.unwrap();

  let handed = reported(&ground, 101, "Investigated: the finding.", None, true)
    .await
    .expect("the job goes on");

  // The instruction stage's send is held by the stand-in, so its carrying is left running and ended with the test.
  let carrying = tokio::spawn(carried_on(ground.clone(), sessions.clone(), 101, handed));

  let sends = sent(&sessions, 1).await;
  let (run, words) = &sends[0];

  assert_eq!(run, "job-101");
  assert!(words.contains("formatted 3 files"), "the tool's report is handed on: {words}");

  {
    let kept = host.lock().unwrap();

    assert_eq!(kept.called.len(), 1, "{:?}", kept.called);
    assert_eq!(
      (&kept.called[0]["namespace"], &kept.called[0]["name"], &kept.called[0]["input"]),
      (&json!("bmo"), &json!("format"), &json!({}))
    );
    assert_eq!(kept.revoked, ["run-token"], "the session issued for the call is taken back");

    let record = &kept.issued[0];

    assert_eq!(
      (
        &record["holderName"],
        &record["variables"]["BMO_RUN_NAME"],
        &record["labels"]["checkout"]
      ),
      (&json!("harness"), &json!("job-101"), &json!("/checkouts/worker-tm")),
      "the call is made for the supervisor that ordered the job, in the job's run and checkout: {record}"
    );
  }

  assert_eq!(row(&scratch, 101).await["stage"], 3);

  let held = peers.lock().unwrap();
  let report = held.reviews[&141]
    .iter()
    .find(|entry| entry["kind"] == "report" && entry["stage"] == 2)
    .expect("the tool's report stands under its stage");

  assert_eq!(report["body"], "formatted 3 files");
  carrying.abort();
}

// A tool that fails, says it failed or is refused ends its stage with no word said, and its report, which names why,
// goes to the supervisor to examine; no send goes out for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_tool_that_fails_puts_its_stage_to_the_supervisor_with_why() {
  for (job, name, why) in [(102, "broken", "disk full"), (103, "refused", "may not call it")] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    let mut pipeline = with_tool_and_instruction();

    calling(&mut pipeline, "tool", name);

    let (ground, peers, host) =
      tooling(&scratch, home.path(), pipeline, &format!("worker-tf{job}"), job).await;
    let sessions = StandIn::holding();

    seated(&scratch, job).await;
    say_done(&ground, job, None, vec![], vec![], None).await.unwrap();

    let handed = reported(&ground, job, "Investigated: the finding.", None, true)
      .await
      .expect("the job goes on");

    carried_on(ground.clone(), sessions.clone(), job, handed).await;
    reviewing(&scratch, job).await;

    let at = row(&scratch, job).await;

    assert_eq!([&at["state"], &at["stage"]], [&json!("reviewing"), &json!(2)], "{name}: {at}");
    assert!(sessions.runs().is_empty(), "{name}: no send goes out for a tool: {:?}", sessions.runs());
    assert_eq!(host.lock().unwrap().called.len(), 1);

    let body = {
      let held = peers.lock().unwrap();
      let entry = held.reviews[&(job + 40)]
        .iter()
        .rfind(|entry| entry["kind"] == "report")
        .expect("the report is kept");

      entry["body"].as_str().unwrap_or_default().to_owned()
    };

    assert!(body.contains(&format!("bmo/{name}")) && body.contains(why), "{name}: {body}");

    let words = scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "review_words" LIKE '%' || $2 || '%'"#,
        vec![job.into(), policy::job_review::JOB_REVIEW.run_on_unsaid.trim().to_owned().into()],
      )
      .await;

    assert_eq!(words, 0, "{name}: the report already names why, so no unsaid step is told with it");
  }
}

// Waits until the job stands under review.
async fn reviewing(scratch: &Scratch, job: i64) {
  for _ in 0..600 {
    if row(scratch, job).await["state"] == "reviewing" {
      return;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  panic!("job {job} never stood under review: {}", row(scratch, job).await);
}

// A tool node of a fork calls its tool beside the send of the other branch, and the join hands both reports on.
#[tokio::test(flavor = "multi_thread")]
async fn a_tool_node_in_a_fork_calls_its_tool_beside_the_other_branch() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _peers, host) = tooling(&scratch, home.path(), forked_with_tool(), "worker-tb", 104).await;
  let sessions = StandIn::holding();

  seated(&scratch, 104).await;
  forked_out(&ground, &sessions, 104).await;

  // Only the other branch is a send; the tool's branch ended with the call.
  let sends = sent(&sessions, 1).await;

  assert_eq!(sends[0].0, "job-104-branch-review_a");
  done(&scratch, 104, "review_b").await;
  assert_eq!(host.lock().unwrap().called.len(), 1);

  finish(&ground, &sessions, 104, "review_a", "A found nothing wrong.").await;

  let sends = sent(&sessions, 2).await;
  let (run, words) = &sends[1];

  assert_eq!(run, "job-104");

  for report in ["A found nothing wrong.", "formatted 3 files"] {
    assert!(words.contains(report), "{report} is not handed on: {words}");
  }
}

// A branch whose tool failed has failed: the job's own send is not sent, and the supervisor is asked with its report.
#[tokio::test(flavor = "multi_thread")]
async fn a_tool_node_of_a_fork_whose_tool_failed_fails_its_branch() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let mut pipeline = forked_with_tool();

  calling(&mut pipeline, "review_b", "broken");

  let (ground, _peers, _host) = tooling(&scratch, home.path(), pipeline, "worker-tx", 105).await;
  let sessions = StandIn::holding();

  seated(&scratch, 105).await;
  forked_out(&ground, &sessions, 105).await;
  asked(&scratch, 105).await;

  let at = row(&scratch, 105).await;

  assert_eq!(at["nodes"]["review_a"]["state"], "waiting", "the other branch is stopped: {at}");
  assert!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = 105 AND "review_words" LIKE '%disk full%'"#,
        vec![],
      )
      .await
      == 1,
    "{at}"
  );
}
