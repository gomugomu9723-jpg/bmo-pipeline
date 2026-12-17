//! Which jobs wait and which work (docs/role-agents.md, 「When an agent is busy」): a job whose send is on the
//! model keeps its agent busy; a job under review, resting on its own background work or in a shell command of
//! its send, its check, its tests or its close, frees it, so one agent carries several jobs and is offered
//! nothing new while a send of one of them is on the model. The queue's standing, the idle notice, the launch and
//! the agents' route read it alike.

use agency_jobs::watches::closes;
use agency_jobs::watches::queue_idle::{Open, held, idle_agents};
use agency_jobs::watches::resting::{Reading, mark};
use agency_server::deployed::checkouts_by_name;
use agency_server::order_run::dispatch;
use agency_server::order_run::dispatch::{Asked, Wanted};
use agency_server::run_waits::in_command;
use agency_server::run_waits::read_calls;
use agency_server::run_waits::released;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::support::grounds::{deepseek_balance, let_in_seat, seeded};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;

// The account the seeded seats are given to, the support's `SEED_OWNER`, which a job's slot asks as.
const SEAT_OWNER: &str = "1";

fn ask<'a>(job: i64, path: &'a str, agent: &'a str) -> Asked<'a> {
  assert_eq!(SEAT_OWNER, crate::support::grounds::SEED_OWNER.to_string());

  Asked {
    request_key: format!("job-{job}-1-1"),
    owner: format!("{}{job}", dispatch::JOB_OWNER),
    wanted: Wanted {
      role: "worker",
      path: Some(path),
      fixed: None,
      agent: Some(agent),
    },
    place_key: Some(path),
    account: Some(SEAT_OWNER),
    ..Asked::default()
  }
}

fn item_for(id: i64, assignee: &str, agent: &str) -> Open {
  Open {
    id,
    title: format!("item {id}"),
    assignee: Some(assignee.to_owned()),
    agent: Some(agent.to_owned()),
    queue: "todo".to_owned(),
    account: Some(crate::support::grounds::SEED_OWNER),
    ..Open::default()
  }
}

// A job of `item` on `agent` in the checkout `worker`, standing `state`, its run named `job-<id>`.
async fn job(scratch: &Scratch, id: i64, item: i64, worker: &str, state: &str, agent: &str) {
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "item_agent", "run_name")
         VALUES ($1, $2, 0, 'harness', 0, $3, $4, 0, 'work', $5, 'job-' || $1)"#,
      vec![id.into(), item.into(), worker.into(), state.into(), agent.into()],
    )
    .await;
}

// The agent as every place that asks reads it, with `open` the item it could take: whether the standing reads it
// carrying nothing, the idle notice offers it the item, the launch takes it and the agents' route shows it free.
async fn free_everywhere(db: &DatabaseConnection, agent: &str, open: Open) -> (bool, bool, bool, bool) {
  let standing = held(db, &agency_server::peers::node::NoNodeService, vec![open]).await.unwrap();
  let idle = idle_agents(&standing).iter().any(|idle| idle.agent.name == agent);
  let launch = agency_server::agent_capacity::carried(db, Some(agent)).await.unwrap().takes_more(agent);
  let route = !agency_server::role_agents::busy(db, "worker")
    .await
    .unwrap()
    .contains(&agent.to_owned());

  (!standing.carrying.contains(&agent.to_owned()), idle, launch, route)
}

const FREE: (bool, bool, bool, bool) = (true, true, true, true);
const BUSY: (bool, bool, bool, bool) = (false, false, false, false);

// A send's record whose calls `calls`, each a tool's name and input, are made and, where `answered`, answered.
fn send_record(calls: &[(&str, Value)], answered: bool) -> Vec<Value> {
  let uses: Vec<Value> = calls
    .iter()
    .enumerate()
    .map(|(at, (name, input))| json!({ "type": "tool_use", "id": format!("call-{at}"), "name": name, "input": input }))
    .collect();
  let mut records = vec![json!({ "type": "assistant", "message": { "content": uses } })];

  if answered {
    let results: Vec<Value> = (0..calls.len())
      .map(|at| json!({ "type": "tool_result", "tool_use_id": format!("call-{at}"), "content": "done" }))
      .collect();

    records.push(json!({ "type": "user", "message": { "content": results } }));
  }

  records
}

#[test]
fn a_run_waiting_on_shell_commands_alone_stands_in_a_shell_command() {
  let test = "bmo-testbed run -- cargo test -p first";

  read_calls("job-calls-test", &send_record(&[("Bash", json!({ "command": test }))], false), 0);
  assert!(
    in_command().contains("job-calls-test"),
    "an open shell command asks nothing of the model"
  );

  read_calls("job-calls-test", &send_record(&[("Bash", json!({ "command": test }))], true), 0);
  assert!(
    !in_command().contains("job-calls-test"),
    "an answered command hands the send back to the model"
  );

  let beside_a_subagent = [("Bash", json!({ "command": test })), ("Agent", json!({ "prompt": "look" }))];

  read_calls("job-calls-agent", &send_record(&beside_a_subagent, false), 0);
  assert!(!in_command().contains("job-calls-agent"), "a subagent waited on works on the model");

  read_calls("job-calls-ended", &send_record(&[("Bash", json!({ "command": test }))], false), 0);
  released("job-calls-ended");
  assert!(!in_command().contains("job-calls-ended"), "a send that ended waits on nothing");
}

#[test]
fn the_line_telling_a_mark_s_send_names_the_part_of_the_reading_that_holds_the_job() {
  let resting = Reading {
    parked: ["job-71".to_owned()].into(),
    ..Reading::default()
  };
  assert_eq!(resting.source("job-71"), Some("resting on its own background work"));

  let checking = Reading {
    in_command: ["job-71".to_owned()].into(),
    ..Reading::default()
  };
  assert_eq!(checking.source("job-71"), Some("in a shell command of its send"));

  assert_eq!(Reading::default().source("job-71"), None, "a job no part names is on the model");
}

/// one agent carries one job until it ends: busy while its send is on the model, while it runs a command, rests on
/// its background work or stands under review, so a second job asking for the agent waits; a parked review frees
/// the agent, the second job is let in on it, and the first keeps its seat
#[tokio::test]
async fn one_agent_carries_one_job_through_every_wait_and_a_second_is_let_in_only_once_its_review_parks() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  // The seeded seats are the person's whose items they take.
  crate::support::grounds::own_seeded(db).await;

  deepseek_balance(&ground, 5.0).await;
  repository(db, "first", "/checkouts/first", &[]).await;
  repository(db, "second", "/checkouts/second", &[]).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();
  let state = async |token: &str| dispatch::request(db, token).await.unwrap().unwrap().state;

  job(&scratch, 41, 51, "first", "running", agent).await;

  let first =
    let_in_seat(agency_jobs::control::work::job_seat(&ground, 41, &ask(41, "/checkouts/first", agent)))
      .await;

  assert_eq!(first.seat.as_deref(), Some(agent));

  // The job's send is on the model: the agent is busy, and a job asking for it waits.
  assert_eq!(free_everywhere(db, agent, item_for(52, "second", agent)).await, BUSY);

  let second =
    dispatch::enqueue(&ground, &ask(42, "/checkouts/second", agent), dispatch::JOB, async |_, _| Ok(()))
      .await
      .unwrap();

  assert!(dispatch::acquire(&ground, &second).await.unwrap().is_none());

  // Its send runs a command in the foreground, then rests on its background work: the agent stays busy.
  let checking = Reading {
    in_command: ["job-41".to_owned()].into(),
    ..Reading::default()
  };

  assert_eq!(mark(db, &checking).await.unwrap(), vec![41]);
  assert_eq!(free_everywhere(db, agent, item_for(52, "second", agent)).await, BUSY);

  let resting = Reading {
    parked: ["job-41".to_owned()].into(),
    ..Reading::default()
  };

  mark(db, &resting).await.unwrap();
  assert_eq!(free_everywhere(db, agent, item_for(52, "second", agent)).await, BUSY);

  let asked_again = dispatch::request(db, &second.token).await.unwrap().unwrap();

  assert!(dispatch::acquire(&ground, &asked_again).await.unwrap().is_none());

  // Under review the agent is still busy.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'reviewing' WHERE "id" = 41"#, vec![]).await;
  assert_eq!(free_everywhere(db, agent, item_for(52, "second", agent)).await, BUSY);

  // Its review parks: the agent is free, the second job is let in on it, and the first keeps its seat.
  scratch.run(r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = 41"#, vec![]).await;
  assert_eq!(free_everywhere(db, agent, item_for(52, "second", agent)).await, FREE);

  let asked_again = dispatch::request(db, &second.token).await.unwrap().unwrap();
  let let_in = dispatch::acquire(&ground, &asked_again).await.unwrap().unwrap();

  assert_eq!(let_in.seat.as_deref(), Some(agent), "the second job is let in on the same agent");
  assert_eq!(state(&first.token).await, "active", "the parked job keeps its seat");
}

/// a launch onto an agent is refused while it carries a job, whether that job's send is on the model, runs its
/// checks in a shell command, rests on its background work or stands under review; the job keeps its checkout
#[tokio::test]
async fn a_launch_is_refused_while_the_agent_s_job_is_on_the_model_checks_rests_or_is_reviewed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  // The seeded seats are the person's whose items they take.
  crate::support::grounds::own_seeded(db).await;

  deepseek_balance(&ground, 5.0).await;
  repository(db, "first", "/checkouts/first", &[]).await;
  repository(db, "second", "/checkouts/second", &[]).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();

  job(&scratch, 71, 81, "first", "running", agent).await;
  let_in_seat(agency_jobs::control::work::job_seat(&ground, 71, &ask(71, "/checkouts/first", agent))).await;

  // Its send is on the model: no reading names the job, and a launch onto the agent is refused.
  assert!(mark(db, &Reading::default()).await.unwrap().is_empty());
  assert_eq!(free_everywhere(db, agent, item_for(82, "second", agent)).await, BUSY);

  // Its send runs its check in the foreground: the send's watch names it in a shell command, and the agent stays
  // busy.
  let checking = Reading {
    in_command: ["job-71".to_owned()].into(),
    ..Reading::default()
  };

  assert_eq!(mark(db, &checking).await.unwrap(), vec![71]);
  assert_eq!(free_everywhere(db, agent, item_for(82, "second", agent)).await, BUSY);

  // The route shows the job's slot carried and the agent busy.
  let seats = agency_server::control::role_agents::Standing::of_role(&ground, "worker").await.unwrap();
  let shown = agency_server::control::role_agents::view(&agents[0], false, &seats);

  assert_eq!((&shown["carries"], &shown["busy"]), (&json!(true), &json!(true)), "{shown}");

  // Its program ends its send on a long run left in the background: the agent stays busy.
  let resting = Reading {
    parked: ["job-71".to_owned()].into(),
    ..Reading::default()
  };

  mark(db, &resting).await.unwrap();
  assert_eq!(free_everywhere(db, agent, item_for(82, "second", agent)).await, BUSY);

  // Its send ends with its report: under review, the agent stays busy.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'reviewing' WHERE "id" = 71"#, vec![]).await;
  mark(db, &resting).await.unwrap();
  assert_eq!(free_everywhere(db, agent, item_for(82, "second", agent)).await, BUSY);

  // The reviewed job still holds its checkout.
  let held = agency_server::queue::holds::held_checkouts(db).await.unwrap();

  assert!(held.contains(&"first".to_owned()), "{held:?}");
}

#[test]
fn an_item_stands_merged_only_while_no_close_of_it_tests() {
  let close = |phase: &str| {
    closes::of(&json!({
      "closeRecord": [{ "repository": "first", "phase": phase, "commit": "0123abcd" }],
    }))
  };
  let closes = [
    (1, close("waiting-batch")),
    (2, close("testing")),
    (
      3,
      closes::of(&json!({
        "closeRecord": [
          { "repository": "first", "phase": "waiting-batch", "commit": "0123abcd" },
          { "repository": "second", "phase": "testing", "commit": "4567cdef" },
        ],
      })),
    ),
  ]
  .into();

  assert_eq!(Reading::merged_of(&closes), [1].into());
}

/// a job whose item's close merged its commit frees its agent's seat while its verify send is on the model, so a
/// launch onto the agent goes through; a rework whose new close starts testing holds the seat again
#[tokio::test]
async fn a_job_whose_commit_is_merged_frees_its_agent_while_its_verify_send_is_on_the_model() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  // The seeded seats are the person's whose items they take.
  crate::support::grounds::own_seeded(db).await;

  deepseek_balance(&ground, 5.0).await;
  repository(db, "first", "/checkouts/first", &[]).await;
  repository(db, "second", "/checkouts/second", &[]).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();

  job(&scratch, 91, 101, "first", "running", agent).await;
  let_in_seat(agency_jobs::control::work::job_seat(&ground, 91, &ask(91, "/checkouts/first", agent))).await;
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, BUSY);

  // Its close merged its commit, and its verify send is on the model: the agent is free.
  let merged = Reading {
    merged: [101].into(),
    ..Reading::default()
  };

  assert_eq!(mark(db, &merged).await.unwrap(), vec![91]);
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, FREE);

  // A rework's close starts testing: the item stands merged no longer, and the job holds its seat again.
  assert_eq!(mark(db, &Reading::default()).await.unwrap(), vec![91]);
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, BUSY);
}

/// a job under review whose commit merged keeps its agent's seat free once the deploy takes the close's record
/// entry back: the seat does not drift back to the job while its review goes on to the final report
#[tokio::test]
async fn a_reviewing_job_whose_commit_merged_stays_free_when_the_deploy_takes_the_record_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded(scratch.db(), home.path()).await;
  let db = &ground.db;

  // The seeded seats are the person's whose items they take.
  crate::support::grounds::own_seeded(db).await;

  deepseek_balance(&ground, 5.0).await;
  repository(db, "first", "/checkouts/first", &[]).await;
  repository(db, "second", "/checkouts/second", &[]).await;

  let agents = agency_server::role_agents::of_role(db, "worker").await.unwrap();
  let agent = agents[0].name.as_str();

  job(&scratch, 91, 101, "first", "running", agent).await;
  let_in_seat(agency_jobs::control::work::job_seat(&ground, 91, &ask(91, "/checkouts/first", agent))).await;

  // Its send ends answered and it stands under review: the agent is still busy.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'reviewing' WHERE "id" = 91"#, vec![]).await;
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, BUSY);

  // Its close merged its commit: the agent is free.
  let merged = Reading {
    merged: [101].into(),
    ..Reading::default()
  };

  assert_eq!(mark(db, &merged).await.unwrap(), vec![91]);
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, FREE);

  // The deploy takes the close's record entry back: the seat stays free, it does not drift back to the job.
  assert!(mark(db, &Reading::default()).await.unwrap().is_empty());
  assert_eq!(free_everywhere(db, agent, item_for(102, "second", agent)).await, FREE);
}

#[test]
fn a_repository_s_checkout_goes_by_the_name_its_declaration_gives() {
  let home = tempfile::tempdir().unwrap();
  let declared = home.path().join("declared");
  let plain = home.path().join("plain");

  std::fs::create_dir_all(&declared).unwrap();
  std::fs::create_dir_all(&plain).unwrap();
  std::fs::write(declared.join("testbed.toml"), "name = \"drive\"\n").unwrap();

  let checkouts = checkouts_by_name([("drive-row", declared.as_path()), ("web", plain.as_path())]);

  assert_eq!(checkouts.keys().collect::<Vec<_>>(), ["drive", "web"]);
}
