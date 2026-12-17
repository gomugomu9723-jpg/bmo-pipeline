//! A background run a resting job waits on that keeps failing while it goes, told to its item's orderer before
//! the run ends (docs/agent-control.md, 「A command the round rests on is held to the same clock」). A job resting
//! on such a run is not stalled: its log grows, and a reading that looks only for growth, processor time or a
//! send ending calls the run healthy. What the run's own log counts is what its reader has to look at, so the
//! notice carries the command, how long it has run, the path of the log its output really reaches, when that grew,
//! its last lines and the counts the runner printed.
//!
//! It is the notice `job-run-failing` in agency's outbox, kept while the run stands so and let go as the send
//! ends. The row carries the task beside the item, so two commands of one job are told apart and each is let go on
//! its own. One command is told once over the send that rests on it, however far its failures go on growing: the
//! watch remembers what it told, and the send's end lets every notice of its item go.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use agency_server::door::tool_clock::FailingCommand;
use agency_server::outbox;
use agency_server::outbox::one_line;
use agency_server::outbox::tagged;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::Orderer;

/// The event and the kind's first word of the notice.
pub const FAILING_EVENT: &str = "job-run-failing";

/// The instruction of one failing command: the task stands in its kind beside the item, so a second command of
/// the same job is a notice of its own rather than one already owed.
fn notice_of(item: i64, task: &str, orderer: &Orderer, summary: String, order: String) -> Value {
  tagged(json!({
    "room": orderer.room,
    "said": { "order": one_line(order) },
    "agentName": orderer.ordered_by,
    "sort": "job",
    "kind": format!("{FAILING_EVENT}:{item}:{task}"),
    "summary": summary,
    "events": [format!("{FAILING_EVENT}:#{item}")],
    "run": Value::Null,
  }))
}

/// What an orderer is told of one command a resting job waits on: its item, the command and how long it has run,
/// and what its own log counts; the log's last lines are read from the log.
pub fn told_of(member: &Value, one: &FailingCommand, orderer: &Orderer) -> Value {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let job = member["id"].as_i64().unwrap_or_default();
  let counts = one.log.counts.unwrap_or_default();
  let marks = [
    ("item", item.to_string()),
    ("command", one.command.clone()),
    ("minutes", one.minutes.max(1).to_string()),
    ("passed", counts.passed.to_string()),
    ("failed", counts.failed.to_string()),
    ("log", one.log.path.clone()),
  ];
  let marks: Vec<(&str, &str)> = marks.iter().map(|(key, value)| (*key, value.as_str())).collect();
  let order = fill_marks(&JOB_NOTICES.failing_order, &marks);
  let summary = format!(
    "The background run of job {job} of Job#{item} counts {} failed and {} passed after {} minutes",
    counts.failed,
    counts.passed,
    one.minutes.max(1)
  );

  notice_of(item, &one.task, orderer, summary, order)
}

/// The notice of one failing command of a resting job, owed to its item's orderer and kept until the send ends;
/// nothing is owed where the job holds no item.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  one: &FailingCommand,
) {
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let notice = Notice::instruction(told_of(member, one, &orderer), Keep::Kept)
    .marked(one.log.counts.unwrap_or_default().failed.to_string());

  match outbox::owe(db, vars, notice).await {
    Ok(()) => println!("job of item #{item}: its failing background run owed to its orderer"),
    Err(why) => eprintln!("job of item #{item}: its failing background run was not owed: {why}"),
  }
}

/// The failing notices of one item let go, withdrawing the copies told.
pub async fn withdraw(db: &DatabaseConnection, vars: &BTreeMap<String, String>, item: i64) {
  let keys = match outbox::owed(db, &format!("{FAILING_EVENT}:")).await {
    Ok(owed) => owed
      .keys()
      .filter(|key| key.split(':').next().is_some_and(|head| head == item.to_string()))
      .cloned()
      .collect::<Vec<String>>(),
    Err(why) => {
      eprintln!("job of item #{item}: its failing notices were not read: {why}");

      return;
    }
  };

  for key in keys {
    if let Err(why) = outbox::let_go(db, vars, &format!("{FAILING_EVENT}:{key}")).await {
      eprintln!("job of item #{item}: its failing notice was not let go: {why}");
    }
  }
}
