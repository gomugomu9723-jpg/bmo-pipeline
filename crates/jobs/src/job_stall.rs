//! A job's send that makes no progress, told to its item's orderer (docs/agent-control.md, 「A run's tool calls
//! are held to a clock」, a job's send that makes no progress): the send's call clock says when it stalled and when
//! it moved again, and this owes the notice `job-stalled` in agency's outbox, kept until the send moves or ends.
//! The row is the stall's mark, so a stall the outbox already owes for the item is not owed twice.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use agency_server::door::stall::{Stalled, Waits};
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::Orderer;

/// The event and the kind's first word of the notice.
pub const STALLED_EVENT: &str = "job-stalled";

fn key_of(item: i64) -> String {
  format!("{STALLED_EVENT}:{item}")
}

/// The notice of a stalled job: its item, how long it has made no progress and since when, and what it waits on.
pub fn stalled(member: &Value, stall: &Stalled, orderer: &Orderer) -> Value {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let minutes = ((stall.at - stall.since) / 60_000).max(1);
  let waiting = match stall.waits.is_empty() {
    true => JOB_NOTICES.stalled_no_call.clone(),
    false => stall.waits.iter().map(waited).collect::<Vec<_>>().join("; "),
  };
  let order = fill_marks(
    &JOB_NOTICES.stalled_order,
    &[
      ("item", &item.to_string()),
      ("minutes", &minutes.to_string()),
      ("since", &agency_server::run_clock::clock_time(stall.since)),
      ("waiting", &waiting),
    ],
  );

  instruction(
    STALLED_EVENT,
    item,
    orderer,
    format!("The job of Job#{item} has made no progress for {minutes} minutes"),
    order,
  )
}

// One thing a stalled send waits on, as its notice says it: a call the send works, told by its tool, and a command
// its round rests on, told by how long it has run and by the log its output really reaches. The file a program
// keeps for a background task holds what its wrapper echoed and not the run's answers, so a resting command is told
// by its own log: its path, when it last grew and what the runner counted, which is what its reader has to look at
// to tell a run that is working from one that only keeps failing (docs/agent-control.md, 「A command the round rests
// on is held to the same clock」).
fn waited(waits: &Waits) -> String {
  let Some(resting) = waits.resting.as_ref() else {
    return fill_marks(&JOB_NOTICES.stalled_call, &[("tool", &waits.tool)]);
  };
  let Some(log) = resting.log.as_ref() else {
    return fill_marks(
      &JOB_NOTICES.stalled_resting_no_log,
      &[("tool", &waits.tool), ("minutes", &resting.minutes.max(1).to_string())],
    );
  };
  let counts = match log.counts {
    Some(counts) => fill_marks(
      &JOB_NOTICES.resting_counts,
      &[("passed", &counts.passed.to_string()), ("failed", &counts.failed.to_string())],
    ),
    None => String::new(),
  };

  fill_marks(
    &JOB_NOTICES.stalled_resting_call,
    &[
      ("tool", &waits.tool),
      ("minutes", &resting.minutes.max(1).to_string()),
      ("log", &log.path),
      ("grew", &agency_server::run_clock::clock_time(log.grew_at)),
      ("counts", &counts),
    ],
  )
}

/// A stall of the job `member` owed to its item's orderer, kept until it is let go; none owed where one already
/// stands for the item, or where the job holds no item.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  stall: &Stalled,
) {
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  match outbox::owed(db, &format!("{STALLED_EVENT}:")).await {
    Ok(owed) if owed.contains_key(&item.to_string()) => return,
    Ok(_) => {}
    Err(why) => eprintln!("job of item #{item}: its stall notices were not read: {why}"),
  }

  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let notice =
    Notice::instruction(stalled(member, stall, &orderer), Keep::Kept).marked(stall.since.to_string());

  match outbox::owe(db, vars, notice).await {
    Ok(()) => println!("job of item #{item}: its stall since {} owed to its orderer", stall.since),
    Err(why) => eprintln!("job of item #{item}: its stall was not owed: {why}"),
  }
}

/// The stall notice of an item let go, withdrawing the copy told.
pub async fn withdraw(db: &DatabaseConnection, vars: &BTreeMap<String, String>, item: i64) {
  if let Err(why) = outbox::let_go(db, vars, &key_of(item)).await {
    eprintln!("job of item #{item}: its stall notice was not let go: {why}");
  }
}
