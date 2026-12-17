//! A job's program that rested on a background task's notice that never went into a send of its own is woken
//! with agency's own words, and a session that writes nothing after that is ended. Both are told to its item's
//! orderer as the notice `job-woken` in agency's outbox (docs/agent-control.md, 「What a round owes, read off
//! the record」): the wake while it stands, and the second telling in its place. The row is the wake's mark, so
//! a wake the outbox already owes for the item is not owed twice over, and the notice is let go as the send ends.

use std::collections::BTreeMap;

use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use sea_orm::DatabaseConnection;
use serde_json::Value;

use agency_server::door::resident::RoundStanding;
use agency_server::outbox;
use agency_server::outbox::instruction;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::orderer::Orderer;

/// The event and the kind's first word of the notice.
pub const WOKEN_EVENT: &str = "job-woken";

fn key_of(item: i64) -> String {
  format!("{WOKEN_EVENT}:{item}")
}

/// Which moment of a job's wait for a notice that never went into a send is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Telling {
  /// Agency's own words went into the resting program to take the notice up.
  Woken,
  /// The program wrote nothing after them, and its session was ended.
  Killed,
}

/// What an orderer is told of one of those moments: the item, how long the job rested and what its record counted.
pub fn told(member: &Value, stood: &RoundStanding, kind: Telling, orderer: &Orderer) -> Value {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let job = member["id"].as_i64().unwrap_or_default();
  let minutes = (stood.waited / 60).max(1);
  let counts = [
    ("item", item.to_string()),
    ("minutes", minutes.to_string()),
    ("owed", stood.sends_owed.to_string()),
    ("queued", stood.queued.to_string()),
  ];
  let marks: Vec<(&str, &str)> = counts.iter().map(|(key, value)| (*key, value.as_str())).collect();

  let (order, summary) = match kind {
    Telling::Woken => (
      fill_marks(&JOB_NOTICES.woken_order, &marks),
      format!("Job {job} of Job#{item} was woken to take up the notice of its background work"),
    ),
    Telling::Killed => (
      fill_marks(&JOB_NOTICES.wake_unanswered_order, &marks),
      format!("Job {job} of Job#{item} answered nothing to its wake, so its session was ended"),
    ),
  };

  instruction(WOKEN_EVENT, item, orderer, summary, order)
}

/// The notice of a job's wake, or of its silence after one, owed to its item's orderer and kept until the send
/// ends; nothing is owed where the job holds no item.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  stood: &RoundStanding,
  kind: Telling,
) {
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let notice =
    Notice::instruction(told(member, stood, kind, &orderer), Keep::Kept).marked(stood.waited.to_string());
  let what = match kind {
    Telling::Woken => "wake",
    Telling::Killed => "silence past its wake",
  };

  match outbox::owe(db, vars, notice).await {
    Ok(()) => println!("job of item #{item}: its {what} owed to its orderer"),
    Err(why) => eprintln!("job of item #{item}: its {what} was not owed: {why}"),
  }
}

/// The wake notice of an item let go, withdrawing the copy told.
pub async fn withdraw(db: &DatabaseConnection, vars: &BTreeMap<String, String>, item: i64) {
  if let Err(why) = outbox::let_go(db, vars, &key_of(item)).await {
    eprintln!("job of item #{item}: its wake notice was not let go: {why}");
  }
}
