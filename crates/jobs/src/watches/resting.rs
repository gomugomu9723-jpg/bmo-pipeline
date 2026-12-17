//! Which jobs rest (docs/role-agents.md, 「When an agent is busy」): resting on their own background work, or in a
//! shell command of their send, so that nothing of them asks the model. The rest is
//! named by each round's watch and the shell command by the send's watch as it reads the send's open calls, read
//! every few seconds; each running job's mark is kept on its row, where every reading of a busy agent leaves the
//! seat of a marked job out. A job whose send is on the model marks nothing, and a job not running is never
//! marked. Beside it each standing job is marked by whether its item carries a close that merged its commit, read
//! off the job service's items under a close: such a job holds no seat of its agent, while its sends on the model
//! still count against its registration's most runs at once.

use std::collections::{BTreeMap, BTreeSet};

use sea_orm::DatabaseConnection;
use serde_json::Value;
use store::{Fault, all};

use crate::agency;
use crate::job_waits;
use crate::watches::closes;
use crate::watches::closes::Close;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use agency_server::run_waits::HOLDING_COMMAND;
use agency_server::run_waits::HOLDING_WORK;

/// One reading of which jobs rest. A reading that failed leaves its part empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reading {
  /// The runs waiting on their own background work alone, their programs resting.
  pub parked: BTreeSet<String>,
  /// The runs whose wait stands on shell commands alone.
  pub in_command: BTreeSet<String>,
  /// The items whose closes merged a commit that waits for its deployment, none of them testing.
  pub merged: BTreeSet<i64>,
}

impl Reading {
  /// The items among `closes` whose closes merged a commit that waits for its deployment, none of them testing.
  pub fn merged_of(closes: &BTreeMap<i64, Vec<Close>>) -> BTreeSet<i64> {
    closes
      .iter()
      .filter(|(_, closes)| {
        !closes.iter().any(Close::testing) && closes.iter().any(|close| close.waiting().is_some())
      })
      .map(|(item, _)| *item)
      .collect()
  }

  /// Whether a running job of run `run` rests: on its own background work, or in a shell command of its send.
  pub fn holds(&self, run: &str) -> bool {
    self.source(run).is_some()
  }

  /// Which part of the reading holds a running job of run `run`, as the code every line telling it puts words
  /// to: `work` where its program rests on its own background work, `command` where its wait stands on shell
  /// commands alone; none where the reading leaves the job's send on the model.
  fn code(&self, run: &str) -> Option<&'static str> {
    if self.parked.contains(run) {
      Some(HOLDING_WORK)
    } else if self.in_command.contains(run) {
      Some(HOLDING_COMMAND)
    } else {
      None
    }
  }

  /// The same part, named as the line telling a mark says it.
  pub fn source(&self, run: &str) -> Option<&'static str> {
    match self.code(run) {
      Some(HOLDING_WORK) => Some("resting on its own background work"),
      Some(HOLDING_COMMAND) => Some("in a shell command of its send"),
      _ => None,
    }
  }
}

/// One job a reading may mark: starting, running or under review, or marked still.
struct Standing {
  id: i64,
  item: i64,
  run: Option<String>,
  state: String,
  marked: bool,
  merged: bool,
}

async fn standing(db: &DatabaseConnection) -> Result<Vec<Standing>, Fault> {
  all(
    db,
    r#"SELECT "id", "item_id", "run_name", "state", "resting", "close_merged" FROM "jobs"
        WHERE "state" IN ('starting', 'running', 'reviewing') OR "resting" OR "close_merged""#,
    vec![],
  )
  .await?
  .iter()
  .map(|row| {
    Ok(Standing {
      id: row.try_get("", "id")?,
      item: row.try_get("", "item_id")?,
      run: row.try_get("", "run_name")?,
      state: row.try_get("", "state")?,
      marked: row.try_get("", "resting")?,
      merged: row.try_get("", "close_merged")?,
    })
  })
  .collect()
}

/// The items the job service holds under a close, each with where its closes stand.
async fn closing(service: &JobService) -> Result<BTreeMap<i64, Vec<Close>>, String> {
  Ok(
    closes::every_recorded(service)
      .await?
      .iter()
      .filter_map(|item| Some((item["id"].as_i64()?, closes::of(item))))
      .collect(),
  )
}

/// One pass: the resting runs and the merged closes read, and each standing job marked by them. Each change of a
/// mark is published as that job's own change, so a read of where its item stands, and every screen that follows
/// that event, change with the mark rather than waiting on a reload. A test's ground reads nothing; a reading of the
/// closes that fails marks no job merged, and one of the run waits that fails leaves every mark as it stands.
pub async fn pass(ground: &Ground) {
  if agency_server::peers::named::test_ground(ground.vars()) {
    return;
  }

  let closes = match JobService::of(ground.vars()) {
    Some(service) => closing(&service).await.unwrap_or_else(|why| {
      eprintln!("resting: the items under a close were not read: {why}");

      BTreeMap::new()
    }),
    None => BTreeMap::new(),
  };
  let run_waits = match agency::run_waits().await {
    Ok(run_waits) => run_waits,
    Err(why) => return eprintln!("resting: {why}"),
  };
  let reading = Reading {
    parked: run_waits.parked(),
    in_command: run_waits.in_command(),
    merged: Reading::merged_of(&closes),
  };

  match mark(&ground.db, &reading).await {
    Ok(changed) => told(ground, &changed).await,
    Err(why) => eprintln!("resting: the jobs were not marked: {}", why.detail),
  }
}

/// Every job whose mark changed, told as its own change with the wait it changed into, so a screen that follows the
/// event needs no reload. One job's read that fails tells nothing of it; the next reading tells it again, since
/// its mark stands changed until then.
async fn told(ground: &Ground, changed: &[i64]) {
  let marks = match job_waits::marks(&ground.db, changed).await {
    Some(marks) => marks,
    None => return,
  };
  let mut members: Vec<Value> = Vec::with_capacity(changed.len());

  for id in changed {
    let Ok((member, _)) = crate::control::work::job(&ground.db, *id).await else {
      continue;
    };

    members.push(member);
  }

  job_waits::carry(&marks, &mut members);

  for member in members {
    crate::control::work::publish(ground, "job.changed", member);
  }
}

/// Each running job marked by the reading, and every other job unmarked; each standing job marked merged where its
/// item's close merged its commit. Answers the jobs whose marks changed, each change of a mark told in one line of
/// the log.
pub async fn mark(db: &DatabaseConnection, reading: &Reading) -> Result<Vec<i64>, Fault> {
  let mut changed = vec![];

  for job in standing(db).await? {
    let named = job.run.as_deref();
    let is_resting = job.state == "running" && named.is_some_and(|run| reading.holds(run));
    let run_name = named.unwrap_or("-");

    if is_resting != job.marked {
      crate::job_rows::mark_resting(db, job.id, is_resting).await?;
      changed.push(job.id);

      let source = match is_resting {
        true => reading.source(run_name).unwrap_or("named by no part of the reading"),
        false => "the reading no longer names it",
      };
      eprintln!(
        "resting: job {} is {} (item {}, run {run_name}): {source}",
        job.id,
        if is_resting { "marked" } else { "unmarked" },
        job.item,
      );
    }

    // Once a job under review has its commit merged the seat stays free: the deploy taking the close's record
    // entry back does not give it back, so the job holds no seat of its agent until it ends or goes on to new
    // work (a send of its own puts it back to `running`, where the reading alone marks it again).
    let merged = if job.state == "reviewing" {
      reading.merged.contains(&job.item) || job.merged
    } else {
      reading.merged.contains(&job.item) && job.state != "ended"
    };

    if merged != job.merged {
      crate::job_rows::close_merged(db, job.id, merged).await?;

      if !changed.contains(&job.id) {
        changed.push(job.id);
      }

      eprintln!(
        "resting: job {} {} its agent's seat (item {}, run {run_name}): {}",
        job.id,
        if merged { "frees" } else { "holds" },
        job.item,
        if merged {
          "its item's close merged its commit"
        } else {
          "its item's close no longer stands merged"
        },
      );
    }
  }

  Ok(changed)
}
