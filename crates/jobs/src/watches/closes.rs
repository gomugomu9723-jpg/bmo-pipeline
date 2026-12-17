//! Where an item's closes stand (the job service's docs/api.md, 「Where its closes stand」): the record the item
//! carries, one entry per repository its work was closed in, in the order the change goes live. The record is the
//! whole judgement of a merge — an entry reaches `waiting-batch` only through the `open` the review wrote — so
//! every reader here judges a commit by its phase alone and reads no review of its own. Where a review reaches
//! the close it permits the commit it examined through this module, under the supervisors' own caller; where a
//! deployment puts a commit live, the entry that waited is taken back here, and where a job ends, the permission
//! it did not use.

use serde_json::{Value, json};

use agency_server::queue::orderer::JobService;

/// The phase of a commit the review permitted to merge.
pub const OPEN: &str = "open";
/// The phase of a close while it checks.
pub const TESTING: &str = "testing";
/// The phase of a close whose commit is merged and waits for its repository's batch deployment.
pub const WAITING_BATCH: &str = "waiting-batch";

/// Every phase an entry may stand at, as the list's `close` filter takes them.
pub const PHASES: [&str; 3] = [OPEN, TESTING, WAITING_BATCH];

/// One repository's entry of an item's record of closes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Close {
  /// The repository the entry is of, by the name its testbed declaration gives; none for an item closed in one
  /// repository that names none.
  pub repository: Option<String>,
  pub phase: String,
  /// The commit the entry stands at: the permitted one while it waits to merge, the one that landed once it is
  /// on main.
  pub commit: Option<String>,
}

impl Close {
  pub fn phase(&self) -> &str {
    self.phase.as_str()
  }

  /// Whether a close of this repository stands permitted, or under way from that permission.
  pub fn open(&self) -> bool {
    self.phase == OPEN
  }

  pub fn testing(&self) -> bool {
    self.phase == TESTING
  }

  /// Whether this close's commit has merged and waits for its repository's deployment, whatever its entry names.
  pub fn awaits(&self) -> bool {
    self.phase == WAITING_BATCH
  }

  /// The commit this close merged and that waits for its deployment.
  pub fn waiting(&self) -> Option<&str> {
    (self.phase == WAITING_BATCH).then_some(self.commit.as_deref()).flatten()
  }
}

/// The closes an item's record carries, in its own order.
pub fn of(item: &Value) -> Vec<Close> {
  item["closeRecord"]
    .as_array()
    .into_iter()
    .flatten()
    .map(|entry| Close {
      repository: entry["repository"].as_str().map(str::to_owned),
      phase: entry["phase"].as_str().unwrap_or_default().to_owned(),
      commit: entry["commit"].as_str().map(str::to_owned),
    })
    .collect()
}

/// The entry of `closes` that `repository`'s close is: the entry naming it, or — where the record names no
/// repository at all — its one unnamed entry, which is a close of a change in one repository that named none.
pub fn entry<'a>(closes: &'a [Close], repository: &str) -> Option<&'a Close> {
  let named = closes.iter().any(|close| close.repository.is_some());

  closes.iter().find(|close| match &close.repository {
    Some(held) => held == repository,
    None => !named,
  })
}

/// The commit an item's record leaves waiting for `repository`'s deployment.
pub fn waiting_in<'a>(closes: &'a [Close], repository: &str) -> Option<&'a str> {
  entry(closes, repository).and_then(Close::waiting)
}

/// The states of an item not ended, the only ones whose closes still stand.
const UNENDED: &str = "draft,open,leased,held";
/// The states of an item that ended.
const ENDED: &str = "done,dropped,merged";

/// The job service's items standing at any of `phases` and not ended, the record carried, every page of them: the
/// items that ended outnumber them by far and would crowd them off a single page.
pub async fn items(service: &JobService, phases: &[&str]) -> Result<Vec<Value>, String> {
  service.every_page("/items", &[("close", &phases.join(",")), ("state", UNENDED)]).await
}

/// The items whose closes merged a commit that waits for its deployment, every page of them.
pub async fn waiting_items(service: &JobService) -> Result<Vec<Value>, String> {
  items(service, &[WAITING_BATCH]).await
}

/// The items whose closes merged a commit that waits for its deployment, whether the item has ended or not: an
/// ended item still carries its entry, which is taken back once its commit stands live.
pub async fn every_waiting(service: &JobService) -> Result<Vec<Value>, String> {
  service
    .every_page("/items", &[("close", WAITING_BATCH), ("state", &format!("{UNENDED},{ENDED}"))])
    .await
}

/// Every item of the machine's that carries a record of any phase, every page of them.
pub async fn every_recorded(service: &JobService) -> Result<Vec<Value>, String> {
  items(service, &PHASES).await
}

/// A move of one repository's entry: the phase it moves to, and the commit it stands at where the phase names
/// one. A phase of `None` takes the entry back.
pub fn move_of(repository: Option<&str>, phase: Option<&str>, commit: Option<&str>) -> Value {
  json!({ "repository": repository, "phase": phase, "commit": commit })
}

/// Permits each of `permitted` — a repository and the commit the review passed — on `item`, under the supervisors'
/// own caller, which is the only caller the job service lets open a merge (docs/job-review.md, 「The close's
/// send」). The entries stand in the order given, which is the order the change goes live.
pub async fn permitted(
  supervisor: &JobService,
  item: i64,
  permitted: &[Close],
) -> Result<Vec<Close>, String> {
  let asked = json!({
    "closes": permitted.iter().map(|close| move_of(
      close.repository.as_deref(),
      Some(OPEN),
      close.commit.as_deref(),
    )).collect::<Vec<_>>(),
  });
  let answered: Value = supervisor
    .call(reqwest::Method::POST, &format!("/items/{item}/closes"), Some(&asked))
    .await?;

  Ok(record_of(&answered))
}

/// Takes back `repositories`' entries of `item`'s record: the entries of commits that stand deployed, whose wait
/// is over (docs/agent-control.md, 「The deploy queue is flushed」).
pub async fn taken_back(
  supervisor: &JobService,
  item: i64,
  repositories: &[Option<String>],
) -> Result<(), String> {
  if repositories.is_empty() {
    return Ok(());
  }

  let asked = json!({
    "closes": repositories
      .iter()
      .map(|repository| move_of(repository.as_deref(), None, None))
      .collect::<Vec<_>>(),
  });

  supervisor
    .call(reqwest::Method::POST, &format!("/items/{item}/closes"), Some(&asked))
    .await
    .map(drop)
}

/// Takes back every permission of `item` that no close has merged: each entry standing `open` or `testing`, one
/// call per entry, since the job service refuses a call whole when one of its moves is refused (its docs/api.md,
/// 「Where its closes stand」). An entry that waits for its deployment is left, as the shared caller cannot take it
/// back and its commit is on main. Every entry is tried whatever another came to; the failures are answered
/// together. Answers the entries taken back.
pub async fn withdrawn(service: &JobService, item: i64) -> Result<Vec<Close>, String> {
  let Some(held) = service.item(item).await? else {
    return Ok(Vec::new());
  };
  let mut taken = Vec::new();
  let mut failed = Vec::new();

  for close in of(&held).into_iter().filter(|close| close.open() || close.testing()) {
    let asked = json!({ "closes": [move_of(close.repository.as_deref(), None, None)] });

    match service
      .call(reqwest::Method::POST, &format!("/items/{item}/closes"), Some(&asked))
      .await
    {
      Ok(_) => taken.push(close),
      Err(why) => failed.push(why),
    }
  }

  match failed.is_empty() {
    true => Ok(taken),
    false => Err(failed.join("; ")),
  }
}

/// The record as a move of it answered: the entries as they now stand.
pub fn record_of(answered: &Value) -> Vec<Close> {
  let item = json!({ "closeRecord": answered });

  of(&item)
}
