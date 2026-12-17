//! The checks a job runs, kept so a send that holds its seat over a check failing again and again, with nothing
//! of its checkouts changed, is noticed (docs/agent-control.md, 「A check run again over a checkout that did not
//! change」). Each finished shell command of a job's send, run in the send or rested on, that is a check is kept
//! with its command, what it came to (the runner's counts, else the exit status) and the state of every checkout
//! the job holds, its head and its working tree. A check failing again with the checkouts as they were, past the
//! policy's runs and minutes, marks the job: its orderer is told the standing notice `job-looping`, its send is
//! told the same facts, and the mark is answered on the job's reads and the item's states with its moment until a
//! checkout changes, the check passes or the send ends. The job is never stopped for it.
//!
//! The same check is the command line read before its first pipe, so a tail or a filter put behind a run is no
//! other check. The checkouts are read by git: the head, its commit's time, and the files that differ from it or
//! stand untracked with their sizes and times; a checkout git cannot be asked about leaves the run uncounted
//! rather than counted as unchanged.

use std::collections::{BTreeMap, hash_map::DefaultHasher};
use std::hash::{Hash as _, Hasher as _};
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use policy::fill_marks;
use policy::job_checks::JOB_CHECKS;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use agency_server::command_reading::shell;
use agency_server::door::tool_clock::FinishedRun;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice};
use agency_server::queue::settings;

/// The event and the kind's first word of the notice.
pub const LOOPING_EVENT: &str = "job-looping";

fn key_of(item: i64) -> String {
  format!("{LOOPING_EVENT}:{item}")
}

fn ledger_key(job: i64) -> String {
  format!("job_checks:{job}")
}

/// What a marked job is marked for: the check, how many runs of it failed over checkouts that did not change,
/// how many cases the last of them counted failed, when the first of them began, and when a checkout last changed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Looping {
  pub command: String,
  pub runs: u64,
  pub failed: Option<u64>,
  pub since: i64,
  pub changed_at: i64,
}

impl Looping {
  /// What the job's own send is told.
  pub fn words(&self) -> String {
    fill_marks(
      &JOB_CHECKS.looping_words,
      &[
        ("command", &self.command),
        ("runs", &self.runs.to_string()),
        ("since", &agency_server::run_clock::clock_time(self.since)),
        ("changed", &agency_server::run_clock::clock_time(self.changed_at)),
      ],
    )
  }

  /// What the job's log keeps.
  pub fn note(&self) -> String {
    fill_marks(
      &JOB_CHECKS.looping_note,
      &[
        ("command", &self.command),
        ("runs", &self.runs.to_string()),
        ("since", &agency_server::run_clock::clock_time(self.since)),
      ],
    )
  }

  /// The mark as the job's reads carry it.
  pub fn carried(&self) -> Value {
    json!({
      "command": self.command,
      "runs": self.runs,
      "failed": self.failed,
      "since": self.since,
      "changedAt": self.changed_at,
    })
  }
}

// One check's failed runs over checkouts that did not change.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Streak {
  command: String,
  runs: u64,
  failed: Option<u64>,
  since: i64,
}

// What a job keeps of its checks between sends: the print of its checkouts at the last check, the failing streak
// of each check since, and the mark where one was put.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
  print: String,
  streaks: BTreeMap<String, Streak>,
  marked: Option<(String, Looping)>,
}

/// What one finished check did to a job's ledger: whether a mark standing was put away by it, and the mark it
/// put where the bounds were crossed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Recorded {
  pub put_away: bool,
  pub marked: Option<Looping>,
}

impl Ledger {
  /// A finished run kept over the checkouts as they stand now. A run that is no check is left out. A checkout that
  /// changed begins every count again and puts a mark away; a pass of the marked check puts it away too; a failed
  /// run adds to its check's streak, and the streak past the policy's runs and minutes marks the job once.
  pub fn record(&mut self, run: &FinishedRun, checkouts: &Checkouts) -> Recorded {
    let mut done = Recorded::default();

    if !is_check(run) {
      return done;
    }

    if self.print != checkouts.print {
      self.print = checkouts.print.clone();
      self.streaks.clear();
      done.put_away = self.marked.take().is_some();
    }

    let key = key_of_command(&run.command);

    if run.passed() {
      self.streaks.remove(&key);

      if self.marked.as_ref().is_some_and(|(held, _)| *held == key) {
        self.marked = None;
        done.put_away = true;
      }

      return done;
    }

    let streak = self.streaks.entry(key.clone()).or_insert_with(|| Streak {
      command: key.clone(),
      since: run.started_at,
      ..Streak::default()
    });

    streak.runs += 1;
    streak.failed = run.counts.map(|counts| counts.failed);

    if streak.runs >= JOB_CHECKS.looping_runs
      && run.at - streak.since >= JOB_CHECKS.looping_minutes.saturating_mul(60_000)
      && self.marked.is_none()
    {
      let looping = Looping {
        command: key.clone(),
        runs: streak.runs,
        failed: streak.failed,
        since: streak.since,
        changed_at: checkouts.changed_at,
      };

      self.marked = Some((key, looping.clone()));
      done.marked = Some(looping);
    }

    done
  }
}

/// One checkout of a job as it stands: its name, head and whether its working tree differs from it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stood {
  pub name: String,
  pub head: String,
  pub dirty: bool,
}

/// Every checkout the job holds as it stands: the print that tells a change, and the moment the newest change in
/// them was made, a commit's or a file's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkouts {
  pub print: String,
  pub changed_at: i64,
  pub stood: Vec<Stood>,
}

// The line of a command that tells one check from another: its simple commands before the first one a pipe feeds,
// read the way the shell splits them, so what is piped behind a run changes nothing.
pub fn key_of_command(command: &str) -> String {
  let read = shell::split(command);
  let before: Vec<String> = read
    .commands
    .iter()
    .take_while(|one| !one.stdin_given)
    .map(|one| one.words.join(" "))
    .filter(|words| !words.is_empty())
    .collect();

  match before.is_empty() {
    true => command.split_whitespace().collect::<Vec<_>>().join(" "),
    false => before.join(" ; "),
  }
}

// Whether a finished run is a check: its runner counted something, or its command line holds a word the policy
// names. A run that says neither how it went nor ends no check.
pub fn is_check(run: &FinishedRun) -> bool {
  if !(run.failed() || run.passed()) {
    return false;
  }

  let line = format!(" {} ", run.command.split_whitespace().collect::<Vec<_>>().join(" "));

  run.counts.is_some() || JOB_CHECKS.check_words.iter().any(|word| line.contains(&format!(" {word} ")))
}

async fn git(path: &Path, args: &[&str]) -> Option<Vec<u8>> {
  let run = tokio::process::Command::new("git")
    .args(args)
    .current_dir(path)
    .stdin(std::process::Stdio::null())
    .output();
  let output = tokio::time::timeout(Duration::from_secs(JOB_CHECKS.git_seconds), run)
    .await
    .ok()?
    .ok()?;

  output.status.success().then_some(output.stdout)
}

// One checkout read: its head, the time of the head's commit, and the files differing from the head or standing
// untracked with the size and the time each was last written.
async fn read_one(name: &str, path: &Path) -> Option<(Stood, i64, String)> {
  let head = String::from_utf8(git(path, &["rev-parse", "HEAD"]).await?).ok()?.trim().to_owned();
  let committed: i64 = String::from_utf8(git(path, &["log", "-1", "--format=%ct"]).await?)
    .ok()?
    .trim()
    .parse()
    .ok()?;
  let differing = git(path, &["diff", "HEAD", "--name-only", "-z"]).await?;
  let untracked = git(path, &["ls-files", "-o", "--exclude-standard", "-z"]).await?;
  let mut changed_at = committed.saturating_mul(1_000);
  let mut hasher = DefaultHasher::new();
  let mut dirty = false;

  head.hash(&mut hasher);

  for listed in [differing, untracked] {
    for file in listed.split(|byte| *byte == 0).filter(|file| !file.is_empty()) {
      dirty = true;

      let file = String::from_utf8_lossy(file).into_owned();
      let meta = std::fs::metadata(path.join(&file)).ok();
      let written = meta
        .as_ref()
        .and_then(|meta| meta.modified().ok())
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |since| i64::try_from(since.as_millis()).unwrap_or(0));

      changed_at = changed_at.max(written);
      (file, meta.map(|meta| meta.len()), written).hash(&mut hasher);
    }
  }

  let stood = Stood {
    name: name.to_owned(),
    head,
    dirty,
  };

  Some((stood, changed_at, format!("{:x}", hasher.finish())))
}

/// Every checkout the job holds, read at this moment; none where it holds none this machine can read, or where
/// git could not be asked about one of them.
pub async fn read_checkouts(db: &DatabaseConnection, job: i64, assignment: i64) -> Option<Checkouts> {
  read_held(crate::job_review::held_checkouts(db, job, assignment).await).await
}

/// The named checkouts read at this moment, as [`read_checkouts`] reads the ones a job holds.
pub async fn read_held(held: Vec<(String, std::path::PathBuf)>) -> Option<Checkouts> {
  if held.is_empty() {
    return None;
  }

  let (mut print, mut changed_at, mut stood) = (String::new(), 0, vec![]);

  for (name, path) in held {
    let (one, changed, one_print) = read_one(&name, &path).await?;

    print.push_str(&format!("{name}:{one_print};"));
    changed_at = changed_at.max(changed);
    stood.push(one);
  }

  Some(Checkouts {
    print,
    changed_at,
    stood,
  })
}

fn checkout_lines(checkouts: &Checkouts) -> String {
  checkouts
    .stood
    .iter()
    .map(|one| {
      fill_marks(
        &JOB_CHECKS.looping_checkout,
        &[
          ("name", &one.name),
          ("head", &one.head.chars().take(12).collect::<String>()),
          ("state", if one.dirty { &JOB_CHECKS.looping_dirty } else { &JOB_CHECKS.looping_clean }),
        ],
      )
    })
    .collect::<Vec<_>>()
    .join("; ")
}

/// The standing notice owed to a job's orderer for its mark: kept until the mark is cleared, told again as every
/// standing notice is.
pub async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  member: &Value,
  looping: &Looping,
  checkouts: &Checkouts,
) {
  let item = member["itemId"].as_i64().unwrap_or_default();

  if item <= 0 {
    return;
  }

  let orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let failed = looping
    .failed
    .map_or_else(|| JOB_CHECKS.looping_no_count.clone(), |failed| failed.to_string());
  let order = fill_marks(
    &JOB_CHECKS.looping_order,
    &[
      ("job", &member["id"].as_i64().unwrap_or_default().to_string()),
      ("item", &item.to_string()),
      ("worker", member["workerName"].as_str().unwrap_or_default()),
      ("command", &looping.command),
      ("runs", &looping.runs.to_string()),
      ("failed", &failed),
      ("since", &agency_server::run_clock::clock_time(looping.since)),
      ("changed", &agency_server::run_clock::clock_time(looping.changed_at)),
      ("checkouts", &checkout_lines(checkouts)),
    ],
  );
  let order = agency_server::outbox::one_line(order);
  let body = agency_server::outbox::tagged(json!({
    "room": orderer.room,
    "said": { "order": order },
    "agentName": orderer.ordered_by,
    "sort": "job",
    "kind": key_of(item),
    "summary": format!("The job of Job#{item} ran the same failing check {} times over unchanged checkouts", looping.runs),
    "events": [format!("{LOOPING_EVENT}:#{item}")],
    "run": Value::Null,
  }));
  let notice = Notice::instruction(body, Keep::Standing).marked(json!(looping).to_string());

  match outbox::owe(db, vars, notice).await {
    Ok(()) => println!("job of item #{item}: its looping check owed to its orderer"),
    Err(why) => eprintln!("job of item #{item}: its looping check was not owed: {why}"),
  }
}

/// The mark of an item let go, withdrawing the copy told.
pub async fn withdraw(db: &DatabaseConnection, vars: &BTreeMap<String, String>, item: i64) {
  if let Err(why) = outbox::let_go(db, vars, &key_of(item)).await {
    eprintln!("job of item #{item}: its looping notice was not let go: {why}");
  }
}

/// A job's send ending: what it kept of its checks forgotten and its mark let go.
pub async fn ended(db: &DatabaseConnection, vars: &BTreeMap<String, String>, job: i64, item: i64) {
  let _ = settings::forget(db, &ledger_key(job)).await;

  if item > 0 {
    withdraw(db, vars, item).await;
  }
}

/// The marks the outbox holds, by item: the looping mark and the moment of each stalled send
/// (docs/api.md, 「assignments and jobs」).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Marks {
  pub looping: BTreeMap<i64, Looping>,
  pub stalled: BTreeMap<i64, i64>,
}

impl Marks {
  /// The marks every item holds; a read that failed answers none, which leaves every job saying no mark rather
  /// than refusing the page.
  pub async fn read(db: &DatabaseConnection) -> Self {
    let mut marks = Self::default();

    match outbox::owed(db, &format!("{LOOPING_EVENT}:")).await {
      Ok(owed) => {
        for (item, one) in owed {
          if let (Ok(item), Ok(looping)) = (item.parse::<i64>(), serde_json::from_str::<Looping>(&one.mark))
          {
            marks.looping.insert(item, looping);
          }
        }
      }
      Err(why) => eprintln!("the looping marks were not read: {why}"),
    }

    match outbox::owed(db, &format!("{}:", crate::job_stall::STALLED_EVENT)).await {
      Ok(owed) => {
        for (item, one) in owed {
          if let (Ok(item), Ok(since)) = (item.parse::<i64>(), one.mark.parse::<i64>()) {
            marks.stalled.insert(item, since);
          }
        }
      }
      Err(why) => eprintln!("the stall marks were not read: {why}"),
    }

    marks
  }

  /// The two marks of the job of `item` as the reads carry them, each null where none stands: `jobStalled` with
  /// its `since`, and `jobLooping` with its facts.
  pub fn carried(&self, item: i64) -> (Value, Value) {
    (
      self.stalled.get(&item).map_or(Value::Null, |since| json!({ "since": since })),
      self.looping.get(&item).map_or(Value::Null, Looping::carried),
    )
  }
}

/// A finished shell command of a job's send kept where it is a check, with the state of the job's checkouts; the mark
/// where this run put one.
pub async fn finished(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  job: i64,
  run: &FinishedRun,
) -> Option<Looping> {
  if !is_check(run) {
    return None;
  }

  let member = match crate::control::work::job(db, job).await {
    Ok((member, _)) => member,
    Err(why) => {
      eprintln!("job {job}: its row was not read for its checks: {}", why.error);

      return None;
    }
  };
  let before: Ledger = settings::get(db, &ledger_key(job))
    .await
    .ok()
    .flatten()
    .and_then(|text| serde_json::from_str(&text).ok())
    .unwrap_or_default();
  let mut ledger = before.clone();
  let checkouts = read_checkouts(db, job, member["assignmentId"].as_i64().unwrap_or_default()).await?;
  let item = member["itemId"].as_i64().unwrap_or_default();
  let done = ledger.record(run, &checkouts);

  if done.put_away && item > 0 {
    withdraw(db, vars, item).await;
  }

  if let Some(looping) = &done.marked {
    tell(db, vars, &member, looping, &checkouts).await;
  }

  if ledger != before
    && let Err(why) = settings::set(db, &ledger_key(job), &json!(ledger).to_string()).await
  {
    eprintln!("job {job}: its checks were not kept: {}", why.detail);
  }

  done.marked
}
