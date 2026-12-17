//! The handoff a job's session leaves as the job's work moves to another session (docs/sessions.md, 「The
//! handoff a job's session leaves」; docs/api.md, 「assignments and jobs」): the session's own words where it
//! could be asked, else a handoff composed from the job's record; noted onto the job's item in the job service under
//! the handoff label; and the next session's prompt, or the prompt of a relaunch of the item, opened on it.

use std::path::Path;
use std::time::Duration;

use policy::door_words::DOOR_WORDS;
use policy::fill_marks;
use policy::job_handoff::JOB_HANDOFF;
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::job_waits;
use agency_server::places::Ground;
use agency_server::queue::orderer::JobService;
use store::one;

/// Where a handoff's words came from, as its note's `source` label says it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
  /// The session wrote it.
  Session,
  /// The session could not be asked, and its run log's last lines stand in its place.
  Log,
}

impl Source {
  fn word(self) -> &'static str {
    match self {
      Self::Session => "session",
      Self::Log => "log",
    }
  }
}

/// A handoff: its words and where they came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handoff {
  pub text: String,
  pub source: Source,
}

/// The handoff a session's answer gives: none where it answered nothing, or the word `none`.
pub fn answered(answer: Option<&str>) -> Option<Handoff> {
  let text = answer.map(str::trim).filter(|text| !text.is_empty())?;

  if text.trim_matches(|c: char| !c.is_alphanumeric()).eq_ignore_ascii_case("none") {
    return None;
  }

  Some(Handoff {
    text: text.to_owned(),
    source: Source::Session,
  })
}

/// The handoff of a session that could not be asked, `why`, composed from the job's own record: where its review
/// stood, what it waited on, what its checkouts hold outside main, its last report and, last, a few of the
/// session's own text lines. A part the record holds nothing of is left out (docs/sessions.md, 「The handoff a
/// job's session leaves」).
pub async fn from_log(ground: &Ground, job: i64, why: &str) -> Handoff {
  let log = &JOB_HANDOFF.log;
  let record = Record::read(&ground.db, job).await;
  let sections: Vec<String> = [
    stood(&record),
    waited(ground, job).await,
    left(ground, job, &record).await,
    reported(&record),
    said(&ground.db, job).await,
  ]
  .into_iter()
  .flatten()
  .collect();
  let text = match sections.is_empty() {
    true => fill_marks(&JOB_HANDOFF.from_log_bare, &[("why", why)]),
    false => fill_marks(
      &JOB_HANDOFF.from_log,
      &[("why", why), ("sections", &fitted(&sections, log.total_chars))],
    ),
  };

  Handoff {
    text,
    source: Source::Log,
  }
}

/// What a job's row says of where it stood.
#[derive(Default)]
struct Record {
  stages: Vec<String>,
  stage: Option<i64>,
  round: i64,
  check: Option<String>,
  assignment: i64,
  report: Option<String>,
  finding: Option<String>,
}

impl Record {
  async fn read(db: &DatabaseConnection, job: i64) -> Self {
    let row = one(
      db,
      r#"SELECT "review_stages", "review_stage", "review_round", "review_check", "assignment_id", "report",
                "review_finding"
         FROM "jobs" WHERE "id" = $1"#,
      vec![job.into()],
    )
    .await;
    let row = match row {
      Ok(Some(row)) => row,
      Ok(None) => return Self::default(),
      Err(why) => {
        eprintln!("job {job}: its record was not read for a handoff: {}", why.detail);

        return Self::default();
      }
    };
    let text = |column: &str| row.try_get::<Option<String>>("", column).ok().flatten();

    Self {
      stages: text("review_stages")
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default(),
      stage: row.try_get::<Option<i64>>("", "review_stage").ok().flatten(),
      round: row.try_get("", "review_round").unwrap_or(1),
      check: text("review_check"),
      assignment: row.try_get::<Option<i64>>("", "assignment_id").ok().flatten().unwrap_or_default(),
      report: text("report"),
      finding: text("review_finding"),
    }
  }

  // Whether the job's plan has gone past its first stage, the investigation: a stage after it, or the final report.
  fn past_plan(&self) -> bool {
    self.stages.len() > 1 && self.stage.is_none_or(|stage| stage > 1)
  }
}

// The sections joined, each whole while it fits the characters left; the first that does not is cut to what is
// left and the ones after it dropped, so the parts earlier in the order outlast the later ones.
fn fitted(sections: &[String], total: usize) -> String {
  let mut text = String::new();

  for section in sections {
    let left = total.saturating_sub(text.chars().count() + if text.is_empty() { 0 } else { 2 });

    if left == 0 {
      break;
    }

    if !text.is_empty() {
      text.push_str("\n\n");
    }

    if section.chars().count() > left {
      text.push_str(&cut_text(section, left));

      break;
    }

    text.push_str(section);
  }

  text
}

fn stood(record: &Record) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let stages = record.stages.len().to_string();
  let mut parts = Vec::new();

  if record.stages.len() > 1 {
    parts.push(match record.stage {
      Some(stage) => {
        let step = usize::try_from(stage - 1).ok().and_then(|at| record.stages.get(at));

        fill_marks(
          &log.stage,
          &[
            ("stage", &stage.to_string()),
            ("stages", &stages),
            ("step", &cut(step.map_or("", String::as_str), log.step_chars)),
          ],
        )
      }
      None => fill_marks(&log.stage_final, &[("stages", &stages)]),
    });
  }

  if record.round > 1 {
    parts.push(fill_marks(&log.round, &[("round", &record.round.to_string())]));
  }

  if let Some(check) = record.check.as_deref().map(str::trim).filter(|check| !check.is_empty()) {
    parts.push(fill_marks(&log.check, &[("check", &cut(check, log.check_chars))]));
  }

  (!parts.is_empty()).then(|| fill_marks(&log.stood, &[("parts", &parts.join("; "))]))
}

// A moment as epoch milliseconds, written for a reader.
fn clock(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at)
    .map_or_else(|| at.to_string(), |time| time.format("%Y-%m-%d %H:%M UTC").to_string())
}

// The `since` part of a wait's line, empty where the wait's start is not known.
fn since_of(at: Option<i64>) -> String {
  at.map(clock)
    .map_or_else(String::new, |since| fill_marks(&JOB_HANDOFF.log.wait_since, &[("since", &since)]))
}

async fn waited(ground: &Ground, job: i64) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let mut lines = Vec::new();
  let waiting = job_waits::marks(&ground.db, &[job])
    .await
    .and_then(|mut marks| marks.remove(&job))
    .and_then(|marks| job_waits::read(&marks));

  if let Some(waiting) = waiting {
    let line = match (waiting.kind, waiting.question) {
      (agency_server::job_hold::ANSWER, Some(question)) => fill_marks(
        &log.wait_question,
        &[("question", &question.to_string()), ("since", &since_of(waiting.since))],
      ),
      _ => {
        let named = waiting.seat.or(waiting.checkout).or(waiting.service).unwrap_or_default();
        let named = match named.is_empty() {
          true => String::new(),
          false => fill_marks(&log.wait_of, &[("named", &named)]),
        };

        fill_marks(
          &log.wait,
          &[("kind", waiting.kind), ("named", &named), ("since", &since_of(waiting.since))],
        )
      }
    };

    lines.push(line);

    for wait in waiting.waits.iter().take(log.waits) {
      if let Some(item) = wait.description.as_ref().or(wait.command.as_ref()) {
        lines.push(fill_marks(&log.wait_item, &[("item", &cut(item, log.wait_chars))]));
      }
    }
  }

  if let Some(line) = confirmation(&ground.db, job).await {
    lines.push(line);
  }

  let stayed = one(
    &ground.db,
    r#"SELECT count(*) AS "count" FROM "job_words"
       WHERE "job_id" = $1 AND "handed_at" IS NULL HAVING bool_or("told" = 'waiting')"#,
    vec![job.into()],
  )
  .await
  .ok()
  .flatten()
  .and_then(|row| row.try_get::<i64>("", "count").ok())
  .unwrap_or_default();

  if stayed > 0 {
    lines.push(fill_marks(&log.wait_words, &[("count", &stayed.to_string())]));
  }

  (!lines.is_empty()).then(|| fill_marks(&log.waited, &[("parts", &lines.join("\n"))]))
}

// The confirmation the job's send last stopped at, told where its log names the question and the session did
// nothing after it.
async fn confirmation(db: &DatabaseConnection, job: i64) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let prefix = DOOR_WORDS.confirm.stopped_at.split("{question}").next().unwrap_or_default();

  if prefix.is_empty() {
    return None;
  }

  let note = agency_server::run_log::reads::latest_note(db, job, prefix).await.ok().flatten()?;
  let question = note.text.strip_prefix(prefix)?.trim();
  let moved_on = agency_server::run_log::reads::went_on_after(db, job, note.id).await.unwrap_or(false);

  if question.is_empty() || moved_on {
    return None;
  }

  Some(fill_marks(
    &log.wait_confirmation,
    &[("since", &clock(note.at)), ("question", &cut(question, log.question_chars))],
  ))
}

async fn left(ground: &Ground, job: i64, record: &Record) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let mut held_blocks = Vec::new();

  for (repository, path) in crate::job_review::held_checkouts(&ground.db, job, record.assignment).await {
    let Some(held) = outside(&path).await else { continue };

    if held.commits.is_empty() && held.files.is_empty() {
      continue;
    }

    let head = fill_marks(
      &log.checkout,
      &[("repository", &repository), ("branch", held.branch.as_deref().unwrap_or("(none)"))],
    );
    let mut lines = Vec::new();

    for commit in held.commits.iter().take(log.commits) {
      lines.push(fill_marks(&log.commit, &[("commit", &cut(commit, log.commit_chars))]));
    }

    if held.commits.len() > log.commits {
      lines.push(fill_marks(
        &log.commits_more,
        &[("count", &(held.commits.len() - log.commits).to_string())],
      ));
    }

    if !held.files.is_empty() {
      let named = held
        .files
        .iter()
        .take(log.files)
        .map(|file| cut(file, log.file_chars))
        .collect::<Vec<_>>();
      let mut files = named.join(", ");

      if held.files.len() > log.files {
        files = fill_marks(
          &log.files_more,
          &[("files", &files), ("count", &(held.files.len() - log.files).to_string())],
        );
      }

      lines.push(fill_marks(&log.files_line, &[("files", &files)]));
    }

    held_blocks.push((head, lines.join("\n")));
  }

  // The checkouts share `left_chars` equally, each keeping its repository and branch line whole, so one that
  // holds a lot does not crowd out the others or the report after them.
  let share = log.left_chars / held_blocks.len().max(1);
  let checkouts = held_blocks
    .into_iter()
    .map(|(head, details)| {
      let room = share.saturating_sub(head.chars().count() + 1);

      format!("{head}\n{}", cut_text(&details, room))
    })
    .collect::<Vec<_>>();

  (!checkouts.is_empty()).then(|| fill_marks(&log.left, &[("checkouts", &checkouts.join("\n"))]))
}

/// What one checkout holds that the main branch of its repository does not.
struct Outside {
  branch: Option<String>,
  /// Each commit the main branch lacks, newest first, as its short hash and subject.
  commits: Vec<String>,
  files: Vec<String>,
}

// One git reading in a checkout, its output trimmed; none where git fails, does not run or takes longer than the
// policy allows.
async fn git(checkout: &Path, args: &[&str]) -> Option<String> {
  let run = tokio::process::Command::new("git")
    .args(args)
    .current_dir(checkout)
    .stdin(std::process::Stdio::null())
    .kill_on_drop(true)
    .output();
  let output = tokio::time::timeout(Duration::from_secs(JOB_HANDOFF.log.git_seconds), run)
    .await
    .ok()?
    .ok()?;

  output
    .status
    .success()
    .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

// What the checkout holds outside main: its commits the remote's main lacks, and its files no commit took. A
// checkout that is no git checkout holds nothing; one whose main cannot be told names no commits.
async fn outside(checkout: &Path) -> Option<Outside> {
  use crate::watches::deploy_flush::Deployments as _;

  git(checkout, &["rev-parse", "--git-dir"]).await?;

  let branch = git(checkout, &["branch", "--show-current"]).await.filter(|branch| !branch.is_empty());
  let mut mains = Vec::new();

  if let Ok(main) = crate::watches::deploy_flush::Testbed.main_commit(checkout).await {
    mains.push(main);
  }

  mains.push("origin/main".to_owned());

  let mut commits = Vec::new();

  for main in mains {
    let range = format!("{main}..HEAD");

    if let Some(said) = git(checkout, &["log", "--format=%h %s", &range]).await {
      commits = said.lines().map(str::to_owned).collect();

      break;
    }
  }

  let files = crate::job_review::open_files(checkout).await.unwrap_or_default();

  Some(Outside {
    branch,
    commits,
    files,
  })
}

fn reported(record: &Record) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let mut sections = Vec::new();

  if let Some(report) = record.report.as_deref().map(str::trim).filter(|report| !report.is_empty()) {
    sections.push(fill_marks(&log.report, &[("report", &cut_text(report, log.report_chars))]));
  }

  // The first stage's end keeps its report as the plan's finding too, so a finding the report already says
  // is told once.
  let said_already = record.report.as_deref().map(str::trim);

  if let Some(finding) = record
    .finding
    .as_deref()
    .map(str::trim)
    .filter(|finding| !finding.is_empty() && record.past_plan() && Some(*finding) != said_already)
  {
    sections.push(fill_marks(&log.finding, &[("finding", &cut_text(finding, log.finding_chars))]));
  }

  (!sections.is_empty()).then(|| sections.join("\n\n"))
}

// The session's own last text lines, oldest first, a line said again and again in a row told once with its count.
async fn said(db: &DatabaseConnection, job: i64) -> Option<String> {
  let log = &JOB_HANDOFF.log;
  let rows = agency_server::run_log::reads::latest_words(db, job, log.tail_scan as i64)
    .await
    .unwrap_or_default();
  let mut runs: Vec<(String, usize)> = Vec::new();

  // The rows come newest first, so the runs are built from the newest line backwards and reversed after.
  for text in &rows {
    let line = cut(text.trim(), log.tail_chars);

    match runs.last_mut() {
      Some((last, count)) if *last == line => *count += 1,
      _ => runs.push((line, 1)),
    }
  }

  runs.truncate(log.tail_lines);
  runs.reverse();

  let lines: Vec<String> = runs
    .iter()
    .map(|(line, count)| match count {
      1 => fill_marks(&log.said_line, &[("line", line)]),
      count => fill_marks(&log.said_repeated, &[("line", line), ("count", &count.to_string())]),
    })
    .collect();

  (!lines.is_empty()).then(|| fill_marks(&log.said, &[("lines", &lines.join("\n"))]))
}

// The first `most` characters of a line, said to be cut where it was.
fn cut(text: &str, most: usize) -> String {
  let one_line = text.split_whitespace().collect::<Vec<_>>().join(" ");

  match one_line.char_indices().nth(most) {
    Some((at, _)) => format!("{} …", &one_line[..at]),
    None => one_line,
  }
}

// The first `most` characters of a text with its line breaks kept, said to be cut where it was.
fn cut_text(text: &str, most: usize) -> String {
  match text.char_indices().nth(most) {
    Some((at, _)) => format!("{} …", text[..at].trim_end()),
    None => text.to_owned(),
  }
}

/// The handoff noted onto the job's item in the job service under the handoff label; a note the service does
/// not take, or a deployment that names no job service, is said and stops nothing.
pub async fn noted(ground: &Ground, job: i64, item: i64, handoff: &Handoff) {
  let Some(service) = JobService::of(ground.vars()) else {
    return;
  };
  let note = json!({
    "text": handoff.text,
    "actorName": JOB_HANDOFF.actor,
    "labels": { "kind": JOB_HANDOFF.kind, "job": job.to_string(), "source": handoff.source.word() },
  });

  match service.call(reqwest::Method::POST, &format!("/items/{item}/notes"), Some(&note)).await {
    Ok(_) => println!("job {job}: its handoff was noted on item {item} ({})", handoff.source.word()),
    Err(why) => eprintln!("job {job}: its handoff was not noted on item {item}: {why}"),
  }
}

/// The handoff of a job whose road stopped answering under its send, so its session cannot be asked: written
/// from its run log and noted on its item, for the send on the next road or login to open on.
pub async fn road_stopped(ground: &Ground, job: i64) -> Handoff {
  let handoff = from_log(ground, job, &JOB_HANDOFF.why.road_stopped).await;
  let item = one(&ground.db, r#"SELECT "item_id" FROM "jobs" WHERE "id" = $1"#, vec![job.into()])
    .await
    .ok()
    .flatten()
    .and_then(|row| row.try_get::<i64>("", "item_id").ok());

  if let Some(item) = item {
    noted(ground, job, item, &handoff).await;
  }

  handoff
}

/// Whether a note of an item is a handoff.
pub fn is_handoff(note: &Value) -> bool {
  note["labels"]["kind"].as_str() == Some(JOB_HANDOFF.kind.as_str())
}

/// The handoff a launch of `item` opens on: the newest handoff note the job service answers for the item,
/// unless a job of the item ended answered after it was written; none where the deployment names no job
/// service or the read fails.
pub async fn of_item(ground: &Ground, item: i64) -> Option<String> {
  let service = JobService::of(ground.vars())?;
  let mut newest: Option<Value> = None;
  let mut after: Option<i64> = None;

  loop {
    let path = match after {
      Some(after) => format!("/items/{item}/notes?limit=500&after={after}"),
      None => format!("/items/{item}/notes?limit=500"),
    };
    let page = match service.call(reqwest::Method::GET, &path, None).await {
      Ok(page) => page,
      Err(why) => {
        eprintln!("item {item}: its notes were not read for a handoff: {why}");
        return None;
      }
    };
    let notes = page["items"].as_array().cloned().unwrap_or_default();

    if let Some(note) = notes.iter().rev().find(|note| is_handoff(note)) {
      newest = Some(note.clone());
    }

    match (page["more"].as_bool(), notes.last().and_then(|note| note["id"].as_i64())) {
      (Some(true), Some(last)) => after = Some(last),
      _ => break,
    }
  }

  let note = newest?;
  let written = moment(&note["createdAt"]).unwrap_or_default();
  let answered_since = one(
    &ground.db,
    r#"SELECT 1 AS "found" FROM "jobs"
       WHERE "item_id" = $1 AND "state" = 'ended' AND "ended_at" > $2 LIMIT 1"#,
    vec![item.into(), written.into()],
  )
  .await
  .ok()
  .flatten()
  .is_some();

  if answered_since {
    return None;
  }

  note["text"].as_str().map(str::trim).filter(|text| !text.is_empty()).map(str::to_owned)
}

// A moment the job service answers, as epoch milliseconds or an RFC 3339 time.
fn moment(value: &Value) -> Option<i64> {
  value.as_i64().or_else(|| {
    value
      .as_str()
      .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
      .map(|time| time.timestamp_millis())
  })
}

/// A prompt opened on a handoff: ahead of everything but the item's title, which stays the prompt's first line
/// where it stands there.
pub fn ahead(handoff: &str, prompt: &str) -> String {
  let (title, rest) = match prompt.split_once('\n') {
    Some((first, rest)) if first.starts_with("# ") => (Some(first), rest.trim_start_matches('\n')),
    _ => (None, prompt),
  };
  let opened = fill_marks(&JOB_HANDOFF.opened, &[("handoff", handoff), ("prompt", rest)]);

  match title {
    Some(title) => format!("{title}\n\n{opened}"),
    None => opened,
  }
}
