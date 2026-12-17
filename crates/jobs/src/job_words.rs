//! Words for a running job (docs/agent-control.md, 「Words for a running job」): a job addressed by itself or by
//! any session a send of it started; every word for it, said to it or noted on its item, kept in the store
//! before anything is tried; the send the job works now offered them at its next look, this process's or one
//! picked up across a restart; and any later send of the job carrying what is still kept behind its own prompt.
//! A word is marked handed only once a send of the job took it, so none is lost to a send's end, a review
//! between stages or a restart. A word is kept as said and goes into a send in the worker's language
//! (docs/worker-language.md, 「What agency translates on the way in」).

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use policy::fill_marks;
use policy::worker_words::WORKER_WORDS;
use sea_orm::{ConnectionTrait, DatabaseConnection, DbErr, QueryResult};
use serde_json::Value;
use store::{Fault, all, one, run};

use crate::agency;
use agency_server::door::resident::AsideOutcome;
use agency_server::job_facts::RUNNING;
use agency_server::now_ms;
use agency_server::peers::gate::Gate;
use agency_server::queue::settings;
use agency_server::run_log::lines::Line;
use agency_server::run_log::{AgentKind, RunLog, Target};
use agency_server::run_pickup;
use agency_server::run_pickup::InFlight;

/// The actor the job service writes its own records of an item under.
const SERVICE_ACTOR: &str = "bmo-job";

/// The line a word and what became of it stand as in the job's log, as every word said into a run does.
const WORD_LINE: &str = "word";

/// The columns a job is read by.
const COLUMNS: &str = r#"j."id", j."item_id", j."worker_name", j."item_agent", j."holder_name", j."ordered_by",
  j."room_id", j."state", j."session_id", j."run_name", j."started_at", j."notes_through""#;

/// One job as its words are kept and handed.
#[derive(Clone, Debug)]
pub struct Job {
  pub id: i64,
  pub item: i64,
  pub worker: String,
  pub agent: Option<String>,
  pub holder: String,
  /// The supervisor that ordered the job's item, named by its `ordered-by` label as its launch read it; none
  /// where the item named none.
  ordered_by: Option<String>,
  pub room: Option<i64>,
  pub state: String,
  pub session: Option<String>,
  run: Option<String>,
  started_at: i64,
  notes_through: Option<i64>,
}

impl Job {
  fn of(row: &QueryResult) -> Result<Self, DbErr> {
    Ok(Self {
      id: row.try_get("", "id")?,
      item: row.try_get("", "item_id")?,
      worker: row.try_get("", "worker_name")?,
      agent: row.try_get("", "item_agent")?,
      holder: row.try_get("", "holder_name")?,
      ordered_by: row.try_get("", "ordered_by")?,
      room: row.try_get("", "room_id")?,
      state: row.try_get("", "state")?,
      session: row.try_get("", "session_id")?,
      run: row.try_get("", "run_name")?,
      started_at: row.try_get("", "started_at")?,
      notes_through: row.try_get("", "notes_through")?,
    })
  }

  /// The supervisor this job works for: the one that ordered its item, or its holder where the item named none
  /// (docs/agent-ownership.md, 「What the supervisor's row carries」). Whoever launched the job, this is the one
  /// whose words it takes, whose brain its run reads and whose account its program acts as.
  pub fn orderer(&self) -> &str {
    self
      .ordered_by
      .as_deref()
      .map(str::trim)
      .filter(|named| !named.is_empty())
      .unwrap_or(&self.holder)
  }

  /// Whether the job still runs, so words for it are kept rather than refused as ended.
  pub fn runs(&self) -> bool {
    RUNNING.contains(&self.state.as_str())
  }

  /// The run the job's lines stand under where no send of it works now, and the name the job is read by: the
  /// one its row holds, or one made from its own id where the row holds none.
  pub fn own_run(&self) -> String {
    self.run.clone().unwrap_or_else(|| format!("job-{}", self.id))
  }

  /// Whether a note is one the job is not handed: written by its own send, the job service's own record,
  /// carried by the prompt it was launched with, or a handoff, which the send that goes on opens with already.
  fn passes_over(&self, note: &Note) -> bool {
    let own = note.actor == self.worker || self.agent.as_deref() == Some(note.actor.as_str());
    let carried = match self.notes_through {
      Some(through) => note.id <= through,
      None => note.created_at < self.started_at,
    };

    own || note.actor == SERVICE_ACTOR || carried || note.handoff
  }
}

async fn job_where(
  db: &impl ConnectionTrait,
  condition: &str,
  values: Vec<sea_orm::Value>,
) -> Result<Option<Job>, Fault> {
  let row = one(
    db,
    &format!(r#"SELECT {COLUMNS} FROM "jobs" j WHERE {condition} ORDER BY j."id" DESC LIMIT 1"#),
    values,
  )
  .await?;

  Ok(row.as_ref().map(Job::of).transpose()?)
}

/// One job by its id.
pub async fn named(db: &impl ConnectionTrait, id: i64) -> Result<Option<Job>, Fault> {
  job_where(db, r#"j."id" = $1"#, vec![id.into()]).await
}

/// The job a session id names: the session its send works in now, or one an earlier send of it started. A job
/// that runs is named before one that has ended, the newest first, since a process before this one may have
/// given an ended job's session the same id.
pub async fn of_session(db: &impl ConnectionTrait, session: &str) -> Result<Option<Job>, Fault> {
  let row = one(
    db,
    &format!(
      r#"SELECT {COLUMNS} FROM "jobs" j
         WHERE j."session_id" = $1
            OR EXISTS (SELECT 1 FROM "job_sessions" s WHERE s."session_id" = $1 AND s."job_id" = j."id")
         ORDER BY j."state" IN ('starting', 'running', 'reviewing') DESC, j."id" DESC LIMIT 1"#
    ),
    vec![session.into()],
  )
  .await?;

  Ok(row.as_ref().map(Job::of).transpose()?)
}

/// The running job whose send a session this process holds carries now, where one does.
pub async fn working_in(db: &impl ConnectionTrait, session: &str) -> Result<Option<Job>, Fault> {
  job_where(
    db,
    r#"j."session_id" = $1 AND j."state" IN ('starting', 'running', 'reviewing')"#,
    vec![session.into()],
  )
  .await
}

/// The job that runs on an item, where one does.
pub async fn running_on(db: &impl ConnectionTrait, item: i64) -> Result<Option<Job>, Fault> {
  job_where(
    db,
    r#"j."item_id" = $1 AND j."state" IN ('starting', 'running', 'reviewing')"#,
    vec![item.into()],
  )
  .await
}

/// The job that runs on a worker, where one does: the newest where more than one stands running.
pub async fn running_at(db: &impl ConnectionTrait, worker: &str) -> Result<Option<Job>, Fault> {
  job_where(
    db,
    r#"j."worker_name" = $1 AND j."state" IN ('starting', 'running', 'reviewing')"#,
    vec![worker.into()],
  )
  .await
}

/// A session a send of the job started, recorded against the job so its id addresses the job until it ends.
pub async fn session_began(db: &impl ConnectionTrait, job: i64, session: &str) {
  let written = run(
    db,
    r#"INSERT INTO "job_sessions" ("session_id", "job_id", "started_at") VALUES ($1, $2, $3)
       ON CONFLICT ("session_id", "job_id") DO NOTHING"#,
    vec![session.into(), job.into(), now_ms().into()],
  )
  .await;

  if let Err(why) = written {
    eprintln!("job {job}: the session {session} was not recorded against it: {}", why.detail);
  }
}

/// The send of the job going now, as it is kept in flight: this process's or one it picked up.
pub async fn send_of(db: &DatabaseConnection, job: i64) -> Option<InFlight> {
  let sends = run_pickup::in_flight(db).await.ok()?;

  sends
    .into_iter()
    .filter(|send| send.job == Some(job))
    .max_by_key(|send| send.started_at)
}

/// A word for the job kept until a send of it takes it; none where a note it came from was kept already.
async fn keep(
  db: &impl ConnectionTrait,
  job: i64,
  text: &str,
  by: &str,
  note: Option<i64>,
) -> Result<Option<i64>, Fault> {
  let row = one(
    db,
    r#"INSERT INTO "job_words" ("job_id", "text", "said_by", "note_id", "said_at") VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT ("job_id", "note_id") WHERE "note_id" IS NOT NULL DO NOTHING RETURNING "id""#,
    vec![job.into(), text.into(), by.into(), note.into(), now_ms().into()],
  )
  .await?;

  Ok(row.map(|row| row.try_get::<i64>("", "id")).transpose()?)
}

// The words kept for the job that no send took yet, in the order they were kept.
async fn waiting(db: &impl ConnectionTrait, job: i64) -> Result<Vec<(i64, String)>, Fault> {
  let rows = all(
    db,
    r#"SELECT "id", "text" FROM "job_words" WHERE "job_id" = $1 AND "handed_at" IS NULL ORDER BY "id""#,
    vec![job.into()],
  )
  .await?;

  Ok(
    rows
      .iter()
      .map(|row| Ok((row.try_get("", "id")?, row.try_get("", "text")?)))
      .collect::<Result<_, DbErr>>()?,
  )
}

// The kept words offered to a working send now, by this process: an offer may stand for as long as the send
// does, so its claim is held here rather than in the store, and a restart meanwhile leaves the word kept.
static OFFERING: LazyLock<Mutex<HashSet<(i64, i64)>>> = LazyLock::new(Mutex::default);

// The words offered now, each by its job and its own id.
fn offering() -> MutexGuard<'static, HashSet<(i64, i64)>> {
  OFFERING.lock().unwrap_or_else(PoisonError::into_inner)
}

// A kept word marked handed, so no offer or send takes it again; false where one already did.
async fn claim(db: &impl ConnectionTrait, word: i64) -> bool {
  run(
    db,
    r#"UPDATE "job_words" SET "handed_at" = $2 WHERE "id" = $1 AND "handed_at" IS NULL"#,
    vec![word.into(), now_ms().into()],
  )
  .await
  .is_ok_and(|changed| changed == 1)
}

// Kept words a send did not take, left for the next.
async fn release(db: &impl ConnectionTrait, words: &[i64]) {
  for word in words {
    if let Err(why) =
      run(db, r#"UPDATE "job_words" SET "handed_at" = NULL WHERE "id" = $1"#, vec![(*word).into()]).await
    {
      eprintln!("job word {word}: it was not left for the job's next send: {}", why.detail);
    }
  }
}

/// What became of one word said to a job.
#[derive(Clone, Debug)]
pub struct Said {
  /// What the send working now answered, none where no send of the job took the offer.
  pub outcome: Option<AsideOutcome>,
  /// The send offered the words, where one of the job's works now.
  pub send: Option<InFlight>,
  /// The run the word's lines stand under.
  pub run: String,
  /// The line written under it.
  pub note: String,
}

/// A word for a running job: kept, written to its log, and offered with every word still kept for it to the
/// send it works now, the outcome answered being this word's own.
pub async fn say(
  db: &DatabaseConnection,
  gate: &dyn Gate,
  job: &Job,
  text: &str,
  by: &str,
  note: Option<i64>,
) -> Result<Option<Said>, Fault> {
  let Some(word) = keep(db, job.id, text, by, note).await? else {
    return Ok(None);
  };

  Ok(Some(offered_now(db, gate, job, word, text).await?))
}

// A word kept for the job written to its log and offered, with every word still kept before it, to the send the
// job works now; the outcome answered is this word's own.
async fn offered_now(
  db: &DatabaseConnection,
  gate: &dyn Gate,
  job: &Job,
  word: i64,
  text: &str,
) -> Result<Said, Fault> {
  let send = send_of(db, job.id).await;
  let run = send.as_ref().map_or_else(|| job.own_run(), |send| send.run.clone());

  line(db, job, &run, "prompt", text).await;

  let offered = match &send {
    Some(send) => offer(db, gate, job, send).await?,
    None => vec![],
  };
  let outcome = offered.iter().find(|(id, _)| *id == word).map(|(_, outcome)| *outcome);
  let note = account(outcome);

  for (id, outcome) in &offered {
    tell(db, job, &run, *id, Some(*outcome)).await;
  }

  if outcome.is_none() {
    tell(db, job, &run, word, None).await;
  }

  Ok(Said {
    outcome,
    send,
    run,
    note,
  })
}

/// The outcome of a word as its row keeps it: what its log last said became of it.
fn told_as(outcome: Option<AsideOutcome>) -> &'static str {
  match outcome {
    Some(AsideOutcome::Delivered) => "taken",
    Some(AsideOutcome::Waiting) => "waiting",
    Some(AsideOutcome::Refused) | None => "kept",
  }
}

// The line for what became of a word written once its outcome differs from the one its row says was written
// last, so a word offered again by every minute pass leaves one line while its outcome stands.
async fn tell(db: &DatabaseConnection, job: &Job, under: &str, word: i64, outcome: Option<AsideOutcome>) {
  let changed = run(
    db,
    r#"UPDATE "job_words" SET "told" = $2 WHERE "id" = $1 AND "told" IS DISTINCT FROM $2"#,
    vec![word.into(), told_as(outcome).into()],
  )
  .await
  .is_ok_and(|changed| changed == 1);

  if changed {
    line(db, job, under, "note", &account(outcome)).await;
  }
}

/// The line written under a word for what became of it.
fn account(outcome: Option<AsideOutcome>) -> String {
  match outcome {
    Some(AsideOutcome::Delivered) => "The send took the words.".to_owned(),
    Some(AsideOutcome::Waiting) => format!(
      "The send waits on a person's answer, so the words stayed out. {}",
      WORKER_WORDS.job.kept
    ),
    Some(AsideOutcome::Refused) | None => WORKER_WORDS.job.kept.clone(),
  }
}

// Every word kept for the job offered in order to its working send in the worker's language, until one is not
// taken: a word the send took marked handed, and one it did not left kept. Answers each word offered with what
// became of it; a word another offer holds is passed.
async fn offer(
  db: &DatabaseConnection,
  gate: &dyn Gate,
  job: &Job,
  send: &InFlight,
) -> Result<Vec<(i64, AsideOutcome)>, Fault> {
  let mut offered = vec![];

  for (word, text) in waiting(db, job.id).await? {
    if !offering().insert((job.id, word)) {
      continue;
    }

    let text = agency_server::worker_english::english_one(gate, &text).await;
    let outcome = agency::offer_aside(&send.run, &text).await;
    let taken = outcome == Some(AsideOutcome::Delivered) && claim(db, word).await;

    offering().remove(&(job.id, word));

    if let Some(outcome) = outcome {
      offered.push((word, outcome));
    }

    if !taken {
      break;
    }
  }

  Ok(offered)
}

/// The words kept for the job that a send of it now carries, taken until the send says whether it went out.
#[derive(Debug, Default)]
pub struct Carried {
  job: i64,
  words: Vec<i64>,
  /// The paragraph the send carries behind its own prompt, none where nothing was kept.
  pub text: Option<String>,
}

// The setting that keeps which words went out with the job's send where the pipeline stands apart, since it may be
// started again under that send.
fn carried_key(job: i64) -> String {
  format!("job-words-carried:{job}")
}

// The words that went out with the job's send kept beside it, or nothing where none did.
async fn keep_carried(db: &impl ConnectionTrait, job: i64, words: &[i64]) {
  if agency::apart().is_none() {
    return;
  }

  let key = carried_key(job);
  let kept = if words.is_empty() {
    settings::forget(db, &key).await
  } else {
    settings::set(db, &key, &serde_json::json!(words).to_string()).await
  };

  if let Err(why) = kept {
    eprintln!("job {job}: which words went out with its send was not kept: {}", why.detail);
  }
}

/// Every word still kept for the job, taken for the send about to go out and put into the worker's language.
pub async fn carried(db: &impl ConnectionTrait, gate: &dyn Gate, job: i64) -> Carried {
  let mut words = vec![];
  let mut texts = vec![];

  for (word, text) in waiting(db, job).await.unwrap_or_default() {
    if !offering().contains(&(job, word)) && claim(db, word).await {
      words.push(word);
      texts.push(text);
    }
  }

  keep_carried(db, job, &words).await;

  if words.is_empty() {
    return Carried::default();
  }

  let text = std::iter::once(WORKER_WORDS.job.waited.clone())
    .chain(agency_server::worker_english::english(gate, texts).await)
    .collect::<Vec<_>>()
    .join("\n\n");

  Carried {
    job,
    words,
    text: Some(text),
  }
}

/// The words that went out with the job's send before this pipeline was started again, so that send's end settles
/// them as a send's does.
pub async fn carried_before(db: &impl ConnectionTrait, job: i64) -> Carried {
  let words = settings::get(db, &carried_key(job))
    .await
    .ok()
    .flatten()
    .and_then(|words| serde_json::from_str(&words).ok())
    .unwrap_or_default();

  Carried {
    job,
    words,
    text: None,
  }
}

impl Carried {
  /// The prompt a send goes out with: its own, and behind it what was kept for the job.
  pub fn behind(&self, prompt: &str) -> String {
    match &self.text {
      Some(text) => format!("{prompt}\n\n{text}"),
      None => prompt.to_owned(),
    }
  }

  /// The send did not carry them to the end, so they wait for the job's next send.
  pub async fn left(self, db: &impl ConnectionTrait) {
    release(db, &self.words).await;

    if !self.words.is_empty() {
      keep_carried(db, self.job, &[]).await;
    }
  }

  /// The send carried them, said in the job's log under its run.
  pub async fn taken(self, db: &DatabaseConnection, job: i64, run: &str) {
    if self.words.is_empty() {
      return;
    }

    keep_carried(db, self.job, &[]).await;

    if let Ok(Some(job)) = named(db, job).await {
      let said = fill_marks(&WORKER_WORDS.job.carried, &[("count", &self.words.len().to_string())]);

      line(db, &job, run, "note", &said).await;
    }
  }
}

/// A note added to an item, as the job service's `note.created` event carries it.
#[derive(Clone, Debug)]
pub struct Note {
  id: i64,
  item: i64,
  actor: String,
  text: String,
  created_at: i64,
  // A handoff a job's session left (docs/sessions.md, 「The handoff a job's session leaves」).
  handoff: bool,
}

impl Note {
  /// The note an event's data names; none where it names no note.
  pub fn of(data: &Value) -> Option<Self> {
    Some(Self {
      id: data["id"].as_i64()?,
      item: data["itemId"].as_i64()?,
      actor: data["actorName"].as_str().unwrap_or_default().to_owned(),
      text: data["text"].as_str().filter(|text| !text.trim().is_empty())?.to_owned(),
      created_at: data["createdAt"].as_i64().unwrap_or_default(),
      handoff: crate::job_handoff::is_handoff(data),
    })
  }
}

/// A note added to an item kept for the job that runs on it, where one does and the note is not the job's own.
/// The note is kept before this answers, so the pass reading the events moves its cursor past it only once it
/// stands; a note kept already is kept once. The offer to the job's working send goes on apart, so the pass never
/// waits on a send's look.
pub async fn note_added(
  db: &DatabaseConnection,
  gate: &Arc<dyn Gate>,
  vars: &BTreeMap<String, String>,
  note: Note,
) -> Result<(), String> {
  let Some(job) = running_on(db, note.item).await.map_err(|why| why.detail)? else {
    return Ok(());
  };

  if job.passes_over(&note) {
    return Ok(());
  }

  // The head the job's other words open with stands above the note too: it says which item and which step the
  // note has joined (docs/job-review.md, 「The head every word opens with」).
  let head = crate::job_review::head_of_job(vars, db, job.id, note.item).await?;
  // A note that reaches the plan asks no work of it: what it asks is named in the plan for the stages after it.
  let words = match crate::job_review::plans_now(db, job.id).await {
    true => &WORKER_WORDS.job.note_planning,
    false => &WORKER_WORDS.job.note,
  };
  let said = fill_marks(words, &[("actor", &note.actor), ("note", note.text.trim())]);
  let text = format!(
    "{head}

{said}"
  );
  let Some(word) = keep(db, job.id, &text, &note.actor, Some(note.id)).await.map_err(|why| why.detail)?
  else {
    return Ok(());
  };
  let (db, gate) = (db.clone(), gate.clone());

  println!("queue: item #{}'s note {} kept for job {}", note.item, note.id, job.id);
  tokio::spawn(async move {
    if let Err(why) = offered_now(&db, gate.as_ref(), &job, word, &text).await {
      eprintln!("job {}: the note {} was not offered to its send: {}", job.id, note.id, why.detail);
    }
  });

  Ok(())
}

/// Every running job's kept words offered again to the send it works now, so a word kept while that send could
/// not take it reaches the send rather than waiting for the next. Each job's offer goes on apart.
pub async fn offer_kept(db: &DatabaseConnection, gate: &Arc<dyn Gate>) {
  let Ok(rows) = all(
    db,
    &format!(
      r#"SELECT {COLUMNS} FROM "jobs" j WHERE j."state" IN ('starting', 'running', 'reviewing')
         AND EXISTS (SELECT 1 FROM "job_words" w WHERE w."job_id" = j."id" AND w."handed_at" IS NULL)"#
    ),
    vec![],
  )
  .await
  else {
    return;
  };

  for job in rows.iter().filter_map(|row| Job::of(row).ok()) {
    let Some(send) = send_of(db, job.id).await else { continue };
    let (db, gate) = (db.clone(), gate.clone());

    tokio::spawn(async move {
      if let Ok(offered) = offer(&db, gate.as_ref(), &job, &send).await {
        for (word, outcome) in offered {
          tell(&db, &job, &send.run, word, Some(outcome)).await;
        }
      }
    });
  }
}

/// The newest note an item's notes as a job's launch read them name: the mark a later note is handed past, 0
/// for an item read with no note, and none where the item was read without its notes or they name no ids, so
/// a later note is told apart by when it was added instead.
pub fn notes_through(item: &Value) -> Option<i64> {
  let notes = item.get("notes")?.as_array()?;

  if notes.is_empty() {
    return Some(0);
  }

  notes.iter().filter_map(|note| note.get("id").and_then(Value::as_i64)).max()
}

// One line of the job's words in its log, under the run named; a line that could not be written is said.
async fn line(db: &DatabaseConnection, job: &Job, run: &str, kind: &'static str, text: &str) {
  if text.trim().is_empty() {
    return;
  }

  let mut log = RunLog::new(Target {
    agent: job.worker.clone(),
    kind: AgentKind::Checkout,
    run: run.to_owned(),
    chat_id: job.room,
    job_id: Some(job.id),
  })
  .keeping_launch();
  let line = Line {
    kind,
    name: Some(WORD_LINE.to_owned()),
    text: text.to_owned(),
    ..Line::default()
  };

  if log.write(db, line).await.is_none() {
    eprintln!("job {}: a line of its words was not written", job.id);
  }
}
