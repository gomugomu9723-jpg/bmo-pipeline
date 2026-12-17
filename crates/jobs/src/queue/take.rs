//! The ordered take (docs/agent-control.md, 「A free seat asks for the top item of its place」): a free seat of a
//! place asks its supervisor for the top item of that place it could take, and takes it only on the answer
//! `start`. The queue's order — `priority` from lowest, then `position` from lowest, then the number — is the
//! order the seats ask in, so the top of the queue is worked first without anybody launching it by hand. One seat
//! holds one ask and one item stands one ask, so an item is asked about once however many seats could take it.
//!
//! The ask is a question of the job service, put in the seat's name and answered by the supervisor alone; it
//! never passes to a person. Its notice stands in the orderer's room, one notice while the ask is open, replaced
//! and never added to when the supervisor is told of it again. `start` is carried out here, in the three steps a
//! launch of the item has always taken: the item's lease, its checkout, its job. `wait` leaves the item where it
//! stands in the order, with its reason and what it waits for, and asks again once that has come.
//!
//! The take works as two callers of the job service, because the service reads who the caller is on one of its
//! calls alone. The ask is a question the supervisor alone answers, which the service takes from a caller it
//! marks as supervising the work (`of_supervisor`: agency's key, with the token `BMO_JOB_CHAT_TOKEN` or its file
//! behind it); under the deployment's shared token, which names no caller, the service answers it 403
//! `not-the-addressee`. Every other call goes under agency's key with that shared token behind it, which the
//! service answers alike for them: the question's withdrawal and its `unsent` close, which move its state and name
//! no addressee; the readings of items, queues, notes and work orders; the two roads that write an item's labels;
//! and the lease, whose holder it reads only for an item a caller raises from another. The answer itself is not
//! read here — it comes on the job service's event — and
//! neither the reminder nor the refusal told back is a call on the service at all: both are notices of the
//! receiver. A deployment naming no supervisors' token cannot ask at all, so the whole look says so with what to
//! set rather than putting its ask where the service will refuse it.
//!
//! A machine with no room for a launch stops the take as it stops a launch: while the room is held no seat asks,
//! and an answer `start` already given for the machine's room or a checkout still at work is kept, its lease and
//! its checkout let go, and carried out by itself once the block has passed — the supervisor is not asked twice.
//! Any other answer that cannot be carried out is refused, said once, and asked about again later.
//!
//! What may run alongside what is never settled here: the seat asks, the supervisor answers, and the judgement is
//! in the answer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use policy::fill_marks;
use policy::queue_idle::QUEUE_IDLE;
use sea_orm::{ConnectionTrait, DatabaseConnection, QueryResult};
use serde_json::{Value, json};
use store::{all, one, run};

use crate::agency;
use crate::queue::stage_waits::{self, StageWait};
use crate::watches::queue_idle::{Open, Standing, WAITING_WHY_LABEL, for_accounts, open_of, serves};
use agency_server::control::Front;
use agency_server::outbox;
use agency_server::outbox::{Keep, Notice, Receiver};
use agency_server::queue::orderer::JobService;
use agency_server::queue::settings;
use agency_server::role_agents::RoleAgent;

/// The label an item carries what a `wait` answer named it waits for, beside its `waiting-why` reason.
pub const WAITING_FOR_LABEL: &str = "waiting-for";
/// The answer that lets the seat take the item.
pub const START: &str = "start";
/// The answer that leaves the item waiting.
pub const WAIT: &str = "wait";
/// The kind prefix an ask's notice is owed under, `<seat>` after it: one notice a seat's own, which its asks take
/// sends standing in.
pub const ASK_OWED: &str = "queue-ask:";
/// The kind prefix of the notice that an answer could not be taken, `<item>@<seat>` after it: it names the item the
/// answer was for, and stands apart from the seat's own ask notice, which the next ask takes up again.
pub const ASK_REFUSED_OWED: &str = "queue-ask-refused:";
/// How long the lease a take holds its item for, in milliseconds.
const LEASE_TTL_MS: i64 = 3_600_000;

/// The item waits for the supervisor's answer.
pub const CODE_ANSWER: &str = "supervisor-answer";
/// The item waits for the thing a `wait` answer named.
pub const CODE_WAIT: &str = "seat-wait";
/// The seat's engine serves all of its runs at once already (docs/agent-control.md, 「A seat whose engine is full
/// asks for nothing」).
pub const CODE_LIMIT: &str = "server-concurrency";
/// The item's queue holds no seat that could take it, by its role or by the model it names (docs/repositories.md,
/// 「An agent an item names」).
pub const CODE_NO_SEAT: &str = "no-seat-of-place";
/// An answer `start` could not be carried out, so the launch never started; the item keeps its place in the order.
pub const CODE_LAUNCH: &str = "launch-refused";
/// The machine has no room for a launch: no seat asks, and a kept answer waits (docs/agent-control.md, 「A launch
/// waits for room」). A screen has fixed words of its own for this code.
pub const CODE_ROOM: &str = "machine-room-held";
/// The answer `start` stands kept for a checkout of the item's repository to free.
pub const CODE_CHECKOUT: &str = "checkout-held";
/// The answer `start` stands kept and is carried out on the take's own next look.
pub const CODE_KEPT: &str = "start-kept";
/// A look at the take could not work this item at all, so the queue says nothing else about it until a look can
/// (docs/agent-control.md, 「A take that cannot work an item says so」). A screen has fixed words for this code.
pub const CODE_FAILED: &str = "take-failed";
/// The settings key prefix each failed item's record is kept under, by its number: the road of the take that
/// failed it, the sentence said of it, and the moment it was kept.
pub const FAILED_PREFIX: &str = "queue_take_failed:";

/// Which road of the take failed an item — and so, which working of that same road lets the failure go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Step {
  /// The ask would not be put, or would not be told again.
  Ask,
  /// The question of an ask that no longer holds would not be taken back.
  Withdraw,
  /// An answer `start` kept for its block to pass would not go out.
  Kept,
  /// The wait a `wait` answer left on the item would not be read, or would not come off.
  Wait,
  /// An answer that came on an event would not be carried out.
  Answer,
}

/// One item the take could not work: the road that failed, what is said of it, and the moment it was kept, from
/// which an ask's being told again is read.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct Failure {
  step: Step,
  said: String,
  at: i64,
}

impl Failure {
  /// The record of a failure of `step` said as `said`, kept from this moment.
  fn of(step: Step, said: impl Into<String>) -> Self {
    Self {
      step,
      said: said.into(),
      at: agency_server::now_ms(),
    }
  }

  /// What is said of the failed item, on its row and in the owner's notice.
  pub fn said(&self) -> &str {
    &self.said
  }

  /// The record as it is kept: the shape `read` takes back, so a row never stands without the road it names.
  fn written(&self) -> Result<String, String> {
    serde_json::to_string(self).map_err(|why| why.to_string())
  }

  /// The record as the store keeps it; none where the row holds no such record, which is no failure anything can
  /// say a next step would mend, and so goes.
  fn read(held: &str) -> Option<Self> {
    serde_json::from_str(held).ok()
  }

  /// Whether what stood in the way has been worked: this road brought off for this item, or the item gone from the
  /// queue, where the take has nothing left to work on it. `ask` is the item's last ask of whatever state, `item`
  /// the item as this look read it — none where it stood in no open list — and `cleared` whether this look took
  /// its wait off. A look that never came to the item, because no seat stood free to ask with or because the item
  /// waits behind others in the order, mends nothing.
  fn mended(&self, ask: Option<&Ask>, item: Option<&Open>, cleared: bool) -> bool {
    let Some(item) = item else { return true };

    let standing = |wanted: &str| ask.is_some_and(|ask| ask.state == wanted);

    match self.step {
      // The ask is up and was told since the look that could not put it, or the item was set to wait: an item at
      // wait has no ask left to put, so its failure and the owner's notice go with the wait rather than standing
      // in place of why it waits.
      Step::Ask => {
        item.waiting_why.is_some()
          || ask.is_some_and(|ask| (ask.state == "open" || ask.state == PENDING) && ask.told_at >= self.at)
      }
      // Nothing stands to be taken back any more, or the kept answer is no longer kept.
      Step::Withdraw => !standing("open") && !standing(PENDING),
      Step::Kept => !standing(PENDING),
      // The wait it could not read or take off is off the item, whether this look took it or another hand did.
      Step::Wait => item.waiting_why.is_none() || cleared,
      // The answer is no longer lying untouched in an open ask.
      Step::Answer => !standing("open"),
    }
  }
}
/// The state an ask whose `start` answer waits for the machine's room or a free checkout stands in.
pub const PENDING: &str = "pending";
/// What the take says of a deployment that names no supervisors' token, the caller its ask needs. The whole look
/// is refused by it, so this stands on the owner's notice above the items, and names what to set (docs/agent-control.md,
/// 「A take that cannot work an item says so」).
const NO_ASKER: &str = "the take has no supervisors' token to put its ask under: name BMO_JOB_CHAT_TOKEN on the \
                       deployment, or BMO_JOB_CHAT_TOKEN_FILE holding a file that does";

/// What a `wait` answer names the item waits for. An item's `waiting-for` label keeps each one as a part of a
/// comma-separated list: `#<number>` for that item's end, `#<number>:deploy` for its going live, `@<seat>` for
/// that seat freeing, and epoch milliseconds for a moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wait {
  /// That item comes to an end: it is `done`, `dropped` or `merged`, or its job has ended.
  ItemEnd(i64),
  /// That item's commits are live.
  ItemDeploy(i64),
  /// That seat frees.
  Seat(String),
  /// That moment passes.
  At(i64),
}

impl Wait {
  /// The part of the label this wait is kept as.
  pub fn part(&self) -> String {
    match self {
      Wait::ItemEnd(id) => format!("#{id}"),
      Wait::ItemDeploy(id) => format!("#{id}:deploy"),
      Wait::Seat(seat) => format!("@{seat}"),
      Wait::At(at) => at.to_string(),
    }
  }

  /// What is said of it.
  pub fn said(&self) -> String {
    match self {
      Wait::ItemEnd(id) => format!("Job#{id} to end"),
      Wait::ItemDeploy(id) => format!("Job#{id} to go live"),
      Wait::Seat(seat) => format!("the seat @{seat} to free"),
      Wait::At(at) => format!("the moment {}", clock(*at)),
    }
  }

  /// Whether this wait names `seat` itself: a `wait` answer that named the seat a job of its own stands on holds
  /// that seat off until the job it holds ends.
  pub fn names_seat(&self, seat: &str) -> bool {
    matches!(self, Wait::Seat(named) if named == seat)
  }

  /// The form as the item's state answer carries it (docs/api.md, 「item states」): the code a consumer matches,
  /// and the value of that form under the key that holds it — an item's number, a seat's name or the moment in
  /// epoch milliseconds.
  pub fn carried(&self) -> Value {
    match self {
      Wait::ItemEnd(id) => json!({ "kind": "item-end", "item": id }),
      Wait::ItemDeploy(id) => json!({ "kind": "item-deploy", "item": id }),
      Wait::Seat(seat) => json!({ "kind": "seat", "seat": seat }),
      Wait::At(at) => json!({ "kind": "moment", "at": at }),
    }
  }
}

/// One part of a `waiting-for` label as the label holds it: the thing it names where the grammar knows the form
/// it is written in, and none where it knows none, beside the words themselves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
  pub wait: Option<Wait>,
  pub raw: String,
}

impl Part {
  /// The part as the item's state answer carries it: its form and the value of that form, or `unknown` where the
  /// grammar knows none of these, beside the words as the label holds them. Whether the thing named has come is
  /// read beside this (`parts_come`), for it needs the store and the job service.
  pub fn carried(&self) -> Value {
    let mut row = match &self.wait {
      Some(wait) => wait.carried(),
      None => json!({ "kind": "unknown" }),
    };

    row["raw"] = self.raw.clone().into();

    row
  }

  /// The item this part names, for its end or for its going live; none where it names a seat, a moment or nothing
  /// the grammar knows.
  pub fn named_item(&self) -> Option<i64> {
    match &self.wait {
      Some(Wait::ItemEnd(id)) | Some(Wait::ItemDeploy(id)) => Some(*id),
      _ => None,
    }
  }
}

/// Why an item stands at wait, in one sentence naming which of the two labels carries it: the `waiting-for` label
/// a `wait` answer left, and the `waiting-why` reason the orderer or the supervisor wrote. The ask of the item and
/// the row of the item are told the same whole reason, in the one reading (`docs/agent-control.md`, 「A seat asks
/// for an item and is answered」).
pub fn waiting_whole(why: Option<&str>, waits: &[Wait]) -> String {
  let reason = why.unwrap_or_default().trim();
  let mut said: Vec<String> = Vec::new();

  if !waits.is_empty() {
    said.push(format!(
      "its `waiting-for` label, left by a `wait` answer, waits for {}",
      waits_said(waits)
    ));
  }

  if !reason.is_empty() {
    said.push(format!("its `waiting-why` reason: {reason}"));
  }

  if said.is_empty() {
    return "nothing".to_owned();
  }

  said.join("; ")
}

/// The moment as it is said in a sentence.
fn clock(at: i64) -> String {
  chrono::DateTime::from_timestamp_millis(at)
    .map(|moment| moment.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string())
    .unwrap_or_else(|| at.to_string())
}

/// Every part of a `waiting-for` label, in the order the label holds them, each with its own words. A part
/// naming nothing the grammar knows is kept as one it does not, so the whole of what was written can be told
/// back as it stands; a label with no part at all names nothing.
pub fn parts_of(held: &str) -> Vec<Part> {
  held
    .split(',')
    .map(|part| part.trim().to_owned())
    .filter(|part| !part.is_empty())
    .map(|part| Part {
      wait: wait_in(&part),
      raw: part,
    })
    .collect()
}

/// The parts of a `waiting-for` label the grammar knows. A part naming nothing of these is left out, so a label
/// written by hand still reads as far as it goes and the take never waits on a thing it cannot tell whether has
/// come; the whole of the label, that part among them, stands in the item's state answer (`parts_of`).
pub fn waits_of(held: &str) -> Vec<Wait> {
  parts_of(held).into_iter().filter_map(|part| part.wait).collect()
}

/// The one thing a part names, or none where the grammar knows no form it is written in.
fn wait_in(part: &str) -> Option<Wait> {
  if let Some(id) = part.strip_prefix('#') {
    let (id, deploy) = match id.split_once(':') {
      Some((id, "deploy")) => (id, true),
      Some(_) => return None,
      None => (id, false),
    };

    return id
      .trim()
      .parse::<i64>()
      .ok()
      .filter(|id| *id > 0)
      .map(|id| if deploy { Wait::ItemDeploy(id) } else { Wait::ItemEnd(id) });
  }

  if let Some(seat) = part.strip_prefix('@') {
    let seat = seat.trim();

    return (!seat.is_empty()).then(|| Wait::Seat(seat.to_owned()));
  }

  part.parse::<i64>().ok().filter(|at| *at > 0).map(Wait::At)
}

/// The parts `waits` are kept as, in one label value; none where nothing is named.
pub fn kept(waits: &[Wait]) -> Option<String> {
  (!waits.is_empty()).then(|| waits.iter().map(Wait::part).collect::<Vec<_>>().join(","))
}

/// What is said of what an item waits for; nothing where it names nothing.
pub fn waits_said(waits: &[Wait]) -> String {
  waits.iter().map(Wait::said).collect::<Vec<_>>().join(", ")
}

/// The answers an ask offers: the two, and nothing beside them.
pub fn choices() -> Vec<String> {
  QUEUE_IDLE.ask_choices.to_vec()
}

/// What an ask came to.
pub mod outcome {
  pub const LAUNCHED: &str = "launched";
  pub const WAITING: &str = "waiting";
  pub const REFUSED: &str = "refused";
  pub const SEATED: &str = "seated";
}

/// One ask, as the store keeps it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ask {
  pub id: i64,
  pub item: i64,
  pub agent: String,
  pub place: String,
  pub question: i64,
  /// `open` while the supervisor holds it, `pending` while a `start` answer waits for the machine's room or a free
  /// checkout; then `launched`, `waiting`, `refused` or `withdrawn`.
  pub state: String,
  pub decision: Option<String>,
  pub why: Option<String>,
  pub asked_at: i64,
  pub told_at: i64,
  pub answered_at: Option<i64>,
  pub outcome: Option<String>,
  /// The moment the item last changed when a `start` answer was kept: the answer lapses where it moves, and the
  /// item is asked about again.
  pub item_changed: Option<i64>,
}

impl Ask {
  /// The key its notice is owed under: the ask's own, so one taken back never takes another seat's notice with it,
  /// and a seat whose asks go to two rooms keeps two rows.
  pub fn owed(&self) -> String {
    format!("{ASK_OWED}{}@{}", self.item, self.agent)
  }

  /// The kind its notice stands under in the orderer's room: the seat's own, so the asks one seat puts in turn are
  /// one notice there — an ask that comes while the notice of the seat's earlier ask has still to reach a send
  /// takes that notice's place instead of adding one (docs/agent-control.md, 「The ask is told once and replaced,
  /// never added to」).
  pub fn notice_kind(&self, room: Option<i64>) -> String {
    format!("{ASK_OWED}{}@{}", self.agent, room.unwrap_or_default())
  }
}

fn shown(row: &QueryResult) -> Result<Ask, agency_server::Refusal> {
  Ok(Ask {
    id: row.try_get::<i64>("", "id")?,
    item: row.try_get::<i64>("", "item_id")?,
    agent: row.try_get::<String>("", "agent")?,
    place: row.try_get::<String>("", "place")?,
    question: row.try_get::<i64>("", "question_id")?,
    state: row.try_get::<String>("", "state")?,
    decision: row.try_get::<Option<String>>("", "decision")?,
    why: row.try_get::<Option<String>>("", "why")?,
    asked_at: row.try_get::<i64>("", "asked_at")?,
    told_at: row.try_get::<i64>("", "told_at")?,
    answered_at: row.try_get::<Option<i64>>("", "answered_at")?,
    outcome: row.try_get::<Option<String>>("", "outcome")?,
    item_changed: row.try_get::<Option<i64>>("", "item_changed")?,
  })
}

/// Every ask standing open now.
pub async fn open(db: &impl ConnectionTrait) -> Result<Vec<Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "state" = 'open' ORDER BY "item_id", "id""#,
    vec![],
  )
  .await?;

  held.iter().map(shown).collect()
}

/// Every ask the take has work to do on: one the supervisor still holds, and one whose `start` answer stands kept
/// for the block that stopped its launch to pass.
pub async fn standing_asks(db: &impl ConnectionTrait) -> Result<Vec<Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "state" IN ('open', 'pending') ORDER BY "item_id", "id""#,
    vec![],
  )
  .await?;

  held.iter().map(shown).collect()
}

/// The asks that hold an item from being asked about again at `now`, by the item each asks about: the one a seat
/// has open, and the answer that could not be taken — which holds its item for the same span an unanswered ask is
/// told of again, so a launch that keeps failing does not put a fresh question to the supervisor every look.
pub async fn holding(
  db: &impl ConnectionTrait,
  now: i64,
) -> Result<BTreeMap<i64, Ask>, agency_server::Refusal> {
  let held = all(
    db,
    r#"SELECT DISTINCT ON ("item_id") * FROM "queue_asks" ORDER BY "item_id", "id" DESC"#,
    vec![],
  )
  .await?;
  let again = QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);

  held
    .iter()
    .filter(|row| holds_item(row, now, again))
    .map(|row| shown(row).map(|ask| (ask.item, ask)))
    .collect()
}

/// Whether the ask last written for an item holds it: it stands open, its `start` answer stands kept for its
/// block to pass, or its answer could not be taken and the moment has not passed since.
fn holds_item(row: &QueryResult, now: i64, again: i64) -> bool {
  let Ok(state) = row.try_get::<String>("", "state") else { return false };

  match state.as_str() {
    "open" | PENDING => true,
    "refused" => row
      .try_get::<Option<i64>>("", "answered_at")
      .ok()
      .flatten()
      .is_some_and(|answered| now - answered < again),
    _ => false,
  }
}

/// The ask written for `item` on `agent`'s name, put to the job service as `question`. `None` when another look wrote
/// an open ask on that item or on that seat first: the store's indexes decide which write stands.
async fn put(
  db: &impl ConnectionTrait,
  item: i64,
  agent: &str,
  place: &str,
  question: i64,
  now: i64,
) -> Result<Option<Ask>, agency_server::Refusal> {
  let row = one(
    db,
    r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "asked_at", "told_at")
       VALUES ($1, $2, $3, $4, 'open', $5, $5) ON CONFLICT DO NOTHING RETURNING *"#,
    vec![item.into(), agent.into(), place.into(), question.into(), now.into()],
  )
  .await?;

  row.as_ref().map(shown).transpose()
}

/// The ask the question belongs to, open or not.
pub async fn by_question(
  db: &impl ConnectionTrait,
  question: i64,
) -> Result<Option<Ask>, agency_server::Refusal> {
  one(db, r#"SELECT * FROM "queue_asks" WHERE "question_id" = $1"#, vec![question.into()])
    .await?
    .as_ref()
    .map(shown)
    .transpose()
}

/// The answer an open ask got, written with the choice it gave, and whether this writing took the answer: an ask
/// whose answer stands written already is left to the road that wrote it, so an answer both the take's own look and
/// the event of the reply reach is carried out once. A writing older than the span an unanswered ask is told over
/// is taken again, so an answer written by a road that ended before carrying it out is not lost.
async fn settled(
  db: &impl ConnectionTrait,
  question: i64,
  decision: &str,
  why: Option<&str>,
  now: i64,
) -> Result<bool, agency_server::Refusal> {
  let again = now - QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);
  let wrote = run(
    db,
    r#"UPDATE "queue_asks" SET "decision" = $2, "why" = $3, "answered_at" = $4
       WHERE "question_id" = $1 AND "state" = 'open'
         AND ("decision" IS NULL OR "answered_at" IS NULL OR "answered_at" < $5)"#,
    vec![question.into(), decision.into(), why.into(), now.into(), again.into()],
  )
  .await?;

  Ok(wrote > 0)
}

/// The ask taken back: its item moved, its seat went, or its notice never reached anybody. An answer already
/// given is withdrawn beside its question's being settled, so both the open ask and the kept one come off.
async fn let_go(
  db: &impl ConnectionTrait,
  ask: i64,
  why: Option<&str>,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = 'withdrawn', "outcome" = 'withdrawn',
         "why" = COALESCE($2, "why"), "answered_at" = COALESCE("answered_at", $3)
       WHERE "id" = $1 AND "state" IN ('open', 'pending')"#,
    vec![ask.into(), why.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The answer `start` kept for its block to pass: the ask stands `pending`, holds no lease and no checkout, and
/// remembers the moment the item last changed, from which its lapse is read.
async fn kept_answer(
  db: &impl ConnectionTrait,
  ask: i64,
  said: &str,
  item_changed: i64,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = 'pending', "why" = $2, "item_changed" = $3,
         "answered_at" = COALESCE("answered_at", $4)
       WHERE "id" = $1 AND "state" = 'open'"#,
    vec![ask.into(), said.into(), item_changed.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The kept answer still holds: its block has not passed, and the sentence says what stands in the way.
async fn held_on(db: &impl ConnectionTrait, ask: i64, said: &str) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "why" = $2 WHERE "id" = $1 AND "state" = 'pending'"#,
    vec![ask.into(), said.into()],
  )
  .await?;

  Ok(())
}

/// The answered ask recorded as carried out, or as answered in words that could not be taken, with the sentence
/// that says why.
async fn carried(
  db: &impl ConnectionTrait,
  ask: i64,
  into: &str,
  why: Option<&str>,
  now: i64,
) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "state" = $2, "outcome" = $2, "why" = COALESCE($3, "why"),
         "answered_at" = COALESCE("answered_at", $4)
       WHERE "id" = $1"#,
    vec![ask.into(), into.into(), why.into(), now.into()],
  )
  .await?;

  Ok(())
}

/// The moment the ask was told at last.
async fn retold(db: &impl ConnectionTrait, ask: i64, now: i64) -> Result<(), agency_server::Refusal> {
  run(
    db,
    r#"UPDATE "queue_asks" SET "told_at" = $1 WHERE "id" = $2"#,
    vec![now.into(), ask.into()],
  )
  .await?;

  Ok(())
}

/// Whether a seat may ask for work of its own: the machine has room for a launch, and the seat is switched on,
/// free here, able to be used now, of a place, not at rest, and not held back by its engine serving all of its
/// runs at once (docs/role-agents.md, 「A seat at rest」, docs/agent-control.md, 「A seat whose engine is full
/// asks for nothing」 and 「A launch waits for room」).
pub fn may_ask(standing: &Standing, agent: &RoleAgent) -> bool {
  seat_ready(standing, agent) && standing.offers(agent)
}

/// Whether the seat may ask for anything at all, apart from the account whose open item it would be offered for:
/// the machine has room for a launch, and the seat is switched on, on a road naming a provider and a model,
/// carrying no run, usable now, of a place, not at rest, not held back by its engine serving all of its runs at
/// once, and not held off (docs/agent-control.md, 「A seat asks where all of these hold」).
fn seat_ready(standing: &Standing, agent: &RoleAgent) -> bool {
  standing.machine_held.is_empty()
    && agent.enabled
    && agent.provider.is_some()
    && agent.model.is_some()
    && !standing.carrying.contains(&agent.name)
    && !standing.unusable.contains_key(&agent.name)
    && agent.place.is_some()
    && !agent.rest
    && !standing.limited.contains(&agent.name)
    && !standing.held_off.iter().any(|seat| seat == &agent.name)
}

/// What holds an item from being asked about now, where it is held at all: another seat's open ask, a `start`
/// answer kept for the machine's room or a free checkout, or the `wait` answer its orderer or the supervisor gave
/// it. One answer spares the same question from every seat.
pub fn held_by(standing: &Standing, item: &Open, ask: Option<&Ask>) -> Option<(&'static str, String)> {
  if let Some(ask) = ask {
    return match ask.state.as_str() {
      "open" => Some((
        CODE_ANSWER,
        format!("the seat {} asks for it, waiting on the supervisor's answer", ask.agent),
      )),
      PENDING => Some(kept_held(standing, item, ask)),
      "refused" => Some((
        CODE_LAUNCH,
        format!(
          "the seat {} asked for it and the answer could not be taken: {}",
          ask.agent,
          ask.why.as_deref().unwrap_or_default()
        ),
      )),
      // An ask carried out, answered `wait` or taken back holds nothing of itself.
      _ => None,
    };
  }

  let why = item.waiting_why.as_deref()?;
  let waits = item.waiting_for.clone();

  Some((
    CODE_WAIT,
    match waits.is_empty() {
      true => why.to_owned(),
      false => format!("{why}; waits for {}", waits_said(&waits)),
    },
  ))
}

/// What is said of an answer `start` that stands kept: which block holds it, with the machine's own figure where
/// it is the machine's room (docs/agent-control.md, 「A kept answer is carried out when the block has passed」).
fn kept_held(standing: &Standing, item: &Open, ask: &Ask) -> (&'static str, String) {
  let seat = format!("the seat {} holds the supervisor's answer `start`", ask.agent);

  if !standing.machine_held.is_empty() {
    return (
      CODE_ROOM,
      format!("{seat}; the machine has no room for a launch: {}", standing.machine_held.join("; ")),
    );
  }

  if !standing.free_for(item.assignee.as_deref()) {
    let repository = item.assignee.as_deref().unwrap_or("its repository");

    return (CODE_CHECKOUT, format!("{seat}; every checkout {repository} names is at work"));
  }

  (CODE_KEPT, format!("{seat}; its launch is being carried out"))
}

/// The item as it stands at the moment an ask is put for it, read again from the job service, `was` how this
/// look had it. None where it no longer stands open to be taken, has left the place this look read it in, or has
/// been set to wait since — in which case nothing is asked about it.
fn stands_to_ask(fresh: &Value, was: &Open) -> Option<Open> {
  if fresh["state"] != "open" || fresh["queueName"] != was.queue {
    return None;
  }

  let read = open_of(fresh, was.paused)?;

  read.waiting_why.is_none().then_some(read)
}

/// The item `agent` would ask about now: the top of what its place serves, in the queue's order, that it could take
/// and that nothing holds (docs/agent-control.md, 「A free seat asks for the top item of its place」).
pub fn top_item<'a>(
  standing: &Standing,
  agent: &RoleAgent,
  items: &'a [Open],
  held: &BTreeMap<i64, Ask>,
) -> Option<&'a Open> {
  let mut askable: Vec<&Open> = items
    .iter()
    .filter(|item| serves(agent, item) && standing.could_take(agent, item))
    .collect();

  askable.sort_by_key(|item| item.ordered());
  askable.into_iter().find(|item| held_by(standing, item, held.get(&item.id)).is_none())
}

/// Whether `agent` may take the stage waiting under `wait`: of its place and role, on the model the stage names
/// where it names one, a seat the wait's account may take, and standing on the node the job's checkout stands on
/// where the agent names a home (docs/agent-control.md, 「A free seat asks for the top item of its place」).
pub fn serves_stage(agent: &RoleAgent, wait: &StageWait) -> bool {
  agent.place.as_deref() == Some(wait.place.as_str())
    && agent.role == wait.role
    && wait.model.as_deref().is_none_or(|model| agent.runs(model))
    && agency_server::role_agents::Launcher {
      account: wait.account,
      run_place: None,
    }
    .may_seat(agent)
    && agent.stands_on(wait.node.as_deref())
}

/// The stage wait at its job and key changed as `change` does, where it still stands.
async fn stage_wait_set(
  db: &DatabaseConnection,
  job: i64,
  key: &str,
  change: impl FnOnce(&mut StageWait),
) -> Result<(), String> {
  let Some(mut current) = stage_waits::read(db, job, key).await? else { return Ok(()) };

  change(&mut current);
  stage_waits::write(db, &current).await
}

/// The whole of one look at the take: every ask whose item or seat moved is taken back, every open one still
/// standing is kept told, every `start` answer kept for the machine's room or a free checkout is carried out once
/// its block has passed, every wait whose named thing has come is taken off its item, and every seat that may ask
/// is given the top item of its place.
pub async fn pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  let Some(service) = JobService::of(vars) else { return Ok(()) };
  // The ask is the one call of the take the job service takes from a caller that supervises the work alone, so a
  // deployment naming no supervisors' token asks nothing: the look is refused whole, with what to set, and no ask
  // is put under a caller the service answers 403 (docs/agent-control.md, 「The ask is a question of the job
  // service, put in the seat's name」).
  let Some(asker) = JobService::of_supervisor(vars) else {
    return Err(NO_ASKER.to_owned());
  };

  let live: BTreeSet<i64> = all(
    db,
    &format!(r#"SELECT "id" FROM "jobs" WHERE "state" IN {}"#, agency_server::job_facts::LIVE),
    vec![],
  )
  .await
  .map_err(|why| why.detail)?
  .iter()
  .filter_map(|row| row.try_get::<i64>("", "id").ok())
  .collect();
  let mut waits: Vec<StageWait> = Vec::new();

  for wait in stage_waits::every(db).await? {
    if live.contains(&wait.job) {
      waits.push(wait);
    } else {
      stage_waits::forget(db, wait.job, &wait.key).await?;
    }
  }

  let asks = standing_asks(db).await.map_err(|why| why.detail)?;
  let mut held = holding(db, now).await.map_err(|why| why.detail)?;
  let items: BTreeMap<i64, &Open> = standing.open.iter().map(|item| (item.id, item)).collect();
  let seats: BTreeMap<&str, &RoleAgent> =
    standing.agents.iter().map(|agent| (agent.name.as_str(), agent)).collect();
  let asking: BTreeSet<&str> = asks.iter().map(|ask| ask.agent.as_str()).collect();
  let mut kept: Vec<Ask> = Vec::new();

  let mut failed: BTreeMap<i64, Failure> = BTreeMap::new();

  for ask in &asks {
    // An ask whose question a stage wait holds is about the stage and not about an item: its answer names the
    // stage a seat, and a wait a seat can no longer take is taken back.
    if let Some(wait) = waits.iter().find(|wait| wait.question == Some(ask.question)).cloned() {
      let seat = seats.get(ask.agent.as_str()).copied();

      if !seat.is_some_and(|seat| serves_stage(seat, &wait)) {
        let said = "the seat serves the stage's place, role or road no longer";

        match withdraw(db, vars, &service, ask, said).await {
          Ok(()) => {
            if let Err(why) =
              stage_wait_set(db, wait.job, &wait.key, |current| current.question = None).await
            {
              eprintln!("queue: the stage wait of job {} was not cleared: {why}", wait.job);
            }
          }
          Err(why) => {
            eprintln!("queue: the {} stage ask of job {} was not taken back: {why}", wait.key, wait.job);
            failed.insert(
              wait.item,
              Failure::of(Step::Withdraw, format!("its stage ask would not be taken back: {why}")),
            );
          }
        }

        continue;
      }

      if ask.state == "open" {
        match asker.settled_answer(ask.question).await {
          Ok(Some((choice, said))) => {
            if let Err(why) =
              answered(db, vars, front, &service, ask.question, &choice, said.as_deref()).await
            {
              eprintln!("queue: the answer to question #{} was not carried out: {why}", ask.question);

              if let Err(kept) = answer_failed(db, ask.question, &why).await {
                eprintln!("queue: what the answer could not do was not kept: {kept}");
              }
            }
          }
          answer => {
            if let Err(why) = answer {
              eprintln!(
                "queue: the {} stage wait of job {} was not read for its answer: {why}",
                wait.key, wait.job
              );
            }

            if now - ask.told_at >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000)
              && let Err(why) = tell_stage(db, vars, &service, ask, seat, &wait).await
            {
              eprintln!(
                "queue: the {} stage wait of job {} was not asked about again: {why}",
                wait.key, wait.job
              );
              failed.insert(
                wait.item,
                Failure::of(Step::Ask, format!("its stage ask would not be told again: {why}")),
              );
            }
          }
        }
      }

      continue;
    }

    let item = items.get(&ask.item).copied();
    let seat = seats.get(ask.agent.as_str()).copied();
    let moved = item.is_none_or(|item| item.queue != ask.place);
    let gone = seat.is_none_or(|seat| item.is_some_and(|item| !serves(seat, item)));
    // A kept answer holds only while the item stands as it did when the answer was given and the seat still
    // waits to carry it: an item changed or put on hold, or a seat resting or switched off, is asked about again.
    let lapsed = ask.state == PENDING
      && (item.is_some_and(|item| item.changed_at != ask.item_changed.unwrap_or_default())
        || seat.is_some_and(|seat| seat.rest || !seat.enabled));

    if !moved && !gone && !lapsed {
      if ask.state == PENDING {
        kept.push(ask.clone());
      } else if ask.state == "open" {
        // The take reads the answer of its own open ask, and does not wait for the event of the reply to reach the
        // queue's minute pass: an answered item is taken up, or set to wait, within one look. Where the reply's own
        // event reaches the answer first, this reading finds the ask already taken and does nothing (the event
        // watch carries it too), and where both reach it in the same moment the writing of the answer decides
        // which one carries it out (docs/agent-control.md, 「An answered ask is carried out by the shorter road」).
        match asker.settled_answer(ask.question).await {
          Ok(Some((choice, said))) => {
            if let Err(why) =
              answered(db, vars, front, &service, ask.question, &choice, said.as_deref()).await
            {
              eprintln!("queue: the answer to question #{} was not carried out: {why}", ask.question);

              if let Err(kept) = answer_failed(db, ask.question, &why).await {
                eprintln!("queue: what the answer could not do was not kept: {kept}");
              }
            }
          }
          // No answer stands on it yet: it is told again on its own span, as it was before this reading.
          answer => {
            if let Err(why) = answer {
              eprintln!("queue: item #{}'s ask was not read for its answer: {why}", ask.item);
            }

            if now - ask.told_at >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000)
              && let Err(why) = tell(db, vars, &service, ask, seat, item).await
            {
              eprintln!("queue: item #{} was not asked about again: {why}", ask.item);
              failed.insert(
                ask.item,
                Failure::of(Step::Ask, format!("its ask would not be told again: {why}")),
              );
            }
          }
        }
      }

      continue;
    }

    let said = if ask.state == PENDING {
      "the item changed, was taken or was put on hold, or the seat rests, is gone or has moved, so its kept \
       answer is asked about again"
    } else {
      "the item was taken, changed state or was put on hold, or the seat serves its place no longer"
    };

    match withdraw(db, vars, &service, ask, said).await {
      Ok(()) => {
        held.remove(&ask.item);
      }
      // This ask could not be taken back. The next look tries again, and the item says so on its row meanwhile;
      // no other item waits on it.
      Err(why) => {
        eprintln!("queue: item #{}'s ask was not taken back: {why}", ask.item);
        failed
          .insert(ask.item, Failure::of(Step::Withdraw, format!("its ask would not be taken back: {why}")));
      }
    }
  }

  for ask in &kept {
    if let Err(why) = carried_out(db, vars, front, &service, ask, standing, now).await {
      eprintln!("queue: the answer kept for item #{} did not go out: {why}", ask.item);
      failed.insert(ask.item, Failure::of(Step::Kept, format!("its kept answer would not go out: {why}")));
    }
  }

  let (ended, ends) = ends_over(db, &service, standing, now).await;

  for id in &ended {
    println!("queue: item #{id} has waited for what its answer named, and is asked about again");
  }

  failed.extend(ends);
  // Every wait this look took off its item is worked, whatever the item looked like when the look read the queue.
  let cleared: BTreeSet<i64> = ended.into_iter().collect();
  let mut waits = stage_waits::every(db).await?;

  waits.retain(|wait| live.contains(&wait.job));

  let mut open_questions: BTreeSet<i64> = standing_asks(db)
    .await
    .map_err(|why| why.detail)?
    .into_iter()
    .filter(|ask| ask.state == "open" || ask.state == PENDING)
    .map(|ask| ask.question)
    .collect();
  let promised = crate::control::work::promised_seats(front.ground()).await?;

  if Receiver::of(vars).is_some() {
    for agent in standing.agents.iter().filter(|agent| seat_ready(standing, agent)) {
      if asking.contains(agent.name.as_str()) || promised.contains(&agent.name) {
        continue;
      }

      // A stage waiting for its supervisor to give it a seat is asked about before the top item of the seat's
      // place: the work of the job already stands with its checkout and lease, so it is cleared first
      // (docs/agent-control.md, 「A free seat asks for the top item of its place」).
      let wait_at = waits.iter().position(|wait| {
        serves_stage(agent, wait)
          && wait.question.is_none_or(|question| !open_questions.contains(&question))
          && wait
            .waited_at
            .is_none_or(|waited| now - waited >= QUEUE_IDLE.ask_again_seconds.saturating_mul(1000))
      });

      if let Some(at) = wait_at {
        let wait = waits[at].clone();

        match asked_stage(db, vars, &service, &asker, agent, &wait, now).await {
          Ok(Some(ask)) => {
            waits[at].question = Some(ask.question);
            open_questions.insert(ask.question);
            failed.remove(&wait.item);
          }
          Ok(None) => {}
          Err(why) => {
            eprintln!(
              "queue: the seat {} did not ask for the {} stage of Job#{}: {why}",
              agent.name, wait.key, wait.item
            );
            failed
              .insert(wait.item, Failure::of(Step::Ask, format!("its stage ask would not be put: {why}")));
          }
        }

        continue;
      }

      // An item is asked about only by a seat the item's account offers: open items are what build that
      // account set, so no open item means no item ask of its own.
      if !may_ask(standing, agent) {
        continue;
      }

      let Some(was) = top_item(standing, agent, &standing.open, &held) else { continue };

      // The item is read again at the moment its ask is put. An answer carried out since this look read the
      // queue — by the event of its reply, or by this look's own reading of it — lands on the item in between, and
      // an ask about an item just set to wait, taken, held or ended would put the same question to the supervisor
      // twice (docs/agent-control.md, 「An ask is put on the item as it stands at that moment」).
      let stands = match service.item(was.id).await {
        Ok(Some(fresh)) => stands_to_ask(&fresh, was),
        Ok(None) => None,
        Err(why) => {
          eprintln!("queue: item #{} was not read before its ask: {why}", was.id);

          None
        }
      };

      let Some(item) = stands else {
        println!(
          "queue: item #{was_id} is asked about no more this look: it moved, was taken, or was set to wait",
          was_id = was.id
        );

        continue;
      };

      match asked(db, vars, front, &service, &asker, agent, &item, now).await {
        Ok(Some(ask)) => {
          // The ask is up: a failure of an earlier look that could not put it, and one this look's own earlier
          // seat left behind, are both worked by it.
          failed.remove(&ask.item);
          held.insert(ask.item, ask);
        }
        // The seat lost the write to another look and left; the item stays free for the next seat unless the
        // winning ask stood on it.
        Ok(None) => {}
        // One seat that could not put its ask holds nothing up: the next seat asks, and the item says on its own
        // row that the queue could not work it.
        Err(why) => {
          eprintln!("queue: the seat {} did not ask for item #{}: {why}", agent.name, item.id);
          failed.insert(item.id, Failure::of(Step::Ask, format!("its ask would not be put: {why}")));
        }
      }
    }
  }

  // What this look could not work is kept, so the minute pass reads it back onto each item's row. What stands from
  // an earlier look goes only by the road that failed having been worked since, never by a look that had no seat
  // to ask with (docs/agent-control.md, 「A take that cannot work an item says so」).
  if let Err(why) = kept_failures(db, &failed, standing, &cleared).await {
    return Err(format!("what the take could not work was not kept: {why}"));
  }

  Ok(())
}

/// The kept answers carried out by themselves: where the machine has room again and a checkout of the item's
/// repository stands free, the launch the supervisor agreed to is taken up on the seat it named, with no question
/// put again. A block still standing leaves it kept; a refusal no block explains is refused as an answer that
/// could not be taken at all (docs/agent-control.md, 「A kept answer is carried out when the block has passed」).
async fn carried_out(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  standing: &Standing,
  now: i64,
) -> Result<(), String> {
  // Its seat went between this look's reading and this answer: the next look takes the ask back with it.
  let Some(seat) = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?
  else {
    return Ok(());
  };

  let Some(item) = service.item(ask.item).await? else { return Ok(()) };

  // The item was taken, changed state or was put on hold since this look read the queue: nothing is launched on a
  // kept answer that no longer stands, and the next look takes the ask back, after which it is asked about again.
  if item["state"] != "open" || !still_serves(db, &seat, &item).await? {
    return Ok(());
  }

  // The block still stands: the answer is kept as it is, and which block it is says itself on the item's line.
  let assignee = item["assigneeName"].as_str().filter(|name| !name.is_empty());

  if !standing.machine_held.is_empty() || !standing.free_for(assignee) {
    return Ok(());
  }

  match launched(service, front, &seat, &item).await {
    Ok(()) => {
      carried(db, ask.id, outcome::LAUNCHED, None, now).await.map_err(|why| why.detail)?;
      println!(
        "queue: item #{} launched on {}: the block that held the supervisor's answer has passed",
        ask.item, seat.name
      );
    }
    Err(stop) if stop.will_pass() => {
      held_on(db, ask.id, &stop.said).await.map_err(|why| why.detail)?;
      println!("queue: item #{} is kept a while longer: {}", ask.item, stop.said);
    }
    Err(stop) => {
      refused(db, vars, service, ask, &stop.said, now).await?;
    }
  }

  Ok(())
}

/// The ask put in `agent`'s name over `item`: the job service's question the supervisor answers alone, and the
/// notice of it owed to the item's orderer. A question whose notice reached nobody is closed `unsent` and its ask
/// taken back, so no item stands asked about that nobody was told of.
///
/// The question alone goes out under `asker`, the supervisors' caller: the service takes a question the supervisor
/// answers from no other (its docs/api.md, 「The addressee」). What the ask is worded from — the item, its orderer,
/// its work order and notes — and the close of a question that was never told go under `service`, the deployment's
/// own caller, which the service answers alike on those.
#[allow(clippy::too_many_arguments)]
async fn asked(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  asker: &JobService,
  agent: &RoleAgent,
  item: &Open,
  now: i64,
) -> Result<Option<Ask>, String> {
  let orderer = service.orderer_of(&item.as_item()).await?;
  let ground = Some(front.ground().as_ref());
  let said =
    order(db, ground, agent, item, orderer.ordered_by.as_deref().unwrap_or_default(), None).await?;
  let question = asker
    .ask(&json!({
      "askerName": agent.name,
      "itemId": item.id,
      "addressee": "supervisor",
      "supervisorOnly": true,
      "toldByAsker": true,
      "text": said,
      "choices": choices(),
    }))
    .await?;
  let Some(ask) = put(db, item.id, &agent.name, &item.queue, question, now)
    .await
    .map_err(|why| why.detail)?
  else {
    service.close_unsent(question).await;
    println!(
      "queue: the seat {} leaves item #{} to the ask another look put first; its question {question} is closed unsent",
      agent.name, item.id
    );

    let standing = open(db).await.map_err(|why| why.detail)?;

    return Ok(standing.into_iter().find(|ask| ask.item == item.id));
  };

  if let Err(why) = tell(db, vars, service, &ask, Some(agent), Some(item)).await {
    service.close_unsent(question).await;
    let_go(db, ask.id, Some("the notice reached nobody"), now)
      .await
      .map_err(|why| why.detail)?;

    return Err(why);
  }

  println!("queue: the seat {} asks for item #{} (question {question})", agent.name, item.id);

  Ok(Some(ask))
}

/// The notice of an ask: one while it stands open, replaced and never added to.
async fn tell(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  agent: Option<&RoleAgent>,
  item: Option<&Open>,
) -> Result<(), String> {
  let (Some(agent), Some(item)) = (agent, item) else { return Ok(()) };
  let orderer = service.orderer_of(&item.as_item()).await?;
  let said = fill_marks(
    &QUEUE_IDLE.ask_order,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("item", &item.id.to_string()),
      ("asked", &format!("#{}", ask.question)),
    ],
  );
  let notice = Notice::instruction(
    agency_server::outbox::tagged(json!({
      "room": orderer.room,
      "said": { "order": agency_server::outbox::one_line(said) },
      "agentName": orderer.ordered_by,
      "sort": "job",
      "kind": ask.notice_kind(orderer.room),
      "summary": format!("The seat {} asks for Job#{}", agent.name, item.id),
      "run": Value::Null,
    })),
    Keep::Kept,
  )
  .keyed(ask.owed())
  .marked(ask.question.to_string());

  outbox::owe(db, vars, notice).await?;
  retold(db, ask.id, agency_server::now_ms()).await.map_err(|why| why.detail)?;

  Ok(())
}

/// The stage wait `agent` is asked to take: the job service's question the supervisor answers alone, and the
/// notice of it owed to the item's orderer (docs/job-review.md, 「Stages」). A question whose notice reached
/// nobody is closed `unsent` and its ask taken back, so no stage stands asked about that nobody was told of.
async fn asked_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  asker: &JobService,
  agent: &RoleAgent,
  wait: &StageWait,
  now: i64,
) -> Result<Option<Ask>, String> {
  let item = wait.item.to_string();
  let said = fill_marks(
    &QUEUE_IDLE.ask_stage_question,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("provider", agent.provider.as_deref().unwrap_or_default()),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("place", &wait.place),
      ("item", &item),
      ("key", &wait.key),
      ("asked", "being put now"),
    ],
  );
  let question = asker
    .ask(&json!({
      "askerName": agent.name,
      "itemId": wait.item,
      "addressee": "supervisor",
      "supervisorOnly": true,
      "toldByAsker": true,
      "text": said,
      "choices": choices(),
    }))
    .await?;
  let Some(ask) = put(db, wait.item, &agent.name, &wait.place, question, now)
    .await
    .map_err(|why| why.detail)?
  else {
    service.close_unsent(question).await;
    println!(
      "queue: the seat {} leaves the {} stage of Job#{} to the ask another look put first; its question {question} \
       is closed unsent",
      agent.name, wait.key, wait.item
    );

    return Ok(None);
  };

  if let Err(why) = tell_stage(db, vars, service, &ask, Some(agent), wait).await {
    service.close_unsent(question).await;
    let_go(db, ask.id, Some("the notice reached nobody"), now)
      .await
      .map_err(|why| why.detail)?;

    return Err(why);
  }

  stage_wait_set(db, wait.job, &wait.key, |current| current.question = Some(question)).await?;
  println!(
    "queue: the seat {} asks for the {} stage of Job#{} (question {question})",
    agent.name, wait.key, wait.item
  );

  Ok(Some(ask))
}

/// The notice of a stage ask: one while it stands open, replaced and never added to.
async fn tell_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  agent: Option<&RoleAgent>,
  wait: &StageWait,
) -> Result<(), String> {
  let Some(agent) = agent else { return Ok(()) };
  let item = service.item(wait.item).await?.unwrap_or_else(|| json!({ "id": wait.item }));
  let orderer = service.orderer_of(&item).await?;
  let said = fill_marks(
    &QUEUE_IDLE.ask_stage_order,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("key", &wait.key),
      ("item", &wait.item.to_string()),
      ("asked", &format!("#{}", ask.question)),
    ],
  );
  let notice = Notice::instruction(
    agency_server::outbox::tagged(json!({
      "room": orderer.room,
      "said": { "order": agency_server::outbox::one_line(said) },
      "agentName": orderer.ordered_by,
      "sort": "job",
      "kind": ask.notice_kind(orderer.room),
      "summary": format!("The seat {} asks for the {} stage of Job#{}", agent.name, wait.key, wait.item),
      "run": Value::Null,
    })),
    Keep::Kept,
  )
  .keyed(ask.owed())
  .marked(ask.question.to_string());

  outbox::owe(db, vars, notice).await?;
  retold(db, ask.id, agency_server::now_ms()).await.map_err(|why| why.detail)?;

  Ok(())
}

/// The question an ask is put with to the supervisor: what the seat is, what the item is, what else of its
/// repository runs, what its engine serves at once, what the item already waits for, and the answer the seat was
/// last given if that still stands for its run (docs/agent-control.md, 「What an ask carries」).
async fn order(
  db: &DatabaseConnection,
  ground: Option<&agency_server::places::Ground>,
  agent: &RoleAgent,
  item: &Open,
  ordered_by: &str,
  question: Option<i64>,
) -> Result<String, String> {
  let repository = item.assignee.clone().unwrap_or_else(|| "none named".to_owned());
  let limit = match agency_server::watches::availability::road_limit(db, agent).await {
    Ok(Some((model, most, runs))) => format!("{model}: {runs} of {most} runs at once"),
    _ => "no limit of its own".to_owned(),
  };

  Ok(fill_marks(
    &QUEUE_IDLE.ask_question,
    &[
      ("agent", &agent.name),
      ("role", &agent.role),
      ("provider", agent.provider.as_deref().unwrap_or_default()),
      ("model", agent.model.as_deref().unwrap_or_default()),
      ("place", agent.place.as_deref().unwrap_or_default()),
      ("queue", &item.queue),
      ("item", &item.id.to_string()),
      ("title", &item.title),
      ("priority", &item.priority.to_string()),
      ("position", &item.position.to_string()),
      ("orderer", ordered_by),
      ("repository", &repository),
      ("running", &running_jobs(db, &repository, item.id).await?),
      ("limit", &limit),
      ("road", &seat_road(ground, agent).await),
      ("waiting", &waiting_said(item)),
      (
        "asked",
        &question.map_or_else(|| "being put now".to_owned(), |asked| format!("#{asked}")),
      ),
      (
        "answered",
        &carried_answer(db, &agent.name).await?.map_or(String::new(), |said| format!("\n{said}")),
      ),
    ],
  ))
}

/// The road the seat's run would go out on now, as its ask says it: the first of the seat's own roads, in its order,
/// that answers, with its login, or the refusal of the first where none does (docs/agent-control.md, 「What an ask
/// carries」). Nothing where the ground is not at hand, as for an ask told again from an event.
async fn seat_road(ground: Option<&agency_server::places::Ground>, agent: &RoleAgent) -> String {
  let Some(ground) = ground else { return String::new() };
  let mut refused: Option<String> = None;

  let carrying = agency_server::supply::seat_logins(ground, agent).await;

  for entry in agent.roads() {
    match agency_server::road::for_job_on(ground, Some(&agent.role), &entry, &[], carrying).await {
      Ok(resolution) => {
        if let Some((road, _)) = resolution.going() {
          return fill_marks(&QUEUE_IDLE.ask_road_open, &[("road", &road.words())]);
        }

        refused.get_or_insert_with(|| resolution.sentence());
      }
      Err(why) => {
        refused.get_or_insert(why);
      }
    }
  }

  refused.map_or_else(String::new, |why| {
    let why = why.lines().map(str::trim).filter(|line| !line.is_empty()).collect::<Vec<_>>().join(" ");

    fill_marks(&QUEUE_IDLE.ask_road_closed, &[("why", &why)])
  })
}

/// The answer the orderer already gave this seat, which stands for its run of asks: the `wait` its last ask got,
/// where no job of the seat has gone out since that answer was given (docs/agent-control.md, 「A seat's run of asks
/// stands under the answer already given it」). None where the seat's last ask was taken back unanswered or was
/// answered `start`, where a job of the seat has gone out since, or where no ask of its own was answered yet.
async fn carried_answer(db: &DatabaseConnection, seat: &str) -> Result<Option<String>, String> {
  let Some(last) = one(
    db,
    r#"SELECT "item_id", "why", "answered_at", "outcome" FROM "queue_asks"
        WHERE "agent" = $1 AND "outcome" IS NOT NULL
        ORDER BY "id" DESC LIMIT 1"#,
    vec![seat.into()],
  )
  .await
  .map_err(|why| why.detail)?
  else {
    return Ok(None);
  };
  let got: String = last.try_get("", "outcome").unwrap_or_default();
  let answered: Option<i64> = last.try_get("", "answered_at").ok().flatten();

  if got != outcome::WAITING || answered.is_none() {
    return Ok(None);
  }

  // An answer the run has carried past its span stands no longer: the seat's next ask is a fresh question.
  if agency_server::now_ms() - answered.unwrap_or_default()
    > QUEUE_IDLE.run_answer_seconds.saturating_mul(1000)
  {
    return Ok(None);
  }

  // A job of the seat that went out after the answer — taken by hand or on a `start` — ends the run.
  if crate::job_rows::went_out_for(db, seat, answered.unwrap_or_default())
    .await
    .map_err(|why| why.detail)?
  {
    return Ok(None);
  }

  Ok(Some(fill_marks(
    &QUEUE_IDLE.ask_run_answer,
    &[
      ("item", &last.try_get::<i64>("", "item_id").unwrap_or_default().to_string()),
      ("why", &last.try_get::<String>("", "why").unwrap_or_default()),
    ],
  )))
}

fn waiting_said(item: &Open) -> String {
  waiting_whole(item.waiting_why.as_deref(), &item.waiting_for)
}

/// The jobs of `repository` that run now, the item's own left out. A job names the checkout it works in and no
/// repository, so its repository is read off the store's checkout of that name (docs/worker-slots.md, 「Names and
/// places」).
async fn running_jobs(db: &DatabaseConnection, repository: &str, item: i64) -> Result<String, String> {
  let rows = crate::job_rows::live_beside(db, item).await.map_err(|why| why.detail)?;
  let of = checkout_repositories(db).await?;
  let run_waits = agency::waits_told().await;
  let lines: Vec<String> = rows
    .iter()
    .filter_map(|row| {
      let checkout = row.try_get::<String>("", "worker_name").ok()?;

      if repository_of(&of, &checkout) != repository {
        return None;
      }

      // A seat asks for a job of its own only while the one it holds waits on something of its own. What it
      // waits on is said with it, so an ask never reads as a seat with nothing going on
      // (docs/agent-control.md, 「When an agent is idle with a job of its own resting」).
      let holding = row.try_get::<bool>("", "resting").unwrap_or(false).then(|| {
        row
          .try_get::<Option<String>>("", "run_name")
          .ok()
          .flatten()
          .as_deref()
          .and_then(|run| run_waits.holding(run))
          .unwrap_or(agency_server::run_waits::HOLDING_MARKED)
      });
      let mut marks: Vec<(&str, String)> = vec![
        ("job", row.try_get::<i64>("", "id").ok()?.to_string()),
        ("agent", row.try_get::<Option<String>>("", "item_agent").ok()?.unwrap_or_default()),
        ("state", row.try_get::<String>("", "state").ok()?),
      ];
      let wait = holding.map(crate::watches::queue_idle::resting_words);
      let line = match wait {
        Some(wait) => {
          marks.push(("wait", wait.to_owned()));

          &QUEUE_IDLE.ask_running_resting
        }
        None => &QUEUE_IDLE.ask_running_job,
      };
      let filled: Vec<(&str, &str)> = marks.iter().map(|(key, value)| (*key, value.as_str())).collect();

      Some(fill_marks(line, &filled))
    })
    .collect();

  Ok(if lines.is_empty() { "nothing".to_owned() } else { lines.join("\n") })
}

/// An ask taken back, with its question where the supervisor has not answered it yet, and its notice. The question
/// is taken back under the deployment's own caller: moving a question's state reads no addressee, so of the
/// question's roads only the ask needed the supervisors' caller (the job service's docs/api.md, 「The
/// addressee」).
async fn withdraw(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  why: &str,
) -> Result<(), String> {
  if ask.state == "open" {
    service.withdraw(ask.question).await;
  }
  outbox::let_go(db, vars, &ask.owed()).await?;
  let_go(db, ask.id, Some(why), agency_server::now_ms()).await.map_err(|why| why.detail)?;
  println!("queue: the seat {}'s ask for item #{} is taken back: {why}", ask.agent, ask.item);

  Ok(())
}

/// The answer an ask got. `start` runs the item on the seat at once; `wait` leaves it where it stands in the order,
/// with its reason and what it waits for; an answer that cannot be taken is refused with the sentence that says
/// why, and the item stays in the order to be asked about again once the span an unanswered ask is told of over has
/// passed. Called as the job service tells that its question was settled.
pub async fn answered(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  question: i64,
  choice: &str,
  said: Option<&str>,
) -> Result<bool, String> {
  let now = agency_server::now_ms();
  let Some(ask) = by_question(db, question).await.map_err(|why| why.detail)? else {
    return Ok(false);
  };

  if ask.state != "open" {
    return Ok(false);
  }

  let stage = stage_waits::every(db).await?.into_iter().find(|wait| wait.question == Some(question));

  outbox::let_go(db, vars, &ask.owed()).await?;
  // The answer is taken up by the road that writes it first: where the other road has it already, nothing of this
  // one is done, and the ask is left as that road leaves it.
  if !settled(db, question, choice, said, now).await.map_err(|why| why.detail)? {
    return Ok(false);
  }
  let seat = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?;

  if let Some(wait) = stage {
    return match choice {
      START => seated_stage(db, vars, front, service, &ask, &wait, now).await,
      WAIT => waited_stage(db, &ask, &wait, said.unwrap_or_default(), now).await,
      _ => {
        if let Err(why) = stage_wait_set(db, wait.job, &wait.key, |current| current.question = None).await {
          eprintln!("queue: the stage wait of job {} was not cleared: {why}", wait.job);
        }

        refused(db, vars, service, &ask, "the answer gives neither start nor wait", now).await
      }
    };
  }

  match choice {
    START => started(db, vars, front, service, &ask, seat.as_ref(), now).await,
    WAIT => waited(db, vars, service, &ask, seat.as_ref(), said.unwrap_or_default(), now).await,
    _ => refused(db, vars, service, &ask, "the answer gives neither start nor wait", now).await,
  }
}

/// The `start` answer of a stage's ask carried out: the stage is given the agent of the seat that asked, written on
/// the job's stage seats and through its lease as a move after the supervisor's word does (docs/job-review.md,
/// 「Stages」). Where the move is refused the wait stands for another ask and the answer is refused with the
/// sentence that says why.
async fn seated_stage(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  wait: &StageWait,
  now: i64,
) -> Result<bool, String> {
  let wanted = crate::control::job_moves::Wanted::Agent(ask.agent.clone());

  match crate::control::job_moves::seat_moved(front.ground(), wait.job, &wait.key, &wanted).await {
    Ok(_) => {
      stage_waits::forget(db, wait.job, &wait.key).await?;
      carried(db, ask.id, outcome::SEATED, None, now).await.map_err(|why| why.detail)?;
      println!(
        "queue: the {} stage of Job#{} goes to {}: the supervisor answered start",
        wait.key, wait.item, ask.agent
      );

      Ok(true)
    }
    Err(refusal) => {
      if let Err(why) = stage_wait_set(db, wait.job, &wait.key, |current| current.question = None).await {
        eprintln!("queue: the stage wait of job {} was not cleared: {why}", wait.job);
      }

      refused(db, vars, service, ask, &refusal.error, now).await
    }
  }
}

/// The `wait` answer of a stage's ask taken: the stage keeps waiting and is asked about again once
/// `ask_again_seconds` has passed. No label goes on the item, since a running job's lease holds its labels fixed.
async fn waited_stage(
  db: &DatabaseConnection,
  ask: &Ask,
  wait: &StageWait,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  let why = said.trim();

  stage_wait_set(db, wait.job, &wait.key, |current| {
    current.question = None;
    current.waited_at = Some(now);
  })
  .await?;
  carried(db, ask.id, outcome::WAITING, Some(why), now).await.map_err(|why| why.detail)?;
  println!(
    "queue: the {} stage of Job#{} waits, on the supervisor's answer: {why}",
    wait.key, wait.item
  );

  Ok(true)
}

/// The `start` answer carried out on the seat the ask named and no other.
async fn started(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<Front>,
  service: &JobService,
  ask: &Ask,
  seat: Option<&RoleAgent>,
  now: i64,
) -> Result<bool, String> {
  const UNSERVED: &str = "the seat serves the item's place no longer";

  let Some(seat) = seat else {
    return refused(db, vars, service, ask, UNSERVED, now).await;
  };

  if !seat.enabled {
    return refused(db, vars, service, ask, "the seat is switched off", now).await;
  }

  let Some(item) = service.item(ask.item).await? else {
    return refused(db, vars, service, ask, "the item is gone", now).await;
  };

  if item["state"] != "open" {
    return refused(db, vars, service, ask, "the item is no longer open to be taken", now).await;
  }

  if !still_serves(db, seat, &item).await? {
    return refused(db, vars, service, ask, UNSERVED, now).await;
  }

  match launched(service, front, seat, &item).await {
    Ok(()) => {
      carried(db, ask.id, outcome::LAUNCHED, None, now).await.map_err(|why| why.detail)?;
      println!("queue: item #{} launched on {}: the supervisor answered start", ask.item, seat.name);

      Ok(true)
    }
    // The machine's room or a checkout every member of which is at work stopped it, and nothing else: the answer
    // is kept, its lease and its checkout already let go, and carried out by itself once the block has passed.
    // The supervisor is asked once, not once for every look the machine takes (docs/agent-control.md, 「A kept
    // answer is carried out when the block has passed」).
    Err(stop) if stop.will_pass() => {
      kept_answer(db, ask.id, &stop.said, item["changedAt"].as_i64().unwrap_or_default(), now)
        .await
        .map_err(|why| why.detail)?;
      println!("queue: item #{} is kept on the supervisor's answer: {}", ask.item, stop.said);

      Ok(true)
    }
    Err(stop) => refused(db, vars, service, ask, &stop.said, now).await,
  }
}

/// Whether `seat` still stands where the queue offers it `item`, both read as they are now: what an answer `start`
/// is carried out on, since the seat or the item may have moved.
async fn still_serves(db: &DatabaseConnection, seat: &RoleAgent, item: &Value) -> Result<bool, String> {
  let read: Vec<Open> = open_of(item, false).into_iter().collect();
  let read = for_accounts(db, read).await.map_err(|why| why.detail)?;

  Ok(read.iter().any(|item| serves(seat, item)))
}

/// The `wait` answer taken: its reason and what it names go on the item, and no seat asks about it until that has
/// come. An answer naming a thing that has come already at the moment it is given, an item at its end, a seat free
/// now or a moment past, an item that is not there, or a wait naming nothing while nothing of the item's
/// repository or of its seat runs is refused with the sentence that says so, so an answer never loops. A named
/// item's own jobs are not read behind this moment: an item sent back, stopped or relaunched stands open with a
/// closed job of its own behind it, and a wait for its work has not come.
async fn waited(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  seat: Option<&RoleAgent>,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  let (why, named) = match said.split_once('\n') {
    Some((why, parts)) => (why.trim().to_owned(), waits_of(parts)),
    None => (said.trim().to_owned(), Vec::new()),
  };

  if why.is_empty() {
    return refused(db, vars, service, ask, "a wait names why the item waits", now).await;
  }

  let at_service = Named::Service(service);

  for part in &named {
    if let Wait::ItemEnd(id) | Wait::ItemDeploy(id) = part
      && service.item(*id).await?.is_none()
    {
      let said = format!("the answer named Job#{id}, which the job service does not hold");

      return refused(db, vars, service, ask, &said, now).await;
    }

    // What has come is what has come by this moment: the named item standing at its own end, a seat already
    // free, a moment already past. Its jobs are read from this moment on, as they are in the standing's look from
    // the moment the wait was given: an item whose earlier run closed and which stands open again with nothing
    // running is work still to be done, and a wait for it has not come.
    if wait_come(db, &at_service, part, now, now, Some(ask.agent.as_str())).await? {
      let said = format!("the answer named {}, which has already come", part.said());

      return refused(db, vars, service, ask, &said, now).await;
    }
  }

  let repository = service
    .item(ask.item)
    .await?
    .and_then(|item| item["assigneeName"].as_str().filter(|name| !name.is_empty()).map(str::to_owned));

  if named.is_empty()
    && !running(db, repository.as_deref(), seat.map(|seat| seat.name.as_str()), None).await?
  {
    return refused(
      db,
      vars,
      service,
      ask,
      "a wait naming nothing waits for a job of the item's repository or of its seat to end, and none runs: name \
       what it waits for, or when it is asked about again",
      now,
    )
    .await;
  }

  service
    .merge_labels(
      &[ask.item],
      &[(WAITING_WHY_LABEL, Some(why.as_str())), (WAITING_FOR_LABEL, kept(&named).as_deref())],
    )
    .await?;
  carried(db, ask.id, outcome::WAITING, Some(&why), now).await.map_err(|why| why.detail)?;
  println!("queue: item #{} waits, on the supervisor's answer: {why}", ask.item);

  Ok(true)
}

/// The answer could not be taken: the ask records the sentence, the supervisor is told it, and the item stays in
/// the order to be asked about again.
async fn refused(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  ask: &Ask,
  said: &str,
  now: i64,
) -> Result<bool, String> {
  carried(db, ask.id, outcome::REFUSED, Some(said), now).await.map_err(|why| why.detail)?;

  if let Ok(orderer) = service.orderer_of(&json!({ "id": ask.item })).await {
    let notice = Notice::instruction(
      agency_server::outbox::tagged(json!({
        "room": orderer.room,
        "said": {
          "order": agency_server::outbox::one_line(fill_marks(
            &QUEUE_IDLE.ask_refused_order,
            &[("agent", &ask.agent), ("item", &ask.item.to_string()), ("said", said)],
          )),
        },
        "agentName": orderer.ordered_by,
        "sort": "job",
        "kind": format!("{ASK_REFUSED_OWED}{}@{}", ask.item, ask.agent),
        "summary": format!("The answer for Job#{} could not be taken", ask.item),
        "run": Value::Null,
      })),
      Keep::Once,
    );

    outbox::owe(db, vars, notice).await?;
  }

  println!("queue: item #{}: the answer could not be taken: {said}", ask.item);

  Ok(true)
}

/// Where the reading of a wait finds the item one of its parts names. A whole look at the queue reads each named
/// item at the job service as it comes to it; one answer of where items stand reads every item its page names in
/// a single call and judges each part from what that call answered, so the page costs one read of a named item
/// however many of its rows wait on it (docs/api.md, 「item states」).
pub enum Named<'a> {
  /// Each named item is read at the job service itself.
  Service(&'a JobService),
  /// Every item the read needs was read at the job service together — or that read failed, which is kept apart
  /// from an answer that holds none of them: a named thing whose read failed is unknown, not gone.
  Gathered(Option<&'a BTreeMap<i64, Value>>),
}

impl Named<'_> {
  /// The item `id` as the job service answers it; none where it holds no such item. An error is a read that could
  /// not be made.
  async fn item(&self, id: i64) -> Result<Option<Value>, String> {
    match self {
      Named::Service(service) => service.item(id).await,
      Named::Gathered(Some(items)) => Ok(items.get(&id).cloned()),
      Named::Gathered(None) => Err("the items the waits named were not read".to_owned()),
    }
  }
}

/// Whether each part of one item's `waiting-for` label has come, in the order the label holds them, for the
/// answer of where the item stands. Each part is judged by this take's own rule and no other: `since` is the
/// moment the item last changed, which is when its wait was given, and the seat whose own ask wrote the labels is
/// read as `named_over` reads it, so a consumer rewrites nothing of that rule. A part the read could not tell
/// comes back none and the rest of the answer stands; a part the grammar does not know names no thing that could
/// come, and a part naming a seat is left untold where that seat's own ask could not be read.
pub async fn parts_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  item: i64,
  parts: &[Part],
  since: i64,
  now: i64,
) -> Vec<Option<bool>> {
  if parts.is_empty() {
    return Vec::new();
  }

  let asked = asked_seat(db, item).await;
  let mut comes = Vec::with_capacity(parts.len());

  for part in parts {
    comes.push(part_come(db, named, part, since, now, &asked).await);
  }

  comes
}

/// Whether one part has come, given the seat whose own ask carried the wait as this item's read of it came back.
async fn part_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  part: &Part,
  since: i64,
  now: i64,
  asked: &Result<Option<String>, String>,
) -> Option<bool> {
  let wait = part.wait.as_ref()?;

  match (wait, asked) {
    // Whether this is the seat the wait was asked by is what tells its own rule from the plain one, so a part
    // naming a seat is left untold where that seat could not be read.
    (Wait::Seat(_), Err(_)) => None,
    (wait, Ok(asked)) => wait_come(db, named, wait, since, now, asked.as_deref()).await.ok(),
    (wait, Err(_)) => wait_come(db, named, wait, since, now, None).await.ok(),
  }
}

/// Whether one named thing has come — or can never come any more, which ends the wait the same way, so no item
/// waits for a thing that will not happen. `asked` names the seat whose own ask carries the wait, where one does:
/// a seat asking with its own name asks to finish the job it holds first, so for it the wait has come only when no
/// job of its own stands any more — a seat that is free to take a job today and one at work on a resting job both
/// read as free to a plain seat-freeness check, which would refuse the answer as it is given and let it go at the
/// next look (docs/agent-control.md, 「A seat a wait names itself asks for nothing」). A wait naming another seat
/// keeps the plain reading: it waits for that seat to free, and any seat may take the item once it has. `named`
/// is where a part naming an item reads it, and a read that could not be made is not the named thing gone.
async fn wait_come(
  db: &DatabaseConnection,
  named: &Named<'_>,
  part: &Wait,
  since: i64,
  now: i64,
  asked: Option<&str>,
) -> Result<bool, String> {
  match part {
    Wait::At(at) => Ok(*at <= now),
    Wait::Seat(seat) if asked.is_some_and(|asker| asker == seat.as_str()) => {
      Ok(!seat_job_standing(db, seat).await?)
    }
    Wait::Seat(seat) => {
      let Some(held) = agency_server::role_agents::named(db, seat).await.map_err(|why| why.detail)? else {
        return Ok(true);
      };

      Ok(
        !held.enabled
          || agency_server::agent_capacity::carried(db, Some(seat))
            .await
            .map(|carries| carries.takes_more(seat))
            .unwrap_or(true),
      )
    }
    Wait::ItemEnd(id) => Ok(match named.item(*id).await?.as_ref() {
      None => true,
      Some(item) if ended(item) => true,
      Some(_) => job_ended(db, *id, since).await?,
    }),
    Wait::ItemDeploy(id) => {
      let Some(item) = named.item(*id).await? else { return Ok(true) };

      // Done, its close went live (or it had nothing to put live). Dropped, it can never go live: the wait ends
      // the same way. Merged and still waiting for its batch deployment, it has not gone live yet, and an open
      // item whose close waits for the batch has not either. Any other state, it has not come to its close at all.
      Ok(
        matches!(item["state"].as_str(), Some("done") | Some("dropped"))
          || (item["state"] == "merged" && !awaiting_deploy(&item)),
      )
    }
  }
}

/// Whether a job of `seat` stands: one of its rows is `starting`, `running` or `reviewing`, read by the seat name
/// the job carries, which is not the checkout the job runs in.
async fn seat_job_standing(db: &DatabaseConnection, seat: &str) -> Result<bool, String> {
  crate::job_rows::agent_at_work(db, seat).await.map_err(|why| why.detail)
}

/// The seat whose ask carried out with a `wait` stands behind `item`'s waits now: the agent of the last such ask,
/// which is what wrote its two labels. None where no ask of the item was answered with a wait — a wait written by
/// hand reads as one naming only things outside the seat.
async fn asked_seat(db: &DatabaseConnection, item: i64) -> Result<Option<String>, String> {
  Ok(
    one(
      db,
      r#"SELECT "agent" FROM "queue_asks"
         WHERE "item_id" = $1 AND "outcome" = 'waiting' ORDER BY "id" DESC LIMIT 1"#,
      vec![item.into()],
    )
    .await
    .map_err(|why| why.detail)?
    .and_then(|row| row.try_get::<String>("", "agent").ok()),
  )
}

/// Whether the item stands at an end: `done`, `dropped` or `merged`.
fn ended(item: &Value) -> bool {
  matches!(item["state"].as_str(), Some("done") | Some("dropped") | Some("merged"))
}

/// Whether the item's work is over the other way its `end` comes: a job of it ended at or after `since`, and no
/// job of it stands open. `since` is the moment its wait was given where the standing asks whether the wait has
/// filled, and the moment the answer is taken where the answer asks whether what it named has come already. A job
/// that ended before that moment is no end of work nobody had yet asked anybody to wait for, and a job still open
/// is no end at all however many of its item's earlier runs closed: a job handed to another session or relaunched
/// goes on working, and a wait for the item's work waits with it.
async fn job_ended(db: &DatabaseConnection, item: i64, since: i64) -> Result<bool, String> {
  crate::job_rows::item_jobs_ended(db, item, since).await.map_err(|why| why.detail)
}

/// Whether a merged item's commit still waits for its repository's batch deployment.
fn awaiting_deploy(item: &Value) -> bool {
  crate::watches::queue_idle::merged_awaiting_deploy(item)
}

/// The waits that have come to an end, their two labels taken off their items: an item every named thing has come
/// for, or one whose wait named nothing and has seen a job of its repository or of the seat its `agent` label
/// names end since the item last changed. A `waiting-why` written by hand with nothing named reads the same way.
/// One item the service would not answer for is left standing with the sentence of why under its number and the
/// rest go on: a queue that cannot work one item still works every other, and the failed one says so on its own
/// row (docs/agent-control.md, 「A take that cannot work an item says so」).
async fn ends_over(
  db: &DatabaseConnection,
  service: &JobService,
  standing: &Standing,
  now: i64,
) -> (Vec<i64>, BTreeMap<i64, Failure>) {
  let mut over = Vec::new();
  let mut failed = BTreeMap::new();

  for item in standing.open.iter().filter(|item| item.waiting_why.is_some()) {
    let comes = match item.waiting_for.is_empty() {
      true => running(db, item.assignee.as_deref(), item.agent.as_deref(), Some(item.changed_at))
        .await
        .map_err(|why| format!("its wait could not be read: {why}")),
      false => named_over(db, service, item, now)
        .await
        .map_err(|why| format!("its wait could not be read: {why}")),
    };

    match comes {
      Ok(false) => {}
      Ok(true) => {
        let cleared = service
          .merge_labels(&[item.id], &[(WAITING_WHY_LABEL, None), (WAITING_FOR_LABEL, None)])
          .await;

        match cleared {
          Ok(()) => over.push(item.id),
          Err(why) => {
            failed.insert(
              item.id,
              Failure::of(Step::Wait, format!("its wait would not come off the item: {why}")),
            );
          }
        }
      }
      Err(why) => {
        failed.insert(item.id, Failure::of(Step::Wait, why));
      }
    }
  }

  (over, failed)
}

/// Whether every thing one item's answer named has come. Its wait was given when its `waiting-why` label went onto
/// it, which was the item's last change then, so that is the moment its own jobs are read from.
async fn named_over(
  db: &DatabaseConnection,
  service: &JobService,
  item: &Open,
  now: i64,
) -> Result<bool, String> {
  let asked = asked_seat(db, item.id).await?;
  let at_service = Named::Service(service);

  for part in &item.waiting_for {
    if !wait_come(db, &at_service, part, item.changed_at, now, asked.as_deref()).await? {
      return Ok(false);
    }
  }

  Ok(true)
}

/// Which items the take could not work, by their numbers, and what is said of each: the minute pass reads this for
/// the standing, so a failure stands on the item's row until the road that failed is worked.
pub async fn failures(db: &DatabaseConnection) -> Result<BTreeMap<i64, String>, String> {
  let mut held = BTreeMap::new();

  for (number, kept) in kept_failures_of(db).await? {
    held.insert(number, kept.said);
  }

  Ok(held)
}

/// Every failed item as its record stands kept: each row that reads as one, keyed by the item it was written for.
async fn kept_failures_of(db: &DatabaseConnection) -> Result<BTreeMap<i64, Failure>, String> {
  let mut held = BTreeMap::new();

  for number in settings::numbered(db, FAILED_PREFIX).await.map_err(|why| why.detail)? {
    let key = format!("{FAILED_PREFIX}{number}");
    let Some(record) = settings::get(db, &key).await.map_err(|why| why.detail)? else {
      continue;
    };
    let Some(kept) = Failure::read(&record) else { continue };

    held.insert(number, kept);
  }

  Ok(held)
}

/// The failures of this look kept: each new one written, and each standing from an earlier look let go only by the
/// road that failed having been worked for that item since, or by the item gone from the queue. A look that never
/// came to the item — no seat stood free to ask with, the item waiting behind others in the order — leaves the
/// failure standing, so the owner is told once and not again every time a seat comes and goes (docs/agent-control.md,
/// 「A take that cannot work an item says so」).
async fn kept_failures(
  db: &DatabaseConnection,
  failed: &BTreeMap<i64, Failure>,
  standing: &Standing,
  cleared: &BTreeSet<i64>,
) -> Result<(), String> {
  let items: BTreeMap<i64, &Open> = standing.open.iter().map(|item| (item.id, item)).collect();

  for number in settings::numbered(db, FAILED_PREFIX).await.map_err(|why| why.detail)? {
    let key = format!("{FAILED_PREFIX}{number}");
    let Some(record) = settings::get(db, &key).await.map_err(|why| why.detail)? else {
      continue;
    };

    let mend = match Failure::read(&record) {
      // A row naming no road of the take is no failure anything can say has been worked, and goes.
      None => true,
      // A failure this look met again is rewritten below, from this look's moment.
      Some(_) if failed.contains_key(&number) => false,
      Some(kept) => kept.mended(
        last_ask(db, number).await?.as_ref(),
        items.get(&number).copied(),
        cleared.contains(&number),
      ),
    };

    if mend {
      settings::forget(db, &key).await.map_err(|why| why.detail)?;
    }
  }

  for (number, failure) in failed {
    settings::set(db, &format!("{FAILED_PREFIX}{number}"), &failure.written()?)
      .await
      .map_err(|why| why.detail)?;
  }

  Ok(())
}

/// Whether `item`'s last ask stands, of whatever state: what a failed road is read against to say whether it has
/// since been worked.
async fn last_ask(db: &DatabaseConnection, item: i64) -> Result<Option<Ask>, String> {
  one(
    db,
    r#"SELECT * FROM "queue_asks" WHERE "item_id" = $1 ORDER BY "id" DESC LIMIT 1"#,
    vec![item.into()],
  )
  .await
  .map_err(|why| why.detail)?
  .as_ref()
  .map(shown)
  .transpose()
  .map_err(|why| why.detail)
}

/// The answer that could not be carried out kept as its item's failure, so the item says so on its row and the
/// next look takes it up again. An answer comes on an event, outside any look's own set of items, so it is added
/// to what stands rather than written over it (docs/agent-control.md, 「A take that cannot work an item says so」).
pub async fn answer_failed(db: &DatabaseConnection, question: i64, why: &str) -> Result<(), String> {
  let Some(ask) = by_question(db, question).await.map_err(|fault| fault.detail)? else {
    return Ok(());
  };

  let kept = Failure::of(Step::Answer, format!("its answer would not be carried out: {why}"));

  settings::set(db, &format!("{FAILED_PREFIX}{}", ask.item), &kept.written()?)
    .await
    .map_err(|fault| fault.detail)
}

/// Whether a job of the item's repository, or of `seat`, runs now — or, where `since` names a moment, ended at or
/// after it: the whole of what a wait that names nothing waits for.
async fn running(
  db: &DatabaseConnection,
  repository: Option<&str>,
  seat: Option<&str>,
  since: Option<i64>,
) -> Result<bool, String> {
  // Where a moment is named the question is what has ended since it; where none is, what runs now.
  let rows = crate::job_rows::of_agent(db, since, seat).await.map_err(|why| why.detail)?;

  let Some(repository) = repository else { return Ok(!rows.is_empty()) };
  let of = checkout_repositories(db).await?;

  Ok(rows.iter().any(|row| {
    repository_of(&of, &row.try_get::<String>("", "worker_name").unwrap_or_default()) == repository
  }))
}

/// Each checkout the store holds and the repository its work is in.
async fn checkout_repositories(db: &DatabaseConnection) -> Result<BTreeMap<String, String>, String> {
  Ok(
    agency_server::queue::workers::workers(db)
      .await
      .map_err(|why| why.detail)?
      .iter()
      .map(|checkout| (checkout.name.clone(), checkout.repository().to_owned()))
      .collect(),
  )
}

/// The repository a job's checkout belongs to: the store's answer where it holds the checkout, and the name
/// itself besides, which is a base's own repository (docs/worker-slots.md, 「The base checkout and the support
/// checkouts」).
fn repository_of<'a>(of: &'a BTreeMap<String, String>, checkout: &'a str) -> &'a str {
  of.get(checkout).map_or(checkout, String::as_str)
}

/// The lease, the checkout and the job of `item`, on `seat` alone, in the order a launch handed over by hand takes
/// them, with the item read from the job service itself (docs/agent-control.md, 「The answer `start` is carried
/// out by the agency」).
async fn launched(
  service: &JobService,
  front: &Arc<Front>,
  seat: &RoleAgent,
  item: &Value,
) -> Result<(), Stop> {
  let id = item["id"].as_i64().ok_or_else(|| Stop::from("the item carries no number".to_owned()))?;
  // The seat the answer named holds all three of what the launch takes, so its repository is read against the
  // seat's own side and the run goes out on that seat and no other.
  let holder = seat.name.clone();
  let mut asked = json!({
    "queueName": item["queueName"].as_str().unwrap_or_default(),
    "itemId": id,
    "holderName": holder,
    "ttlMs": LEASE_TTL_MS,
  });

  // An item with an assignee is taken only by a lease naming that assignee (the job service's docs/api.md,
  // 「Leases」).
  if let Some(assignee) = item["assigneeName"].as_str().filter(|name| !name.is_empty()) {
    asked["assigneeName"] = json!(assignee);
  }

  let lease = service
    .lease(&asked, &format!("Job#{id}"))
    .await
    .map_err(Stop::from)?
    .ok_or_else(|| Stop::from(format!("Job#{id} was taken by another hand first")))?;
  let lease_id = lease["id"]
    .as_i64()
    .ok_or_else(|| Stop::from("the lease came back with no number".to_owned()))?;

  if let Err(why) = taken_up(front, seat, item, lease_id, &holder).await {
    // The item is held no longer, whatever stopped the launch: an answer that was not carried out never leaves a
    // lease behind, and a kept answer waits with nothing held.
    service.give_back(lease_id).await;

    return Err(why);
  }

  Ok(())
}

/// A launch that did not start: the sentence that says what stopped it, and the code the boundary answered by
/// where it carries one.
pub struct Stop {
  pub said: String,
  pub code: Option<String>,
}

impl Stop {
  /// A route of this server's own boundary refused the launch: its sentence, with the code it answered by, so the
  /// supervisor and the screen are told which rule stopped it.
  fn of(item: i64, seat: &RoleAgent, why: agency_server::control::Refused) -> Self {
    let code = why.code.clone();

    Self {
      said: match code.as_deref() {
        Some(code) => format!("Job#{item} was not launched on {}: {code}: {}", seat.name, why.error),
        None => format!("Job#{item} was not launched on {}: {}", seat.name, why.error),
      },
      code,
    }
  }

  /// Whether the answer is kept for this: the machine's room, or every checkout of the item's repository standing
  /// at work. Both pass by themselves, and neither is the supervisor's to answer twice.
  pub fn will_pass(&self) -> bool {
    matches!(self.code.as_deref(), Some(CODE_ROOM) | Some(CODE_CHECKOUT))
  }
}

impl From<String> for Stop {
  fn from(said: String) -> Self {
    Self { said, code: None }
  }
}

/// The checkout and the run of an item whose lease the take holds. Where either is refused — the machine's room
/// held (`machine-room-held`), the repository's base or a slot gone (`checkout-held`), a road or a login missing,
/// or an answer that was not read at all — the checkout is lent no longer before the sentence is given back, so a
/// launch that never started leaves neither a lease nor a slot behind.
async fn taken_up(
  front: &Arc<Front>,
  seat: &RoleAgent,
  item: &Value,
  lease_id: i64,
  holder: &str,
) -> Result<(), Stop> {
  let id = item["id"].as_i64().ok_or_else(|| Stop::from("the item carries no number".to_owned()))?;
  let held = job_item(item, &seat.name);
  let assignment = match front
    .posted(
      "/assignments",
      &json!({ "itemId": id, "holderName": holder, "roleName": seat.role, "item": held }),
    )
    .await
  {
    Ok(assignment) => assignment,
    Err(why) => return Err(Stop::of(id, seat, why)),
  };
  let assignment_id = assignment["id"]
    .as_i64()
    .ok_or_else(|| Stop::from("the assignment came back with no number".to_owned()))?;

  match front
    .posted(
      "/jobs",
      &json!({
        "assignmentId": assignment_id,
        "itemId": id,
        "leaseId": lease_id,
        "holderName": holder,
        "item": held,
      }),
    )
    .await
  {
    Ok(_) => Ok(()),
    Err(why) => {
      released(front, assignment_id).await;

      Err(Stop::of(id, seat, why))
    }
  }
}

/// The checkout a launch took up is lent no longer, so its slot and its path stand free for the next launch. Where
/// even that is refused, the fact is said on its own: the lease beneath it is still given back.
async fn released(front: &Arc<Front>, assignment: i64) {
  if let Err(why) = front
    .patched(&format!("/assignments/{assignment}"), &json!({ "state": "released" }))
    .await
  {
    eprintln!(
      "queue: the assignment {assignment} of a launch that never started was not released: {}",
      why.error
    );
  }
}

/// The item as a launch hands it over: its title, what its work is to reach, its labels with its `agent` label set to the seat the answer named so the run goes out on that one alone,
/// its scope and its repository — read from the job service itself, so a job the queue took starts on the same
/// thing a job handed over by hand starts on. Of what the item says of itself only the goal goes: the words it was
/// asked in, what stands around its work, its notes and the rewrites a further instruction left behind reach no
/// work (docs/api.md, 「assignments and jobs」).
pub fn job_item(item: &Value, seat: &str) -> Value {
  let mut labels: BTreeMap<String, String> = item["labels"]
    .as_object()
    .into_iter()
    .flat_map(|held| held.iter())
    .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_owned())))
    .collect();

  labels.insert("agent".to_owned(), seat.to_owned());
  labels.remove("model");

  json!({
    "title": item["title"].as_str().unwrap_or_default(),
    "goal": agency_server::item_words::goal(item),
    "labels": labels,
    "scope": item["scope"],
    "assigneeName": item["assigneeName"],
  })
}

/// The ask the supervisor has let stand is put to the same supervisor again, in the one notice the room already
/// holds: the question's due time is the job service's clock, and the notice is replaced on the take's own span,
/// so a supervisor inside one long send is told once and not every minute. True where the question was an ask, so
/// the caller owes no notice of its own (docs/agent-control.md, 「The ask is put again」).
pub async fn retold_now(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  service: &JobService,
  question: i64,
) -> Result<bool, String> {
  let Some(ask) = by_question(db, question).await.map_err(|why| why.detail)? else {
    return Ok(false);
  };

  if ask.state != "open" {
    return Ok(true);
  }

  if agency_server::now_ms() - ask.told_at < QUEUE_IDLE.ask_again_seconds.saturating_mul(1000) {
    return Ok(true);
  }

  let seat = agency_server::role_agents::named(db, &ask.agent).await.map_err(|why| why.detail)?;
  let item = service
    .item(ask.item)
    .await?
    .as_ref()
    .and_then(|item| crate::watches::queue_idle::open_of(item, false));

  tell(db, vars, service, &ask, seat.as_ref(), item.as_ref()).await?;

  Ok(true)
}

/// One look at the take on its own clock: the queue read afresh and every seat given its turn at asking. Answers
/// and the queue's own changes move the take at once, through the job service's events; this is what catches what
/// none of them reached, a seat that freed when its last job ended above all. Whether it ran is noted for the
/// standing, so a look that has stood stopped is told and never only a line in the log.
pub async fn look(front: &Arc<Front>) -> Result<(), String> {
  let outcome = looked(front).await;

  front.take_stall().noted(&outcome, agency_server::now_ms());

  outcome
}

/// The look itself: the queue read whole and the take run over it. Anything it cannot read or write is the whole
/// look's failure, since nothing of it went out from a reading that never came.
async fn looked(front: &Arc<Front>) -> Result<(), String> {
  let ground = front.ground();
  let vars = ground.vars();
  let Some(service) = JobService::of(vars) else { return Ok(()) };

  let open = crate::watches::queue_idle::open_items(&service).await?;
  let mut standing = crate::watches::queue_idle::held(&ground.db, ground.peers.node.as_ref(), open)
    .await
    .map_err(|why| why.detail)?;
  let reading = agency_server::watches::availability::read(
    &ground.db,
    &ground.roots.data,
    &standing.agents,
    &standing.carrying,
  )
  .await;
  let now = agency_server::now_ms();

  standing.unusable = reading.unusable.clone();
  standing.limited = reading.limited.clone();
  standing.asks = holding(&ground.db, now).await.map_err(|why| why.detail)?;

  pass(&ground.db, vars, front, &standing, now).await
}
