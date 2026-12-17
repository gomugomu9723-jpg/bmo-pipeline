//! The ordered take (docs/agent-control.md, 「A free seat asks for the top item of its place」): a free seat of a
//! place asks its supervisor for the top item of that place it could take, in the queue's own order, in one notice
//! that stands while the ask is open and is taken back when the item moves; no seat asks while the machine holds
//! launches, and an answer `start` already given for the machine's room or a checkout still at work is kept and
//! carried out by itself once the block has passed; the answer `start` reads the item itself and takes its lease,
//! its checkout and its run, and a launch that never started leaves neither a lease nor a hold behind; the answer
//! `wait` leaves the item where it stands in the order, with its reason and what it waits for, and it is asked
//! about again once that has come.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use agency_jobs::queue::take;
use agency_jobs::queue::take::{Ask, START, WAIT};
use agency_jobs::watches::queue_idle::{Open, Standing, WAITING_WHY_LABEL};
use agency_server::queue::GLOBAL_PLACE;
use agency_server::queue::orderer::JobService;
use agency_server::role_agents::RoleAgent;
use agency_server::watches::machine::{LaunchHeld, tell_launch_held};
use agency_server::{now_ms, outbox};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use bmo_job_client::{ItemChange, ItemsRelabel};
use sea_orm::DatabaseConnection;
use serde_json::{Value, json};

use crate::support::rows::{repository, supports};
use crate::support::scratch::Scratch;

// ── a seat, an item and a standing, as one look at the queue holds them ─────────────────────────────────────

// The account every item and seat of these tests is for: an item's launch takes that account's seats alone.
const ACCOUNT: i64 = 7;

// One agent of the coder role on a road of Claude Code's, switched on, of `place`, not resting, the account's.
fn seat(name: &str, place: Option<&str>) -> RoleAgent {
  RoleAgent {
    account: None,
    name: name.to_owned(),
    label: None,
    role: "coder".to_owned(),
    owner_account: Some(ACCOUNT),
    owner_unit: None,
    home_node: None,
    provider: Some("claude-code".to_owned()),
    model: Some("claude-opus-5".to_owned()),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
    enabled: true,
    keeps_cache: false,
    place: place.map(str::to_owned),
    rest: false,
    project_use: true,
    declared: false,
    editable: true,
    fixed: Vec::new(),
    locked: false,
    withdrawn: false,
    mcp_off: Vec::new(),
    declared_from: None,
    declared_by: None,
    copied_from: None,
    sessions: Default::default(),
    fold_ratio: None,
    prompt: None,
    bundles: None,
    skills: None,
    added_at: 0,
    follows_asker: None,
    fallbacks: Vec::new(),
  }
}

fn item(id: i64, queue: &str) -> Open {
  Open {
    id,
    title: format!("item {id}"),
    assignee: Some("w1".to_owned()),
    role: Some("coder".to_owned()),
    queue: queue.to_owned(),
    account: Some(ACCOUNT),
    ..Open::default()
  }
}

fn standing(open: Vec<Open>, agents: Vec<RoleAgent>) -> Standing {
  Standing {
    accounts: [ACCOUNT].into(),
    open,
    agents,
    free: ["w1"].map(str::to_owned).to_vec(),
    known: ["w1"].map(str::to_owned).to_vec(),
    roles: vec!["coder".to_owned()],
    host: Some("w1".to_owned()),
    ..Standing::default()
  }
}

fn ask_of(number: i64, agent: &str, state: &str) -> Ask {
  Ask {
    id: number,
    item: number,
    agent: agent.to_owned(),
    place: GLOBAL_PLACE.to_owned(),
    question: number * 10,
    state: state.to_owned(),
    why: (state == "refused").then(|| "the machine's room holds the launch".to_owned()),
    ..Ask::default()
  }
}

// The top item the seat's place serves, in the queue's order, over what nothing holds.
#[test]
fn a_free_seat_asks_for_the_top_item_of_its_place_in_the_queue_s_order() {
  let coder = seat("coder-a", Some(GLOBAL_PLACE));
  let mut lowest = item(21, GLOBAL_PLACE);
  lowest.priority = -9;
  let mut second = item(23, GLOBAL_PLACE);
  second.priority = -5;
  second.position = 1;
  let mut other_role = item(24, GLOBAL_PLACE);
  other_role.role = Some("reviewer".to_owned());
  let mut in_project = item(25, "project-3");
  in_project.priority = -99;

  let project = seat("coder-p", Some("project-3"));
  let read = standing(
    vec![lowest, item(22, GLOBAL_PLACE), second, other_role, in_project],
    vec![coder.clone(), project.clone()],
  );
  let none: BTreeMap<i64, Ask> = BTreeMap::new();

  assert_eq!(
    take::top_item(&read, &coder, &read.open, &none).map(|found| found.id),
    Some(21),
    "the lowest priority first, a negative one before the rest, then the earliest place, then the lowest \
     number, over what nothing holds"
  );

  // The item at the top stands asked about by another seat already: one answer spares the same question every
  // seat, so the seat goes down the order instead.
  let mut asked = BTreeMap::new();
  asked.insert(21, ask_of(21, "coder-b", "open"));
  assert_eq!(
    take::top_item(&read, &coder, &read.open, &asked).map(|found| found.id),
    Some(23),
    "past the item another seat is asking about, and past the one of another role it could never take"
  );

  // A project's seat sees only its project's items, however low a global one's priority stands; a seat of no
  // place sees none of either, and takes only the runs that name it.
  assert_eq!(
    take::top_item(&read, &project, &read.open, &none).map(|found| (found.id, found.queue.clone())),
    Some((25, "project-3".to_owned()))
  );
  assert_eq!(take::top_item(&read, &seat("coder-h", None), &read.open, &none), None);

  // An item whose `wait` answer has not come is held from every seat, and what it waits for is said with it.
  let mut waiting = item(27, GLOBAL_PLACE);
  waiting.priority = -99;
  waiting.waiting_why = Some("its repository is mid-release".to_owned());
  waiting.waiting_for = vec![take::Wait::ItemEnd(9)];
  let waited = standing(vec![waiting.clone()], vec![coder.clone()]);

  assert_eq!(take::top_item(&waited, &coder, &waited.open, &none).map(|found| found.id), None);
  let (code, said) = take::held_by(&waited, &waiting, None).expect("the wait holds it");
  assert_eq!(code, take::CODE_WAIT);
  assert!(
    said.contains("its repository is mid-release") && said.contains("Job#9 to end"),
    "{said}"
  );
}

// A global seat takes no project's item, whether or not the project holds a seat of its own
// (docs/role-agents.md, 「The place a seat belongs to」).
#[test]
fn a_global_seat_never_asks_for_a_project_s_item() {
  let coder = seat("coder-a", Some(GLOBAL_PLACE));
  let mut in_project = item(25, "project-3");
  in_project.priority = -9;
  let none: BTreeMap<i64, Ask> = BTreeMap::new();
  let read = standing(vec![item(21, GLOBAL_PLACE), in_project], vec![coder.clone()]);

  assert_eq!(take::top_item(&read, &coder, &read.open, &none).map(|found| found.id), Some(21));

  // A label naming the global seat does not lift it into the project.
  let named = Open {
    agent: Some("coder-a".to_owned()),
    ..item(26, "project-3")
  };
  let read = standing(vec![named], vec![coder.clone()]);
  assert_eq!(take::top_item(&read, &coder, &read.open, &none).map(|found| found.id), None);
}

// Only a seat that is switched on, free here, of a place, not resting, and whose engine has room asks for work of
// its own (docs/role-agents.md, 「A seat at rest」, 「The place a seat belongs to」).
#[test]
fn a_resting_seat_a_seat_of_no_place_and_a_seat_whose_engine_is_full_ask_nothing() {
  let here = seat("coder-a", Some(GLOBAL_PLACE));
  let read = standing(vec![], vec![]);
  assert!(take::may_ask(&read, &here), "a free seat of a place asks");
  assert!(
    take::may_ask(&read, &seat("coder-p", Some("project-3"))),
    "as does a project's own seat"
  );

  let mut resting = here.clone();
  resting.rest = true;
  assert!(
    !take::may_ask(&read, &resting),
    "a seat at rest asks for nothing, and is still handed a run named for it"
  );

  let mut off = here.clone();
  off.enabled = false;
  assert!(!take::may_ask(&read, &off), "a switched-off seat asks for nothing");

  assert!(
    !take::may_ask(&read, &seat("coder-h", None)),
    "a seat of no place takes only the runs that name it"
  );

  let mut full = standing(vec![], vec![]);
  full.limited = [here.name.clone()].into_iter().collect();
  assert!(
    !take::may_ask(&full, &here),
    "a seat whose engine serves all of its runs at once asks for nothing"
  );

  let mut carrying = standing(vec![], vec![]);
  carrying.carrying = [here.name.clone()].into_iter().collect();
  assert!(!take::may_ask(&carrying, &here), "a seat carrying a run is not free to ask");

  // The same room a launch is refused by stops the asking, so a supervisor is not asked to spend an answer the
  // machine cannot take (docs/agent-control.md, 「A launch waits for room」).
  let mut roomless = standing(vec![], vec![]);
  roomless.machine_held = vec!["jobs in progress 8 >= 8".to_owned()];
  assert!(
    !take::may_ask(&roomless, &here),
    "a seat asks for nothing while the machine holds launches, with its figure said on the item"
  );
}

// What an item held by a kept answer says: the machine's own figure while its room is short, the checkout that
// has not freed yet once it has, and never a sentence that asks the supervisor again.
#[test]
fn a_kept_answer_says_which_block_holds_it() {
  let held_start = ask_of(31, "coder-a", take::PENDING);
  let mut item = item(31, GLOBAL_PLACE);
  let mut read = standing(vec![item.clone()], vec![]);

  read.machine_held = vec!["available memory 1.5GB < 4GB".to_owned()];
  let (code, said) = take::held_by(&read, &item, Some(&held_start)).expect("the kept answer holds it");
  assert_eq!(code, take::CODE_ROOM);
  assert!(said.contains("available memory 1.5GB < 4GB") && !said.contains("asked"), "{said}");

  read.machine_held = vec![];
  read.free = vec![];
  let (code, said) = take::held_by(&read, &item, Some(&held_start)).expect("still held");
  assert_eq!(code, take::CODE_CHECKOUT, "{said}");
  assert!(said.contains("w1"), "the repository it waits for a checkout of: {said}");

  read.free = ["w1".to_owned()].to_vec();
  let (code, _) = take::held_by(&read, &item, Some(&held_start)).expect("still held");
  assert_eq!(code, take::CODE_KEPT);

  item.waiting_why = None;
  assert!(take::held_by(&read, &item, None).is_none(), "an item nothing holds is asked about");
}

// What a `wait` answer names is kept as parts and read back as the same things: an item's end, an item going live,
// a seat freeing and a moment.
#[test]
fn a_wait_keeps_every_thing_it_names_and_reads_it_back() {
  let named = vec![
    take::Wait::ItemEnd(9),
    take::Wait::ItemDeploy(10),
    take::Wait::Seat("coder-a".to_owned()),
    take::Wait::At(1_700_000_000_000),
  ];
  let kept = take::kept(&named).expect("something is named");

  assert_eq!(kept, "#9,#10:deploy,@coder-a,1700000000000");
  assert_eq!(take::waits_of(&kept), named, "kept and read back are the same waits");
  assert_eq!(take::kept(&take::waits_of(" #9 , #10:deploy ,")), Some("#9,#10:deploy".to_owned()));
  assert_eq!(
    take::waits_of(" #0, @, #7:never, x, 1700000000000:x "),
    Vec::new(),
    "a part that names no thing is no wait"
  );
  assert_eq!(take::waits_of("a reason written by hand, naming nothing"), Vec::new());
  assert_eq!(take::kept(&[]), None, "a wait naming nothing is kept as no label at all");
  assert!(
    take::waits_said(&named[..2]).contains("Job#9 to end")
      && take::waits_said(&named[..2]).contains("Job#10 to go live"),
    "{}",
    take::waits_said(&named[..2])
  );
}

// The same label read whole, for the answer of where an item stands: every part stands in its own place in the
// order it was written, each with the form its words are written in, the value of that form and the words
// themselves. A part naming nothing the grammar knows is kept as one it does not rather than dropped, so the
// answer can say that of it — while the take still reads only the parts it can tell whether have come.
#[test]
fn every_part_of_a_waiting_for_label_is_read_with_its_own_words() {
  let held = " #9, @coder-a, seven-ish, #10:deploy , 1700000000000 ";

  assert_eq!(
    take::parts_of(held).iter().map(|part| part.carried()).collect::<Vec<Value>>(),
    vec![
      json!({ "kind": "item-end", "item": 9, "raw": "#9" }),
      json!({ "kind": "seat", "seat": "coder-a", "raw": "@coder-a" }),
      json!({ "kind": "unknown", "raw": "seven-ish" }),
      json!({ "kind": "item-deploy", "item": 10, "raw": "#10:deploy" }),
      json!({ "kind": "moment", "at": 1_700_000_000_000_u64, "raw": "1700000000000" }),
    ],
    "the parts keep the order and the words of the label, and no value stands under another form's key"
  );
  assert_eq!(
    take::waits_of(held),
    vec![
      take::Wait::ItemEnd(9),
      take::Wait::Seat("coder-a".to_owned()),
      take::Wait::ItemDeploy(10),
      take::Wait::At(1_700_000_000_000),
    ],
    "the take reads the parts it knows straight through the one it does not"
  );
  assert_eq!(
    take::parts_of(" #7:never, a reason written by hand ")
      .iter()
      .map(|p| p.raw.as_str())
      .collect::<Vec<_>>(),
    ["#7:never", "a reason written by hand"],
    "a part written by hand names no thing the grammar knows, and both of them stand in the answer"
  );
  assert_eq!(take::parts_of(" , "), Vec::new(), "a label holding no part names nothing");
  assert_eq!(take::parts_of(""), Vec::new());
}

// What each part of one item's wait has come to, told for the answer of where the item stands. Every part is
// judged by the take's own rule and no other: a named item that is gone has come, one still standing open with no
// job of its own ended since the wait was given has not, a seat the wait was not asked by reads as plain
// freeness, a seat that asked by its own name waits for the job it holds, and a form the grammar does not know
// names no thing that could come. A part whose read failed is left untold while every other part stands.
#[tokio::test]
async fn every_part_of_a_wait_is_told_by_the_take_s_own_rule() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let now = now_ms();

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[]).await;
  // A seat that asked by its own name stands behind item 1's waits, and the job it holds has yet to end its
  // review: for that wait the seat has not freed, though a plain look sees a seat carrying no run at work.
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "outcome",
                                   "asked_at", "told_at")
         VALUES (1, 'coder-a', 'todo', 5, 'waiting', 'waiting', 0, 0)"#,
      vec![],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "state", "started_at", "prompt", "notes_through", "review_parked")
         VALUES (7, 41, 9, 'harness', 10, 'w1', 'coder-a', 'run-7', 'reviewing', 0, 'work', 0, true)"#,
      vec![],
    )
    .await;

  let held: BTreeMap<i64, Value> = [
    (7, json!({ "id": 7, "state": "open" })),
    (
      8,
      json!({ "id": 8, "state": "merged", "closeRecord": [
        { "repository": "w1", "phase": "waiting-batch", "commit": "c8" }
      ] }),
    ),
    (9, json!({ "id": 9, "state": "dropped" })),
  ]
  .into_iter()
  .collect();
  let parts = take::parts_of(&format!("#6, #7, #8:deploy, #9:deploy, @coder-a, seven-ish, {now}"));

  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 1, &parts, 0, now).await,
    vec![Some(true), Some(false), Some(false), Some(true), Some(false), None, Some(true),],
    "item #6 is gone, #7 stands open, #8 has not gone live, #9 can never go live, the seat that asked by its own \
     name still holds its job, the part written by hand names nothing, and the moment has passed"
  );

  // The same parts read for another item, which no seat asked about with its own name: the plain freeness of the
  // seat decides its part, and the seat carries no run at work.
  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 2, &parts, 0, now).await,
    vec![Some(true), Some(false), Some(false), Some(true), Some(true), None, Some(true),],
    "the seat's own rule belongs to the wait asked by that seat alone"
  );

  // The named items were never read: a thing unknown is not a thing gone, so the parts naming items are left
  // untold and every other part is still judged on its own.
  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(None), 1, &parts, 0, now).await,
    vec![None, None, None, None, Some(false), None, Some(true),],
    "a read that failed says nothing of what it could not read, and holds nothing else back"
  );

  // A moment still to come has not come, and a seat the wait did not name reads by its own standing: an item the
  // job service does not hold is gone, however long ago the wait was given.
  let later = take::parts_of(&format!("#7, {}, @nobody", now + 600_000));

  assert_eq!(
    take::parts_come(db, &take::Named::Gathered(Some(&held)), 1, &later, 0, now).await,
    vec![Some(false), Some(false), Some(true)],
    "a seat that is nowhere to be read has freed, and a moment ahead has not passed"
  );
}

// An open ask holds its item for every seat; an answer that could not be carried out holds it too, with the
// sentence that says why, so a launch that keeps failing does not put a fresh question every look.
#[test]
fn one_open_ask_holds_its_item_and_a_refused_answer_holds_it_with_its_sentence() {
  let waiting = item(30, GLOBAL_PLACE);
  let read = standing(vec![waiting.clone()], vec![]);

  let (code, said) =
    take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "open"))).expect("the ask holds it");
  assert_eq!(code, take::CODE_ANSWER);
  assert!(said.contains("coder-a") && said.contains("supervisor's answer"), "{said}");

  let (code, said) =
    take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "refused"))).expect("the answer holds it");
  assert_eq!(code, take::CODE_LAUNCH);
  assert!(said.contains("could not be taken") && said.contains("machine's room"), "{said}");

  assert_eq!(take::held_by(&read, &waiting, Some(&ask_of(30, "coder-a", "launched"))), None);
  assert_eq!(take::held_by(&read, &waiting, None), None, "an item nothing holds is asked about");
}

// ── the stand-in: the job service and the receiver in one ───────────────────────────────────────────────────

/// The token the deployment names the job service with: it names no caller, so the service answers a question the
/// supervisor alone asks with 403.
const DEPLOYMENT_TOKEN: &str = "job-token";
/// The supervisors' own token, the caller the service's settings mark as supervising the work.
const SUPERVISORS_TOKEN: &str = "supervisors-token";

/// One call the stand-in heard: the `METHOD /path` it came on, the body it carried and the bearer token it was
/// made under, which is who the service would read as its caller.
struct Call {
  line: String,
  body: Value,
  bearer: Option<String>,
}

/// The settling reply of each question, by its number: the choice it was answered with, and the reason or moment
/// the answer named.
type Answers = Arc<Mutex<BTreeMap<i64, (String, Option<String>)>>>;

#[derive(Clone, Default)]
struct Peers {
  calls: Arc<Mutex<Vec<Call>>>,
  items: Arc<Mutex<BTreeMap<i64, Value>>>,
  notes: Arc<Mutex<BTreeMap<i64, Vec<Value>>>>,
  orders: Arc<Mutex<BTreeMap<i64, Value>>>,
  questions: Arc<Mutex<i64>>,
  /// The settling reply each question was given, by its number.
  answers: Answers,
  /// Whether the queue's reads are refused outright, as a job service mid-restart or one with its store gone
  /// answers them.
  refused: Arc<Mutex<bool>>,
  /// The items the service will not take an ask about, as one that no longer holds the item answers.
  refused_asks: Arc<Mutex<BTreeSet<i64>>>,
  /// Where the first two questions meet before either is answered, so two looks that ask at once both hold their
  /// question when the store is written.
  asks_meet: Option<Arc<tokio::sync::Barrier>>,
}

impl Peers {
  fn set(&self, number: i64, item: Value) {
    self.items.lock().unwrap().insert(number, item);
  }

  /// The service answering every queue read with 500 while `on` holds, and answering again once it does not.
  fn refuse_reads(&self, on: bool) {
    *self.refused.lock().unwrap() = on;
  }

  /// Whether a read of this stand-in is refused now.
  fn reading_refused(&self) -> bool {
    *self.refused.lock().unwrap()
  }

  /// The service refusing an ask about each of `items`, and taking every other ask: as one that no longer holds
  /// the item the question names answers it.
  fn refuse_ask_for(&self, items: &[i64]) {
    *self.refused_asks.lock().unwrap() = items.iter().copied().collect();
  }

  /// The settling reply a question was given, as the service would answer its replies.
  fn answer(&self, question: i64, choice: &str, text: Option<&str>) {
    self
      .answers
      .lock()
      .unwrap()
      .insert(question, (choice.to_owned(), text.map(str::to_owned)));
  }

  /// Whether every settling reply stands written for its question, as a read of them answers.
  fn replies(&self, question: i64) -> Value {
    let held = self
      .answers
      .lock()
      .unwrap()
      .get(&question)
      .map(|(choice, text)| {
        json!({ "id": question, "questionId": question, "choice": choice,
                                     "text": text, "settles": true, "source": "person" })
      })
      .into_iter()
      .collect::<Vec<_>>();

    json!({ "items": held, "more": false })
  }

  fn put(&self, id: i64, notes: &[Value], order: Value) {
    self.notes.lock().unwrap().insert(id, notes.to_vec());
    self.orders.lock().unwrap().insert(id, order);
  }

  fn saw(&self, called: &str) -> bool {
    !self.bodies(called).is_empty()
  }

  /// Every call whose `METHOD /path` begins as `called` says.
  fn bodies(&self, called: &str) -> Vec<Value> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.body.clone())
      .collect()
  }

  /// The `METHOD /path` line of every call that begins as `called` says, in the order they came.
  fn lines(&self, called: &str) -> Vec<String> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.line.clone())
      .collect()
  }

  /// The token every call whose `METHOD /path` begins as `called` says was made under, in the order they came:
  /// which caller the service would have read for each of them.
  fn bearers(&self, called: &str) -> Vec<Option<String>> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| call.line.starts_with(called))
      .map(|call| call.bearer.clone())
      .collect()
  }

  /// Whether a label merge was asked of the service for `id` at all: the list route's call, whose body names the
  /// items it changes under `ids`.
  fn merged(&self, id: i64) -> Option<Value> {
    self
      .bodies("PATCH /items")
      .into_iter()
      .rev()
      .find(|body| body["ids"].as_array().is_some_and(|ids| ids.iter().any(|one| one.as_i64() == Some(id))))
  }

  /// The labels of one item as the stand-in holds them now, after every change it was given.
  fn labels(&self, id: i64) -> Value {
    self.items.lock().unwrap().get(&id).map_or(Value::Null, |item| item["labels"].clone())
  }

  /// The instructions handed to the receiver whose kind begins as `key` says.
  fn told(&self, key: &str) -> Vec<Value> {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| {
        call.line == "POST /instructions"
          && call.body["kind"].as_str().is_some_and(|kind| kind.starts_with(key))
      })
      .map(|call| call.body.clone())
      .collect()
  }

  /// The calls whose summary says `said`.
  fn summaries(&self, said: &str) -> usize {
    self
      .calls
      .lock()
      .unwrap()
      .iter()
      .filter(|call| {
        call.line == "POST /instructions"
          && call.body["summary"].as_str().is_some_and(|line| line.contains(said))
      })
      .count()
  }
}

// One item as the service answers it. Its own `Item` type reads every field of a member whole, so the stand-in
// fills what a test's fixture leaves out instead of answering with a body the service would never send.
fn member(id: i64, stored: &Value) -> Value {
  let text = |key: &str, falls: &str| stored[key].as_str().unwrap_or(falls).to_owned();
  // Every item names the account it is for, as a supervisor files it, unless the fixture names its own.
  let mut labels = stored["labels"].as_object().cloned().unwrap_or_default();

  labels.entry("account").or_insert_with(|| json!(ACCOUNT.to_string()));

  let labels = Value::Object(labels);

  json!({
    "id": id,
    "title": text("title", "work"),
    "brief": text("brief", ""),
    "background": stored.get("background").cloned().unwrap_or(Value::Null),
    "goal": text("goal", ""),
    "conversation": stored.get("conversation").cloned().unwrap_or_else(|| json!([])),
    "state": text("state", "open"),
    "queueName": text("queueName", "todo"),
    "position": stored["position"].as_i64().unwrap_or_default(),
    "priority": stored["priority"].as_i64().unwrap_or_default(),
    "labels": labels,
    "approvals": [],
    "createdAt": stored["createdAt"].as_i64().unwrap_or_default(),
    "changedAt": stored["changedAt"].as_i64().unwrap_or_default(),
  })
}

// The number a path names under its prefix: `/items/12`, `/items/12/notes`, `/leases/77`.
fn numbered(path: &str, prefix: &str) -> Option<i64> {
  path.strip_prefix(prefix)?.split('/').next()?.parse().ok()
}

async fn served(State(peers): State<Peers>, request: Request) -> Response {
  let method = request.method().clone();
  let path = request.uri().path().to_owned();
  let bearer = request
    .headers()
    .get(axum::http::header::AUTHORIZATION)
    .and_then(|held| held.to_str().ok())
    .and_then(|held| held.strip_prefix("Bearer "))
    .map(str::to_owned);
  let read = axum::body::to_bytes(request.into_body(), 4_194_304).await.unwrap_or_default();
  let body: Value = serde_json::from_slice(&read).unwrap_or(Value::Null);

  peers.calls.lock().unwrap().push(Call {
    line: format!("{method} {path}"),
    body: if body.is_null() { json!({}) } else { body.clone() },
    bearer: bearer.clone(),
  });

  // A service that answers none of its reads, as one mid-restart or one whose store is gone does: the queue
  // cannot be read at all, so no look of the take runs. What is told to the receiver still goes.
  if method == axum::http::Method::GET && peers.reading_refused() {
    return (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(json!({ "code": "internal" }))).into_response();
  }

  match (method, path.as_str()) {
    (axum::http::Method::POST, "/questions") => {
      // The service's own rule, held here so a question put under the wrong caller cannot pass a test: a question
      // the supervisor alone answers is taken from a caller the settings mark as supervising the work alone and
      // answered 403 `not-the-addressee` from any other, and a question any caller asks for a person is opened for
      // the supervisor instead (bmo-job's docs/api.md, 「The addressee」). Guessing none of it, this reads only
      // what the service reads.
      if body["supervisorOnly"].as_bool().unwrap_or(false) && bearer.as_deref() != Some(SUPERVISORS_TOKEN) {
        return (
          StatusCode::FORBIDDEN,
          axum::Json(json!({
            "code": "not-the-addressee",
            "error": "Only a caller that supervises the work asks a question the supervisor alone answers."
          })),
        )
          .into_response();
      }

      // An item the service holds no longer: the ask about it is refused, as `unknown-item`.
      if peers
        .refused_asks
        .lock()
        .unwrap()
        .contains(&body["itemId"].as_i64().unwrap_or_default())
      {
        let id = body["itemId"].as_i64().unwrap_or_default();

        return (
          StatusCode::UNPROCESSABLE_ENTITY,
          axum::Json(json!({ "code": "unknown-item", "error": format!("There is no item {id}.") })),
        )
          .into_response();
      }

      // The first two questions wait for each other, bounded, so the looks that put them are both past their
      // reads when either writes its ask.
      if let Some(meet) = peers.asks_meet.clone()
        && peers.bodies("POST /questions").len() <= 2
      {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), meet.wait()).await;
      }

      let mut next = peers.questions.lock().unwrap();
      *next += 1;

      (StatusCode::CREATED, axum::Json(json!({ "id": *next }))).into_response()
    }
    (axum::http::Method::POST, "/leases") => {
      (StatusCode::CREATED, axum::Json(json!({ "id": 77 }))).into_response()
    }
    (axum::http::Method::POST, "/instructions") => axum::Json(json!({ "id": 1 })).into_response(),
    (axum::http::Method::GET, _) if path.ends_with("/replies") => {
      let question = path["/questions/".len()..path.len() - "/replies".len()].parse().unwrap_or_default();

      axum::Json(peers.replies(question)).into_response()
    }
    // The queue list the minute pass reads: the global queue open and holding nothing.
    (axum::http::Method::GET, "/queues") => axum::Json(json!({
      "items": [{ "name": "todo", "state": "open", "holds": [] }],
      "more": false,
    }))
    .into_response(),
    // The open items as the minute pass reads them: every member it holds that stands open, whole.
    (axum::http::Method::GET, "/items") => {
      let mut open = peers
        .items
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, one)| one["state"] == "open")
        .map(|(_, one)| one.clone())
        .collect::<Vec<_>>();

      open.sort_by_key(|one| one["id"].as_i64().unwrap_or_default());

      axum::Json(json!({ "items": open, "more": false })).into_response()
    }
    (axum::http::Method::GET, _) if path.ends_with("/notes") => {
      let held = numbered(&path, "/items/")
        .and_then(|id| peers.notes.lock().unwrap().get(&id).cloned())
        .unwrap_or_default();

      axum::Json(json!({ "items": held })).into_response()
    }
    (axum::http::Method::GET, _) if path.ends_with("/work-order/tasks") => {
      let held = path
        .strip_prefix("/items/")
        .and_then(|rest| rest.strip_suffix("/work-order/tasks"))
        .and_then(|id| id.parse::<i64>().ok())
        .and_then(|id| peers.orders.lock().unwrap().get(&id).cloned());

      // Every step of a plan held for a launch stands waiting: no work of the job the launch would start has
      // reached any of them (bmo-job's docs/api.md, 「Work orders and tasks」).
      match held {
        Some(order) => axum::Json(json!({
          "items": order["steps"].as_array().cloned().unwrap_or_default().iter().enumerate().map(|(at, step)| json!({
            "stage": at + 1,
            "title": step.as_str().or_else(|| step["text"].as_str()).unwrap_or_default(),
            "state": "waiting",
            "examined": true,
          })).collect::<Vec<_>>(),
        }))
        .into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    (axum::http::Method::GET, _) if path.ends_with("/work-order") => {
      let held = path
        .strip_prefix("/items/")
        .and_then(|rest| rest.strip_suffix("/work-order"))
        .and_then(|id| id.parse::<i64>().ok())
        .and_then(|id| peers.orders.lock().unwrap().get(&id).cloned());

      match held {
        Some(order) => axum::Json(order).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    (axum::http::Method::GET, _) if path.starts_with("/items/") => {
      let held = numbered(&path, "/items/").and_then(|id| peers.items.lock().unwrap().get(&id).cloned());

      match held {
        Some(item) => axum::Json(item).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    // The service's own rules, held to by reading the body as the service reads it: as its own type. `PATCH
    // /items` takes `ItemsRelabel`, where a label given null comes off and every other label stands, and answers
    // 200 with each item it would not change under `refused`. `PATCH /items/{itemId}` takes `ItemChange`, whose
    // `labels` are the whole set of them with text values only, so a merge sent there is no change the route reads
    // and is answered 400, and one whose values are text replaces every label the body does not name
    // (bmo-job's docs/api.md, 「items」). Neither rule is written out here, so a body shaped for the other road
    // cannot be waved through by a stand-in that guessed the rule.
    (axum::http::Method::PATCH, "/items") => {
      let asked = match serde_json::from_value::<ItemsRelabel>(body.clone()) {
        Ok(asked) if !asked.ids.is_empty() && !asked.labels.is_empty() => asked,
        _ => {
          return (StatusCode::BAD_REQUEST, axum::Json(json!({ "code": "bad-request" }))).into_response();
        }
      };
      let mut changed = Vec::new();
      let mut refused = Vec::new();

      for id in asked.ids {
        let mut held = peers.items.lock().unwrap();

        match held.get_mut(&id) {
          None => refused.push(json!({ "itemId": id, "code": "not-found", "error": "no such item" })),
          Some(one) => {
            let mut labels = one["labels"].as_object().cloned().unwrap_or_default();

            for (key, value) in &asked.labels {
              match value {
                None => labels.remove(key),
                Some(text) => labels.insert(key.clone(), json!(text)),
              };
            }

            one["labels"] = Value::Object(labels);
            changed.push(member(id, one));
          }
        }
      }

      axum::Json(json!({ "changed": changed, "refused": refused })).into_response()
    }
    (axum::http::Method::PATCH, _) if path.starts_with("/items/") => {
      let Some(id) = numbered(&path, "/items/") else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response();
      };

      let Ok(change) = serde_json::from_value::<ItemChange>(body.clone()) else {
        return (
          StatusCode::BAD_REQUEST,
          axum::Json(json!({ "code": "bad-request", "error": "the item route takes no such change" })),
        )
          .into_response();
      };

      if let Some(given) = change.labels {
        let mut held = peers.items.lock().unwrap();
        let one = held.entry(id).or_insert_with(|| json!({ "id": id }));

        // Replaced whole: every label the body does not name is gone.
        one["labels"] = serde_json::to_value(given).unwrap_or_default();
      }

      axum::Json(json!({ "id": id })).into_response()
    }
    (axum::http::Method::DELETE, _) if path.starts_with("/leases/") => {
      axum::Json(json!({})).into_response()
    }
    _ => axum::Json(json!({ "id": 1 })).into_response(),
  }
}

async fn stand(peers: &Peers) -> BTreeMap<String, String> {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().fallback(served).with_state(peers.clone());

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  [
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_TOKEN".to_owned(), DEPLOYMENT_TOKEN.to_owned()),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), SUPERVISORS_TOKEN.to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]
  .into()
}

// One ask standing open for `number` on `agent`, as the take would have written it.
async fn stand_an_ask(scratch: &Scratch, number: i64, agent: &str, question: i64) -> Ask {
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "asked_at", "told_at")
         VALUES ($1, $2, 'todo', $3, 'open', 0, 0)"#,
      vec![number.into(), agent.into(), question.into()],
    )
    .await;

  take::by_question(scratch.db(), question).await.expect("read").expect("the ask")
}

// A seat of the global place on a road, or with none where `road` is false.
async fn seat_row(scratch: &Scratch, name: &str, road: bool) {
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "place", "rest", "owner_account")
         VALUES ($1, 'coder', $2, $3, 1, 'todo', 0, $4)"#,
      vec![
        name.into(),
        road.then_some("claude-code").into(),
        road.then_some("claude-opus-5").into(),
        ACCOUNT.into(),
      ],
    )
    .await;
}

async fn counted(db: &DatabaseConnection, statement: &str) -> i64 {
  store::one(db, statement, vec![])
    .await
    .expect("read")
    .and_then(|row| row.try_get::<i64>("", "count").ok())
    .unwrap_or_default()
}

// One minute pass over the stand-in, on a front of the caller's own so its look's stall is read back from where
// that pass left it: no gate, and no node service to read the machine by.
async fn minute_pass(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  front: &Arc<agency_server::control::Front>,
) -> Result<(), String> {
  agency_jobs::watches::queue_idle::pass(
    db,
    vars,
    &crate::support::gates::none(),
    std::path::Path::new("/nonexistent"),
    &agency_server::peers::node::NoNodeService,
    front,
  )
  .await
}

// Two looks that ask for one item at once put one ask: the store's write decides, and the look that lost closes its
// own question unsent and keeps no failure (docs/agent-control.md, 「A free seat asks for the top item of its
// place」).
#[tokio::test]
async fn two_looks_that_ask_for_one_item_at_once_put_one_ask_and_the_other_steps_back() {
  let peers = Peers {
    asks_meet: Some(Arc::new(tokio::sync::Barrier::new(2))),
    ..Peers::default()
  };
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  for name in ["coder-a", "coder-b", "coder-c", "coder-d"] {
    seat_row(&scratch, name, true).await;
  }
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let room = Open {
    room: Some(5),
    ..item(40, GLOBAL_PLACE)
  };
  let first = standing(
    vec![room.clone()],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-c", Some(GLOBAL_PLACE))],
  );
  let second = standing(
    vec![room],
    vec![seat("coder-b", Some(GLOBAL_PLACE)), seat("coder-d", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let now = now_ms();
  let (one, other) =
    tokio::join!(take::pass(db, &vars, &own, &first, now), take::pass(db, &vars, &own, &second, now));

  one.expect("the first look ran");
  other.expect("the second look ran");

  assert_eq!(
    peers.bodies("POST /questions").len(),
    2,
    "each look asked once, and no third question followed"
  );

  let standing = take::open(db).await.expect("the asks");

  assert_eq!(standing.len(), 1, "one ask stands");
  assert_eq!(standing[0].item, 40);
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "queue_asks""#).await,
    1,
    "no second row was written"
  );

  let kept = standing[0].question;
  let lost = 3 - kept;

  assert_eq!(
    peers.lines("PATCH /questions/"),
    vec![format!("PATCH /questions/{lost}")],
    "only the question that lost is closed"
  );
  assert_eq!(peers.bodies("PATCH /questions/")[0]["state"].as_str(), Some("unsent"));
  assert_eq!(peers.told("queue-ask:").len(), 1, "one notice, for the ask that stands");
  assert!(
    take::failures(db).await.expect("read").is_empty(),
    "the look that lost keeps no failure"
  );
}

// One seat two looks ask for at once holds one ask, and the item the look that lost asked about goes to its next seat.
#[tokio::test]
async fn one_seat_asked_by_two_looks_at_once_holds_one_ask_and_the_item_it_lost_goes_to_the_next_seat() {
  let peers = Peers {
    asks_meet: Some(Arc::new(tokio::sync::Barrier::new(2))),
    ..Peers::default()
  };
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  for name in ["coder-a", "coder-b", "coder-c"] {
    seat_row(&scratch, name, true).await;
  }
  for number in [40, 41] {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let room = |number: i64| Open {
    room: Some(5),
    ..item(number, GLOBAL_PLACE)
  };
  let first = standing(
    vec![room(40)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-c", Some(GLOBAL_PLACE))],
  );
  let second = standing(
    vec![room(41)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-b", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let now = now_ms();
  let (one, other) =
    tokio::join!(take::pass(db, &vars, &own, &first, now), take::pass(db, &vars, &own, &second, now));

  one.expect("the first look ran");
  other.expect("the second look ran");

  assert_eq!(peers.bodies("POST /questions").len(), 3, "two meeting asks, and the next seat's");

  let standing = take::open(db).await.expect("the asks");

  assert_eq!(standing.iter().map(|ask| ask.item).collect::<BTreeSet<_>>(), BTreeSet::from([40, 41]));
  assert_eq!(
    standing.iter().filter(|ask| ask.agent == "coder-a").count(),
    1,
    "the seat holds one ask"
  );

  let lost = (1..=3)
    .filter(|number| standing.iter().all(|ask| ask.question != *number))
    .collect::<Vec<_>>();

  assert_eq!(lost.len(), 1, "one question is held by no ask: {lost:?}");
  assert_eq!(peers.lines("PATCH /questions/"), vec![format!("PATCH /questions/{}", lost[0])]);
  assert_eq!(peers.bodies("PATCH /questions/")[0]["state"].as_str(), Some("unsent"));
  assert_eq!(peers.told("queue-ask:").len(), 2, "one notice for each ask that stands");
  assert!(
    take::failures(db).await.expect("read").is_empty(),
    "the look that lost keeps no failure"
  );
}

// ── the ask put, told once, and taken back ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn an_ask_is_put_for_the_top_item_in_one_notice_and_taken_back_when_the_item_moves() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  seat_row(&scratch, "coder-b", true).await;
  peers.set(
    40,
    json!({ "id": 40, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );

  let room = Open {
    room: Some(5),
    ..item(40, GLOBAL_PLACE)
  };
  let one = standing(vec![room], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &one, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");
  assert_eq!(asked.len(), 1, "one question for the top item");
  assert_eq!(
    (
      asked[0]["askerName"].as_str(),
      asked[0]["itemId"].as_i64(),
      asked[0]["addressee"].as_str(),
      asked[0]["supervisorOnly"].as_bool(),
      asked[0]["choices"].as_array().map(Vec::len),
      asked[0].get("recommendation").is_none(),
    ),
    (Some("coder-a"), Some(40), Some("supervisor"), Some(true), Some(2), true),
    "the seat's own ask, answered by the supervisor alone, offering the two answers and recommending neither"
  );
  assert!(
    asked[0]["text"].as_str().unwrap_or_default().contains("Job#40"),
    "the ask says which item"
  );
  // It says the road the seat's run would go out on now, judged on the ground, open or closed, so a supervisor
  // never answers a wait for a closed road of a seat whose road answers (docs/agent-control.md, 「What an ask
  // carries」).
  let words = asked[0]["text"].as_str().unwrap_or_default();

  assert!(
    words.contains("The seat's run would go out now on claude-code · claude-opus-5")
      || words.contains("None of the seat's roads answers now: "),
    "the ask says the seat's road as it stands now: {words}"
  );

  // One notice stands for the open ask; another look inside its span adds none.
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1);
  assert_eq!(peers.told("queue-ask:coder-a")[0]["room"].as_i64(), Some(5), "to the item's own room");

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &one, now_ms()).await.expect("the take looked again");
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1, "told once while it stands");
  assert_eq!(take::open(db).await.expect("the asks").len(), 1, "one ask stands for one item");
  let told = outbox::owed(db, "queue-ask:").await.expect("owed");

  assert!(
    told.contains_key("40@coder-a"),
    "the ask's own row stands owed: {:?}",
    told.keys().collect::<Vec<_>>()
  );

  // A second seat of the same place never asks about the item another seat is asking about.
  let two = standing(
    vec![item(40, GLOBAL_PLACE)],
    vec![seat("coder-a", Some(GLOBAL_PLACE)), seat("coder-b", Some(GLOBAL_PLACE))],
  );

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &two, now_ms()).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "one item stands one ask");

  // The item leaves the open state: its ask is taken back and its notice let go with it.
  peers.set(
    40,
    json!({ "id": 40, "state": "merged", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let gone = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  take::pass(db, &vars, &own, &gone, now_ms()).await.expect("the take looked");

  assert_eq!(peers.bodies("PATCH /questions/").len(), 1, "the question is taken back");
  assert!(
    peers.saw("DELETE /instructions/"),
    "its notice is let go with it, by the id the receiver answered for it"
  );
  assert!(take::open(db).await.expect("the asks").is_empty(), "no ask stands");
  assert!(!outbox::owed(db, "queue-ask:").await.expect("owed").contains_key("40@coder-a"));
  assert_eq!(
    store::one(db, r#"SELECT "route" FROM "notices" WHERE "key" = 'queue-ask:40@coder-a'"#, vec![])
      .await
      .expect("read")
      .and_then(|row| row.try_get::<String>("", "route").ok())
      .as_deref(),
    Some("withdrawal"),
    "the told notice stands as its own withdrawal, held until the receiver says it reached nobody"
  );
}

// The last words a notice of `kind` was told with.
fn said_of(peers: &Peers, kind: &str) -> String {
  let told = peers.told(kind);
  let last = told.last().expect("a notice was told");

  last["said"]["order"].as_str().unwrap_or_default().to_owned()
}

// The text of the last question an ask put to the supervisor.
fn asked_text(peers: &Peers) -> String {
  let asked = peers.bodies("POST /questions");

  asked.last().expect("a question was put")["text"]
    .as_str()
    .unwrap_or_default()
    .to_owned()
}

// "A seat's run of asks stands under the answer already given it" and the seat's own notice kind
// (docs/agent-control.md, 「The ask is told once and replaced, never added to」 and 「A seat's run of asks stands
// under the answer already given it」): the asks one seat puts in turn stand in one notice, which says the `wait`
// answer the orderer already gave it; an ask taken back with no answer carries nothing onward.
#[tokio::test]
async fn a_seats_asks_stand_in_one_notice_under_the_answer_already_given() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  // Item #9 is what the `wait` answer names, and it stands open: the wait has not come.
  for id in [9, 40, 41, 42] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  assert_eq!((first.item, first.owed()), (40, "queue-ask:40@coder-a".to_owned()));
  assert_eq!(
    first.notice_kind(Some(5)),
    "queue-ask:coder-a@5",
    "one kind, the seat's own in that room"
  );
  assert_eq!(peers.told("queue-ask:coder-a").len(), 1, "one notice, the seat's own");
  assert!(!asked_text(&peers).contains("stands for this run"), "the run's first ask names none");

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");
  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the seat asked again");

  let second = take::open(db).await.expect("the asks").remove(0);

  assert_eq!(
    (second.item, second.owed()),
    (41, "queue-ask:41@coder-a".to_owned()),
    "its own row, so one ask taken back leaves the others alone"
  );

  assert_eq!(
    second.notice_kind(Some(5)),
    first.notice_kind(Some(5)),
    "the seat's asks stand under one kind, so a new one takes the place of a notice not yet read"
  );

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(
    said.starts_with("coder-a (") && said.contains(") asks for Job#41: question #"),
    "{said}"
  );
  assert!(
    asked_text(&peers).contains(
      "The answer you gave the seat's ask for Job#40 stands for this run: it waits, because mid-release."
    ),
    "the answer already given stands for the run in the question the answer is given on"
  );

  // The seat's next ask comes because its item moved, not because the orderer answered: nothing carries onward.
  peers.set(
    41,
    json!({ "id": 41, "state": "merged", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  take::pass(db, &vars, &front, &standing(vec![], vec![seat.clone()]), now_ms())
    .await
    .expect("the ask was taken back");
  take::pass(db, &vars, &front, &standing(vec![item(42, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked a third time");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#42: "), "{said}");
  assert!(
    !asked_text(&peers).contains("stands for this run"),
    "an ask taken back unanswered carries no answer"
  );
}

// A seat's run of asks carries the `wait` its last ask got for a span alone (docs/agent-control.md, 「A seat's run of
// asks stands under the answer already given it」): past `run_answer_seconds` its next ask is a fresh question, so a
// wait given for what stood then is not read as standing for ever by a run that puts no job on the seat.
#[tokio::test]
async fn a_seat_s_wait_older_than_its_span_is_carried_no_further() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  for id in [40, 41] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("the login is at its limit"))
    .await
    .expect("the answer was read");
  // The answer was given longer ago than the run carries one.
  scratch
    .run(
      r#"UPDATE "queue_asks" SET "answered_at" = "answered_at" - $1 WHERE "id" = $2"#,
      vec![
        ((policy::queue_idle::QUEUE_IDLE.run_answer_seconds + 60) * 1000).into(),
        first.id.into(),
      ],
    )
    .await;
  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked again");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#41: "), "{said}");
  assert!(
    !asked_text(&peers).contains("stands for this run"),
    "an answer past its span is carried no further"
  );
}

// A job of the seat that went out after the answer ends its run: the next ask says nothing of an answer the seat's
// own work has gone past (docs/agent-control.md, 「A seat's run of asks stands under the answer already given it」).
#[tokio::test]
async fn a_job_of_the_seat_ends_the_run_its_asks_stood_under() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let service = JobService::of(&vars).expect("the deployment's caller");
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  seat_row(&scratch, "coder-a", true).await;

  // Item #9 is what the `wait` names, and it stands open, so the wait holds and its answer stays the last the
  // seat was given.
  for id in [9, 40, 41] {
    peers.set(
      id,
      json!({ "id": id, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
    );
  }

  let seat = seat("coder-a", Some(GLOBAL_PLACE));

  take::pass(db, &vars, &front, &standing(vec![item(40, GLOBAL_PLACE)], vec![seat.clone()]), now_ms())
    .await
    .expect("the take looked");

  let first = take::open(db).await.expect("the asks").remove(0);

  take::answered(db, &vars, &front, &service, first.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");

  // The seat took a job of its own since — by hand or on a `start`: the run is over.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "item_agent", "room_id", "state", "started_at", "prompt")
         VALUES (910, 40, 1, 'harness-a', 1, 'w1', 'coder-a', NULL, 'done', $1, 'work')"#,
      vec![now_ms().into()],
    )
    .await;

  take::pass(db, &vars, &front, &standing(vec![item(41, GLOBAL_PLACE)], vec![seat]), now_ms())
    .await
    .expect("the seat asked again");

  let said = said_of(&peers, "queue-ask:coder-a");

  assert!(said.contains(" asks for Job#41: "), "{said}");
  assert!(!asked_text(&peers).contains("stands for this run"), "a job of the seat ended the run");
}

// The ask is the one call of the take the job service takes from a caller that supervises the work alone: put
// asks nothing at all. Every other road the take works — the readings it words an ask from, the question's
// withdrawal, the labels a `wait` answer leaves — goes under that shared token, which the service answers alike on
// them (docs/agent-control.md, 「The ask is a question of the job service, put in the seat's name」).
#[tokio::test]
async fn the_ask_goes_under_the_supervisors_caller_and_every_other_road_of_the_take_under_the_deployment_s()
{
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    50,
    json!({
      "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "role": "coder", "asked-by": "owner" },
    }),
  );
  peers.set(9, json!({ "id": 9, "state": "open", "queueName": GLOBAL_PLACE }));

  let read = standing(vec![item(50, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");

  assert_eq!(
    peers.bearers("POST /questions"),
    vec![Some(SUPERVISORS_TOKEN.to_owned())],
    "a question the supervisor alone answers is put under the supervisors' caller, and under no other"
  );
  assert!(
    peers
      .bearers("GET /items/50/work-order")
      .iter()
      .all(|held| held.as_deref() == Some(DEPLOYMENT_TOKEN)),
    "what the ask is worded from is read under the deployment's own caller: {:?}",
    peers.bearers("GET /items/50/work-order")
  );

  // The same ask under the deployment's caller is refused, as the live service refused it: were the take to fall
  // back to that token, no seat could ask and only its own silence would say so.
  let shared = JobService::of(&vars).expect("the deployment's caller");

  assert!(
    shared
      .ask(&json!({
        "askerName": "coder-a", "itemId": 50, "addressee": "supervisor", "supervisorOnly": true,
        "toldByAsker": true, "text": "may I take item #50?", "choices": take::choices(),
      }))
      .await
      .expect_err("the service refuses it")
      .contains("not-the-addressee"),
    "the stand-in keeps the service's rule, so an ask put under the wrong caller cannot pass a test"
  );

  // The item leaves the queue: its question is taken back, which moves its state and names no addressee.
  let gone = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &gone, now_ms()).await.expect("the take looked");
  assert_eq!(
    peers.bearers("PATCH /questions/"),
    vec![Some(DEPLOYMENT_TOKEN.to_owned())],
    "the withdrawal goes under the deployment's caller, which the service answers alike on a state move"
  );

  // The item stands open again and is asked about once more; its `wait` answer's labels are written under the
  // same caller, and every label the answer does not name stands.
  let back = standing(vec![item(50, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &front, &back, now_ms()).await.expect("the take looked");
  let asked = take::open(db).await.expect("the asks").remove(0);
  let service = JobService::of(&vars).expect("the deployment's caller");

  take::answered(db, &vars, &front, &service, asked.question, WAIT, Some("mid-release\n#9"))
    .await
    .expect("the answer was read");

  assert!(
    peers
      .bearers("PATCH /items")
      .iter()
      .all(|held| held.as_deref() == Some(DEPLOYMENT_TOKEN)),
    "the labels a `wait` answer leaves are written under the deployment's caller: {:?}",
    peers.bearers("PATCH /items")
  );
  let kept = peers.labels(50);

  assert_eq!(kept["waiting-why"], "mid-release");
  assert_eq!(kept["waiting-for"], "#9");
  assert_eq!(kept["role"], "coder", "the labels the answer does not name stand");
  assert_eq!(kept["asked-by"], "owner");
}

// A deployment that names no supervisors' token cannot put an ask at all: the whole look is refused with what to
// set, and nothing is asked under a caller the service answers 403. Once it has stood stopped the owner is told,
// which is the road `a_look_that_cannot_run_is_told_once_it_has_stood_and_let_go_when_it_runs` holds.
#[tokio::test]
async fn a_deployment_naming_no_supervisors_token_stops_the_take_and_says_what_to_set() {
  let peers = Peers::default();
  let mut vars = stand(&peers).await;
  vars.remove("BMO_JOB_CHAT_TOKEN").expect("the stand names one");
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    51,
    json!({ "id": 51, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );

  let read = standing(vec![item(51, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, house.path());

  let why = take::pass(db, &vars, &front, &read, now_ms()).await.expect_err("the look is refused");

  assert!(why.contains("BMO_JOB_CHAT_TOKEN"), "the sentence names what to set: {why}");
  assert!(
    peers.bodies("POST /questions").is_empty(),
    "no ask is put under a caller the service refuses"
  );
  assert!(take::open(db).await.expect("the asks").is_empty(), "and no ask stands");
}

// The item a launch is handed over with, read from the job service itself: what its work is to reach, the step of
// its plan the work stands on and its labels, with the seat the answer named written into `agent` so the run goes
// out on that one alone. The words the item was asked in, what stands around its work, its notes and the plan
// whole reach no work (docs/api.md, 「assignments and jobs」).
#[tokio::test]
async fn the_run_a_start_answer_launches_carries_the_item_whole() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    41,
    json!({
      "id": 41, "title": "Mend the road", "goal": "The road reads nothing again.", "state": "open",
      "background": "The road stands before every launch.",
      "conversation": [{ "messageId": 7, "speakerName": "tester", "at": 1_700_000_000_000_i64,
                         "text": "mend the road, please" }],
      "queueName": GLOBAL_PLACE, "assigneeName": "w1", "scope": "-9000000000003",
      "labels": { "lane": "fix", "agent": "someone-else", "model": "claude-haiku-5" },
    }),
  );
  peers.put(
    41,
    &[json!({ "body": "The owner added this." })],
    json!({ "steps": [{ "text": "read" }, { "text": "mend" }] }),
  );

  let read = service.item(41).await.expect("read").expect("the item");
  let carried = take::job_item(&read, "coder-a");

  assert_eq!(carried["title"], "Mend the road");
  assert_eq!(carried["goal"], "The road reads nothing again.");
  assert_eq!(carried["labels"]["agent"], "coder-a", "the run goes out on the seat the answer named");
  assert_eq!(carried["labels"]["lane"], "fix", "the item's own labels stand");
  assert!(carried["labels"].get("model").is_none(), "no model is fixed over the seat's own road");
  assert_eq!(carried["assigneeName"], "w1");
  assert_eq!(carried["scope"], "-9000000000003");

  for field in ["notes", "workOrder", "stage", "conversation", "background", "rewrites"] {
    assert!(carried.get(field).is_none(), "{field} reaches no launch: {carried}");
  }
}

/// An item raised before a goal was one of its fields is launched on the one text it was written with, and an item
/// holding no plan is launched on that text alone (bmo-job's `docs/api.md`, Items, 「Its three texts」).
#[tokio::test]
async fn an_item_with_no_goal_and_no_plan_launches_on_the_one_text_it_holds() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    42,
    json!({
      "id": 42, "title": "An older row", "brief": "The text it was raised with.", "goal": "",
      "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
    }),
  );

  let read = service.item(42).await.expect("read").expect("the item");
  let carried = take::job_item(&read, "coder-a");

  assert_eq!(carried["goal"], "The text it was raised with.");
  assert!(carried.get("stage").is_none(), "no step is handed over: {carried}");
}

// ── the answer `start`, and a launch that never started ─────────────────────────────────────────────────────

// The repository's room holds every checkout and none is grown while the machine's room is held, so the launch
// stops there. The lease is given back, no checkout is held, and the answer is kept: the supervisor is told
// nothing of it and asked nothing again (docs/agent-control.md, 「A kept answer is carried out when the block has
// passed」).
#[tokio::test]
async fn a_launch_the_machine_holds_keeps_the_answer_and_holds_nothing() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  // The base is taken up already, so the launch would have to grow a support checkout — which the held room stops.
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();

  peers.set(
    42,
    json!({ "id": 42, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 42, "coder-a", 901).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let kept = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!((kept.state.as_str(), kept.outcome.as_deref()), (take::PENDING, None), "{kept:?}");
  assert!(
    kept.why.as_deref().is_some_and(|why| why.contains("machine-room-held")),
    "the sentence names which rule is holding the launch: {:?}",
    kept.why
  );
  assert_eq!(peers.bodies("DELETE /leases/77").len(), 1, "the item's lease is given back");
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 42"#).await,
    0,
    "a kept answer holds no checkout while it waits"
  );
  assert_eq!(peers.summaries("could not be taken"), 0, "the supervisor is told nothing of the block");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "no question is put again");
  assert!(
    take::holding(db, now_ms()).await.expect("read").contains_key(&42),
    "the kept answer holds its item from being asked about again"
  );
}

// The machine has room again. The take carries the kept answer out on its own next look, with no question put
// again: here the launch is then stopped by a rule no block explains — this server stands no places to carry a
// session on — which is refused, said once, as any other answer that cannot be taken.
#[tokio::test]
async fn a_kept_answer_is_carried_out_on_the_take_s_own_next_look() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");
  let coder = seat("coder-a", Some(GLOBAL_PLACE));

  seat_row(&scratch, "coder-a", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 70, 'harness', 'w1', 'held', 0, 0)"#,
      vec![],
    )
    .await;
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 2GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();
  peers.set(
    46,
    json!({ "id": 46, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );

  let ask = stand_an_ask(&scratch, 46, "coder-a", 906).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");
  assert_eq!(
    take::by_question(db, ask.question).await.expect("read").expect("the ask").state,
    take::PENDING,
    "the answer is kept for the room"
  );

  // The room returns, and the take looks again.
  tell_launch_held(
    db,
    &LaunchHeld {
      at: 2,
      held: vec![],
    },
  )
  .await
  .unwrap();

  take::pass(db, &vars, &front, &standing(vec![item(46, GLOBAL_PLACE)], vec![coder]), now_ms())
    .await
    .expect("the take ran");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"), "{settled:?}");
  assert!(
    settled.why.as_deref().is_some_and(|why| why.contains("was not launched on coder-a")),
    "the answer's own sentence says what stopped it: {:?}",
    settled.why
  );
  assert_eq!(peers.bodies("POST /leases").len(), 2, "the launch is taken up again by itself");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "the supervisor is not asked a second time");
  assert_eq!(
    peers.summaries("could not be taken"),
    1,
    "the refusal is told once, when no block explains it"
  );
}

// No seat asks while the machine holds launches — the same reading a launch is refused by — so no answer is spent
// on a launch that could not start (docs/agent-control.md, 「A launch waits for room」).
#[tokio::test]
async fn no_seat_asks_while_the_machine_holds_launches() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    47,
    json!({ "id": 47, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );

  let mut roomless = standing(vec![item(47, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  roomless.machine_held = vec!["jobs in progress 8 >= 8".to_owned()];

  take::pass(db, &vars, &front, &roomless, now_ms()).await.expect("the take ran");

  assert!(
    take::open(db).await.expect("the asks").is_empty(),
    "no seat asks while the room is held"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 0, "no question reaches the job service");

  // The room returns: the seat asks, in its place in the order.
  let read = standing(vec![item(47, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran");

  assert_eq!(
    take::open(db).await.expect("the asks").len(),
    1,
    "the seat asks once the machine has room"
  );
}

// A kept answer lapses, and the item is asked about again, where the item moved or the seat can no longer wait:
// the item changed, the seat rests or is switched off or has moved, or the item is no longer there to be taken.
#[tokio::test]
async fn a_kept_answer_lapses_where_the_item_or_the_seat_moves() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  // One seat per item, and each item names the seat that could take it alone, so no seat asks about another's.
  let mut resting = seat("coder-rest", Some(GLOBAL_PLACE));
  resting.rest = true;
  let mut off = seat("coder-off", Some(GLOBAL_PLACE));
  off.enabled = false;
  let seats = vec![
    seat("coder-move", Some(GLOBAL_PLACE)),
    resting,
    off,
    seat("coder-left", None),
    seat("coder-gone", Some(GLOBAL_PLACE)),
  ];
  let names = ["coder-move", "coder-rest", "coder-off", "coder-left", "coder-gone"];

  for (slot, name) in names.iter().enumerate() {
    let number = 51 + slot as i64;

    peers.set(number, json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE }));
    stand_kept(&scratch, number, name, 950 + number, 0).await;
  }

  // Item #51 changed since its answer was kept; item #55 is no longer open to be taken at all.
  let mut moved = named(51, "coder-move");
  moved.changed_at = 900;
  let read = standing(
    vec![moved, named(52, "coder-rest"), named(53, "coder-off"), named(54, "coder-left")],
    seats,
  );
  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran");

  for number in 51..56 {
    assert_eq!(ask_state(db, number).await, "none", "item #{number}'s kept answer is off its ask");
  }
  assert_eq!(
    counted(db, r#"SELECT count(*) AS "count" FROM "queue_asks" WHERE "state" = 'withdrawn'"#).await,
    5,
    "every kept answer came off, its own seat's lapse among them"
  );
  assert_eq!(peers.bodies("PATCH /questions").len(), 0, "an answered question is never withdrawn");
  assert_eq!(
    peers.bodies("POST /questions").len(),
    0,
    "the seat that let one go on this look asks on its next, not twice in one"
  );

  // Its next look: the seat whose kept answer lapsed asks for its item again, and the seats that rest, are
  // switched off, have no place or have nothing left to take ask nothing.
  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take ran again");

  assert_eq!(
    ask_state(db, 51).await,
    "open",
    "item #51 is asked about again, in its place in the order"
  );
  for number in 52..56 {
    assert_eq!(ask_state(db, number).await, "none", "item #{number} waits on a seat that asks nothing");
  }
  assert_eq!(peers.bodies("POST /questions").len(), 1, "asked once, by the seat whose answer lapsed");
}

// A global seat is never asked about a project's item; an ask of one standing over it all the same, as one kept
// from before the item moved, is taken back, and an answer `start` for it launches nothing.
#[tokio::test]
async fn a_global_seat_s_ask_over_a_project_s_item_is_taken_back_and_launches_nothing() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;

  let in_project = |number: i64| item(number, "project-3");
  let read = standing(vec![in_project(43)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &read, now_ms()).await.expect("the take looked");
  assert_eq!(peers.bodies("POST /questions").len(), 0, "a global seat asks nothing over it");

  let ask = stand_an_ask(&scratch, 44, "coder-a", 902).await;
  peers.set(
    44,
    json!({ "id": 44, "state": "open", "queueName": "project-3", "assigneeName": "w1",
            "labels": { "account": ACCOUNT.to_string() } }),
  );
  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let refused = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(
    (refused.outcome.as_deref(), refused.why.as_deref()),
    (Some("refused"), Some("the seat serves the item's place no longer")),
    "{refused:?}"
  );
  assert_eq!(peers.bodies("POST /leases").len(), 0, "nothing of the item is taken");

  stand_an_ask(&scratch, 45, "coder-a", 903).await;
  scratch
    .run(r#"UPDATE "queue_asks" SET "place" = 'project-3' WHERE "item_id" = 45"#, vec![])
    .await;
  let moved = standing(vec![in_project(45)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &moved, now_ms()).await.expect("the take looked");
  assert_eq!(ask_state(db, 45).await, "none", "a look takes the standing ask back");
}

/// What stands on `number` now: the state of the ask the take has open or kept for it, or `none` where it holds
/// nothing — an ask taken back is no longer standing, and what it held is free to be asked about.
async fn ask_state(db: &DatabaseConnection, number: i64) -> String {
  take::standing_asks(db)
    .await
    .expect("the asks")
    .into_iter()
    .find(|ask| ask.item == number)
    .map_or("none".to_owned(), |ask| ask.state)
}

/// The item of the global place that only `agent` could take.
fn named(number: i64, agent: &str) -> Open {
  Open {
    agent: Some(agent.to_owned()),
    ..item(number, GLOBAL_PLACE)
  }
}

/// One ask standing kept for its block to pass, as the take would have left it.
async fn stand_kept(scratch: &Scratch, number: i64, agent: &str, question: i64, changed: i64) {
  scratch
    .run(
      r#"INSERT INTO "queue_asks" ("item_id", "agent", "place", "question_id", "state", "decision",
                                   "asked_at", "told_at", "answered_at", "item_changed")
         VALUES ($1, $2, 'todo', $3, 'pending', 'start', 0, 0, 1, $4)"#,
      vec![number.into(), agent.into(), question.into(), changed.into()],
    )
    .await;
}

// The checkout is lent, the run is refused: the answer is kept, the lease given back and the checkout the launch
// took up lent no longer, so its slot stands free for the next launch.
#[tokio::test]
async fn a_run_that_is_refused_lets_its_lease_and_the_checkout_it_took_up_go() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  // A seat of no road at all: the run it was asked for is refused for that, after its checkout was lent.
  seat_row(&scratch, "coder-a", false).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  peers.set(
    43,
    json!({ "id": 43, "title": "Mend", "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 43, "coder-a", 903).await;

  take::answered(db, &vars, &front, &service, ask.question, START, None)
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(
    settled.why.as_deref().is_some_and(|why| why.contains("was not launched on coder-a")),
    "the answer's sentence says what failed: {:?}",
    settled.why
  );
  assert_eq!(peers.bodies("DELETE /leases/77").len(), 1, "the item's lease is given back");
  assert_eq!(
    counted(
      db,
      r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 43 AND "state" = 'released'"#
    )
    .await,
    1,
    "the checkout the launch took up is lent no longer"
  );
  assert_eq!(
    counted(
      db,
      r#"SELECT count(*) AS "count" FROM "assignments" WHERE "item_id" = 43 AND "state" = 'held'"#
    )
    .await,
    0,
    "nothing is left holding the slot"
  );
}

// ── the answer `wait` ───────────────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_wait_answer_writes_its_reason_and_what_it_waits_for() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    45,
    json!({ "id": 45, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(9, json!({ "id": 9, "state": "open", "queueName": GLOBAL_PLACE }));
  let ask = stand_an_ask(&scratch, 45, "coder-a", 905).await;

  let said = "its repository is mid-release\n#9,4000000000000";
  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some(said))
    .await
    .expect("the answer was read");

  let written = peers.merged(45).expect("the item's labels were merged");
  assert_eq!(
    written["ids"],
    json!([45]),
    "the merge goes to the list route, which is the only one that merges"
  );
  assert_eq!(written["labels"][WAITING_WHY_LABEL], "its repository is mid-release");
  assert_eq!(written["labels"][take::WAITING_FOR_LABEL], "#9,4000000000000");
  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!((settled.state.as_str(), settled.outcome.as_deref()), ("waiting", Some("waiting")));
  assert_eq!(settled.why.as_deref(), Some("its repository is mid-release"));

  // An answer that gives neither start nor wait is refused with the sentence that says so, and writes nothing.
  let neither = stand_an_ask(&scratch, 46, "coder-a", 906).await;
  peers.set(
    46,
    json!({ "id": 46, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  take::answered(db, &vars, &front, &service, neither.question, "later", None)
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, neither.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(settled.why.unwrap_or_default().contains("neither start nor wait"));
  assert!(peers.merged(46).is_none(), "a refused answer writes nothing on the item");

  // A `wait` with no reason at all is refused the same way.
  let bare = stand_an_ask(&scratch, 47, "coder-a", 907).await;
  peers.set(
    47,
    json!({ "id": 47, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  take::answered(db, &vars, &front, &service, bare.question, WAIT, Some("   "))
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, bare.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("refused"));
  assert!(settled.why.unwrap_or_default().contains("names why"));
}

// The whole road of a seat's own name: a seat with its job under review in a checkout of another name asks for
// the top item through the minute pass; the answer `wait` naming the seat itself is kept, not refused as already
// come, because for the seat's own ask the wait has come only when no job of the seat stands; from there the seat
// asks about nothing and the wait stands, and once the job ends the wait comes off the item and the seat asks
// again. The same answer naming a seat that holds no job is refused as it has always been (docs/agent-control.md,
// 「A seat a wait names itself asks for nothing」).
#[tokio::test]
async fn a_seat_answered_wait_with_its_own_name_asks_for_nothing_until_its_job_ends() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  // The account service's relations, which judge whether the seat's owner may take the work.
  let _relations = crate::support::relations::Stub::on(db, &home.path().join("data")).await;
  let front = crate::support::grounds::front_on(db, home.path());
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  seat_row(&scratch, "coder-b", true).await;
  repository(db, "w1", "/checkouts/w1", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w1", 1).await;
  // The items the seat asks about belong to a repository with a free checkout of its own: the held seat asks
  // about work its next free checkout could run, not about work w1 could not take while its job is under review.
  repository(db, "w2", "/checkouts/w2", &[("owner_account", ACCOUNT.into())]).await;
  supports(db, "w2", 1).await;
  // The seat's job stands under a parked review in checkout w1, so the seat is free to a launch: the seat and the
  // checkout answer to two different names, and the job's item is leased, so no open read ever hands it out.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "item_agent", "run_name", "state", "started_at", "prompt", "notes_through", "review_parked")
         VALUES (7, 41, 9, 'harness', 10, 'w1', 'coder-a', 'run-7', 'reviewing', 0, 'work', 0, true)"#,
      vec![],
    )
    .await;
  peers.set(
    60,
    json!({ "id": 60, "state": "open", "queueName": "todo", "assigneeName": "w2", "position": 1,
            "labels": { "agent": "coder-a", "account": ACCOUNT.to_string() } }),
  );

  // The pass asks: a job under a parked review holds its seat back from taking, never from asking.
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  assert_eq!(peers.bodies("POST /questions").len(), 1, "the seat put one question");
  let ask = take::open(db).await.expect("read").into_iter().next().expect("the standing ask");
  assert_eq!((ask.item, ask.agent.as_str()), (60, "coder-a"));

  // The answer naming the seat itself is kept. Before the seat's own job ends, the named thing has not come for
  // the ask that carries it, however free the seat looks to a launch.
  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some("until the seat frees\n@coder-a"))
    .await
    .expect("the answer was read");
  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");

  assert_eq!(
    (settled.state.as_str(), settled.outcome.as_deref()),
    ("waiting", Some("waiting")),
    "the seat's own name is no thing already come: {}",
    settled.why.unwrap_or_default()
  );
  assert_eq!(
    peers.labels(60)[take::WAITING_FOR_LABEL],
    "@coder-a",
    "the wait stands on the asked item"
  );

  // The looks that follow hold the seat off: it asks about nothing, and the wait stands untouched.
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert_eq!(
    peers.bodies("POST /questions").len(),
    1,
    "the seat an ask of its own was answered with its name asks for nothing"
  );
  assert_eq!(
    peers.labels(60)[take::WAITING_FOR_LABEL],
    "@coder-a",
    "the wait stands while the job stands"
  );

  // The job's end is what lets go: the wait comes off the item and the seat asks again.
  scratch
    .run(
      r#"UPDATE "jobs" SET "state" = 'ended', "ended_at" = $1 WHERE "id" = 7"#,
      vec![now_ms().into()],
    )
    .await;
  minute_pass(db, &vars, &front).await.expect("the pass looked");
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert!(
    peers.labels(60).get(take::WAITING_FOR_LABEL).is_none_or(Value::is_null),
    "the wait came off with the job"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 2, "the seat asks again once its job has ended");

  // The same answer naming a seat that holds no job keeps today's reading: that seat is free the moment the
  // answer is given, so the wait is refused as already come. The seat's own second ask, just put, carries it.
  let again = take::open(db).await.expect("read").into_iter().next().expect("the next standing ask");
  assert_eq!((again.item, again.agent.as_str()), (60, "coder-a"));

  take::answered(
    db,
    &vars,
    &front,
    &service,
    again.question,
    WAIT,
    Some("until the other seat frees\n@coder-b"),
  )
  .await
  .expect("the answer was read");
  let settled = take::by_question(db, again.question).await.expect("read").expect("the ask");

  assert_eq!(settled.outcome.as_deref(), Some("refused"), "a free seat is a thing already come");
  assert!(settled.why.unwrap_or_default().contains("already come"));
}

// The take reads the answer of its own open ask, so an answered item moves with the look rather than with the
// minute pass that reads the job service's events. Both roads reach the same answer: the writing of it decides
// which one carries it out, and the other leaves the ask as it found it (docs/agent-control.md,
// 「An answered ask is carried out by the shorter road」).
#[tokio::test]
async fn the_short_look_carries_out_its_own_answered_ask_once_and_the_event_road_leaves_it() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    45,
    json!({ "id": 45, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(9, json!({ "id": 9, "state": "open", "queueName": GLOBAL_PLACE }));
  let ask = stand_an_ask(&scratch, 45, "coder-a", 905).await;
  peers.answer(ask.question, WAIT, Some("its repository is mid-release\n#9,4000000000000"));

  let one = standing(vec![item(45, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(
    (settled.state.as_str(), settled.outcome.as_deref(), settled.decision.as_deref()),
    ("waiting", Some("waiting"), Some(WAIT)),
    "the look took the answer up itself, with no event of the reply read",
  );
  assert_eq!(
    peers.merged(45).expect("the wait was written")["labels"][WAITING_WHY_LABEL],
    "its repository is mid-release"
  );
  assert!(peers.bodies("POST /questions").is_empty(), "an answered ask puts no second question");

  // The event of the same reply reaches the minute pass afterwards and finds the ask taken.
  let again = take::answered(
    db,
    &vars,
    &front,
    &service,
    ask.question,
    WAIT,
    Some("its repository is mid-release\n#9,4000000000000"),
  )
  .await
  .expect("the road read the ask");
  assert!(!again, "the answer was already carried out");
  assert_eq!(
    peers
      .bodies("PATCH /items")
      .into_iter()
      .filter(|body| body["ids"].as_array().is_some_and(|ids| ids.contains(&json!(45))))
      .count(),
    1,
    "the wait was written once, by whichever road reached it",
  );
}

// An ask is put on the item as it stands at that moment, not as the look had it when it read the queue: an answer
// carried out in between sets the item to wait, and the supervisor is never asked twice for one thing.
#[tokio::test]
async fn no_ask_is_put_for_an_item_set_to_wait_between_the_look_and_its_ask() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;

  seat_row(&scratch, "coder-a", true).await;
  // The item as the look read it: open, nothing holding it.
  let was = item(50, GLOBAL_PLACE);
  // The item as it now stands: its `wait` answer was carried out after that reading.
  peers.set(
    50,
    json!({
      "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1",
      "labels": { "waiting-why": "its repository is mid-release" },
    }),
  );

  let one = standing(vec![was], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked");

  assert!(peers.bodies("POST /questions").is_empty(), "the waited item is asked about no more");
  assert!(take::open(db).await.expect("the asks").is_empty(), "no ask stands for it");

  // An item taken out of `open` in between is held the same way.
  peers.set(51, json!({ "id": 51, "state": "held", "queueName": GLOBAL_PLACE }));
  let one = standing(vec![item(51, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms()).await.expect("the take looked again");

  assert!(peers.bodies("POST /questions").is_empty(), "a taken item is asked about no more");

  // The seat is not stuck: the next look, reading the order as it stands, asks for the item on top of it.
  peers.set(52, json!({ "id": 52, "state": "open", "queueName": GLOBAL_PLACE }));
  let one = standing(vec![item(52, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  take::pass(db, &vars, &front, &one, now_ms())
    .await
    .expect("the take looked a third time");

  let asked = peers.bodies("POST /questions");

  assert_eq!(
    asked.iter().filter_map(|body| body["itemId"].as_i64()).collect::<Vec<_>>(),
    [52],
    "the item that stands open to be taken is asked about",
  );
}

// The queue's label merge is asked of the route that merges, in the job service's own type for it. A merge sent to
// `PATCH /items/{itemId}` would be answered 400 where it names a null and would take off every label the answer
// does not name (the role, the model, the account, who asked) where it does not; the list route merges, keeps
// what it is not told, and answers what it would not change under `refused` at 200 (bmo-job's docs/api.md,
// 「items」). The stand-in reads each body as the service does, out of the same types, so this fails the moment a
// merge is sent to the wrong road, a refusal is read as silence, or a body is built by hand and misread.
#[tokio::test]
async fn a_label_merge_is_asked_of_the_route_that_merges_and_reads_what_is_refused() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let service = JobService::of(&vars).expect("the job service");

  peers.set(
    70,
    json!({ "id": 70, "state": "open", "labels": { "role": "coder", "model": "m-1", "asked-by": "owner" } }),
  );

  service
    .merge_labels(&[70], &[("waiting-why", Some("waits for #9")), (take::WAITING_FOR_LABEL, Some("#9"))])
    .await
    .expect("the merge was taken");
  let kept = peers.labels(70);

  assert_eq!(kept["role"], "coder", "a merge leaves every label it does not name standing");
  assert_eq!(kept["asked-by"], "owner", "as the member route would not have");
  assert_eq!(kept[WAITING_WHY_LABEL], "waits for #9");

  let asked = peers.merged(70).expect("the merge's body");

  assert_eq!(asked["ids"], json!([70]), "asked of the list route");
  assert_eq!(
    serde_json::from_value::<ItemsRelabel>(asked.clone())
      .expect("the body is the service's own merge type")
      .labels,
    [
      ("waiting-why".to_owned(), Some("waits for #9".to_owned())),
      (take::WAITING_FOR_LABEL.to_owned(), Some("#9".to_owned()))
    ]
    .into_iter()
    .collect::<BTreeMap<_, _>>(),
    "and it is shaped as that type shapes it"
  );

  // A label taken off is the same road: the key given nothing comes off and the rest of the labels stay put.
  service
    .merge_labels(&[70], &[("waiting-why", None), (take::WAITING_FOR_LABEL, None)])
    .await
    .expect("the removals were merged");
  let kept = peers.labels(70);

  assert!(kept.get(WAITING_WHY_LABEL).is_none_or(Value::is_null), "its wait came off the item");
  assert_eq!(kept["model"], "m-1", "and the labels nobody named stand");

  // The answer's `refused` is read beside its status: an item the service would not change is a failure, not a
  // silence the queue then waits on for ever.
  let missed = service
    .merge_labels(&[71], &[("waiting-why", Some("waits"))])
    .await
    .expect_err("no such item");

  assert!(missed.contains("71") && missed.contains("not-found"), "{missed}");

  // A change of one item goes in the service's own type too: its labels are the whole set, so every label the
  // body does not name goes with them, which is what no part of a label may ever be written there for.
  service
    .change_item(
      70,
      &ItemChange {
        labels: Some([("waiting-why".to_owned(), "waits".to_owned())].into_iter().collect()),
        ..Default::default()
      },
    )
    .await
    .expect("the change was taken");
  let kept = peers.labels(70);

  assert_eq!(kept[WAITING_WHY_LABEL], "waits");
  assert!(
    kept.get("role").is_none_or(Value::is_null),
    "the label the change did not name went with the rest"
  );

  // And the merge's own body, sent to that member road, is no change the route reads: this is the answer that
  // stopped the take for forty minutes, held here by the same type the service reads the body as.
  let wrong = reqwest::Client::new()
    .patch(format!("{}/items/70", vars["BMO_JOB_URL"]))
    .json(&json!({ "labels": { WAITING_WHY_LABEL: Value::Null } }))
    .send()
    .await
    .expect("answered");

  assert_eq!(
    wrong.status(),
    StatusCode::BAD_REQUEST,
    "a null label is not a change the member route takes"
  );
}

// One item the take cannot work holds nothing else up (docs/agent-control.md, 「A take that cannot work an item
// says so」): the look goes on with every other item, keeps the sentence of the failure under the item that
// failed, says it on that item's row, and tells the owner once — again only when the set of failures changed.
#[tokio::test]
async fn an_item_the_take_cannot_work_says_so_and_holds_nothing_else_up() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_FAILED_OWED as TAKE_FAILED;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  // Two waits, both come: #80 the service holds and #81 it does not, so its labels never come off.
  peers.set(
    80,
    json!({ "id": 80, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "labels": {} }),
  );
  peers.set(60, json!({ "id": 60, "state": "done" }));

  let waiting = |number: i64| Open {
    waiting_why: Some("waits".to_owned()),
    waiting_for: take::waits_of("#60"),
    changed_at: 10,
    ..item(number, GLOBAL_PLACE)
  };
  let read = standing(vec![waiting(80), waiting(81)], vec![]);

  take::pass(db, &vars, &front, &read, 30).await.expect("the take looked");

  assert!(
    peers.merged(80).is_some(),
    "the item the service holds had its wait taken off all the same"
  );
  let failed = take::failures(db).await.expect("the failures were read");
  let said = failed.get(&81).expect("the item it could not work is kept").clone();

  assert!(said.contains("not-found"), "{said}");
  assert!(!failed.contains_key(&80), "the item it worked is not kept as a failure");

  // The standing says it on the failed item's row, under a code of its own, before any other reason.
  let mut read = standing(vec![waiting(81)], vec![]);

  read.failed = BTreeMap::from([(81, said.clone())]);

  let why = queue_idle::why_waiting(&read, &read.open[0], &[]);

  assert_eq!(why.kind, take::CODE_FAILED, "the row says the queue could not work it");
  assert!(why.text.contains("not-found"), "{}", why.text);

  // The owner is told once, not again while the same failure stands, and again when the set of them changed.
  queue_idle::tell_take_failures(db, &vars, &read).await.expect("told");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "one instruction for the stuck take");

  queue_idle::tell_take_failures(db, &vars, &read).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same failure stands, so nothing new is told");

  let mut both = standing(vec![waiting(81), waiting(82)], vec![]);

  both.failed = BTreeMap::from([(81, said.clone()), (82, "its ask would not be put".to_owned())]);

  queue_idle::tell_take_failures(db, &vars, &both).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 2, "the set of items changed, so it is told again");

  // A look that works the item lets the failure go, and the notice with it.
  peers.set(
    81,
    json!({ "id": 81, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "labels": {} }),
  );
  let read = standing(vec![waiting(80), waiting(81)], vec![]);

  take::pass(db, &vars, &front, &read, 40).await.expect("the take looked");

  assert!(take::failures(db).await.expect("read").is_empty(), "nothing stands failed now");

  let clear = standing(vec![], vec![]);

  queue_idle::tell_take_failures(db, &vars, &clear).await.expect("let go");
}

// A failure is let go only by the road that failed having been worked: a look with no seat free to ask with, and a
// look that never came to the item, leave it standing and tell nobody, so one stuck item is told once and not again
// every time a seat comes and goes (docs/agent-control.md, 「A take that cannot work an item says so」).
#[tokio::test]
async fn a_failure_stands_until_the_road_that_failed_it_is_worked() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_FAILED_OWED as TAKE_FAILED;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    90,
    json!({ "id": 90, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.refuse_ask_for(&[90]);

  let free = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take looked");

  let failed = take::failures(db).await.expect("the failures were read");

  assert!(
    failed.get(&90).is_some_and(|said| said.contains("would not be put")),
    "the item the ask would not be put for is kept: {failed:?}"
  );

  let mut told = free.clone();

  told.failed = failed.clone();
  queue_idle::tell_take_failures(db, &vars, &told).await.expect("told");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the owner is told of the one item");

  // The seat carries a run now, so no seat asks at all: nothing of the failure was worked, and nothing is said.
  let mut busy = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  busy.carrying = ["coder-a".to_owned()].into_iter().collect();

  take::pass(db, &vars, &front, &busy, now_ms()).await.expect("the take looked again");

  assert_eq!(
    take::failures(db).await.expect("read"),
    failed,
    "a look with no seat to ask with mends nothing"
  );
  assert_eq!(peers.bodies("POST /questions").len(), 1, "and puts no ask");

  let mut again = busy.clone();

  again.failed = failed.clone();
  queue_idle::tell_take_failures(db, &vars, &again).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same failure standing tells nobody afresh");

  // The road is worked: the service takes the ask, and the failure goes with it, the notice beside it.
  peers.refuse_ask_for(&[]);

  take::pass(db, &vars, &front, &free, now_ms()).await.expect("the take asked");

  assert!(take::failures(db).await.expect("read").is_empty(), "the ask put lets the failure go");

  let clear = standing(vec![item(90, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

  queue_idle::tell_take_failures(db, &vars, &clear).await.expect("let go");

  assert!(
    peers.saw("DELETE /instructions/"),
    "and the owner's instruction is withdrawn with the failure"
  );
  assert_eq!(peers.bearers("POST /questions"), vec![Some(SUPERVISORS_TOKEN.to_owned()); 2]);
}

// A look that cannot read the queue at all is told too (docs/agent-control.md, 「A take that cannot work an item
// says so」): the whole look's failure stands beside the items the take could not work in the one instruction, told
// only once it has stood stopped for `take_stall_seconds` (so one restart of the job service tells nobody), told
// again where its cause changed, and let go by the first look that runs. It is kept by the process that looked,
// since the store is often the thing such a look could not reach.
#[tokio::test]
async fn a_look_that_cannot_run_is_told_once_it_has_stood_and_let_go_when_it_runs() {
  use agency_jobs::watches::queue_idle;
  use agency_jobs::watches::queue_idle::TAKE_FAILED_OWED as TAKE_FAILED;
  use policy::queue_idle::QUEUE_IDLE;

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());
  // A moment past the span a stopped look must stand before it is told, with a minute over it: the look that
  // stopped was noted a few milliseconds after this moment was read.
  let past_span = now_ms() + (QUEUE_IDLE.take_stall_seconds + 60).saturating_mul(1_000);

  // The service answers none of its reads, so the queue is never read and no look runs.
  peers.refuse_reads(true);
  minute_pass(db, &vars, &front).await.expect("the pass told what it could not read");

  let stalled = front.take_stall().held().expect("the stopped look is kept by the process");

  assert!(stalled.said().contains("500"), "{}", stalled.said());
  assert!(peers.told(TAKE_FAILED).is_empty(), "a stop this young tells nobody");

  // Once it has stood, the owner is told the sentence in the same instruction as the items.
  let said = front.take_stall().told(past_span).expect("the stop has stood its span");
  let read = Standing {
    stalled: Some(said.clone()),
    ..Standing::default()
  };

  queue_idle::tell_take_failures(db, &vars, &read).await.expect("told");
  let told = peers.told(TAKE_FAILED);

  assert_eq!(told.len(), 1, "one instruction for the take that cannot look");
  let order = told[0]["said"]["order"].as_str().unwrap_or_default().to_owned();

  assert_eq!(
    order,
    format!("the queue's take could not work: its look did not run: {}", stalled.said())
  );

  // The same cause standing tells nobody again; a changed one is told afresh.
  queue_idle::tell_take_failures(db, &vars, &read).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 1, "the same cause stands, so nothing new is told");

  let changed = Standing {
    stalled: Some("the store answered 08006: could not serialize access".to_owned()),
    ..read.clone()
  };

  queue_idle::tell_take_failures(db, &vars, &changed).await.expect("told again");

  assert_eq!(peers.told(TAKE_FAILED).len(), 2, "the cause changed, so it is told again");

  // The service answers again: the look runs, the stop is let go and the instruction with it.
  peers.refuse_reads(false);
  minute_pass(db, &vars, &front).await.expect("the pass looked");

  assert!(front.take_stall().held().is_none(), "a look ran, so nothing stands stopped");
  assert_eq!(
    counted(
      db,
      r#"SELECT COUNT(*) AS "count" FROM "notices"
         WHERE "key" = 'queue-take-failed' AND "route" <> 'withdrawal'"#
    )
    .await,
    0,
    "the standing instruction is let go with the stop"
  );
  assert_eq!(
    counted(
      db,
      r#"SELECT COUNT(*) AS "count" FROM "notices"
         WHERE "key" = 'queue-take-failed' AND "route" = 'withdrawal'"#
    )
    .await,
    1,
    "and its withdrawal is owed to the receiver, so the room is cleared of the sentence"
  );
}

// An answer naming a thing that has come already at the moment it is given, or a thing that is nowhere, is refused
// at once, so an answer never loops on a wait that cannot wait. What has come at that moment is the named item's
// own end, not a job of it that closed before the answer: an item sent back, stopped or relaunched stands open
// with a closed job behind it, and its work is still to come.
#[tokio::test]
async fn a_wait_naming_a_thing_already_come_or_nowhere_is_refused_with_the_sentence() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_seeded(db, home.path()).await;
  let service = JobService::of(&vars).expect("the job service");

  seat_row(&scratch, "coder-a", true).await;
  peers.set(
    50,
    json!({ "id": 50, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  peers.set(60, json!({ "id": 60, "state": "done", "queueName": GLOBAL_PLACE }));
  // An item of its own kind: open, with one job that ended long before this answer and none standing open.
  peers.set(67, json!({ "id": 67, "state": "open", "queueName": GLOBAL_PLACE }));
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES (9, 67, 7, 'harness', 9, 'w1-w2', 'stopped', 0, 5, 'work')"#,
      vec![],
    )
    .await;

  for (number, said, expects) in [
    (51_i64, "the release\n#60", "already come"),
    (52, "the release\n#999", "does not hold"),
    (53, "the release\n#999:deploy", "does not hold"),
  ] {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
    );
    let ask = stand_an_ask(&scratch, number, "coder-a", 950 + number).await;

    take::answered(db, &vars, &front, &service, ask.question, WAIT, Some(said))
      .await
      .expect("the answer was read");

    let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
    assert_eq!(settled.outcome.as_deref(), Some("refused"), "{said}");
    assert!(settled.why.unwrap_or_default().contains(expects), "{said}");
    assert!(peers.merged(number).is_none(), "{said} writes nothing on the item");
  }

  // The same answer naming that item is taken: its old stop is nobody's end, so its work has not come.
  peers.set(
    54,
    json!({ "id": 54, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
  );
  let ask = stand_an_ask(&scratch, 54, "coder-a", 1004).await;

  take::answered(db, &vars, &front, &service, ask.question, WAIT, Some("the release\n#67"))
    .await
    .expect("the answer was read");

  let settled = take::by_question(db, ask.question).await.expect("read").expect("the ask");
  assert_eq!(settled.outcome.as_deref(), Some("waiting"), "the wait was taken");
  let written = peers.merged(54).expect("the wait went on the item");

  assert_eq!(written["labels"][take::WAITING_FOR_LABEL], "#67");
  assert_eq!(written["labels"][WAITING_WHY_LABEL], "the release");
}

// A wait ends by itself: the thing it named having come, or being never going to come, its labels are taken off
// and the item keeps its place in the order to be asked about again. Until then no seat asks about it.
#[tokio::test]
async fn a_wait_ends_by_itself_when_what_it_named_has_come() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "enabled", "place", "rest")
         VALUES ('stopped-a', 'coder', 'claude-code', 'claude-opus-5', 0, 'todo', 0)"#,
      vec![],
    )
    .await;
  // The repository a job's work is in is its checkout's, read off the store's checkouts.
  repository(db, "w1", "/checkouts/w1", &[]).await;
  supports(db, "w1", 1).await;
  // A job of the item's repository ended after the item last changed: what a wait naming nothing waits for.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES (1, 20, 7, 'harness', 1, 'w1-w2', 'ended', 0, 20, 'work')"#,
      vec![],
    )
    .await;

  // Two items named by a wait that has jobs of its own, so the way an item's end comes through its work is read
  // beside the older one: a job that ended before the wait was given is no end of work nobody had yet asked
  // anybody to wait for, and a job still open is no end at all however many earlier runs closed.
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
                             "state", "started_at", "ended_at", "prompt")
         VALUES
           (2, 65, 7, 'harness', 2, 'w1-w2', 'stopped', 0, 5, 'work'),
           (3, 65, 7, 'harness', 3, 'w1-w2', 'running', 12, NULL, 'work'),
           (4, 66, 7, 'harness', 4, 'w1-w2', 'stopped', 0, 5, 'work'),
           (5, 66, 7, 'harness', 5, 'w1-w2', 'ended', 12, 25, 'work')"#,
      vec![],
    )
    .await;
  peers.set(60, json!({ "id": 60, "state": "done" }));
  peers.set(
    61,
    json!({ "id": 61, "state": "merged", "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": null }] }),
  );
  peers.set(62, json!({ "id": 62, "state": "merged" }));
  peers.set(63, json!({ "id": 63, "state": "open" }));
  peers.set(
    67,
    json!({ "id": 67, "state": "open", "closeRecord": [{ "repository": null, "phase": "waiting-batch", "commit": null }] }),
  );
  peers.set(65, json!({ "id": 65, "state": "open" }));
  peers.set(66, json!({ "id": 66, "state": "open" }));

  let waiting = |number: i64, parts: &str| Open {
    waiting_why: Some("waits".to_owned()),
    waiting_for: take::waits_of(parts),
    changed_at: 10,
    ..item(number, GLOBAL_PLACE)
  };
  let reads: Vec<(i64, &str, bool, &str)> = vec![
    (100, "#60", true, "the item it named came to its end"),
    (101, "#61:deploy", false, "merged, still waiting for its batch deployment"),
    (102, "#62:deploy", true, "merged and live"),
    (114, "#60:deploy", true, "done, its close live"),
    (115, "#67:deploy", false, "open again with its close still waiting for the batch"),
    (103, "#63", false, "the item it named still stands open"),
    (104, "#64", true, "the item it named is nowhere, so it can never come"),
    (105, "@stopped-a", true, "the seat it named is switched off"),
    (106, "@gone-a", true, "the seat it named is gone"),
    (107, "20", true, "the moment it named has passed"),
    (108, "9000", false, "the moment it named is still to come"),
    (109, "#60,#63", false, "all of what one answer named must come"),
    (
      112,
      "#65",
      false,
      "a job of the item named runs still, whatever of its own ended before the wait was given",
    ),
    (
      113,
      "#66",
      true,
      "the item named has no job open and its last one ended after the wait was given",
    ),
    (110, "", true, "a wait naming nothing ends when a job of its repository has ended"),
    (111, "#60,#64", true, "every thing it named has come"),
  ];

  for (number, parts, over, why) in reads {
    peers.set(
      number,
      json!({ "id": number, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1" }),
    );
    let read = standing(vec![waiting(number, parts)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);

    let house = tempfile::TempDir::new().unwrap();
    let own = crate::support::grounds::front_on(db, house.path());
    take::pass(db, &vars, &own, &read, 30).await.expect("the take looked");

    let cleared = peers.merged(number);

    assert_eq!(
      cleared.is_some_and(|body| body["labels"][WAITING_WHY_LABEL].is_null()
        && body["labels"][take::WAITING_FOR_LABEL].is_null()),
      over,
      "{why}"
    );
  }
}

// A seat whose engine serves all of its runs at once asks for nothing, and the standing says so under the code a
// screen has fixed words for.
#[tokio::test]
async fn a_seat_whose_engine_is_full_asks_nothing_and_the_reason_names_the_server() {
  use agency_jobs::watches::queue_idle;

  let mut read = standing(vec![item(80, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  read.limited = ["coder-a".to_owned()].into_iter().collect();

  let idle: Vec<&RoleAgent> = vec![];
  let why = queue_idle::why_waiting(&read, &read.open[0], &idle);

  assert_eq!(why.kind, take::CODE_LIMIT, "the item waits on the server its model runs on");

  // And it is the seat's own reason beside it, so a screen can say the one sentence for both.
  let standing = queue_idle::reasons(&read);
  assert!(
    standing
      .iter()
      .any(|one| one.code == take::CODE_LIMIT && one.subject == "agent:coder-a"),
    "{standing:?}"
  );
}

// ── stage waits: a stage naming no agent waiting for its supervisor ───────────────────────────────────────────

// A live job at its implementation stage with its stage seats kept as `stages` names, ready to have a stage moved.
async fn stage_job(scratch: &Scratch, job: i64, item: i64, stages: Value) {
  let pipeline = agency_jobs::pipeline_graph::default();
  let plan = ["one", "two", "three"];
  let nodes = agency_jobs::pipeline_graph::Progress::from_stage(&pipeline, Some(2), plan.len()).unwrap();
  let seats = json!({ "place": GLOBAL_PLACE, "account": ACCOUNT, "stages": stages });

  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name",
           "state", "started_at", "prompt", "review_stages", "review_stage", "review_step", "stage_seats",
           "review_nodes")
         VALUES ($1, $2, 77, 'harness', $1, 'worker-stage', 'running', 0, 'work', $3, 2, 'work', $4, $5)"#,
      vec![
        job.into(),
        item.into(),
        serde_json::to_string(&plan).unwrap().into(),
        seats.to_string().into(),
        serde_json::to_string(&nodes).unwrap().into(),
      ],
    )
    .await;
}

// A stage wait as the job writes it when its stage names no agent.
fn a_stage_wait(job: i64, item: i64, key: &str) -> agency_jobs::queue::stage_waits::StageWait {
  agency_jobs::queue::stage_waits::StageWait {
    job,
    item,
    key: key.to_owned(),
    role: "coder".to_owned(),
    model: None,
    place: GLOBAL_PLACE.to_owned(),
    account: Some(ACCOUNT),
    node: None,
    since: 1,
    question: None,
    waited_at: None,
  }
}

// A free seat asks its supervisor about a stage waiting for a seat before the top item of its place, with the job
// number, the stage key and the role in its words, and the wait keeps the question it was asked.
#[tokio::test]
async fn a_free_seat_asks_for_a_waiting_stage_before_the_top_item() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let wait = a_stage_wait(71, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the stage wait is asked about before the top item");
  assert_eq!(asked[0]["askerName"], "coder-a");
  assert_eq!(asked[0]["itemId"], 41);

  let text = asked[0]["text"].as_str().unwrap_or_default();

  assert!(
    text.contains("Job#41") && text.contains("implementation") && text.contains("coder"),
    "the question names the job, the stage key and the role: {text}"
  );

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("the wait stands");

  assert!(kept.question.is_some(), "the wait keeps the question the take put: {kept:?}");
  assert_eq!(take::open(db).await.unwrap().len(), 1, "one ask stands");

  let told = peers.told("queue-ask:coder-a");

  assert!(
    told
      .iter()
      .any(|notice| notice["summary"].as_str().unwrap_or_default().contains("implementation")),
    "the seat's notice names the stage: {told:?}"
  );
}

// A stage waiting for a seat is asked about even when no open item names the seat's account: the wait's own
// account is what its seat takes, so the take need not find it through an open item's account.
#[tokio::test]
async fn a_waiting_stage_is_asked_about_when_no_open_item_names_its_account() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "stage job", "roomId": 9 }));

  let wait = a_stage_wait(71, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let mut read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  read.accounts.clear();

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the stage wait is asked about with no open item");
  assert_eq!(asked[0]["askerName"], "coder-a");
  assert_eq!(asked[0]["itemId"], 41);

  let kept = agency_jobs::queue::stage_waits::read(db, 71, "implementation")
    .await
    .unwrap()
    .expect("the wait stands");

  assert!(kept.question.is_some(), "the wait keeps the question the take put: {kept:?}");
}

// A seat of another role, another place, another model or another node is asked for no stage wait, and with no item
// open it asks nothing at all.
#[tokio::test]
async fn a_seat_of_another_role_place_model_or_node_is_asked_for_no_stage_wait() {
  let mut wait = a_stage_wait(71, 41, "implementation");

  wait.model = Some("claude-opus-5".to_owned());
  wait.node = Some("node-a".to_owned());

  let mut right = seat("coder-a", Some(GLOBAL_PLACE));

  right.model = Some("claude-opus-5".to_owned());
  right.home_node = Some("node-a".to_owned());
  assert!(take::serves_stage(&right, &wait), "the matching seat takes it");

  let mut role = right.clone();
  role.role = "reviewer".to_owned();
  assert!(!take::serves_stage(&role, &wait), "another role");

  let mut place = right.clone();
  place.place = Some("project-3".to_owned());
  assert!(!take::serves_stage(&place, &wait), "another place");

  let mut model = right.clone();
  model.model = Some("deepseek-flash".to_owned());
  assert!(!take::serves_stage(&model, &wait), "another model");

  let mut node = right.clone();
  node.home_node = Some("node-b".to_owned());
  assert!(!take::serves_stage(&node, &wait), "another node");

  let mut account = right.clone();
  account.owner_account = Some(ACCOUNT + 1);
  assert!(!take::serves_stage(&account, &wait), "another account than the wait's");

  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 71, 41, json!({})).await;
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![], vec![role, place, model, node]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert!(
    peers.bodies("POST /questions").is_empty(),
    "no seat that cannot take the stage asks about it"
  );
}

// A `start` answer gives the waiting stage the agent of the seat that asked, writes it through the job's lease,
// records the ask `seated` and forgets the wait.
#[tokio::test]
async fn a_start_answer_gives_a_waiting_stage_the_seat_that_asked() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 72, 42, json!({})).await;
  peers.set(42, json!({ "id": 42, "state": "leased", "title": "stage job", "labels": {} }));

  let mut wait = a_stage_wait(72, 42, "implementation");

  wait.question = Some(7);
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  stand_an_ask(&scratch, 42, "coder-a", 7).await;

  let house = tempfile::TempDir::new().unwrap();
  let ground = crate::support::grounds::ground_with(db.clone(), house.path(), &vars);
  let front =
    Arc::new(agency_server::control::Front::new("test-front".to_owned(), Arc::new(ground)).unwrap());
  let service = JobService::of(&vars).expect("a job service");

  assert!(
    take::answered(db, &vars, &front, &service, 7, START, None)
      .await
      .expect("the answer is carried out")
  );

  let ask = take::by_question(db, 7).await.unwrap().unwrap();

  assert_eq!((ask.state.as_str(), ask.outcome.as_deref()), ("seated", Some("seated")));
  assert!(
    agency_jobs::queue::stage_waits::read(db, 72, "implementation").await.unwrap().is_none(),
    "the wait is forgotten once the stage has its agent"
  );

  let row = store::one(db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = 72"#, vec![])
    .await
    .unwrap()
    .unwrap();
  let seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  assert_eq!(seats["stages"]["implementation"]["agent"], "coder-a", "{seats}");

  let merged = peers.merged(42).expect("the stage label is written through the job's lease");

  assert_eq!(merged["labels"]["agent-implementation"], "coder-a", "{merged}");
}

// A `wait` answer leaves the stage waiting, writes no label on the item, and asks the supervisor again only once
// the span has passed.
#[tokio::test]
async fn a_wait_answer_leaves_a_stage_waiting_and_asks_again_after_its_span() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(&scratch, 74, 44, json!({})).await;
  peers.set(44, json!({ "id": 44, "state": "leased", "title": "stage job", "roomId": 5 }));

  let mut wait = a_stage_wait(74, 44, "verification");

  wait.question = Some(8);
  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();
  stand_an_ask(&scratch, 44, "coder-a", 8).await;

  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());
  let service = JobService::of(&vars).expect("a job service");

  assert!(
    take::answered(db, &vars, &own, &service, 8, WAIT, Some("the verifier is busy"))
      .await
      .expect("the answer is carried out")
  );

  let ask = take::by_question(db, 8).await.unwrap().unwrap();

  assert_eq!((ask.state.as_str(), ask.outcome.as_deref()), ("waiting", Some("waiting")));
  assert!(
    peers.merged(44).is_none(),
    "a running job's lease holds its labels fixed, so none is written"
  );

  let kept = agency_jobs::queue::stage_waits::read(db, 74, "verification")
    .await
    .unwrap()
    .expect("the wait stands");
  let waited = kept.waited_at.expect("the moment of the wait is kept");

  assert_eq!(kept.question, None, "the ask is closed: {kept:?}");

  let read = standing(vec![], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, waited)
    .await
    .expect("the take looked within the span");
  assert!(
    peers.bodies("POST /questions").is_empty(),
    "the stage is not asked about again within the span"
  );

  let span = policy::queue_idle::QUEUE_IDLE.ask_again_seconds.saturating_mul(1000);

  take::pass(db, &vars, &own, &read, waited + span + 1)
    .await
    .expect("the take looked past the span");
  assert_eq!(
    peers.bodies("POST /questions").len(),
    1,
    "the stage is asked about again once the span passed"
  );
}

// A seat promised to a moved stage asks for neither an item nor another job's stage until the job holds it, and
// asks as usual once its active request names it.
#[tokio::test]
async fn a_seat_promised_to_a_moved_stage_asks_for_nothing_until_the_job_holds_it() {
  let peers = Peers::default();
  let vars = stand(&peers).await;
  let scratch = Scratch::new().await;
  let db = scratch.db();

  seat_row(&scratch, "coder-a", true).await;
  stage_job(
    &scratch,
    73,
    43,
    json!({ "implementation": { "agent": "coder-a", "model": null, "role": "coder" } }),
  )
  .await;
  stage_job(&scratch, 75, 41, json!({})).await;

  peers.set(
    30,
    json!({ "id": 30, "state": "open", "queueName": GLOBAL_PLACE, "assigneeName": "w1", "roomId": 5 }),
  );
  peers.set(41, json!({ "id": 41, "state": "leased", "title": "other stage", "roomId": 5 }));

  let wait = a_stage_wait(75, 41, "implementation");

  agency_jobs::queue::stage_waits::write(db, &wait).await.unwrap();

  let read = standing(vec![item(30, GLOBAL_PLACE)], vec![seat("coder-a", Some(GLOBAL_PLACE))]);
  let house = tempfile::TempDir::new().unwrap();
  let own = crate::support::grounds::front_on(db, house.path());

  take::pass(db, &vars, &own, &read, now_ms()).await.expect("the take looked");

  assert!(
    peers.bodies("POST /questions").is_empty(),
    "the seat promised to job 73 asks about neither the item nor the other job's stage"
  );
  assert!(take::open(db).await.unwrap().is_empty(), "no ask stands");

  scratch
    .run(
      r#"INSERT INTO "role_slot_requests" ("token", "request_key", "owner", "source", "role", "path", "provider",
           "model", "effort", "capacity", "state", "enqueued_at", "class", "seat")
         VALUES ('held-a', 'held-a', 'job-73', 'job', 'coder', '/checkouts/', 'deepseek', 'deepseek-flash', '',
           1, 'active', 0, 'foreground', 'coder-a')"#,
      vec![],
    )
    .await;

  take::pass(db, &vars, &own, &read, now_ms())
    .await
    .expect("the take looked once the job holds the seat");

  let asked = peers.bodies("POST /questions");

  assert_eq!(asked.len(), 1, "the seat asks as usual once its request names it");
  assert_eq!(asked[0]["itemId"], 41, "the oldest stage wait of another job is asked first");
}
