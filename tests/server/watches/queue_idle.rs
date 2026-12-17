//! The queue's minute pass (docs/agent-control.md, 「An item's change is told to its orderer」, 「Every queue
//! notice carries the queue's standing」): an open item whose `agent` or `role` label no launch takes told once
//! for each label, at once as the owner changes an agent; a draft awaiting approval told once to the supervisor
//! that ordered it, in its room or its parent's up the `raised-by` chain; a held item every item it waits on has
//! ended told once to its orderer while it stays held; the standing's reasons, which say why each waiting item
//! and each free seat does not start; and an item whose notices are switched off told of by none of these.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use agency_jobs::watches::queue_idle::{
  DRAFT_TOLD_PREFIX, Draft, Open, Resting, Standing, approval_instruction, draft_of, drafts_due, held,
  idle_agents, reasons, unlaunchable,
};
use agency_server::agent_roles::job_role;
use agency_server::queue::orderer::Orderer;
use agency_server::role_agents::RoleAgent;
use agency_server::watches::machine::{LaunchHeld, tell_launch_held};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::Uri;
use axum::response::IntoResponse;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::support::rows::{repository, seats, supports};
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

// The pass with no gate deployed and no node service to read the machine by, so a word for a job goes as written
// and the machine is never short. The front stands on a home of the pass's own, taken down with it.
async fn pass(
  db: &sea_orm::DatabaseConnection,
  vars: &std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
  let home = tempfile::TempDir::new().unwrap();
  let front = crate::support::grounds::front_on(db, home.path());

  agency_jobs::watches::queue_idle::pass(
    db,
    vars,
    &crate::support::gates::none(),
    std::path::Path::new("/nonexistent"),
    &agency_server::peers::node::NoNodeService,
    &front,
  )
  .await
}

// The account the items and the seats of these tests are for, whose seats its items alone take.
const ACCOUNT: i64 = 7;

fn open(id: i64, assignee: Option<&str>) -> Open {
  Open {
    id,
    title: format!("item {id}"),
    assignee: assignee.map(str::to_owned),
    queue: "todo".to_owned(),
    account: Some(ACCOUNT),
    ..Open::default()
  }
}

fn room(room: Option<i64>) -> Orderer {
  Orderer {
    room,
    requester: None,
    ordered_by: None,
  }
}

fn standing(open: Vec<Open>, free: &[&str]) -> Standing {
  Standing {
    accounts: [ACCOUNT].into(),
    open,
    free: free.iter().map(|name| (*name).to_owned()).collect(),
    known: ["w1", "w2", "worker"].map(str::to_owned).to_vec(),
    host: Some("worker".to_owned()),
    ..Standing::default()
  }
}

// An agent of a role on a road of Claude Code's, switched on, the account's the items are for.
fn agent(name: &str, role: &str, model: &str) -> RoleAgent {
  RoleAgent {
    account: None,
    name: name.to_owned(),
    label: None,
    role: role.to_owned(),
    owner_account: Some(ACCOUNT),
    owner_unit: None,
    home_node: None,
    provider: Some("claude-code".to_owned()),
    model: Some(model.to_owned()),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
    enabled: true,
    keeps_cache: false,
    place: Some("todo".to_owned()),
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

fn coder(name: &str, model: &str) -> RoleAgent {
  agent(name, "coder", model)
}

// An open item of the coder role on the checkout w1.
fn for_coder(id: i64) -> Open {
  Open {
    role: Some("coder".to_owned()),
    ..open(id, Some("w1"))
  }
}

// An agent that cannot be used now is no idle agent, the standing lists it with its reason, and an item only it
// could take says so; one free agent with nothing to take is kept as such, an idle one by the items it could take.
#[test]
fn an_agent_that_cannot_be_used_is_listed_with_its_reason_and_its_items_wait_on_it() {
  use agency_jobs::watches::queue_idle::why_waiting;

  let mut held = Standing {
    agents: vec![coder("coder-a", "opus"), agent("writer-a", "writer", "opus")],
    roles: vec!["coder".to_owned(), "writer".to_owned()],
    ..standing(vec![for_coder(1)], &["w1"])
  };

  held
    .unusable
    .insert("coder-a".to_owned(), "the engine of opus stands aside: loading".to_owned());

  assert!(idle(&held).is_empty());

  let why = why_waiting(&held, &held.open[0], &[]);

  assert_eq!(why.kind, "agents_unusable");
  assert!(why.must_be_mended(), "a seat that cannot be used is told to its orderer");
  assert!(why.text.contains("coder-a (the engine of opus stands aside: loading)"), "{}", why.text);

  let kept: Vec<(String, String)> =
    reasons(&held).into_iter().map(|reason| (reason.subject, reason.kind)).collect();

  assert_eq!(
    kept,
    [
      ("item:1".to_owned(), "item".to_owned()),
      ("agent:coder-a".to_owned(), "agent".to_owned()),
      ("agent:writer-a".to_owned(), "agent".to_owned()),
    ],
    "the writer can be used and has nothing to take"
  );

  held.unusable.clear();

  let kinds: Vec<String> = reasons(&held).into_iter().map(|reason| reason.kind).collect();

  assert_eq!(kinds, ["item", "idle", "agent"]);
}

// A seat at rest takes no work of its own: it is no idle agent, is never told to the owner as one with nothing to
// take, keeps a reason row that says it rests, and the item only it could take waits on the switch under a code of
// its own that is no lack of room. An engine serving all of its runs at once is still the reason its row gives
// first, since that is the one a screen has fixed words for (docs/role-agents.md, 「A seat at rest」).
#[test]
fn a_seat_at_rest_is_no_idle_agent_and_its_item_waits_on_the_switch() {
  use agency_jobs::watches::queue_idle::why_waiting;

  let mut resting = coder("coder-a", "opus");

  resting.rest = true;

  let mut held = standing(vec![for_coder(1)], &["w1"]);

  held.agents = vec![resting];
  held.roles = vec!["coder".to_owned()];

  assert!(!held.free_agent(&held.agents[0]), "a seat at rest takes nothing of its own");
  assert!(idle(&held).is_empty(), "no idle agent, however many items it could take");

  let why = why_waiting(&held, &held.open[0], &[]);

  assert_eq!(why.kind, "agents_resting");
  assert!(!why.must_be_mended(), "the owner's switch is no reason to tell anyone");
  assert_eq!(why.text, "every seat that could take it is at rest: coder-a");

  let kept: Vec<(String, String)> =
    reasons(&held).into_iter().map(|reason| (reason.subject, reason.code)).collect();

  assert_eq!(
    kept,
    [
      ("item:1".to_owned(), "agents_resting".to_owned()),
      ("agent:coder-a".to_owned(), "at-rest".to_owned()),
    ],
    "the seat's own row says it rests, never that it is idle or has nothing to take"
  );

  held.limited.insert("coder-a".to_owned());

  let rows: Vec<(String, String)> =
    reasons(&held).into_iter().map(|reason| (reason.subject, reason.code)).collect();

  assert_eq!(
    rows,
    [
      ("item:1".to_owned(), "server-concurrency".to_owned()),
      ("agent:coder-a".to_owned(), "server-concurrency".to_owned()),
    ],
    "the engine's own ceiling is named before the switch, on the seat's row and on the item's"
  );
}

// What the minute pass tells an orderer of (docs/agent-control.md, 「A waiting item whose reason someone must mend
// is told to its orderer」): only a reason nobody outside the queue can leave unmended. Every seat at work, every
// seat at rest, an engine serving all of its runs, the machine holding no room and an item standing behind others in
// the order pass by themselves, since a free seat asks for the top item of its place on its own.
#[test]
fn only_a_reason_someone_outside_must_be_told_to_the_orderer() {
  use agency_jobs::queue::take;
  use agency_jobs::watches::queue_idle::why_waiting;

  // One coder seat of the global place, its road standing, and an item of its role a checkout stands free for.
  fn one_coder() -> Standing {
    let mut held = standing(vec![for_coder(1)], &["w1"]);

    held.agents = vec![coder("coder-a", "opus")];
    held.roles = vec!["coder".to_owned()];
    held
  }

  let road_blocked = {
    let mut held = one_coder();

    held.unusable.insert("coder-a".to_owned(), "its road is blocked".to_owned());
    held
  };
  let no_seat_takes_it = {
    let mut held = one_coder();

    held.open[0].model = Some("a-model-nobody-runs".to_owned());
    held
  };
  let every_seat_rests = {
    let mut held = one_coder();

    held.agents[0].rest = true;
    held
  };
  let engine_full = {
    let mut held = one_coder();

    held.limited.insert("coder-a".to_owned());
    held
  };
  let no_room = {
    let mut held = one_coder();

    held.machine_held.push("the machine's memory is full".to_owned());
    held
  };

  let no_checkout = {
    let mut held = standing(vec![for_coder(1)], &[]);

    held.roles = vec!["coder".to_owned()];
    held
  };

  let cases: Vec<(Standing, &str, bool, &str)> = vec![
    (no_checkout, "no_checkout", true, "no checkout it may go to can come"),
    (
      road_blocked,
      "agents_unusable",
      true,
      "every seat that could take it cannot be used now",
    ),
    (
      no_seat_takes_it,
      take::CODE_NO_SEAT,
      false,
      "no seat takes it: the notice of its own label tells it once, so not from here",
    ),
    (
      one_coder(),
      "agents_busy",
      false,
      "the seats are at work, and a free one asks again by itself",
    ),
    (
      every_seat_rests,
      "agents_resting",
      false,
      "the owner's own switch is no notice for anyone",
    ),
    (
      engine_full,
      take::CODE_LIMIT,
      false,
      "an engine serving all of its runs frees on its own",
    ),
    (no_room, take::CODE_ROOM, false, "the machine's room returns when a job ends"),
  ];

  for (held, kind, told, why) in cases {
    let none_idle: Vec<&RoleAgent> = vec![];
    let said = why_waiting(&held, &held.open[0], &none_idle);

    assert_eq!(said.kind, kind, "{why}");
    assert_eq!(said.must_be_mended(), told, "{why}: {}", said.text);
  }

  // An item a free seat could take this minute waits on nothing but its turn at asking.
  let held = one_coder();
  let idle: Vec<&RoleAgent> = vec![&held.agents[0]];
  let said = why_waiting(&held, &held.open[0], &idle);

  assert_eq!(said.kind, "could_start", "{}", said.text);
  assert!(!said.must_be_mended(), "a seat that could take it now is no reason to tell anyone");
}

// Where one seat rests and another holds the item as a run at work, the item waits on the seat that could still
// ask: the resting one is named nowhere in the reason, which would else tell the owner to wait for a run that is
// not running (docs/role-agents.md, 「A seat at rest」).
#[test]
fn a_resting_seat_is_never_named_busy_beside_the_seat_that_holds_the_item() {
  use agency_jobs::watches::queue_idle::why_waiting;

  let mut held = coders(vec![for_coder(1)], &["coder-b"]);

  held.roles = vec!["coder".to_owned()];
  held.agents[0].rest = true;

  let why = why_waiting(&held, &held.open[0], &[]);

  assert_eq!(why.kind, "agents_busy");
  assert!(
    why.text.contains("coder-b") && !why.text.contains("coder-a"),
    "the resting seat is no busy one: {}",
    why.text
  );
}

// While the machine holds launches, an item nothing else stops says the machine has no room for a launch, with
// each reason's own figure, under a code of its own that a screen has fixed words for
// (docs/agent-control.md, 「A launch waits for room」).
#[test]
fn an_item_waits_on_the_machine_s_room_with_each_figure_under_its_own_code() {
  use agency_jobs::watches::queue_idle::why_waiting;

  let mut held = Standing {
    agents: vec![coder("coder-a", "opus")],
    roles: vec!["coder".to_owned()],
    machine_held: vec!["available memory 3GB < 4GB".to_owned(), "jobs in progress 8 >= 8".to_owned()],
    held_off: vec![],
    ..standing(vec![for_coder(1)], &["w1"])
  };
  let short = why_waiting(&held, &held.open[0], &[]);

  assert_eq!(short.kind, agency_jobs::queue::take::CODE_ROOM, "{short:?}");
  assert!(
    short.text.contains("available memory 3GB < 4GB") && short.text.contains("jobs in progress 8 >= 8"),
    "{}",
    short.text
  );

  held.machine_held.clear();

  assert_ne!(
    why_waiting(&held, &held.open[0], &[]).kind,
    agency_jobs::queue::take::CODE_ROOM,
    "the room having returned, the item is not said to wait on it"
  );
}

// Each idle agent by name with the items it could take, in the order they are told.
fn idle(standing: &Standing) -> Vec<(String, Vec<i64>)> {
  idle_agents(standing)
    .iter()
    .map(|idle| (idle.agent.name.clone(), idle.items.iter().map(|item| item.id).collect()))
    .collect()
}

#[test]
fn a_checkout_is_free_for_an_item_naming_it_its_repository_or_none_as_the_worker_checkout() {
  let mut support_free = standing(vec![], &["w1-w2"]);

  assert!(!support_free.free_for(Some("w1")), "a base of another repository, whatever its name");
  support_free.repositories = BTreeMap::from([("w1-w2".to_owned(), "w1".to_owned())]);
  assert!(support_free.free_for(Some("w1")), "its support worktree free");

  assert!(!standing(vec![], &["w1"]).free_for(Some("w2")), "another repository's free checkout");
  assert!(
    !standing(vec![], &["w1"]).free_for(None),
    "naming none while the worker checkout is held"
  );
  assert!(standing(vec![], &["w1", "worker"]).free_for(None));

  let no_host = Standing {
    host: None,
    ..standing(vec![], &["w1", "worker"])
  };
  assert!(
    no_host.free_for(None),
    "naming none where no repository takes host work: its launch adds one, an empty workbench"
  );
}

// A checkout is free as an assignment reads it: a hold stands on it as much as a job, the hold its item was
// assigned again after let go first.
#[tokio::test]
async fn a_checkout_a_hold_stands_on_is_not_free() {
  let scratch = Scratch::new().await;
  let db = scratch.db();

  repository(db, "w1", "/checkouts/w1", &[]).await;
  supports(db, "w1", 1).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 30, 'left', 'w1', 'held', 0, 0), (2, 31, 'left', 'w1-w2', 'held', 0, 0),
                (3, 31, 'harness', 'w1', 'released', 1, 1)"#,
      vec![],
    )
    .await;

  let standing = held(db, &agency_server::peers::node::NoNodeService, vec![open(1, Some("w1"))])
    .await
    .unwrap();

  assert_eq!(standing.free, ["w1-w2"], "the base held, the support worktree's hold let go");
  assert!(standing.free_for(Some("w1")));
}

// A repository whose base stands on this machine counts as free with every checkout held, the machine's room being
// a reason of its own rather than a checkout wanting; one whose base stands on a work node waits for its checkout
// there.
#[tokio::test]
async fn a_repository_on_this_machine_counts_as_free_and_the_machine_s_room_is_its_own_reason() {
  let scratch = Scratch::new().await;
  let db = scratch.db();

  repository(db, "grown", "/checkouts/grown", &[]).await;
  supports(db, "grown", 1).await;
  repository(db, "noded", "/checkouts/noded", &[("node", "n1".into())]).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (1, 30, 'left', 'grown-w2', 'held', 0, 0), (2, 31, 'left', 'noded', 'held', 0, 0)"#,
      vec![],
    )
    .await;

  let standing = held(db, &agency_server::peers::node::NoNodeService, vec![]).await.unwrap();

  assert!(standing.free_for(Some("grown")) && !standing.free_for(Some("noded")));

  tell_launch_held(
    db,
    &LaunchHeld {
      at: 1,
      held: vec!["available memory 3GB < 4GB".to_owned()],
    },
  )
  .await
  .unwrap();

  let standing = held(db, &agency_server::peers::node::NoNodeService, vec![]).await.unwrap();

  assert!(
    standing.free_for(Some("grown")),
    "a machine short of room is said as its own reason, never as a checkout wanting"
  );
  assert_eq!(
    standing.machine_held,
    ["available memory 3GB < 4GB".to_owned()],
    "the standing carries the machine's own reason with its figure, which is what an item's line says while the
     machine is short"
  );
}

#[test]
fn an_agent_switched_on_on_a_road_carrying_no_run_and_able_to_take_an_open_item_is_idle_with_it() {
  let base = Standing {
    agents: vec![coder("coder-a", "opus")],
    ..standing(vec![for_coder(1)], &["w1"])
  };

  assert_eq!(idle(&base), [("coder-a".to_owned(), vec![1])]);

  let not_idle = |change: &dyn Fn(&mut Standing), why: &str| {
    let mut changed = base.clone();

    change(&mut changed);
    assert!(idle(&changed).is_empty(), "{why}");
  };

  not_idle(&|held| held.carrying = vec!["coder-a".to_owned()], "it carries a run");
  not_idle(
    &|held| {
      held
        .unusable
        .insert("coder-a".to_owned(), "its home node n1 is not connected".to_owned());
    },
    "it cannot be used now",
  );
  not_idle(&|held| held.agents[0].enabled = false, "switched off");
  not_idle(
    &|held| held.agents[0].owner_account = Some(65),
    "another account's seat than the item's",
  );
  not_idle(&|held| held.agents[0].provider = None, "its road names no provider");
  not_idle(&|held| held.agents[0].model = None, "its road names no model");
  not_idle(&|held| held.open[0].role = Some("worker".to_owned()), "the item is for another role");
  not_idle(&|held| held.open[0].agent = Some("coder-b".to_owned()), "the item names another agent");
  not_idle(&|held| held.open[0].model = Some("gpt".to_owned()), "a model its road does not run");
  not_idle(&|held| held.free.clear(), "no checkout the item may go to is free");

  let mut on_its_model = base.clone();

  on_its_model.open[0].model = Some("claude-code/opus".to_owned());
  assert_eq!(idle(&on_its_model).len(), 1, "its model named with its provider");

  // An item naming the agent is its whatever its role label says: the job runs as its agent's role.
  let mut named = base.clone();

  named.open[0].role = Some("worker".to_owned());
  named.open[0].agent = Some("coder-a".to_owned());
  named.open[0].model = Some("gpt".to_owned());
  assert_eq!(idle(&named), [("coder-a".to_owned(), vec![1])]);
}

#[test]
fn an_idle_agent_s_items_stand_in_the_queue_s_order_and_an_item_naming_no_agent_or_model_goes_to_any() {
  let placed = |id: i64, priority: i64, position: i64| Open {
    priority,
    position,
    ..for_coder(id)
  };
  let held = Standing {
    agents: vec![
      coder("coder-a", "opus"),
      coder("coder-b", "local"),
      agent("worker-a", job_role(), "opus"),
    ],
    ..standing(
      vec![placed(7, 0, 2), placed(5, 0, 2), placed(6, 0, 1), placed(9, -1, 5), open(4, Some("w1"))],
      &["w1"],
    )
  };

  assert_eq!(
    idle(&held),
    [
      ("coder-a".to_owned(), vec![9, 6, 5, 7]),
      ("coder-b".to_owned(), vec![9, 6, 5, 7]),
      ("worker-a".to_owned(), vec![4]),
    ],
    "the lowest priority (a negative one first), then the earliest place, then the lowest number; an item naming no role is the job \
     role's"
  );
}

#[test]
fn an_item_whose_assignee_is_no_checkout_is_unlaunchable_and_no_agent_could_take_it() {
  let stuck = Standing {
    agents: vec![agent("worker-a", job_role(), "opus")],
    ..standing(vec![open(1, Some("gone")), open(2, Some("w1")), open(3, None)], &["w1"])
  };

  assert_eq!(unlaunchable(&stuck), vec![&open(1, Some("gone"))]);
  assert_eq!(idle(&stuck), [("worker-a".to_owned(), vec![2])]);
}

#[test]
fn a_draft_names_who_raised_it_its_parent_and_its_own_room() {
  let derived = draft_of(&json!({
    "id": 2433, "title": "a follow-up", "state": "draft", "brief": "do it",
    "labels": { "raised-by": "2432", "ordered-by": "supervisor-a" },
    "requesterName": "chat", "assigneeName": "w1",
  }))
  .unwrap();

  assert_eq!(
    (
      derived.parent,
      derived.raised_by.as_deref(),
      derived.room,
      derived.repository.as_deref(),
      derived.ordered_by.as_deref()
    ),
    (Some(2432), Some("Job#2432"), None, Some("w1"), Some("supervisor-a"))
  );

  let asked =
    draft_of(&json!({ "id": 7, "title": "asked", "requesterName": "member", "roomId": 5 })).unwrap();

  assert_eq!(
    (asked.parent, asked.raised_by.as_deref(), asked.room, asked.ordered_by.as_deref()),
    (None, Some("member"), Some(5), None),
    "an item carrying no `ordered-by` label names no supervisor to speak it"
  );
  assert_eq!(draft_of(&json!({ "labels": { "raised-by": 12 } })), None, "a member with no number");
  assert_eq!(
    drafts_due(&[derived.clone(), asked], &BTreeSet::from([7])),
    vec![&derived],
    "a draft already told is not due"
  );
}

#[test]
fn a_draft_is_told_as_one_line_with_its_kind_event_who_raised_it_and_where() {
  let draft = Draft {
    id: 2434,
    raised_by: Some("Job#2432".to_owned()),
    parent: Some(2432),
    repository: Some("w1".to_owned()),
    room: None,
    ordered_by: Some("supervisor-a".to_owned()),
  };
  let told = approval_instruction(&draft, &room(Some(-9_000_000_000_003)));

  assert_eq!(told["sort"], "job");
  assert_eq!(told["kind"], "item-awaits-approval:2434");
  assert_eq!(told["events"], json!(["item-awaits-approval:#2434"]));
  assert_eq!(told["room"], json!(-9_000_000_000_003_i64));
  assert_eq!(told["said"]["order"], "Job#2434 draft awaits approval: raised by Job#2432, w1");
  assert_eq!(
    approval_instruction(&draft, &room(None))["room"],
    Value::Null,
    "the owner's private room"
  );
}

type Calls = Arc<Mutex<Vec<(String, Value)>>>;
type Drafts = Arc<Mutex<Vec<Value>>>;

#[derive(Clone, Default)]
struct Peers {
  calls: Calls,
  drafts: Drafts,
}

// The job service and the receiver in one: two queues, one paused, the open items across them, the drafts
// a test sets and the parents the drafts name; every call kept.
async fn stand_in(State(peers): State<Peers>, uri: Uri, body: Bytes) -> axum::response::Response {
  peers
    .calls
    .lock()
    .unwrap()
    .push((uri.path().to_owned(), serde_json::from_slice(&body).unwrap_or(Value::Null)));

  if uri.path() == "/items" && uri.query().is_some_and(|query| query.contains("state=draft")) {
    return axum::Json(json!({ "items": *peers.drafts.lock().unwrap(), "more": false })).into_response();
  }

  // The parents: 30 asked in a room, 31 raised by 30 and naming none, 33 and 34 raising each other.
  match uri.path() {
    "/items/30" => {
      return axum::Json(json!({ "id": 30, "state": "done", "scope": "-9000000000007" })).into_response();
    }
    "/items/31" => {
      return axum::Json(json!({ "id": 31, "state": "done", "labels": { "raised-by": "30" } }))
        .into_response();
    }
    "/items/33" => {
      return axum::Json(json!({ "id": 33, "state": "done", "labels": { "raised-by": "34" } }))
        .into_response();
    }
    "/items/34" => {
      return axum::Json(json!({ "id": 34, "state": "done", "labels": { "raised-by": "33" } }))
        .into_response();
    }
    path if path.starts_with("/items/") => {
      return (axum::http::StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" })))
        .into_response();
    }
    _ => {}
  }

  match uri.path() {
    "/queues" => axum::Json(json!({
      "items": [
        { "name": "todo", "state": "open", "holds": [] },
        { "name": "later", "state": "paused", "holds": [] },
      ],
      "more": false,
    })),
    "/items" => axum::Json(json!({
      "items": [
        { "id": 11, "title": "for the free worker", "state": "open", "queueName": "todo", "assigneeName": "w1",
          "noticesOff": null },
        { "id": 12, "title": "for the busy worker", "state": "open", "queueName": "todo", "assigneeName": "w2",
          "noticesOff": null },
        { "id": 13, "title": "in a paused queue", "state": "open", "queueName": "later", "assigneeName": "w1",
          "noticesOff": null },
        { "id": 14, "title": "opened by its lane", "state": "open", "queueName": "todo", "assigneeName": "w1",
          "labels": { "lane": "pr-review" }, "scope": "-9000000000003", "noticesOff": null },
        { "id": 15, "title": "the owner's own ask", "state": "open", "queueName": "later", "assigneeName": "w1",
          "labels": { "asked-by": "owner" }, "scope": "-9000000000003", "noticesOff": null },
      ],
      "more": false,
    })),
    _ => axum::Json(json!({ "id": 1 })),
  }
  .into_response()
}

async fn stand(peers: &Peers) -> BTreeMap<String, String> {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().fallback(stand_in).with_state(peers.clone());

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  [
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address.clone()),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]
  .into()
}

// The approval instructions the stand-in was handed, in the order they came.
fn approvals(calls: &Calls) -> Vec<Value> {
  calls
    .lock()
    .unwrap()
    .iter()
    .filter(|(path, body)| {
      path == "/instructions"
        && body["kind"].as_str().is_some_and(|kind| kind.starts_with("item-awaits-approval:"))
    })
    .map(|(_, body)| body.clone())
    .collect()
}

#[tokio::test]
async fn a_draft_is_told_once_to_the_supervisor_that_ordered_it_and_never_after_it_leaves_draft() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let peers = Peers::default();
  let vars = stand(&peers).await;

  *peers.drafts.lock().unwrap() = vec![
    json!({ "id": 21, "title": "asked in a room", "state": "draft", "scope": "-9000000000005",
            "requesterName": "member", "brief": "fix the thing" }),
    json!({ "id": 22, "title": "a worker's follow-up", "state": "draft", "labels": { "raised-by": "30" },
            "assigneeName": "w1", "brief": "the follow-up" }),
    json!({ "id": 23, "title": "a follow-up of a follow-up", "state": "draft",
            "labels": { "raised-by": "31" } }),
    json!({ "id": 24, "title": "naming nothing", "state": "draft" }),
    json!({ "id": 25, "title": "its parent gone", "state": "draft", "labels": { "raised-by": "32" } }),
    json!({ "id": 26, "title": "a chain going round", "state": "draft", "labels": { "raised-by": "33" } }),
  ];

  pass(db, &vars).await.unwrap();

  let told = approvals(&peers.calls);
  let by_item: BTreeMap<String, (Value, Value)> = told
    .iter()
    .map(|body| (body["kind"].as_str().unwrap().to_owned(), (body["room"].clone(), body["sort"].clone())))
    .collect();

  assert_eq!(told.len(), 6, "each draft told once: {told:?}");
  assert_eq!(
    by_item,
    BTreeMap::from([
      ("item-awaits-approval:21".to_owned(), (json!(-9_000_000_000_005_i64), json!("job"))),
      ("item-awaits-approval:22".to_owned(), (json!(-9_000_000_000_007_i64), json!("job"))),
      ("item-awaits-approval:23".to_owned(), (json!(-9_000_000_000_007_i64), json!("job"))),
      ("item-awaits-approval:24".to_owned(), (Value::Null, json!("job"))),
      ("item-awaits-approval:25".to_owned(), (Value::Null, json!("job"))),
      ("item-awaits-approval:26".to_owned(), (Value::Null, json!("job"))),
    ]),
    "its own room, else its parent's up the chain, else the owner's private room"
  );
  assert!(
    told
      .iter()
      .all(|body| body["events"][0].as_str().unwrap().starts_with("item-awaits-approval:#"))
  );

  // The next pass, as after a restart, tells none of them again while they stay drafts.
  pass(db, &vars).await.unwrap();
  assert_eq!(approvals(&peers.calls).len(), 6, "told once");

  // An approved draft leaves `draft`: its row let go, and it is told nothing more.
  peers.drafts.lock().unwrap().retain(|draft| draft["id"] != 21);
  pass(db, &vars).await.unwrap();
  assert_eq!(approvals(&peers.calls).len(), 6, "an item that left draft is told nothing");

  let rows = |key: String| async move { agency_server::queue::settings::get(db, &key).await.unwrap() };

  assert_eq!(rows(format!("{DRAFT_TOLD_PREFIX}21")).await, None, "its row let go");
  assert!(rows(format!("{DRAFT_TOLD_PREFIX}22")).await.is_some(), "a standing draft's row kept");

  // A new draft is told on the next pass.
  peers
    .drafts
    .lock()
    .unwrap()
    .push(json!({ "id": 27, "title": "a new one", "state": "draft", "roomId": 9 }));
  pass(db, &vars).await.unwrap();

  let told = approvals(&peers.calls);

  assert_eq!(told.len(), 7);
  assert_eq!((&told[6]["kind"], &told[6]["room"]), (&json!("item-awaits-approval:27"), &json!(9)));
}

#[tokio::test]
async fn an_item_the_owner_asked_for_opens_at_once_and_is_never_told_for_approval() {
  let scratch = Scratch::new().await;
  let db = scratch.db();
  let peers = Peers::default();
  let vars = stand(&peers).await;

  // The open items the stand-in serves carry one the owner's ask opened; no draft stands.
  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  assert!(approvals(&peers.calls).is_empty(), "{:?}", approvals(&peers.calls));
  assert!(
    peers.calls.lock().unwrap().iter().any(|(path, _)| path == "/items"),
    "the pass read the job service"
  );
}

// The kinds of the instructions the stand-in was handed, each with its room, in the order they came.
fn kinds(peers: &crate::support::peers::Peers) -> Vec<(String, Value)> {
  peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .map(|body| (body["kind"].as_str().unwrap_or_default().to_owned(), body["room"].clone()))
    .collect()
}

// The order of the last instruction of a kind the stand-in was handed.
fn order_of(peers: &crate::support::peers::Peers, kind: &str) -> String {
  peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .rfind(|body| body["kind"] == kind)
    .map(|body| body["said"]["order"].as_str().unwrap_or_default().to_owned())
    .unwrap_or_default()
}

// The moment an agent was first seen idle set past the launch seconds, as if it had stayed idle that long.

#[tokio::test]
async fn an_item_whose_agent_label_was_refused_is_told_once_for_that_label() {
  use agency_jobs::watches::queue_idle::{AGENT_TOLD_PREFIX, agent_told_let_go, tell_agent_refused};

  use crate::support::peers::stand;

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let item = json!({ "title": "on a named agent", "scope": "-9500", "labels": { "agent": "nobody-07" } });
  let why = "Job#95 names agent=nobody-07, which is no agent the agency registers";

  assert!(tell_agent_refused(db, &vars, 95, &item, "nobody-07", why).await.unwrap());
  assert!(!tell_agent_refused(db, &vars, 95, &item, "nobody-07", why).await.unwrap(), "told once");
  assert_eq!(kinds(&peers), vec![("item-agent-refused:95".to_owned(), json!(-9500))]);

  let said = peers.lock().unwrap().instructed()[0]["said"]["order"]
    .as_str()
    .unwrap_or_default()
    .to_owned();

  assert!(said.contains("agent=nobody-07"), "{said}");

  // Another label refused is told again; a launch of the item lets the mark go.
  assert!(tell_agent_refused(db, &vars, 95, &item, "auto", why).await.unwrap());
  agent_told_let_go(db, 95).await;
  assert!(
    agency_server::queue::settings::get(db, &format!("{AGENT_TOLD_PREFIX}95"))
      .await
      .unwrap()
      .is_none()
  );
  assert_eq!(kinds(&peers).len(), 2);
}

// A held item as the job service answers it, its hold naming `waits`.
fn held_with(id: i64, reason: &str, waits: Value) -> Value {
  json!({ "id": id, "title": "after", "state": "held",
    "hold": { "reason": reason, "callerName": "lead", "at": 1, "waitsFor": waits } })
}

#[test]
fn a_held_item_whose_wait_ended_is_told_as_one_line_with_its_reason_and_each_moment() {
  let item = held_with(
    2650,
    "waits on the parser and its deployment",
    json!([
      { "item": 2649, "until": "done", "outcome": "met", "endedAt": 5 },
      { "item": 2651, "until": "live", "outcome": "unreachable", "endedAt": 6 },
    ]),
  );
  let told = agency_jobs::job_notices::wait_ended(&item, &room(Some(-9100)));
  assert_eq!(
    (&told["sort"], &told["kind"], &told["room"]),
    (&json!("job"), &json!("item-wait-ended:2650"), &json!(-9100))
  );
  assert_eq!(told["events"], json!(["item-wait-ended:#2650"]));
  assert_eq!(
    told["said"]["order"],
    "Job#2650 held (waits on the parser and its deployment), every moment it waits for has ended: Job#2649 to be \
     done (it came); Job#2651 to go live (it can no longer come: that item was dropped or merged)"
  );
}

fn on_model(id: i64, model: &str) -> Open {
  Open {
    model: Some(model.to_owned()),
    role: Some("coder".to_owned()),
    ..open(id, Some("w1"))
  }
}

// Two coders on one model and one on another, those named carrying a run.
fn coders(open: Vec<Open>, carrying: &[&str]) -> Standing {
  Standing {
    agents: vec![coder("coder-a", "opus"), coder("coder-b", "opus"), coder("coder-c", "local")],
    carrying: carrying.iter().map(|name| (*name).to_owned()).collect(),
    ..standing(open, &["w1", "w2"])
  }
}

#[test]
fn an_item_naming_a_model_no_agent_of_its_role_runs_has_no_candidate() {
  use agency_jobs::watches::queue_idle::without_candidate;
  use agency_server::role_agents::roads_held;

  let named = Open {
    agent: Some("coder-a".to_owned()),
    ..on_model(3, "gpt")
  };
  let mut held = coders(vec![on_model(1, "gpt"), on_model(2, "opus"), named, on_model(4, "local")], &[]);

  held.agents[2].enabled = false;

  assert_eq!(
    without_candidate(&held),
    vec![&on_model(1, "gpt"), &on_model(4, "local")],
    "none, or switched off"
  );
  assert!(
    idle_agents(&held).iter().all(|idle| !idle.items.contains(&&on_model(1, "gpt"))),
    "no agent could take it"
  );

  let roads = roads_held("coder", &held.agents);

  assert!(roads.contains("- coder-a: claude-code/opus\n"), "{roads}");
  assert!(roads.contains("- coder-c: claude-code/local, switched off"), "{roads}");
}

// A project's queue is served by its own seats alone: with none of the role, its item has no candidate among the
// global seats, none of them could take it, and it says its queue holds no seat.
#[test]
fn a_project_s_item_is_never_the_global_seats() {
  use agency_jobs::queue::take;
  use agency_jobs::watches::queue_idle::{why_waiting, without_candidate};

  let in_project = |id, model: &str| Open {
    queue: "project-3".to_owned(),
    ..on_model(id, model)
  };
  let mut held = coders(vec![in_project(1, "opus")], &[]);
  held.roles = vec!["coder".to_owned()];

  assert_eq!(
    without_candidate(&held),
    vec![&in_project(1, "opus")],
    "no global coder is its candidate"
  );
  assert!(idle(&held).is_empty(), "nor could take it");

  let of_its_role = Open {
    model: None,
    ..in_project(2, "opus")
  };
  let why = why_waiting(&held, &of_its_role, &[]);
  assert_eq!(
    (why.kind, why.text.as_str()),
    (take::CODE_NO_SEAT, "the queue project-3 holds no coder seat that could take it")
  );

  let mut own = coder("coder-p", "opus");
  own.place = Some("project-3".to_owned());
  held.agents.push(own);

  assert!(without_candidate(&held).is_empty(), "the project's own coder runs it");
  assert_eq!(idle(&held), [("coder-p".to_owned(), vec![1])], "and could take it");
}

#[tokio::test]
async fn an_item_whose_model_no_agent_runs_is_told_once_and_let_go_once_an_agent_runs_it() {
  use agency_jobs::watches::queue_idle::NO_CANDIDATE_TOLD_PREFIX;

  use crate::support::peers::{item, stand};

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;

  crate::support::rows::stage_roles(db).await;
  crate::support::rows::seats(db, "scout", &[("deepseek", "deepseek-flash")]).await;
  peers.lock().unwrap().queues = vec![json!({ "name": "todo", "state": "open", "holds": [] })];
  peers.lock().unwrap().items.insert(
    96,
    item(
      96,
      "open",
      json!({ "scope": "-9600", "labels": { "model": "rare-model", "role": "worker" } }),
    ),
  );

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let told: Vec<(String, Value)> = kinds(&peers)
    .into_iter()
    .filter(|(kind, _)| kind.starts_with("item-no-candidate"))
    .collect();

  assert_eq!(told, vec![("item-no-candidate:96".to_owned(), json!(-9600))], "told once, in its room");

  let order = peers
    .lock()
    .unwrap()
    .instructed()
    .iter()
    .find(|body| body["kind"] == "item-no-candidate:96")
    .unwrap()["said"]["order"]
    .as_str()
    .unwrap_or_default()
    .to_owned();

  assert_eq!(
    order,
    "Job#96 model=rare-model for scout: no agent of its queue switched on runs it; agents: - scout-01: deepseek/deepseek-flash",
    "one line"
  );
  assert_no_instruction(&order);

  // An agent of the role moved onto the model: the mark is let go.
  scratch
    .run(r#"UPDATE "role_agents" SET "provider" = 'claude-code', "model" = 'rare-model' WHERE "name" = 'scout-01'"#, vec![])
    .await;
  pass(db, &vars).await.unwrap();
  assert!(
    agency_server::queue::settings::get(db, &format!("{NO_CANDIDATE_TOLD_PREFIX}96"))
      .await
      .unwrap()
      .is_none()
  );
}

// An item's notices switched off, as the job service answers the switch.
fn switched_off() -> Value {
  json!({ "reason": "the owner sees to it", "by": "owner", "at": 1 })
}

#[tokio::test]
async fn an_item_whose_notices_are_switched_off_is_owed_no_notice_of_its_standing() {
  use crate::support::peers::{item, stand};

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let role = job_role();

  repository(db, "worker", "/checkouts/worker", &[("host", 1i64.into())]).await;
  crate::support::rows::stage_roles(db).await;
  seats(db, role, &[("claude-code", "opus")]).await;

  {
    let mut held = peers.lock().unwrap();
    let off = |extra: Value, switch: Value| {
      let mut extra = extra;

      extra["noticesOff"] = switch;
      extra
    };

    held.queues = vec![
      json!({ "name": "todo", "state": "open", "holds": [] }),
      json!({ "name": "later", "state": "paused", "holds": [] }),
    ];
    // Each pair alike but for the switch: off first, then null.
    for (id, state, extra) in [
      (120, "open", json!({ "queueName": "later" })),
      (122, "open", json!({ "labels": { "model": "rare-model" } })),
      (124, "draft", json!({})),
      (128, "open", json!({ "labels": { "agent": "nobody-07" } })),
      (130, "open", json!({ "labels": { "role": "ghost" } })),
    ] {
      held.items.insert(id, item(id, state, off(extra.clone(), switched_off())));
      held.items.insert(id + 1, item(id + 1, state, off(extra, Value::Null)));
    }
  }

  pass(db, &vars).await.unwrap();

  let told: BTreeSet<String> = kinds(&peers).into_iter().map(|(kind, _)| kind).collect();

  assert_eq!(
    told,
    BTreeSet::from(
      [
        "item-queue-paused:121",
        "item-no-candidate:123",
        "item-awaits-approval:125",
        "item-agent-refused:129",
      ]
      .map(str::to_owned)
    ),
    "only the items whose notices are on"
  );
}

#[tokio::test]
async fn an_item_naming_an_agent_or_a_role_no_launch_takes_is_told_once_and_at_once_as_an_agent_changes() {
  use agency_jobs::watches::queue_idle::agents_changed;

  use crate::support::peers::{item, stand};

  let scratch = Scratch::new().await;
  let db = scratch.db();
  let (peers, vars) = stand().await;
  let role = job_role();
  let names = |at: usize| format!("{role}-{at:02}");

  repository(db, "worker", "/checkouts/worker", &[("host", 1i64.into())]).await;
  scratch
    .run(
      r#"INSERT INTO "roles" ("name", "label", "max_concurrent", "prompt", "position", "created_at", "updated_at")
         VALUES ($1, 'Worker', 1, 'Work.', 0, 0, 0)"#,
      vec![role.into()],
    )
    .await;
  crate::support::rows::stage_roles(db).await;
  seats(db, role, &[("claude-code", "opus"), ("claude-code", "opus")]).await;
  scratch
    .run(r#"UPDATE "role_agents" SET "enabled" = 0 WHERE "name" = $1"#, vec![names(2).into()])
    .await;
  scratch
    .run(
      r#"INSERT INTO "role_agents" ("name", "role") VALUES ($1, $2)"#,
      vec![names(3).into(), role.into()],
    )
    .await;

  {
    let mut held = peers.lock().unwrap();
    let named = |label: &str, value: &str, room: &str| json!({ "labels": { label: value }, "scope": room });

    held.queues = vec![json!({ "name": "todo", "state": "open", "holds": [] })];
    held.items.insert(140, item(140, "open", named("agent", &names(2), "-1400")));
    held.items.insert(141, item(141, "open", named("agent", "nobody-07", "-1410")));
    held.items.insert(144, item(144, "open", named("agent", &names(1), "-1440")));
  }

  pass(db, &vars).await.unwrap();
  pass(db, &vars).await.unwrap();

  let refused = |peers: &crate::support::peers::Peers| -> Vec<(String, Value)> {
    kinds(peers)
      .into_iter()
      .filter(|(kind, _)| kind.starts_with("item-agent-refused:") || kind.starts_with("item-role-unknown:"))
      .collect()
  };

  assert_eq!(
    refused(&peers),
    [
      ("item-agent-refused:140".to_owned(), json!(-1400)),
      ("item-agent-refused:141".to_owned(), json!(-1410)),
    ],
    "each once, in its orderer's room"
  );

  for (kind, why) in [
    ("item-agent-refused:140", "switched off"),
    ("item-agent-refused:141", "registers no agent nobody-07"),
  ] {
    let order = order_of(&peers, kind);

    assert!(order.contains(why), "{why} in {order}");
  }

  // The agent item 144 names is switched off: told as the change is made, with no pass.
  scratch
    .run(r#"UPDATE "role_agents" SET "enabled" = 0 WHERE "name" = $1"#, vec![names(1).into()])
    .await;
  agents_changed(db, &agency_server::peers::node::NoNodeService, &vars).await;

  assert_eq!(refused(&peers)[2], ("item-agent-refused:144".to_owned(), json!(-1440)));
}

// The standing offers each item the seats of the account it is for: that account's seat is free and offered, and
// another person's seat, or one no one owns, is neither offered nor named busy for an item none names
// (docs/agent-control.md, 「An idle agent is told to the orderers of the items it could take」).
#[test]
fn the_standing_offers_the_seats_the_deployment_s_own_launch_takes_and_names_no_other_busy() {
  let platforms = coder("coder-platform", "model-a");
  let persons = RoleAgent {
    owner_account: Some(65),
    ..coder("coder-person", "model-a")
  };
  let nobodys = RoleAgent {
    owner_account: None,
    ..coder("coder-nobody", "model-a")
  };
  let mut standing = Standing {
    agents: vec![platforms, persons, nobodys],
    roles: vec!["coder".to_owned()],
    ..standing(vec![for_coder(1)], &["w1"])
  };
  let why = |standing: &Standing| {
    let reasons = reasons(standing);

    reasons.iter().find(|reason| reason.subject == "item:1").unwrap().reason.clone()
  };

  assert_eq!(idle(&standing), [("coder-platform".to_owned(), vec![1])]);
  assert!(why(&standing).ends_with("it can start now on coder-platform"), "{}", why(&standing));

  standing.carrying = vec!["coder-platform".to_owned()];
  assert_eq!(why(&standing), "every agent that could take it is busy: coder-platform");
}

// "The queue's standing, and why each item waits": each waiting item has its reason kept as a record, whose it is said
// to be, and the idle agents' line ends on the one reason every waiting item an orderer could move shares.
#[test]
fn each_waiting_item_keeps_its_reason_and_the_agents_line_shares_one_that_all_stand_under() {
  use agency_jobs::watches::queue_idle::shared_reason;

  let mut ready = for_coder(1);
  let mut busy = for_coder(2);
  let mut no_model = for_coder(3);
  let mut no_checkout = Open {
    role: Some("coder".to_owned()),
    ..open(4, Some("w2"))
  };
  let mut paused = for_coder(5);

  ready.position = 1;
  busy.position = 2;
  busy.agent = Some("coder-busy".to_owned());
  no_model.position = 3;
  no_model.model = Some("model-none".to_owned());
  no_checkout.position = 4;
  paused.paused = true;
  paused.queue = "held-queue".to_owned();

  let standing = Standing {
    agents: vec![coder("coder-free", "model-a"), coder("coder-busy", "model-a")],
    carrying: vec!["coder-busy".to_owned()],
    roles: vec!["coder".to_owned()],
    paused: vec![paused],
    ..standing(vec![no_checkout, no_model, busy, ready], &["w1"])
  };
  let kept = reasons(&standing);
  let why = |subject: &str| kept.iter().find(|reason| reason.subject == subject).unwrap().reason.clone();

  assert!(why("item:1").ends_with("it can start now on coder-free"), "{}", why("item:1"));
  assert_eq!(why("item:2"), "every agent that could take it is busy: coder-busy");
  assert_eq!(why("item:3"), "no coder agent of its queue switched on runs model-none");
  assert_eq!(
    why("item:4"),
    "every checkout w2 names is at work, and none is made for it on this machine"
  );
  assert_eq!(why("item:5"), "its queue held-queue gives no lease");
  assert_eq!(shared_reason(&standing), None, "the items stand under different reasons");

  // Where every one of them waits on the same thing, the idle agents' line says it once.
  let alike = Standing {
    agents: vec![coder("coder-busy", "model-a")],
    carrying: vec!["coder-busy".to_owned()],
    roles: vec!["coder".to_owned()],
    ..standing.clone()
  };
  let alike = Standing {
    open: vec![
      Open {
        position: 1,
        ..for_coder(1)
      },
      Open {
        position: 2,
        ..for_coder(2)
      },
    ],
    paused: vec![],
    ..alike
  };

  assert_eq!(
    shared_reason(&alike).as_deref(),
    Some("every agent that could take it is busy: coder-busy"),
    "{:?}",
    reasons(&alike)
  );

  // "An item its own orderer let wait" is no item an orderer could move: its reason is that orderer's own word, kept
  // as a record whose source says so, and it shares nothing with the others.
  let mut held = alike.clone();

  held.open[0].waiting_why = Some("waits for the owner's review of #3".to_owned());

  let kept = reasons(&held);
  let reason = kept.iter().find(|reason| reason.subject == "item:1").expect("its reason");

  assert_eq!((reason.code.as_str(), reason.source.as_str()), ("seat-wait", "orderer"));
  assert!(reason.reason.contains("its orderer lets it wait"), "{}", reason.reason);
  assert_eq!(
    shared_reason(&held).as_deref(),
    Some("every agent that could take it is busy: coder-busy")
  );
}

// The held-off seat asks for nothing while another of the same place still may; the standing read afresh after a
// restart holds the same seat off, and an ended job holds none (docs/agent-control.md, 「A seat a wait names
// itself asks for nothing」).
#[test]
fn a_seat_held_off_asks_for_nothing_while_another_seat_still_may() {
  use agency_jobs::queue::take::may_ask;

  let off = |seat: &str| Standing {
    held_off: vec![seat.to_owned()],
    free: vec!["todo".to_owned()],
    accounts: [ACCOUNT].into(),
    ..Standing::default()
  };

  assert!(may_ask(&off("worker"), &coder("other", "opus")), "another seat asks as it did");
  assert!(!may_ask(&off("worker"), &coder("worker", "opus")), "the named seat asks for nothing");
  assert!(
    may_ask(
      &Standing {
        free: vec!["todo".to_owned()],
        accounts: [ACCOUNT].into(),
        ..Standing::default()
      },
      &coder("worker", "opus")
    ),
    "a seat no wait names asks as it did before"
  );
}

// "A seat freed by a job that waits is told with that job": free for one more job it is, and no idle agent. The
// standing keeps that reason on its row, and the seat is still one an item could start on (docs/agent-control.md, 「When an agent is idle with a job of its own
// resting」).
#[test]
fn a_seat_holding_a_resting_job_keeps_its_reason_with_that_job_and_never_reads_idle() {
  let held = Standing {
    agents: vec![coder("coder-rest", "opus"), coder("coder-free", "opus")],
    roles: vec!["coder".to_owned()],
    resting: BTreeMap::from([(
      "coder-rest".to_owned(),
      Resting {
        job: 908538,
        item: 4483,
        holding: agency_server::run_waits::HOLDING_WORK,
      },
    )]),
    ..standing(vec![for_coder(1)], &["w1"])
  };
  let kept = reasons(&held);
  let reason = kept.iter().find(|one| one.subject == "agent:coder-rest").expect("its reason");

  assert_eq!((reason.kind.as_str(), reason.code.as_str()), ("agent", "job-resting"));
  assert!(reason.reason.contains("resting on its own background work"), "{}", reason.reason);
  assert_eq!(
    kept.iter().find(|one| one.subject == "agent:coder-free").map(|one| one.code.as_str()),
    Some("idle-for"),
    "a seat with nothing resting still reads idle"
  );

  // A seat whose job rests in a shell command is named as one.
  let command = Standing {
    resting: BTreeMap::from([(
      "coder-rest".to_owned(),
      Resting {
        job: 7,
        item: 9,
        holding: agency_server::run_waits::HOLDING_COMMAND,
      },
    )]),
    ..held
  };
  let kept = reasons(&command);
  let reason = kept.iter().find(|one| one.subject == "agent:coder-rest").expect("its reason");

  assert!(
    reason.reason.contains("its job 7 of Job#9 standing in a shell command of its send"),
    "{}",
    reason.reason
  );
}
