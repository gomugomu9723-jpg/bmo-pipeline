//! Where an item stands, answered as one code (docs/api.md, 「item states」): every place of the road the mapping
//! knows, the order the places are judged in, and the facts each place carries beside its code.

use agency_jobs::item_states;
use agency_jobs::item_states::{CODES, Job, Standing};
use agency_jobs::job_waits;
use serde_json::{Value, json};

/// An item as the job service answers it, standing at `state`, with `extra` laid over what the read gives.
fn item(id: i64, state: &str, extra: Value) -> Value {
  let mut member = json!({
    "id": id,
    "state": state,
    "labels": {},
    "closeRecord": [],
    "assigneeName": "bmo-agency",
    "changedAt": 1_700,
  });

  for (key, value) in extra.as_object().into_iter().flatten() {
    member[key] = value.clone();
  }

  member
}

/// A record of closes with one entry per pair of repository and phase, each standing at its own commit.
fn record(entries: &[(&str, &str)]) -> Vec<Value> {
  entries
    .iter()
    .map(|(repository, phase)| json!({ "repository": repository, "phase": phase, "commit": format!("{repository}-1") }))
    .collect()
}

/// An item whose record of closes stands at the phases named.
fn recorded(id: i64, state: &str, closes: &[(&str, &str)]) -> Value {
  item(id, state, json!({ "closeRecord": record(closes) }))
}

/// The job of an item under way, as agency's own row holds it: its run named for itself, on an agent of its own.
fn job(id: i64, state: &str, stages: i64, stage: Option<i64>) -> Job {
  Job {
    id,
    state: state.to_owned(),
    stages,
    stage,
    waits: None,
    held: false,
    kind: None,
    run: Some(format!("job-{id}")),
    agent: Some("worker-01".to_owned()),
    place: None,
    parked: false,
    question: None,
    check: None,
    step: None,
    orderer: None,
    review_since: None,
  }
}

/// The job of an item under way that is held back before a send goes out, naming no kind: what a hold written
/// before a hold named its kind reads as, told by the job's own state alone.
fn held_job(id: i64, state: &str) -> Job {
  Job {
    held: true,
    ..job(id, state, 0, None)
  }
}

/// The job of an item under way held back before a send goes out for the wait `kind` names, naming the one thing
/// that kind names and standing there since `since`.
fn held_for(id: i64, state: &str, kind: &str, named: Option<&str>, since: i64) -> Job {
  Job {
    held: true,
    kind: Some(job_waits::Held {
      kind: kind.to_owned(),
      of: named.map(str::to_owned),
      since: Some(since),
    }),
    ..job(id, state, 0, None)
  }
}

/// The standing of an item whose job under way waits on the wait given.
fn waiting(standing: Standing, wait: job_waits::Waiting) -> Standing {
  Standing {
    waiting: Some(wait),
    ..standing
  }
}

/// An item read, with nothing else beside it.
fn read(member: Value) -> Standing {
  Standing {
    item: Some(member),
    ..Default::default()
  }
}

/// Where an item stands, with the items the read holds of the merge chains beside it.
fn judged(id: i64, standing: Standing, carried: &[(i64, Value)]) -> Value {
  item_states::answer(id, &standing, &carried.iter().cloned().collect())
}

#[test]
fn an_item_that_was_not_read_says_nothing_but_that_it_was_not_read() {
  let row = judged(7, Standing::default(), &[]);

  assert_eq!(row["state"], "unread");
  assert_eq!(
    (
      row["job"].as_i64(),
      row["repository"].as_str(),
      row["commit"].as_str(),
      row["at"].as_i64()
    ),
    (None, None, None, None),
    "a row of an item nothing was read of carries no fact"
  );
}

#[test]
fn an_unanswered_store_leaves_a_place_that_turns_on_a_job_unread() {
  // Whether a job of the item goes decides each of these: whether anything works on it at all, whether a hold was
  // made while its job winds down, and whether an ended item's report is still going out. None of them is read of
  // the item alone, so the answer says it read nothing rather than the `waiting`, `held` or `done` a job the store
  // did not answer would hide (docs/api.md, 「item states」).
  for (name, member) in [
    ("nothing of it going", item(1, "open", json!({}))),
    ("leased with no job read", item(2, "leased", json!({}))),
    ("ended", item(3, "done", json!({ "endedAt": 1_600 }))),
    ("set aside", item(4, "held", json!({ "hold": { "callerName": "bmo", "at": 1_650 } }))),
  ] {
    assert_eq!(
      judged(1, jobs_unread(member), &[])["state"].as_str(),
      Some("unread"),
      "{name} turns on a job the store did not answer"
    );
  }

  // Where the item tells its own place, it keeps its word: the kind it ended as, an approval still to come, a
  // change standing in its record of closes, and a carry whose chain the read holds.
  for (name, code, member) in [
    ("dropped", "dropped", item(5, "dropped", json!({}))),
    ("a draft", "awaiting-approval", item(6, "draft", json!({}))),
    ("its close is open", "closing", recorded(7, "open", &[("bmo-agency", "open")])),
    (
      "its commit waits",
      "awaiting-deploy",
      recorded(8, "open", &[("bmo-agency", "waiting-batch")]),
    ),
    ("carried by work going on", "merged", item(9, "merged", json!({ "mergedInto": 12 }))),
  ] {
    assert_eq!(
      judged(1, jobs_unread(member), &[(12, item(12, "open", json!({})))])["state"].as_str(),
      Some(code),
      "{name} is read of the item itself, a job read beside it or none"
    );
  }
}

/// An item read where agency's own store answered no job at all: the item's own state is known, and whether a job
/// of it goes is not.
fn jobs_unread(member: Value) -> Standing {
  Standing {
    item: Some(member),
    jobs_read: false,
    ..Default::default()
  }
}

/// One place of the road: what it is named by, the code it answers, what the read holds of the item, and the
/// items it holds of the merge chains beside it.
type Place = (&'static str, &'static str, Standing, Vec<(i64, Value)>);

#[test]
fn every_place_of_the_road_answers_its_own_code() {
  let cases: Vec<Place> = vec![
    ("the job service did not answer", "unread", Standing::default(), vec![]),
    ("dropped", "dropped", read(item(1, "dropped", json!({}))), vec![]),
    (
      "carried by work still going",
      "merged",
      read(item(2, "merged", json!({ "mergedInto": 12 }))),
      vec![(12, item(12, "open", json!({})))],
    ),
    (
      "its report is going out",
      "reporting",
      {
        let mut standing = read(item(3, "done", json!({})));

        standing.job = Some(job(90, "running", 0, None));

        standing
      },
      vec![],
    ),
    ("ended as done", "done", read(item(3, "done", json!({ "endedAt": 1_800 }))), vec![]),
    (
      "held, its job not yet ended",
      "stopping",
      {
        let mut standing = read(item(5, "held", json!({ "hold": { "callerName": "bmo", "at": 1_650 } })));

        standing.job = Some(job(91, "running", 0, None));

        standing
      },
      vec![],
    ),
    (
      "set aside",
      "held",
      read(item(6, "held", json!({ "hold": { "callerName": "bmo", "at": 1_650 } }))),
      vec![],
    ),
    ("a draft", "awaiting-approval", read(item(8, "draft", json!({}))), vec![]),
    (
      "its close is under way",
      "closing",
      read(recorded(9, "open", &[("bmo-agency", "open")])),
      vec![],
    ),
    (
      "its commit waits for its deployment",
      "awaiting-deploy",
      read(recorded(10, "open", &[("bmo-agency", "waiting-batch")])),
      vec![],
    ),
    (
      "a run carries its commit",
      "deploying",
      {
        let mut standing = read(recorded(13, "open", &[("bmo-agency", "waiting-batch")]));

        standing.deploying = Some("bmo-agency".to_owned());

        standing
      },
      vec![],
    ),
    (
      "its job waits for its seat",
      "waiting-seat",
      {
        let mut standing = read(item(14, "leased", json!({})));

        standing.job = Some(held_job(92, "starting"));

        standing
      },
      vec![],
    ),
    (
      "its job waits for a road",
      "waiting-model",
      {
        let mut standing = read(item(15, "leased", json!({})));

        standing.job = Some(held_job(93, "running"));

        standing
      },
      vec![],
    ),
    (
      "its job is being launched",
      "starting",
      {
        let mut standing = read(item(16, "leased", json!({})));

        standing.job = Some(job(94, "starting", 0, None));

        standing
      },
      vec![],
    ),
    (
      "its report stands under examination",
      "reviewing",
      {
        let mut standing = read(item(17, "leased", json!({})));

        standing.job = Some(job(95, "reviewing", 3, Some(2)));

        standing
      },
      vec![],
    ),
    (
      "its job's send goes on",
      "working",
      {
        let mut standing = read(item(19, "leased", json!({})));

        standing.job = Some(job(97, "running", 3, Some(2)));

        standing
      },
      vec![],
    ),
    ("nothing of it is going", "waiting", read(item(20, "open", json!({}))), vec![]),
  ];
  let answered: Vec<&str> = cases.iter().map(|(_, code, _, _)| *code).collect();

  assert_eq!(answered, CODES.to_vec(), "every code is answered by a case here, and in its order");

  for (name, code, standing, carried) in cases {
    assert_eq!(judged(1, standing, &carried)["state"].as_str(), Some(code), "{name}");
  }
}

#[test]
fn a_dropped_item_and_a_done_one_say_when_they_ended() {
  let dropped = judged(1, read(item(1, "dropped", json!({ "endedAt": 1_600 }))), &[]);
  let done = judged(2, read(item(2, "done", json!({ "endedAt": 1_610 }))), &[]);

  assert_eq!((dropped["state"].as_str(), dropped["at"].as_i64()), (Some("dropped"), Some(1_600)));
  assert_eq!((done["state"].as_str(), done["at"].as_i64()), (Some("done"), Some(1_610)));
}

#[test]
fn the_row_carries_the_wait_the_read_made() {
  // What an item waits on is read beside the item — of its two labels and of every thing the one it named is —
  // and the row carries that reading whole, so a screen words a wait off one answer (docs/api.md,
  // 「item states」).
  let mut waiting = read(item(1, "open", json!({})));

  waiting.wait = json!({
    "named": "#4483, its close landed",
    "reason": "the change before this one goes live",
    "parts": [
      { "kind": "item-end", "item": 4483, "raw": "#4483", "come": false },
      { "kind": "unknown", "raw": "its close landed", "come": Value::Null },
    ],
  });

  let row = judged(1, waiting, &[]);

  assert_eq!(row["state"], "waiting");
  assert_eq!(
    (
      row["wait"]["named"].as_str(),
      row["wait"]["reason"].as_str(),
      row["wait"]["parts"][0]["kind"].as_str(),
      row["wait"]["parts"][0]["come"].as_bool(),
      row["wait"]["parts"][1]["come"].clone(),
    ),
    (
      Some("#4483, its close landed"),
      Some("the change before this one goes live"),
      Some("item-end"),
      Some(false),
      Value::Null
    ),
    "the orderer's own words stand beside the parts read of them"
  );

  // An item waiting on nothing carries no wait at all, and so does one the read never reached.
  assert_eq!(judged(1, read(item(1, "open", json!({}))), &[])["wait"], Value::Null);
  assert_eq!(judged(1, Standing::default(), &[])["wait"], Value::Null, "an unread item says no wait");
}

#[test]
fn a_waiting_item_carries_its_waiting_reason_and_no_other_place_does() {
  // The reason an item in the queue with no job of it under way waits stands beside its code alone: the words
  // its `wait-reason` label keeps, else the reason derived of its last ended job (docs/api.md, 「item states」).
  let mut standing = read(item(1, "open", json!({})));

  standing.wait_reason = Some("close-wait".to_owned());

  let row = judged(1, standing, &[]);

  assert_eq!(row["state"], "waiting");
  assert_eq!(row["waitReason"], "close-wait");

  // An item the read holds no reason for says none.
  assert_eq!(judged(1, read(item(1, "open", json!({}))), &[])["waitReason"], Value::Null);

  let mut working = read(item(2, "leased", json!({})));

  working.job = Some(job(96, "running", 0, None));
  working.wait_reason = Some("job-stopped".to_owned());

  let row = judged(2, working, &[]);

  assert_eq!(row["state"], "working");
  assert_eq!(row["waitReason"], Value::Null, "the reason stands beside the queue's waiting alone");
}

#[test]
fn an_item_carried_by_work_still_going_is_not_finished() {
  let carried = vec![(12, item(12, "leased", json!({})))];
  let going = judged(11, read(item(11, "merged", json!({ "mergedInto": 12 }))), &carried);
  let ended = judged(
    11,
    read(item(11, "merged", json!({ "mergedInto": 12, "endedAt": 1_620 }))),
    &[(12, item(12, "done", json!({})))],
  );
  let unreachable = judged(11, read(item(11, "merged", json!({ "mergedInto": 12 }))), &[]);

  assert_eq!(going["state"], "merged");
  assert_eq!(ended["state"], "done");
  assert_eq!(
    unreachable["state"], "done",
    "a carrier the read does not hold holds nothing back, as a screen reads a chain it cannot follow"
  );
}

#[test]
fn a_held_item_says_who_holds_it_and_when_it_was_held() {
  let plain =
    judged(1, read(item(1, "held", json!({ "hold": { "callerName": "bmo", "at": 1_650 } }))), &[]);
  let mut stopping = read(item(2, "held", json!({ "hold": { "callerName": "owner", "at": 1_660 } })));

  stopping.job = Some(job(90, "reviewing", 0, None));

  let winding = judged(2, stopping, &[]);

  assert_eq!(
    (plain["state"].as_str(), plain["heldBy"].as_str(), plain["at"].as_i64()),
    (Some("held"), Some("bmo"), Some(1_650))
  );
  assert_eq!(
    (winding["state"].as_str(), winding["heldBy"].as_str(), winding["job"].as_i64()),
    (Some("stopping"), Some("owner"), Some(90)),
    "a hold the item came under while its job still goes is stopping, and says who holds it"
  );
}

#[test]
fn an_item_held_only_until_its_change_goes_live_says_where_its_change_stands() {
  let member = item(
    1,
    "held",
    json!({
      "labels": { "hold-after-deploy": "its last check needs the commit live" },
      "closeRecord": record(&[("bmo-agency", "waiting-batch")]),
    }),
  );
  let row = judged(1, read(member), &[]);

  assert_eq!(row["state"], "awaiting-deploy");
  assert_eq!(row["heldBy"], Value::Null, "the hold says no place of its own");

  // Once the commit is live the hold is what stands: with nothing left of the change to say, the item is held.
  let held = judged(
    1,
    read(item(
      1,
      "held",
      json!({ "labels": { "hold-after-deploy": "kept" }, "hold": { "callerName": "bmo", "at": 1 } }),
    )),
    &[],
  );

  assert_eq!(held["state"], "held");
}

#[test]
fn where_the_change_stands_comes_before_what_the_job_is_doing() {
  let mut standing = read(recorded(1, "open", &[("bmo-agency", "waiting-batch")]));

  standing.job = Some(job(90, "reviewing", 2, Some(2)));

  let row = judged(1, standing, &[]);

  assert_eq!(row["state"], "awaiting-deploy");
  assert_eq!(row["job"], Value::Null, "the row says the change's place, not two places at once");

  // A close the examination opened is the close's work, though the job that asked for it still stands under
  // review.
  let mut opening = read(recorded(1, "open", &[("bmo-agency", "open")]));

  opening.job = Some(job(90, "reviewing", 2, Some(2)));

  let opening = judged(1, opening, &[]);

  assert_eq!(opening["state"], "closing");
  assert_eq!(
    opening["job"],
    Value::from(90),
    "the close's send is the job's own, and is named beside it"
  );
}

#[test]
fn a_close_names_its_repository_and_every_commit_the_change_waits_for() {
  let mut standing = read(item(
    1,
    "open",
    json!({
      "assigneeName": Value::Null,
      "closeRecord": record(&[("bmo-chat", "waiting-batch"), ("bmo-agency", "waiting-batch")]),
    }),
  ));

  standing.deploying = Some("bmo-chat".to_owned());

  let row = judged(1, standing, &[]);

  assert_eq!(row["state"], "deploying");
  assert_eq!(row["repository"], "bmo-chat");
  assert_eq!(row["commit"], "bmo-chat-1");
  assert_eq!(
    row["waitingCommits"],
    json!([
      { "repository": "bmo-chat", "commit": "bmo-chat-1" },
      { "repository": "bmo-agency", "commit": "bmo-agency-1" },
    ]),
    "the commits stand in the order the change goes live, which is the order the record gives them"
  );

  // A change closed in one repository that named none is deployed where the item is assigned.
  let unnamed = judged(
    2,
    read(item(
      2,
      "open",
      json!({ "closeRecord": json!([{ "repository": Value::Null, "phase": "waiting-batch", "commit": "a1" }]) }),
    )),
    &[],
  );

  assert_eq!(
    (unnamed["repository"].as_str(), unnamed["waitingCommits"][0]["repository"].as_str()),
    (Some("bmo-agency"), Some("bmo-agency")),
    "the item's assignee is the repository its one unnamed entry waits for"
  );
}

#[test]
fn an_item_with_no_record_of_a_merge_says_nothing_of_a_commit() {
  let mut standing = read(item(1, "leased", json!({ "closeRecord": [] })));

  standing.job = Some(job(90, "running", 3, Some(1)));

  let row = judged(1, standing, &[]);

  assert_eq!(row["state"], "working");
  assert_eq!((row["repository"].as_str(), row["commit"].as_str()), (None, None));
  assert_eq!(
    row["waitingCommits"],
    json!([]),
    "nothing of the change waits, because none of it has merged"
  );
}

#[test]
fn a_review_names_its_stage_and_what_it_waits_on() {
  let mut waiting = read(item(1, "leased", json!({})));

  waiting.job = Some(Job {
    waits: Some("close".to_owned()),
    ..job(90, "reviewing", 3, Some(2))
  });

  let row = judged(1, waiting, &[]);

  assert_eq!(
    (
      row["state"].as_str(),
      row["stage"].as_i64(),
      row["stages"].as_i64(),
      row["reviewWaits"].as_str(),
      row["liveStage"].as_i64()
    ),
    (Some("reviewing"), Some(2), Some(3), Some("close"), None),
    "the plan's live stage is read beside a job under way, and is none where the plan marks none"
  );

  // A job of no plan of stages says its stage is none, and its plan holds none.
  let plain = {
    let mut standing = read(item(2, "leased", json!({})));

    standing.job = Some(job(91, "running", 0, None));

    judged(2, standing, &[])
  };

  assert_eq!(
    (plain["state"].as_str(), plain["stage"].as_i64(), plain["stages"].as_i64()),
    (Some("working"), None, None)
  );
}

#[test]
fn the_document_lists_every_code_and_says_no_word_of_its_own() {
  let document = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../agency/docs/api.md"))
    .expect("the boundary document");
  let stated =
    &document[document.find("### item states").expect("the document states where items are answered")..];
  let stated = &stated[..stated.find("### session-work").expect("the section ends where the next begins")];

  for code in CODES {
    assert!(stated.contains(&format!("`{code}`")), "the document does not list the code `{code}`");
  }
}

// ---- what a job under way waits on, told beside its place (docs/api.md, 「item states」) ----

#[test]
fn every_row_carries_the_wait_its_job_stands_in_even_where_it_stands_in_nothing() {
  let row = judged(7, read(item(7, "open", json!({}))), &[]);

  assert!(row.as_object().unwrap().contains_key("jobWaiting"), "{row}");
  assert_eq!(row["jobWaiting"], Value::Null, "{row}");
}

#[test]
fn an_item_whose_job_rests_on_its_own_work_keeps_its_place_and_says_what_it_waits_on() {
  let resting = job_waits::Waiting {
    kind: agency_server::job_hold::BACKGROUND_WORK,
    since: Some(900),
    resting: Some(true),
    waits: vec![job_waits::Wait {
      id: Some("t1".to_owned()),
      kind: "shell".to_owned(),
      description: Some("the suite of bmo-agency".to_owned()),
      command: Some("bmo test suite".to_owned()),
      since: 900,
      wrote_at: Some(1_200),
      passed: Some(22),
      failed: Some(0),
    }],
    ..job_waits::Waiting::default()
  };
  let standing = waiting(
    Standing {
      item: Some(item(7, "open", json!({}))),
      job: Some(job(31, "running", 0, None)),
      ..Default::default()
    },
    resting,
  );
  let row = judged(7, standing, &[]);

  assert_eq!(row["state"], "working", "the item's place stays its job's work: {row}");
  assert_eq!(row["jobWaiting"]["for"], "background-work", "{row}");
  assert_eq!(row["jobWaiting"]["since"], 900, "{row}");
  assert_eq!(row["jobWaiting"]["resting"], true, "{row}");
  assert_eq!(row["jobWaiting"]["waits"][0]["id"], "t1", "{row}");
  assert_eq!(row["jobWaiting"]["waits"][0]["description"], "the suite of bmo-agency", "{row}");
  assert_eq!(row["jobWaiting"]["waits"][0]["lastWroteAt"], 1_200, "{row}");
  assert_eq!(row["jobWaiting"]["waits"][0]["passed"], 22, "{row}");
  assert_eq!(row["jobWaiting"]["waits"][0]["failed"], 0, "{row}");
  assert_eq!(row["jobWaiting"]["seat"], Value::Null, "a wait names only its own value: {row}");
}

#[test]
fn the_two_waits_a_seat_is_short_of_are_both_told_as_waiting_for_the_seat() {
  for (kind, named) in [("seat", "worker-01"), ("checkout", "bmo-web")] {
    for state in ["starting", "running"] {
      let wait = job_waits::Waiting {
        kind,
        since: Some(400),
        seat: (kind == "seat").then(|| named.to_owned()),
        checkout: (kind == "checkout").then(|| named.to_owned()),
        ..job_waits::Waiting::default()
      };
      let standing = waiting(
        Standing {
          item: Some(item(7, "open", json!({}))),
          job: Some(held_for(31, state, kind, Some(named), 400)),
          ..Default::default()
        },
        wait,
      );
      let row = judged(7, standing, &[]);

      assert_eq!((kind, state, row["state"].as_str()), (kind, state, Some("waiting-seat")), "{row}");
      assert_eq!(row["jobWaiting"]["for"], kind, "{row}");
      assert_eq!(row["jobWaiting"]["since"], 400, "{row}");
      assert_eq!(row["jobWaiting"][kind], named, "{row}");
    }
  }
}

#[test]
fn a_hold_on_the_engine_its_send_runs_on_waits_for_its_model_whatever_it_waits_behind() {
  for kind in ["road", "supply", "card"] {
    let wait = job_waits::Waiting {
      kind,
      since: Some(400),
      service: (kind == "card").then(|| "arbiter".to_owned()),
      ..job_waits::Waiting::default()
    };
    let standing = waiting(
      Standing {
        item: Some(item(7, "open", json!({}))),
        job: Some(held_for(31, "running", kind, (kind == "card").then_some("arbiter"), 400)),
        ..Default::default()
      },
      wait,
    );
    let row = judged(7, standing, &[]);

    assert_eq!((kind, row["state"].as_str()), (kind, Some("waiting-model")), "{row}");
    assert_eq!(row["jobWaiting"]["for"], kind, "{row}");
    assert_eq!(row["jobWaiting"]["since"], 400, "{row}");

    if kind == "card" {
      assert_eq!(row["jobWaiting"]["service"], "arbiter", "{row}");
    }
  }
}

#[test]
fn a_hold_naming_no_kind_is_told_by_the_jobs_own_state_and_says_no_wait() {
  let starting = Standing {
    item: Some(item(7, "open", json!({}))),
    job: Some(held_job(31, "starting")),
    ..Default::default()
  };

  assert_eq!(judged(7, starting, &[])["state"], "waiting-seat");

  let running = Standing {
    item: Some(item(7, "open", json!({}))),
    job: Some(held_job(31, "running")),
    ..Default::default()
  };
  let row = judged(7, running, &[]);

  assert_eq!(row["state"], "waiting-model", "{row}");
  assert_eq!(row["jobWaiting"], Value::Null, "{row}");
}

#[test]
fn an_item_whose_review_waits_the_owners_word_keeps_its_review_and_says_the_question() {
  let on = job_waits::Waiting {
    kind: agency_server::job_hold::ANSWER,
    question: Some(91),
    parked: Some(true),
    ..job_waits::Waiting::default()
  };
  let standing = waiting(
    Standing {
      item: Some(item(7, "open", json!({}))),
      job: Some(Job {
        parked: true,
        question: Some(91),
        ..job(31, "reviewing", 0, None)
      }),
      ..Default::default()
    },
    on,
  );
  let row = judged(7, standing, &[]);

  assert_eq!(row["state"], "reviewing", "{row}");
  assert_eq!(row["jobWaiting"]["for"], "answer", "{row}");
  assert_eq!(row["jobWaiting"]["question"], 91, "{row}");
  assert_eq!(row["jobWaiting"]["parked"], true, "{row}");
}

#[test]
fn a_job_that_makes_no_progress_answers_the_moment_of_each_mark_and_clears_with_it() {
  let marked = Standing {
    job: Some(job(9, "running", 0, None)),
    stalled: Some(1_800),
    looping: Some(agency_jobs::job_checks::Looping {
      command: "bmo check".to_owned(),
      runs: 6,
      failed: Some(1),
      since: 1_000,
      changed_at: 900,
    }),
    ..read(item(9, "leased", json!({})))
  };
  let row = judged(9, marked, &[]);

  assert_eq!(row["jobStalled"], json!({ "since": 1_800 }));
  assert_eq!(
    row["jobLooping"],
    json!({ "command": "bmo check", "runs": 6, "failed": 1, "since": 1_000, "changedAt": 900 })
  );

  let clear = judged(9, read(item(9, "leased", json!({}))), &[]);

  assert_eq!((&clear["jobStalled"], &clear["jobLooping"]), (&json!(null), &json!(null)));
}

#[test]
fn a_rejected_review_waiting_for_the_seat_of_its_rework_is_waiting_for_that_seat_not_reviewing() {
  let wait = job_waits::Waiting {
    kind: agency_server::job_hold::SEAT,
    since: Some(700),
    seat: Some("coder".to_owned()),
    ..job_waits::Waiting::default()
  };
  let standing = waiting(
    Standing {
      item: Some(item(7, "open", json!({}))),
      job: Some(Job {
        step: Some("work".to_owned()),
        check: Some("promises".to_owned()),
        review_since: Some(500),
        ..held_for(31, "reviewing", "seat", Some("coder"), 700)
      }),
      ..Default::default()
    },
    wait,
  );
  let row = judged(7, standing, &[]);

  assert_eq!(row["state"], "waiting-seat", "{row}");
  assert_eq!(row["jobWaiting"]["for"], "seat", "{row}");
  assert_eq!(row["jobWaiting"]["seat"], "coder", "{row}");
  assert_eq!(
    row["jobWaiting"]["since"], 700,
    "the wait is told from the hold, not from the review: {row}"
  );
}

#[test]
fn a_review_whose_report_stands_before_its_orderer_is_reviewing_and_says_the_check_and_since_when() {
  let wait = job_waits::Waiting {
    kind: agency_server::job_hold::REVIEW,
    since: Some(500),
    parked: Some(false),
    orderer: Some("bmo".to_owned()),
    check: Some("promises".to_owned()),
    ..job_waits::Waiting::default()
  };
  let standing = waiting(
    Standing {
      item: Some(item(7, "open", json!({}))),
      job: Some(Job {
        check: Some("promises".to_owned()),
        orderer: Some("bmo".to_owned()),
        review_since: Some(500),
        ..job(31, "reviewing", 0, None)
      }),
      ..Default::default()
    },
    wait,
  );
  let row = judged(7, standing, &[]);

  assert_eq!(row["state"], "reviewing", "{row}");
  assert_eq!(row["jobWaiting"]["for"], "review", "{row}");
  assert_eq!(row["jobWaiting"]["check"], "promises", "{row}");
  assert_eq!(row["jobWaiting"]["orderer"], "bmo", "{row}");
  assert_eq!(row["jobWaiting"]["since"], 500, "{row}");
}
