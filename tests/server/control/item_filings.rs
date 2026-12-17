//! An item a supervisor files (docs/api.md, 「assignments and jobs」): its room and the words it was asked in the
//! ones the call carries, read off the run record agency wrote for the calling program; raised as its account
//! owner's own word, so it opens at once; `ordered-by` stamped with the filing supervisor, any such label the
//! call names let go, and the repository it names written as its `assigneeName`, where a launch reads it.

use agency_jobs::control::item_filings::{asked_words, item_of, refuse_brief};
use agency_server::hooks::{Remote, register_remote};
use agency_server::mcp::tools;
use agency_server::openapi::openapi;
use agency_server::queue::room_queue::{Declined, RoomPlace, RoomQueue, RoomQueueAnswer, RoomQueueAsk};
use bmo_agency_client::{ConversationPiece, ItemFilingAsk};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::support::access::{front, rows, send};
use crate::support::grounds::seeded_with;
use crate::support::relations::Stub;
use crate::support::scratch::Scratch;

fn ask(labels: &[(&str, &str)]) -> ItemFilingAsk {
  ItemFilingAsk {
    agent_name: "chat-agent".to_owned(),
    room: None,
    messages: vec![],
    title: "Mend the guard".to_owned(),
    goal: "The guard refuses a good command again, once.".to_owned(),
    background: None,
    found: None,
    conversation: vec![],
    brief: None,
    queue_name: "todo".to_owned(),
    repository: None,
    priority: None,
    assignee_name: Some("helper".to_owned()),
    requester_name: Some("a member".to_owned()),
    labels: labels.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect(),
  }
}

#[test]
fn the_room_is_the_call_s_and_the_labels_agency_s() {
  let owner = item_of(
    &ItemFilingAsk {
      room: Some(-9_000_000_000_003),
      ..ask(&[("lane", "repair")])
    },
    &[],
    None,
  )
  .unwrap();

  assert_eq!(owner["scope"], "-9000000000003");
  assert_eq!(owner["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
  assert_eq!((&owner["assigneeName"], &owner["queueName"]), (&json!("helper"), &json!("todo")));
  assert!(owner.get("priority").is_none(), "a field the call left out is left out");

  // An `account` or `ordered-by` the call names is let go, the filing supervisor's own name standing in its place.
  let other = item_of(
    &ItemFilingAsk {
      room: Some(-5),
      ..ask(&[("account", "7"), ("ordered-by", "another-agent"), ("lane", "repair")])
    },
    &[],
    None,
  )
  .unwrap();

  assert_eq!(other["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
  assert_eq!(other["scope"], "-5");

  // Where the room's owner answered a queue and a scope of its own, they stand over the room the call names.
  let placed = item_of(
    &ItemFilingAsk {
      room: Some(-5),
      ..ask(&[])
    },
    &[],
    Some(&RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
    }),
  )
  .unwrap();

  assert_eq!((&placed["scope"], &placed["queueName"]), (&json!("project:3"), &json!("project-3")));

  // A filing naming no room is raised with no scope at all.
  let bare = item_of(&ask(&[]), &[], None).unwrap();

  assert!(bare.get("scope").is_none(), "{bare}");
}

#[test]
fn an_item_naming_a_repository_goes_where_a_launch_reads_it_and_host_work_names_none() {
  let in_repository = ItemFilingAsk {
    repository: Some(" web ".to_owned()),
    assignee_name: None,
    labels: [("series".to_owned(), "rustsec-2026-0101".to_owned())].into(),
    ..ask(&[])
  };
  let item = item_of(&in_repository, &[], None).unwrap();

  assert_eq!(item["assigneeName"], "web", "{item}");
  assert_eq!(item["labels"], json!({ "series": "rustsec-2026-0101", "ordered-by": "chat-agent" }));
  assert!(item.get("repository").is_none(), "the repository travels as the assignee alone: {item}");

  // Naming the same assignee beside it changes nothing.
  let same = ItemFilingAsk {
    assignee_name: Some("web".to_owned()),
    ..in_repository.clone()
  };

  assert_eq!(item_of(&same, &[], None).unwrap()["assigneeName"], "web");

  // Host work names no repository, and its item no assignee.
  let host = ItemFilingAsk {
    assignee_name: None,
    ..ask(&[])
  };
  let item = item_of(&host, &[], None).unwrap();

  assert!(item.get("assigneeName").is_none(), "{item}");

  // An assignee other than the repository it names is refused.
  let apart = ItemFilingAsk {
    assignee_name: Some("helper".to_owned()),
    ..in_repository
  };
  let refused = item_of(&apart, &[], None).unwrap_err();

  assert!(refused.contains("helper") && refused.contains("web"), "{refused}");
}

#[test]
fn the_file_item_tool_takes_the_repository_and_its_skill_says_how_work_across_repositories_is_filed() {
  let listed = tools(Some("chat-agent"));
  let file_item = listed.iter().find(|tool| tool.name == "file_item").expect("file_item is listed");
  let input = &openapi()["components"]["schemas"]["FileItem"];

  let skill =
    std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../agency/skills/bmo-agency/SKILL.md"))
      .unwrap();

  assert!(input["properties"]["repository"].is_object(), "{input}");
  assert!(file_item.description.contains("File an item"), "{}", file_item.description);
  assert!(
    skill.contains("its label `repositories` naming every one"),
    "the skill says how work across repositories is filed"
  );
}

// A filing that carries the room and the message numbers its tool read off the run record: the item is raised
// under the room's scope, holding those messages as its conversation in the order they were numbered, and as the
// account owner's own word, so it opens at once (docs/api.md, 「assignments and jobs」).
#[tokio::test(flavor = "multi_thread")]
async fn a_filing_of_a_room_is_raised_in_that_room_s_scope_with_the_words_it_was_asked_in() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, read) = receiver(vec![
    message(21, "tester", "mend the guard, please"),
    message(22, "chat-agent", "filing it now"),
  ])
  .await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;

  ground.hooks.register::<RoomQueue, _, _>(|_| async {
    RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
    })
  });

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "room": -7, "messages": [22, 21], "title": "t", "goal": "g",
            "queueName": "todo", "repository": "repo-seven" }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");
  assert_eq!(filed["scope"], "project:3", "{filed}");
  assert_eq!(
    filed["conversation"],
    json!([
      {
        "messageId": 21, "speakerName": "tester", "at": 1_700_000_000_021_i64,
        "text": "mend the guard, please",
      },
      {
        "messageId": 22, "speakerName": "chat-agent", "at": 1_700_000_000_022_i64,
        "text": "filing it now",
      },
    ]),
    "the messages the call named, in the order they were numbered: {filed}"
  );
  assert!(filed["raisedFrom"].is_null(), "the item holds the words it was asked in: {filed}");
  assert_eq!(*read.lock().unwrap(), ["-7/21", "-7/22"], "each read once, in order");

  let raised = raised.lock().unwrap();

  assert_eq!(raised.len(), 1, "{raised:?}");
  assert_eq!(
    (&raised[0].item["scope"], &raised[0].item["queueName"]),
    (&json!("project:3"), &json!("project-3"))
  );
  assert_eq!(raised[0].item["account"], 7, "{raised:?}");
  assert_eq!(
    raised[0].acting.as_deref(),
    Some("7"),
    "raised as the account owner's own word, so it opens at once"
  );
}

// A filing naming no room asks no queue hook and is raised with no scope: the item carries the filing itself as
// the one piece it was raised from, under the filing supervisor's name.
#[tokio::test(flavor = "multi_thread")]
async fn a_filing_of_no_room_is_raised_without_a_scope_and_from_the_filing_itself() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let (mut vars, read) = receiver(vec![message(21, "tester", "words of a room no filing named")]).await;

  vars.insert("BMO_JOB_URL".to_owned(), jobs);
  vars.insert("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned());

  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async { RoomQueueAnswer::Nowhere }
  });

  let port = front(ground.clone()).await;

  let (status, filed) = send(
    port,
    reqwest::Method::POST,
    "/item-filings",
    None,
    None,
    json!({ "agentName": "sup-seven", "title": "t", "goal": "g", "queueName": "todo",
            "repository": "repo-seven" }),
  )
  .await;

  assert_eq!(status, 201, "{filed}");
  assert!(filed["scope"].is_null(), "{filed}");
  assert!(filed["conversation"].as_array().is_none_or(|pieces| pieces.is_empty()), "{filed}");
  assert_eq!(filed["raisedFrom"]["speakerName"], "sup-seven", "{filed}");
  assert_eq!(filed["raisedFrom"]["text"], "g", "{filed}");
  assert!(asked.lock().unwrap().is_empty(), "a filing of no room asks no queue hook");
  assert!(read.lock().unwrap().is_empty(), "no room named, so no message was read");

  let raised = raised.lock().unwrap();

  assert_eq!(raised.len(), 1, "{raised:?}");
  assert!(raised[0].item.get("scope").is_none(), "{raised:?}");
  assert!(raised[0].item.get("conversation").is_none(), "{raised:?}");
  assert_eq!(raised[0].acting.as_deref(), Some("7"), "raised as the account owner's own word");
}

// An item a supervisor files is labelled with the account the supervisor is filed under, so that account's console
// reads it as theirs; one of a supervisor of the platform's carries no account (docs/api.md, 「agent filings」).
#[test]
fn a_filed_item_carries_its_supervisor_s_account_where_it_has_one() {
  use agency_jobs::control::item_filings::with_account;

  let item = item_of(&ask(&[("lane", "repair")]), &[], None).unwrap();
  let owned = with_account(item.clone(), Some(65));

  assert_eq!(owned["account"], 65);
  assert_eq!(
    owned["labels"],
    json!({ "lane": "repair", "account": "65", "ordered-by": "chat-agent" })
  );

  let platform = with_account(item, None);

  assert!(platform.get("account").is_none());
  assert_eq!(platform["labels"], json!({ "lane": "repair", "ordered-by": "chat-agent" }));
}

// ── the item's own words, and the words it was asked in ────────────────────────────────────────────────────

use axum::Router;
use axum::extract::Path as Route;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn piece(number: i64, speaker: &str, said: &str) -> ConversationPiece {
  ConversationPiece {
    message_id: Some(number),
    speaker_name: speaker.to_owned(),
    at: Some(1_700_000_000_000 + number),
    text: said.to_owned(),
  }
}

/// The receiver, holding the room's messages by their numbers; what it was asked for is kept.
async fn receiver(held: Vec<(i64, Value)>) -> (BTreeMap<String, String>, Arc<Mutex<Vec<String>>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let held = Arc::new(Mutex::new(held));
  let asked = Arc::new(Mutex::new(Vec::new()));
  let (served, heard) = (held.clone(), asked.clone());

  let app = Router::new().route(
    "/rooms/{room}/messages/{number}",
    get(move |Route((room, number)): Route<(i64, i64)>| {
      let served = served.clone();
      let heard = heard.clone();

      async move {
        heard.lock().unwrap().push(format!("{room}/{number}"));

        match served.lock().unwrap().iter().find(|(at, _)| *at == number).map(|(_, one)| one.clone()) {
          Some(message) => axum::http::Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(serde_json::to_string(&message).unwrap()))
            .unwrap(),
          None => StatusCode::NOT_FOUND.into_response(),
        }
      }
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (
    BTreeMap::from([
      ("BMO_RECEIVER_URL".to_owned(), format!("http://127.0.0.1:{port}")),
      ("BMO_RECEIVER_TOKEN".to_owned(), "secret".to_owned()),
    ]),
    asked,
  )
}

fn message(number: i64, speaker: &str, said: &str) -> (i64, Value) {
  (
    number,
    json!({ "id": number, "room": -7, "senderName": speaker, "sentAt": 1_700_000_000_000_i64 + number,
            "text": said }),
  )
}

/// An item says three things of itself, and agency writes only what the call names: an item with no background
/// and no words of the room holds neither field, and nothing writes a `brief` at all.
#[test]
fn an_item_is_raised_with_the_words_it_named_and_no_brief() {
  let with_words = ItemFilingAsk {
    background: Some("  The guard stands before every launch.  ".to_owned()),
    ..ask(&[])
  };
  let said = item_of(&with_words, &[piece(21, "tester", "mend the guard")], None).unwrap();

  assert_eq!(said["goal"], "The guard refuses a good command again, once.");
  assert_eq!(said["background"], "The guard stands before every launch.", "trimmed as written");
  assert_eq!(said["conversation"][0]["messageId"], 21);
  assert_eq!(said["conversation"][0]["speakerName"], "tester");
  assert_eq!(said["conversation"][0]["at"], 1_700_000_000_021_i64);
  assert!(said.get("brief").is_none(), "nothing writes an item's one older text: {said}");

  let bare = item_of(&ask(&[]), &[], None).unwrap();

  assert!(bare.get("background").is_none() && bare.get("conversation").is_none(), "{bare}");
}

#[test]
fn a_filing_naming_an_item_s_one_older_text_is_refused_with_the_goal_named() {
  let refused = refuse_brief(true).expect("a brief named is refused");

  assert!(refused.error.contains("goal"), "{}", refused.error);
  assert!(refused.error.contains("conversation"), "{}", refused.error);
  assert_eq!(refused.status, StatusCode::BAD_REQUEST);
  assert_eq!(
    refused.recourse.as_ref().and_then(|said| said.next.as_deref()).map(str::to_owned),
    Some("File `goal` (and `background` where the goal cannot hold it all).".to_owned())
  );
  assert!(refuse_brief(false).is_none(), "a filing naming none is filed");
}

#[tokio::test]
async fn the_messages_the_call_names_are_copied_in_the_order_they_were_said() {
  let (vars, asked) = receiver(vec![
    message(21, "tester", "mend the guard, please"),
    // An answer the receiver archived itself stands under the agent that said it.
    (
      22,
      json!({ "id": 22, "room": -7, "senderName": "someone else", "agentName": "chat-agent",
              "sentAt": 1_700_000_000_022_i64, "text": "filing it now" }),
    ),
    // A message whose words the record cleared carries no piece.
    message(23, "tester", "   "),
  ])
  .await;
  let ask = ask(&[]);

  let (pieces, refused) = asked_words(&vars, &ask.conversation, Some(-7), &[23, 21, 22]).await;

  assert_eq!(refused, None, "every message answered");
  assert_eq!(
    pieces,
    vec![piece(21, "tester", "mend the guard, please"), piece(22, "chat-agent", "filing it now")]
  );
  assert_eq!(*asked.lock().unwrap(), ["-7/21", "-7/22", "-7/23"], "each read once, in order");
}

#[tokio::test]
async fn words_that_came_to_be_read_are_the_caller_s_own_and_nothing_else_is_asked() {
  let (vars, asked) = receiver(vec![message(21, "tester", "the room's own words")]).await;
  let named = ItemFilingAsk {
    conversation: vec![piece(0, "orderer", "a word handed outside the room")],
    ..ask(&[])
  };

  let (pieces, refused) = asked_words(&vars, &named.conversation, Some(-7), &[21]).await;

  assert_eq!(pieces, named.conversation, "what the caller named stands as it gave them");
  assert_eq!(refused, None);
  assert!(asked.lock().unwrap().is_empty(), "nothing was read beside what was named");
}

#[tokio::test]
async fn a_call_naming_no_messages_writes_no_words_and_says_nothing() {
  let (vars, asked) = receiver(vec![]).await;
  let ask = ask(&[]);

  let (pieces, refused) = asked_words(&vars, &ask.conversation, Some(-7), &[]).await;

  assert!(pieces.is_empty() && refused.is_none(), "{pieces:?} {refused:?}");
  assert!(asked.lock().unwrap().is_empty(), "nothing to read, so nothing asked");
}

/// A filing is never held up by a reading that failed: the item goes without the words, and the filer is told
/// which reading failed and what to do where the words matter.
#[tokio::test]
async fn words_that_cannot_be_read_are_said_and_the_filing_goes_on() {
  let ask = ask(&[]);
  let (pieces, refused) = asked_words(&BTreeMap::new(), &ask.conversation, Some(-7), &[21]).await;

  assert!(pieces.is_empty(), "{pieces:?}");
  let said = refused.expect("no receiver is named");

  assert!(said.contains("BMO_RECEIVER_URL"), "{said}");

  let (vars, _) = receiver(vec![]).await;
  let (pieces, refused) = asked_words(&vars, &ask.conversation, Some(-7), &[404]).await;

  assert!(pieces.is_empty(), "{pieces:?}");
  assert_eq!(refused, None, "a message the room does not hold is no reading that failed");
}

// ── the queue a room's owner answers (docs/api.md, 「Hook points」, `room-queue`) ────────────────────────────

/// One item the job service was sent, and the account it was raised as the own word of.
#[derive(Debug)]
struct Raised {
  item: Value,
  acting: Option<String>,
}

/// The job service, answering each item raised with what it was sent; the items, and the account each was raised
/// as the own word of, are kept.
async fn job_service() -> (String, Arc<Mutex<Vec<Raised>>>) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let raised: Arc<Mutex<Vec<Raised>>> = Arc::default();
  let heard = raised.clone();
  let app = Router::new().route(
    "/items",
    axum::routing::post(move |headers: axum::http::HeaderMap, axum::Json(item): axum::Json<Value>| {
      let heard = heard.clone();

      async move {
        heard.lock().unwrap().push(Raised {
          acting: headers
            .get(bmo_job_client::ACTING_HEADER)
            .and_then(|one| one.to_str().ok())
            .map(str::to_owned),
          item: item.clone(),
        });

        (
          StatusCode::CREATED,
          axum::Json(json!({ "id": 9, "state": "open", "scope": item["scope"] })),
        )
      }
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  (address, raised)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_goes_where_the_room_s_owner_answers_and_nowhere_it_did_not() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (jobs, raised) = job_service().await;
  let vars = BTreeMap::from([
    ("BMO_JOB_URL".to_owned(), jobs),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), "chat-token".to_owned()),
  ]);
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);
  let _relations = Stub::on(scratch.db(), &home.path().join("data")).await;

  rows(&scratch, home.path()).await;

  let port = front(ground.clone()).await;
  let file = || {
    send(
      port,
      reqwest::Method::POST,
      "/item-filings",
      None,
      None,
      json!({ "agentName": "sup-seven", "room": -7, "title": "t", "goal": "g", "queueName": "todo",
              "repository": "repo-seven", "labels": { "repositories": "repo-seven" } }),
    )
  };

  // Nobody registered: the queue the call names, under the room the call names.
  let (status, answer) = file().await;

  assert_eq!(status, 201, "{answer}");

  // The owner answers a place: its queue and scope.
  let asked: Arc<Mutex<Vec<RoomQueueAsk>>> = Arc::default();
  let heard = asked.clone();

  ground.hooks.register::<RoomQueue, _, _>(move |ask| {
    heard.lock().unwrap().push(ask);

    async {
      RoomQueueAnswer::Place(RoomPlace {
        queue_name: "project-3".to_owned(),
        scope: "project:3".to_owned(),
      })
    }
  });

  let (status, answer) = file().await;

  assert_eq!((status, &answer["scope"]), (201, &json!("project:3")), "{answer}");
  assert_eq!(
    *asked.lock().unwrap(),
    [RoomQueueAsk {
      room: -7,
      account: Some(7),
      repository: Some("repo-seven".to_owned()),
      repositories: vec!["repo-seven".to_owned()],
    }]
  );

  // The owner refuses: its own code and next step, and nothing is raised.
  ground.hooks.register::<RoomQueue, _, _>(|_| async {
    RoomQueueAnswer::Declined(Declined {
      code: "not-in-project".to_owned(),
      error: "repo-seven is not one of the project's".to_owned(),
      next: Some("Include it in the project first.".to_owned()),
    })
  });

  let (status, answer) = file().await;

  assert_eq!((status, &answer["code"]), (422, &json!("not-in-project")), "{answer}");
  assert_eq!(answer["next"], "Include it in the project first.", "{answer}");

  // Registered and silent: refused, never the call's own queue.
  ground.hooks.unregister::<RoomQueue>();

  let silent = Remote {
    url: "http://127.0.0.1:9/hooks/room-queue".to_owned(),
    token: None,
  };

  register_remote::<RoomQueue>(&ground.hooks, silent).unwrap();

  let (status, answer) = file().await;

  assert_eq!((status, &answer["code"]), (502, &json!("upstream-failed")), "{answer}");

  let places: Vec<(Value, Value)> = raised
    .lock()
    .unwrap()
    .iter()
    .map(|one| (one.item["queueName"].clone(), one.item["scope"].clone()))
    .collect();

  assert_eq!(places, [(json!("todo"), json!("-7")), (json!("project-3"), json!("project:3"))]);
}

#[test]
fn a_room_s_owner_is_asked_and_answers_in_the_contract_s_words() {
  let ask = RoomQueueAsk {
    room: -7,
    account: None,
    repository: None,
    repositories: vec![],
  };
  let read = |answer: Value| serde_json::from_value::<RoomQueueAnswer>(answer).ok();

  assert_eq!(
    serde_json::to_value(ask).unwrap(),
    json!({ "room": -7, "account": null, "repository": null, "repositories": [] })
  );
  assert_eq!(
    read(json!({ "queueName": "project-3", "scope": "project:3" })),
    Some(RoomQueueAnswer::Place(RoomPlace {
      queue_name: "project-3".to_owned(),
      scope: "project:3".to_owned(),
    }))
  );
  assert_eq!(
    read(json!({ "code": "not-in-project", "error": "no", "next": null })),
    Some(RoomQueueAnswer::Declined(Declined {
      code: "not-in-project".to_owned(),
      error: "no".to_owned(),
      next: None,
    }))
  );
  assert_eq!(read(Value::Null), Some(RoomQueueAnswer::Nowhere));
  assert_eq!(read(json!({ "queueName": "project-3" })), None);
}
