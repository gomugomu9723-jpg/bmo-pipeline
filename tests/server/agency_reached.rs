//! What a pipeline standing apart reads and asks of agency over its routes (docs/api.md, 「executions」, 「asides」,
//! 「run waits」, 「events」 and 「Sessions」) answers as the pipeline reads it in agency's own process.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agency_jobs::agency::{self, RunStops, RunWaits};
use agency_jobs::events::{EventsRead, Heard, Watch};
use agency_jobs::sessions::{AgencySessions, JobSessions};
use agency_jobs::words;
use agency_server::door::aside;
use agency_server::door::resident::AsideOutcome;
use agency_server::events::Named;
use agency_server::places::Ground;
use agency_server::run_waits::{self, HOLDING_COMMAND, HOLDING_WORK, RestRun};
use agent_session::{FaultKind, SessionId};
use axum::extract::{Path, RawQuery};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use bmo_agency_client::{
  AgencyClient, EventsMissed, SendWords, Session, SessionScope, WordsSaid, WordsTaken,
};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use crate::support::access::{self, TOKEN};
use crate::support::scratch::Scratch;

// An agency served on the scratch store, and the client a pipeline apart reaches it with.
async fn served(scratch: &Scratch, home: &std::path::Path) -> (Arc<Ground>, AgencyClient) {
  let (ground, _stub) = access::ground(scratch, home).await;
  let port = access::front(ground.clone()).await;

  (ground, AgencyClient::new(&format!("http://127.0.0.1:{port}"), TOKEN).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_stopped_over_the_routes_stands_cancelled() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (_ground, client) = served(&scratch, home.path()).await;

  RunStops::Over(client)
    .cancel("job-stopped-apart")
    .await
    .expect("agency cancels the run");

  assert_eq!(
    scratch
      .count(
        r#"SELECT COUNT(*) FROM "settings" WHERE "key" = 'execution_cancel:job-stopped-apart'"#,
        vec![],
      )
      .await,
    1
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn words_offered_over_the_routes_are_answered_by_the_run_s_door() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (_ground, client) = served(&scratch, home.path()).await;
  let run = "job-hearing-apart";

  assert_eq!(agency::offer_over(&client, run, "unheard").await, None, "no door listens yet");

  let listening = aside::listen(run);
  let offering = tokio::spawn(async move { agency::offer_over(&client, run, "one more thing").await });
  let offered = tokio::time::timeout(Duration::from_secs(20), async {
    loop {
      if let Some(offered) = listening.take() {
        return offered;
      }

      tokio::time::sleep(Duration::from_millis(10)).await;
    }
  })
  .await
  .expect("the words reach the door");

  assert_eq!(offered.words, "one more thing");
  listening.said(offered, AsideOutcome::Waiting);
  assert_eq!(offering.await.unwrap(), Some(AsideOutcome::Waiting));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_run_waits_read_over_the_routes_as_this_process_reads_them() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (_ground, client) = served(&scratch, home.path()).await;
  let (resting, in_command) = ("job-resting-apart", "job-commanding-apart");

  run_waits::park(resting, true);
  run_waits::note_rests(
    resting,
    vec![RestRun {
      task: "t1".to_owned(),
      command: "bmo check".to_owned(),
      description: None,
      at: 1_000,
    }],
  );
  run_waits::read_calls(
    in_command,
    &[json!({
      "type": "assistant",
      "timestamp": "2026-01-01T00:00:00Z",
      "message": {
        "content": [
          { "type": "tool_use", "id": "call", "name": "Bash", "input": { "command": "bmo check" } }
        ]
      }
    })],
    0,
  );

  let over = agency::waits_over(&client).await.expect("agency answers its waits");
  let here = RunWaits::here();

  for run in [resting, in_command] {
    assert_eq!(over.run(run), here.run(run));
    assert!(over.run(run).is_some());
  }

  assert_eq!(over.holding(resting), Some(HOLDING_WORK));
  assert_eq!(over.holding(in_command), Some(HOLDING_COMMAND));
  assert!(over.parked().contains(resting) && !over.parked().contains(in_command));
  assert!(over.in_command().contains(in_command) && !over.in_command().contains(resting));
  assert_eq!(over.holding("job-unread-apart"), None);

  run_waits::released(resting);
  run_waits::released(in_command);
}

fn published(events: &agency_server::events::Bus, kind: &'static str, id: i64) {
  events.publish_named(Named {
    id: 0,
    at: 0,
    name: Cow::Borrowed(kind),
    body: json!({ "id": id }),
  });
}

async fn within<T>(waited: impl Future<Output = T>) -> T {
  tokio::time::timeout(Duration::from_secs(20), waited)
    .await
    .expect("it came within its bound")
}

#[tokio::test(flavor = "multi_thread")]
async fn the_events_of_the_kinds_named_read_off_agency_s_stream() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, client) = served(&scratch, home.path()).await;
  let mut read = EventsRead::new(client.clone(), &["job.changed"], None, Duration::from_millis(1));
  let mut watch = Watch::over(client, &["assignment.changed"], Duration::from_millis(1)).await;

  read.open().await;
  published(&ground.events, "job.ended", 1);
  published(&ground.events, "job.changed", 2);

  let Heard::Event(heard) = within(read.next()).await else {
    panic!("an event is told");
  };

  assert_eq!((heard.kind.as_str(), heard.data), ("job.changed", json!({ "id": 2 })));

  published(&ground.events, "assignment.changed", 3);
  assert!(within(watch.changed()).await, "a watch opened before a change hears it");
}

// An agency whose stream answers each ask with the next of these, and drains once none is left; the query of every
// ask is handed on.
async fn streaming(pages: Vec<(StatusCode, String)>) -> (AgencyClient, UnboundedReceiver<String>) {
  let pages = Arc::new(Mutex::new(VecDeque::from(pages)));
  let (asked, queries) = unbounded_channel();
  let router = Router::new().route(
    "/events",
    get(move |RawQuery(query): RawQuery| async move {
      asked.send(query.unwrap_or_default()).ok();

      let (status, body) = pages
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or((StatusCode::SERVICE_UNAVAILABLE, String::new()));

      (status, [(header::CONTENT_TYPE, "text/event-stream")], body)
    }),
  );

  (AgencyClient::new(&stood(router).await, TOKEN).unwrap(), queries)
}

async fn stood(router: Router) -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());

  tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
  base
}

fn frame(id: Option<i64>, kind: &str, data: Value) -> String {
  let envelope = json!({ "id": id, "kind": kind, "at": 1, "data": data });
  let id = id.map(|id| format!("id: {id}\n")).unwrap_or_default();

  format!("{id}event: {kind}\ndata: {envelope}\n\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_drained_or_cut_is_asked_again_from_the_last_number_read() {
  let drained = frame(Some(5), "job.changed", json!({})) + &frame(None, "stopping", Value::Null);
  let resumed = ": kept alive\n\n".to_owned()
    + &frame(None, "events.missed", json!({ "after": 5, "keptFrom": 9 }))
    + &frame(Some(9), "job.ended", json!({}));
  let (client, mut queries) = streaming(vec![
    (StatusCode::SERVICE_UNAVAILABLE, String::new()),
    (StatusCode::OK, drained),
    (StatusCode::OK, resumed),
  ])
  .await;
  let mut read = EventsRead::new(client, &["job.changed", "job.ended"], None, Duration::from_millis(1));
  let mut told = vec![];

  for _ in 0..3 {
    told.push(match within(read.next()).await {
      Heard::Event(event) => Ok((event.id, event.kind)),
      Heard::Missed(missed) => Err(missed),
    });
  }

  assert_eq!(
    told,
    [
      Ok((5, "job.changed".to_owned())),
      Err(EventsMissed {
        after: 5,
        kept_from: Some(9)
      }),
      Ok((9, "job.ended".to_owned())),
    ]
  );

  let kinds = "kinds=job.changed%2Cjob.ended";

  for expected in [kinds.to_owned(), kinds.to_owned(), format!("after=5&{kinds}")] {
    assert_eq!(queries.recv().await, Some(expected));
  }
}

// An agency holding the role session `working`, a send of it going, and no other; the words pushed to it are
// handed on to its session.
async fn holding_a_session() -> (String, UnboundedReceiver<String>) {
  let (pushed, inputs) = unbounded_channel();
  let router = Router::new()
    .route(
      "/sessions/{id}",
      get(|Path(id): Path<String>| async move {
        if id != "working" {
          let unknown = json!({ "code": "unknown-session", "error": "no session stands" });

          return (StatusCode::NOT_FOUND, Json(unknown)).into_response();
        }

        Json(Session {
          id,
          agent_name: "checkout-a".to_owned(),
          scope: SessionScope::Role,
          room_id: None,
          provider: "claude-code".to_owned(),
          model: "model-a".to_owned(),
          place: Some("/work".to_owned()),
          generation: 1,
          holder: None,
          prefix_change_reason: None,
          options: json!({}),
          fold_ratio: None,
          context: None,
          folds_itself: false,
          supervisor: None,
          role: None,
          handoff_lost: false,
          run_going: Some("run-41".to_owned()),
        })
        .into_response()
      }),
    )
    .route(
      "/sessions/{id}/words",
      post(move |Path(_): Path<String>, Json(body): Json<SendWords>| async move {
        pushed.send(body.words.clone()).ok();

        let taken = WordsTaken {
          words: body.words,
          said: WordsSaid::Delivered,
        };

        (StatusCode::CREATED, Json(taken))
      }),
    );

  (stood(router).await, inputs)
}

#[tokio::test(flavor = "multi_thread")]
async fn words_reach_a_run_s_working_send_over_the_session_routes() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let (base, mut inputs) = holding_a_session().await;
  let over = AgencySessions::new(&base, TOKEN, ground.clone()).unwrap();
  let sessions = Arc::new(JobSessions::Over(over));
  let working = SessionId("working".to_owned());

  assert_eq!(sessions.run_going(&working).await, Ok(Some("run-41".to_owned())));
  assert_eq!(
    sessions.held_scope(&SessionId("gone".to_owned())).await.map_err(|fault| fault.kind),
    Err(FaultKind::Unknown)
  );

  let ask = words::asked(json!({ "words": "one more thing" })).unwrap();
  let sent = words::to_session(ground, sessions, "working", ask)
    .await
    .map_err(|refused| refused.error)
    .unwrap();

  assert_eq!((sent.said, sent.run.as_deref()), (WordsSaid::Delivered, Some("run-41")));
  assert_eq!(inputs.recv().await, Some("one more thing".to_owned()));
}
