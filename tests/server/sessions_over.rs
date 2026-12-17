//! The pipeline's sessions reached over agency's routes (docs/api.md, 「Sessions」): what the pipeline asks of its
//! backend reads on the routes as the same start and the same send, and a job run over them ends as one run in
//! process.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use agency_jobs::control::work::launched;
use agency_jobs::job_review::ReviewSend;
use agency_jobs::sessions::AgencySessions;
use agency_server::control::session_ops::{scope_asked, work_asked, work_of};
use agency_server::job_listener::Resumed;
use agency_server::places::Ground;
use agency_server::send_keys::{KeptEnd, PREFIX};
use agent_session::{Scope, Send, SendEnd, Sessions, Start};
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use harness_providers::ARCHIVE_PROVIDERS;
use serde_json::{Value, json};

use super::control::job_restart::tool_host;
use super::review_sessions::{TAKEN, standing_on_registered};
use crate::support::grounds::{OrderEntry, seeded_with, set_provider_order, signed_in};
use crate::support::rows::repository;
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;
use crate::support::standing;

const TOKEN: &str = "secret";

/// The bodies a stand-in agency was sent, each route's in order.
#[derive(Default)]
struct Sent {
  starts: Mutex<Vec<Value>>,
  sends: Mutex<Vec<Value>>,
}

// An agency that keeps what the adapter sends it and answers a start and a send as its routes do.
async fn routes(sent: Arc<Sent>) -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let sends = sent.clone();
  let router = Router::new()
    .route(
      "/sessions",
      post(move |Json(body): Json<Value>| async move {
        let member = json!({
          "id": "a-session", "agentName": body["agentName"], "scope": "role", "roomId": null,
          "provider": body["provider"], "model": body["model"], "place": body["cwd"], "generation": 1,
          "holder": null, "prefixChangeReason": null, "options": {},
        });

        sent.starts.lock().unwrap().push(body);
        (StatusCode::CREATED, Json(member))
      }),
    )
    .route(
      "/sessions/{session}/messages",
      post(move |Path(session): Path<String>, Json(body): Json<Value>| async move {
        let end = SendEnd::answered("job-41", "Done.");
        let answered = KeptEnd::of(&session, "", &end).answer();

        sends.sends.lock().unwrap().push(body);
        (StatusCode::CREATED, Json(answered))
      }),
    );

  tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
  base
}

// Each start and send the pipeline handed its backend, handed to the adapter instead and read as the routes read
// them: the same session and the same parts.
async fn read_on_the_routes(ground: &Arc<Ground>, handed: &[(Start, Send)]) {
  let sent = Arc::new(Sent::default());
  let adapter = AgencySessions::new(&routes(sent.clone()).await, TOKEN, ground.clone()).unwrap();

  for (number, (start, send)) in handed.iter().enumerate() {
    let session = adapter.start(start.clone()).await.unwrap();
    let carried = Send {
      session: session.id,
      ..send.clone()
    };
    let end = adapter.send(carried).await.unwrap();

    assert_eq!(end.answer.as_deref(), Some("Done."));

    let started = sent.starts.lock().unwrap()[number].clone();
    let body = sent.sends.lock().unwrap()[number].clone();
    let Ok(Scope::Apart(mut apart)) = scope_asked(&started) else {
      panic!("the start reads as a role's: {started}")
    };

    apart.effort = started["effort"].as_str().map(str::to_owned);
    assert_eq!(started["composed"], true);
    assert_eq!(started["agentName"], start.agent.as_str());
    assert_eq!(Scope::Apart(apart.clone()), start.scope);

    let Ok(asked) = work_asked(&body) else { panic!("the send's parts read: {body}") };
    let work = work_of(&ground.db, &ground.roots.data, &start.agent, &apart, asked).await.unwrap();

    assert_eq!(Some(work), send.context.work);
    assert_eq!(body["prompt"], send.prompt.as_str());
    assert_eq!(body["job"], 41);
    assert_eq!(body["key"], "job-41-a-session");
    assert_eq!(body.get("variables"), None, "no variable of the orderer's crosses");
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_starts_and_sends_of_a_job_read_on_agencys_routes_as_the_ones_its_backend_was_handed() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &vars).await);

  standing_on_registered(&scratch, home.path(), 41, 410).await;
  // The supervisor that ordered the item, whose own variables the job's sends hold.
  crate::support::rows::supervisor(scratch.db(), "filer", &[]).await;
  scratch.run(r#"UPDATE "jobs" SET "ordered_by" = 'filer' WHERE "id" = 41"#, vec![]).await;

  // A send of the review on the session the job left, and one asked at another effort, which asks that session for
  // its handoff and opens a new one.
  let sessions = StandIn::answering(&[
    ("Stage two is done.", "s-1"),
    ("The handoff.", "s-1"),
    ("Stage three is done.", "s-2"),
  ]);

  for effort in ["high", "low"] {
    let left = Resumed {
      provider: "registered".into(),
      account: None,
      model: TAKEN.into(),
      session: "s-1".into(),
      effort: Some(effort.into()),
      prefix: Some("key-1".into()),
    };
    let send = ReviewSend {
      words: "Go on.".into(),
      resume: Some(left),
      fresh: false,
    };

    tokio::time::timeout(
      Duration::from_secs(60),
      launched(&ground, Some(sessions.clone()), 41, Some(send)),
    )
    .await
    .expect("the send went out within its bound")
    .unwrap()
    .expect("the send went out");
  }

  let handed: Vec<(Start, Send)> = sessions
    .started
    .lock()
    .unwrap()
    .iter()
    .cloned()
    .zip(sessions.sent.lock().unwrap().iter().cloned())
    .collect();

  let efforts: Vec<Option<&str>> = handed
    .iter()
    .map(|(_, send)| send.context.work.as_ref().and_then(|work| work.mapping.effort.as_deref()))
    .collect();

  assert_eq!(
    efforts,
    [Some("high"), Some("low"), Some("high")],
    "the handoff is asked at the effort the session it leaves answered on"
  );
  read_on_the_routes(&ground, &handed).await;
}

async fn get(port: u16, path: &str) -> Value {
  reqwest::Client::new()
    .get(format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN)
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap()
}

async fn post_to(port: u16, path: &str, body: Value) -> Value {
  let answer = reqwest::Client::new()
    .post(format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN)
    .json(&body)
    .send()
    .await
    .unwrap();
  let status = answer.status();
  let said: Value = answer.json().await.unwrap_or(Value::Null);

  assert_eq!(status.as_u16(), 201, "{said}");
  said
}

/// How a job ended, with its store and what its server said as it stood.
pub(super) struct Ran {
  pub(super) end: (Value, Value, String),
  pub(super) id: i64,
  pub(super) said: Vec<String>,
  pub(super) scratch: Scratch,
}

/// A store, a home and a data root a server may run a job of repository `helper` on, with a Claude login and the
/// socket its tool host answers on.
pub(super) struct Prepared {
  pub(super) scratch: Scratch,
  pub(super) home: tempfile::TempDir,
  pub(super) data: std::path::PathBuf,
  pub(super) host: std::path::PathBuf,
}

pub(super) async fn prepared() -> Prepared {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let login = home.path().join("login-a");
  let host = home.path().join("mcp-host.sock");

  std::fs::create_dir_all(&data).unwrap();
  signed_in(&login);
  std::fs::create_dir_all(home.path().join("helper")).unwrap();
  tool_host(&host);
  repository(
    scratch.db(),
    "helper",
    &home.path().join("helper").to_string_lossy(),
    &[("owner_account", crate::support::rows::OWNER.into())],
  )
  .await;
  scratch.run(r#"DELETE FROM "claude_accounts""#, vec![]).await;
  scratch
    .run(
      r#"INSERT INTO "claude_accounts"
           ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at", "owner_account")
         VALUES ('login-a', 'login-a', 1, 1, 'directory', $1, 0, $2)"#,
      vec![login.to_string_lossy().into_owned().into(), crate::support::rows::OWNER.into()],
    )
    .await;

  let order: Vec<OrderEntry> = ARCHIVE_PROVIDERS
    .iter()
    .map(|name| OrderEntry {
      name: (*name).to_owned(),
      enabled: *name == "claude-code",
    })
    .collect();

  set_provider_order(scratch.db(), &order).await.unwrap();

  Prepared {
    scratch,
    home,
    data,
    host,
  }
}

// One job run to its end on a server of its own that takes `road`, its item naming the first agent on Claude Code
// where `named`. With no herdr to stand its send in, the send fails and the job ends saying why.
pub(super) async fn run_to_its_end(road: (&str, &str), named: bool) -> Ran {
  let Prepared {
    scratch,
    home,
    data,
    host,
  } = prepared().await;
  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  let server = standing::stand_server_with(
    home.path(),
    &data,
    &scratch.address(),
    TOKEN,
    &[
      road,
      ("BMO_MCP_HOST_SOCKET", &host.to_string_lossy()),
      ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer"),
    ],
  );

  let (id, end) = ended_on(server.port, &scratch, home.path(), named).await;

  Ran {
    end,
    id,
    said: server.said.clone(),
    scratch,
  }
}

/// One job of repository `helper` launched over the routes on `port` and waited on until it no longer runs: its id,
/// and its state, outcome and report.
pub(super) async fn ended_on(
  port: u16,
  scratch: &Scratch,
  home: &std::path::Path,
  named: bool,
) -> (i64, (Value, Value, String)) {
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  crate::support::grounds::own_seeded(scratch.db()).await;
  crate::support::rows::supervisor(scratch.db(), "harness", &[]).await;

  let mut item = json!({ "title": "A harmless item", "goal": "Answer that nothing is to be done." });

  if named {
    let agent = store::one(
      scratch.db(),
      r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'claude-code'
         ORDER BY "name" LIMIT 1"#,
      vec![],
    )
    .await
    .unwrap()
    .unwrap();

    item["labels"] = json!({ "agent": agent.try_get::<String>("", "name").unwrap() });
  }

  let assignment = post_to(
    port,
    "/assignments",
    json!({ "itemId": 41, "holderName": "harness", "assigneeName": "helper", "item": item }),
  )
  .await;
  let job = post_to(
    port,
    "/jobs",
    json!({
      "assignmentId": assignment["id"],
      "itemId": 41,
      "leaseId": 1,
      "holderName": "harness",
      "item": item,
    }),
  )
  .await;
  let id = job["id"].as_i64().unwrap();
  let mut ended = job;

  for _ in 0..600 {
    ended = get(port, &format!("/jobs/{id}")).await;

    if !matches!(ended["state"].as_str(), Some("starting" | "running")) {
      break;
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  let report = ended["report"].as_str().unwrap_or_default();

  (
    id,
    (
      ended["state"].clone(),
      ended["outcome"].clone(),
      report.replace(&*home.to_string_lossy(), "<home>"),
    ),
  )
}

pub(super) async fn keyed(ran: &Ran) -> i64 {
  ran
    .scratch
    .count(
      r#"SELECT COUNT(*) FROM "settings" WHERE "key" LIKE $1"#,
      vec![format!("{PREFIX}%:job-{}-%", ran.id).into()],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_run_over_the_routes_ends_as_one_run_in_process() {
  let here = run_to_its_end(("AGENCY_JOB_SESSIONS", ""), false).await;
  let over = run_to_its_end(("AGENCY_JOB_SESSIONS", "http"), false).await;

  assert_eq!(here.end.0, "ended", "{}", here.end.2);
  assert_eq!(over.end, here.end);
  assert_eq!(
    (keyed(&here).await, keyed(&over).await),
    (0, 1),
    "the second job's send went over the routes"
  );
}
