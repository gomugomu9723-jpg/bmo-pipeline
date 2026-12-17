//! A front over a store whose supervisors, repositories and role agents stand under several accounts, and a call of it
//! as one of them.

use crate::support::grounds::seeded;
use crate::support::relations::Stub;
use crate::support::scratch::Scratch;
use agency_server::control::{Front, router};
use agency_server::places::Ground;
use serde_json::Value;
use std::sync::Arc;
use tokio::net::TcpListener;

pub const TOKEN: &str = "secret";

// A ground seeded as the deployment seeds it, with the relations stand-in named in the data root's env file, which
// answers the store's owner relations.
pub async fn ground(scratch: &Scratch, home: &std::path::Path) -> (Arc<Ground>, Stub) {
  let served = seeded(scratch.db(), home).await;
  let stub = Stub::on(scratch.db(), &home.join("data")).await;

  (Arc::new(served), stub)
}

pub async fn front(ground: Arc<Ground>) -> u16 {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  let app = router(Arc::new(Front::new(TOKEN.to_owned(), ground).unwrap()));

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  port
}

// The front on a fresh ground, and the relations stand-in it asks.
pub async fn granted(scratch: &Scratch, home: &std::path::Path) -> (u16, Stub) {
  let (ground, stub) = ground(scratch, home).await;

  (front(ground).await, stub)
}

/// The rows of three sides a test of ownership changes: member 7's, member 8's and the platform's, each a
/// supervisor, a repository and a role agent of the worker role.
pub async fn rows(scratch: &Scratch, home: &std::path::Path) {
  for (side, account) in [("seven", Some(7i64)), ("eight", Some(8)), ("platform", None)] {
    scratch
      .run(
        r#"INSERT INTO "supervisors" ("name", "label", "session_scope", "prompt_shape", "owner_account",
             "created_at", "updated_at")
           VALUES ($1, $1, 'room', 'pieces', $2, 0, 0)"#,
        vec![format!("sup-{side}").into(), account.into()],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "repositories" ("name", "path", "owner_account", "created_at", "updated_at")
           VALUES ($1, $2, $3, 0, 0)"#,
        vec![
          format!("repo-{side}").into(),
          home.join(format!("repo-{side}")).to_string_lossy().into_owned().into(),
          account.into(),
        ],
      )
      .await;
    scratch
      .run(
        r#"INSERT INTO "role_agents" ("name", "role", "owner_account") VALUES ($1, 'worker', $2)"#,
        vec![format!("worker-{side}").into(), account.into()],
      )
      .await;
  }
}

pub async fn send(
  port: u16,
  method: reqwest::Method,
  path: &str,
  key: Option<&str>,
  role: Option<&str>,
  body: Value,
) -> (u16, Value) {
  let mut request = reqwest::Client::new()
    .request(method, format!("http://127.0.0.1:{port}{path}"))
    .bearer_auth(TOKEN)
    .json(&body);

  if let Some(key) = key {
    request = request.header("Owner-Key", key);
  }

  if let Some(role) = role {
    request = request.header("Owner-Role", role);
  }

  let answer = request.send().await.unwrap();

  (answer.status().as_u16(), answer.json().await.unwrap_or(Value::Null))
}
