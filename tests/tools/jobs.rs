//! The job tools on a node (docs/tools.md, 「The job tools on a node」): each entry asks its route of agency's server
//! for the supervisor the session's record is held by, whatever its arguments say, a filing and an instruction
//! carrying the room and the messages their place's run record names; a record held by nobody is refused
//! before agency is asked, and a refusal answered with agency's status, code and sentence. The manifest is held to
//! the tool, and each input schema to the type the supervisor's own server reads.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::extract::Path as Route;
use axum::http::StatusCode;
use axum::{Json, Router};
use bmo_agency_client::{FileItem, ItemRewrite, MoveJob, ReviewJob, StopJob};
use jobs_tool::{CAPABILITY, ENTRIES, NAMESPACE, call_with, full_name};
use schemars::JsonSchema;
use serde_json::{Value, json};
use tool_call::{Control, Labels, Session};

type Asked = Arc<Mutex<Vec<(String, Value)>>>;

async fn agency(asked: Asked) -> Control {
  let app = Router::new().route(
    "/{route}",
    axum::routing::post(move |Route(route): Route<String>, Json(body): Json<Value>| {
      let asked = asked.clone();

      async move {
        asked.lock().unwrap().push((route.clone(), body.clone()));

        match route.as_str() {
          "item-filings" if body["title"] == "refused" => (
            StatusCode::CONFLICT,
            Json(json!({ "code": "agent-unnamed", "error": "name the agent the item runs on" })),
          ),
          "item-filings" => (
            StatusCode::CREATED,
            Json(json!({ "id": 7, "state": "draft", "scope": "-9", "labels": {} })),
          ),
          // A save answered in a shape this build's type of it does not read, a field it requires gone and one
          // it never knew added: the entry hands on the answer the server gave rather than failing on it.
          "item-rewrites" => (
            StatusCode::OK,
            Json(json!({
              "item": 7, "title": "Mend the guard", "goal": "The guard refuses a good command once.",
              "background": null, "conversation": [], "standing": "a field this build never knew",
            })),
          ),
          _ => (StatusCode::NOT_FOUND, Json(json!({ "code": "not-found", "error": "no such job" }))),
        }
      }
    }),
  );
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  Control {
    port,
    token: "control".to_owned(),
    old_token: None,
  }
}

fn text(answer: &tool_call::Answer) -> String {
  serde_json::to_string(answer).unwrap()
}

// "each call asks agency's server for the supervisor the session's record is held by; a record held by nobody is
// refused before agency is asked; a refusal is answered with agency's status, code and sentence"
#[tokio::test]
async fn each_entry_asks_its_route_for_the_supervisor_the_record_is_held_by() {
  let asked = Asked::default();
  let control = agency(asked.clone()).await;
  // The record of a room's own program names its place, whose run record holds the room and the messages its send
  // answers.
  let place = tempfile::tempdir().unwrap();

  std::fs::write(
    place.path().join("run.json"),
    json!({ "env": { "BMO_RUN_CHAT": "-9", "BMO_RUN_MESSAGES": "41,42" } }).to_string(),
  )
  .unwrap();

  let held = Session {
    holder_name: "member-supervisor".to_owned(),
    owner_account: Some("60".to_owned()),
    labels: Labels {
      place: Some(place.path().to_string_lossy().into_owned().into()),
      ..Labels::default()
    },
    ..Session::default()
  };
  let item = json!({ "title": "Check the README", "goal": "Fix the typo.", "queueName": "todo",
    "repository": "bmo-agency" });

  let nobody = call_with(&control, &Session::default(), &full_name("file_item"), item.clone()).await;

  assert!(text(&nobody).contains("held by no supervisor"), "{}", text(&nobody));
  assert!(asked.lock().unwrap().is_empty(), "agency was not asked");

  let filed = text(&call_with(&control, &held, &full_name("file_item"), item).await);

  assert!(filed.contains("\\\"id\\\":7") && filed.contains("draft"), "{filed}");

  let refused = json!({ "title": "refused", "goal": "b", "queueName": "todo" });
  let refused = text(&call_with(&control, &held, &full_name("file_item"), refused).await);

  assert!(refused.contains("\"isError\":true") && refused.contains("agent-unnamed"), "{refused}");
  assert!(refused.contains("409"), "{refused}");

  let stopped = json!({ "jobId": 3, "reason": "the owner said stop" });
  let stopped = text(&call_with(&control, &held, &full_name("stop_job"), stopped).await);

  assert!(stopped.contains("\"isError\":true") && stopped.contains("no such job"), "{stopped}");

  // A further instruction asks its own route, for the holder of the record alone.
  let rewrote = json!({ "itemId": 7, "goal": "The guard refuses a good command once." });
  let rewrote = text(&call_with(&control, &held, &full_name("rewrite_item"), rewrote).await);

  assert!(rewrote.contains("refuses a good command once"), "{rewrote}");
  assert!(rewrote.contains("never knew") && !rewrote.contains("\"isError\":true"), "{rewrote}");

  let misfit = text(&call_with(&control, &held, &full_name("review_job"), json!({ "jobId": "x" })).await);

  assert!(misfit.contains("not the shape this tool takes"), "{misfit}");

  let other = text(&call_with(&control, &held, "bmo/file_item", json!({})).await);

  assert!(other.contains("holds no entry bmo/file_item"), "{other}");

  let asked = asked.lock().unwrap();

  assert_eq!(
    asked.iter().map(|(route, _)| route.as_str()).collect::<Vec<_>>(),
    ["item-filings", "item-filings", "job-stops", "item-rewrites"]
  );
  assert!(asked.iter().all(|(_, body)| body["agentName"] == "member-supervisor"), "{asked:?}");
  // The filing and the instruction carry the room and the messages the run record of their place names; a stop,
  // a move and a review name neither.
  assert_eq!((&asked[0].1["room"], &asked[0].1["messages"]), (&json!(-9), &json!([41, 42])));
  assert_eq!((&asked[3].1["room"], &asked[3].1["messages"]), (&json!(-9), &json!([41, 42])));
  assert!(
    asked[2].1.get("room").is_none() && asked[2].1.get("messages").is_none(),
    "a stop carries no room and no messages: {asked:?}",
  );
  assert_eq!(asked[0].1["repository"], "bmo-agency");
  assert_eq!(asked[3].1["goal"], "The guard refuses a good command once.");
}

// The property names a schema declares, and those it requires.
fn shape(schema: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
  let names = |value: &Value| -> BTreeSet<String> {
    value.as_object().map(|object| object.keys().cloned().collect()).unwrap_or_default()
  };
  let required = schema["required"]
    .as_array()
    .into_iter()
    .flatten()
    .filter_map(|name| name.as_str().map(str::to_owned))
    .collect();

  (names(&schema["properties"]), required)
}

fn generated<T: JsonSchema>() -> Value {
  schemars::SchemaGenerator::default().into_root_schema_for::<T>().to_value()
}

#[tokio::test]
async fn a_tool_called_under_a_record_naming_no_data_root_is_refused_before_agency_is_asked() {
  let answer = jobs_tool::call(&Session::default(), "bmo/file_item", json!({})).await;

  assert!(answer.is_error);
  assert!(answer.plain().contains("BMO_DATA_DIR"), "{}", answer.plain());
}

#[test]
fn the_manifest_declares_each_entry_as_the_tool_answers_it_and_each_schema_is_its_type_s() {
  let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tools").join("jobs");
  let manifest: toml::Value =
    toml::from_str(&std::fs::read_to_string(folder.join("tool.toml")).unwrap()).unwrap();
  let entries = manifest["entry"].as_array().unwrap();

  assert_eq!(entries.len(), ENTRIES.len());

  for (declared, entry) in entries.iter().zip(ENTRIES) {
    assert_eq!(declared["namespace"].as_str(), Some(NAMESPACE));
    assert_eq!(declared["name"].as_str(), Some(entry.name));
    assert_eq!(declared["title"].as_str(), Some(entry.title));
    assert_eq!(declared["description"].as_str(), Some(entry.description));
    assert_eq!(declared["input"].as_str(), Some(entry.input));
    assert_eq!(
      declared["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|one| one.as_str().unwrap())
        .collect::<Vec<_>>(),
      [CAPABILITY]
    );
  }

  let file = |name: &str| -> Value {
    serde_json::from_str(&std::fs::read_to_string(folder.join(name)).unwrap()).unwrap()
  };

  for (name, schema) in [
    ("file_item.json", generated::<FileItem>()),
    ("stop_job.json", generated::<StopJob>()),
    ("move_job.json", generated::<MoveJob>()),
    ("review_job.json", generated::<ReviewJob>()),
    ("rewrite_item.json", generated::<ItemRewrite>()),
  ] {
    let (properties, required) = shape(&file(name));
    let (typed, typed_required) = shape(&schema);

    assert_eq!(properties, typed, "{name} declares the properties its type reads");
    assert!(required.is_subset(&typed_required), "{name} requires only what its type requires");
    assert_eq!(file(name)["additionalProperties"], json!(false), "{name}");
  }
}
