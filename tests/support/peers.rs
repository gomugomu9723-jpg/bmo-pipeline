//! A stand-in for the job service and the receiver in one, as the queue's notices reach them: items by their
//! number, the queues, the leases that stand, the events past a cursor and the window's oldest, and every call
//! heard; the questions asked, each told as `question.created` and settled by a reply as the service writes it;
//! the receiver answers each instruction with an id of its own and each account's private room it keeps; and the paths that fail while a test holds them
//! failing, and the calls whose answer is lost after they landed; and the label values put to it, each key's taken.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::IntoResponse;
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// One call the stand-in heard.
#[derive(Clone, Debug)]
pub struct Heard {
  pub method: Method,
  pub path: String,
  pub query: String,
  pub body: Value,
  /// The bearer token the call carried, where it carried one.
  pub bearer: Option<String>,
}

/// What the stand-in holds; a test sets it and reads the calls back.
#[derive(Default)]
pub struct Held {
  pub items: BTreeMap<i64, Value>,
  pub queues: Vec<Value>,
  /// The leases that stand and are renewed; any other is gone.
  pub leases: BTreeSet<i64>,
  /// The lease a take answers, where one is taken; a conflict where none.
  pub next_lease: Option<i64>,
  pub events: Vec<Value>,
  /// The oldest event the window holds; a cursor below it is answered 410.
  pub window_from: i64,
  pub calls: Vec<Heard>,
  pub instructions: i64,
  /// The paths answered 503 while they stand here: a peer restarting under the call.
  pub failing: BTreeSet<String>,
  /// Each item's notes, oldest first, as the job service keeps them.
  pub notes: BTreeMap<i64, Vec<Value>>,
  /// Each item's review entries, oldest first, as the job service keeps them.
  pub reviews: BTreeMap<i64, Vec<Value>>,
  /// Each item's saved work order, as the job service keeps it; an item with none here is answered 404, which is
  /// an order that was never saved. A save of the plan writes it again, as the service does.
  pub work_orders: BTreeMap<i64, Value>,
  /// Each item's tasks, as the job service keeps them: their stage, title, repository, examination and state. A
  /// save of the plan makes a task of every new step, keeps the state of one whose title stands again, and takes
  /// out the task of a step gone. Where a test sets them, the work has reached every task not `waiting`.
  pub tasks: BTreeMap<i64, Vec<Value>>,
  /// The questions asked, oldest first, as the job service keeps them.
  pub questions: Vec<Value>,
  /// The replies each question was given, by its number, as the job service keeps them.
  pub replies: BTreeMap<i64, Vec<Value>>,
  /// The calls, as `<method> <path>`, that land but whose answer is lost: answered 503 after they are made.
  pub lost: BTreeSet<String>,
  /// The instructions the receiver let go with no send carrying them, answered 404 to a read of their state;
  /// every other is answered delivered.
  pub dropped: BTreeSet<i64>,
  /// Each account's private room as the receiver keeps it; an account with none here is answered 404
  /// `private-room-missing`.
  pub private_rooms: BTreeMap<i64, i64>,
  /// The deployment's owner as the receiver's `GET /owner` names him by his sender numbers, the first of
  /// them his own; none here is answered 404 `owner-missing`.
  pub owner: Option<Vec<i64>>,
  /// The next move of an item's closes into `open` stands once it is written until the test lets it answer: the
  /// first notified as the entry stands, the second waited on before the answer goes.
  pub pausing: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}

pub type Peers = Arc<Mutex<Held>>;

impl Held {
  /// The bodies of the instructions queued, in order.
  pub fn instructed(&self) -> Vec<Value> {
    self.posted("/instructions")
  }

  fn posted(&self, path: &str) -> Vec<Value> {
    self
      .calls
      .iter()
      .filter(|call| call.method == Method::POST && call.path == path)
      .map(|call| call.body.clone())
      .collect()
  }

  /// A note added to an item, as the job service keeps it: its id, its text, its writer, its labels and the
  /// moment it was written.
  pub fn note(&mut self, item: i64, text: &str, labels: Value) {
    let id = self.notes.values().map(Vec::len).sum::<usize>() as i64 + 1;
    let note = json!({ "id": id, "itemId": item, "text": text, "actorName": "tester", "labels": labels,
                       "createdAt": chrono::Utc::now().timestamp_millis() });

    self.notes.entry(item).or_default().push(note);
  }

  // The event told next, numbered past every event held.
  fn told(&mut self, kind: &str, data: Value) {
    let id = self.events.iter().filter_map(|event| event["id"].as_i64()).max().unwrap_or(0) + 1;

    self.events.push(json!({ "id": id, "kind": kind, "at": id, "data": data }));
  }

  /// A question asked, kept open and told as the job service tells it.
  fn ask(&mut self, asked: &Value) -> Value {
    let question = json!({
      "id": self.questions.len() as i64 + 1,
      "itemId": asked["itemId"],
      "askerName": asked["askerName"],
      "text": asked["text"],
      "choices": asked["choices"],
      "state": "open",
      "toldByAsker": asked["toldByAsker"].as_bool().unwrap_or(false),
    });

    self.questions.push(question.clone());
    self.told("question.created", question.clone());

    question
  }

  /// A person's settling reply to a question, which answers it, kept as the service keeps it and told as the
  /// service tells it.
  pub fn settle(&mut self, question: i64, choice: &str) {
    if let Some(asked) = self.questions.iter_mut().find(|asked| asked["id"] == question) {
      asked["state"] = json!("answered");
    }

    let reply = json!({
      "id": question,
      "questionId": question,
      "choice": choice,
      "text": choice,
      "settles": true,
      "source": "person",
    });
    self.replies.entry(question).or_default().push(reply.clone());

    self.told("reply.created", reply);
  }

  /// A settling reply a question was given, with its words left out, as the service answers `GET
  /// /questions/{questionId}/replies` for it.
  fn replies_of(&self, question: i64) -> Value {
    let held = self.replies.get(&question).cloned().unwrap_or_default();

    json!({ "items": held, "more": false })
  }

  /// The label values put, each as its key and the values put, in order.
  pub fn label_values(&self) -> Vec<(String, Value)> {
    self
      .calls
      .iter()
      .filter(|call| call.method == Method::PUT && call.path.starts_with("/label-values/"))
      .map(|call| (call.path.trim_start_matches("/label-values/").to_owned(), call.body["values"].clone()))
      .collect()
  }

  /// The instructions withdrawn, by their id.
  pub fn withdrawn(&self) -> Vec<String> {
    self
      .calls
      .iter()
      .filter(|call| call.method == Method::DELETE && call.path.starts_with("/instructions/"))
      .map(|call| call.path.trim_start_matches("/instructions/").to_owned())
      .collect()
  }
}

/// The item a path names, with `tail` taken off it.
fn number(path: &str, tail: &str) -> i64 {
  path.trim_start_matches("/items/").trim_end_matches(tail).parse().unwrap_or_default()
}

/// One plan step as the service keeps it whole, given as its words or as an object of its fields.
fn step_of(given: &Value) -> Value {
  match given {
    Value::String(words) => json!({ "title": words, "repository": null, "examined": true }),
    given => json!({
      "title": given["title"],
      "repository": given["repository"].clone(),
      "examined": given["examined"].as_bool().unwrap_or(true),
    }),
  }
}

/// The plan a save of a work order leaves, judged and written as the job service judges and writes it: a leased
/// item's steps move only from the caller its settings mark as supervising and only ahead of the work (403
/// `steps-supervisor` and 409 `conflict` naming a step the work reached), the plan's mark names a stage the plan
/// holds, and the plan ends where its work is examined (400 `bad-request`). Answers the order as it now stands,
/// with the status the service answers a save with, or the refusal that stopped it.
fn save_plan(
  held: &mut Held,
  item: i64,
  change: &Value,
  whole: bool,
  bearer: &str,
) -> Result<(StatusCode, Value), (StatusCode, Value)> {
  let refused =
    |status: StatusCode, code: &str, error: String| Err((status, json!({ "code": code, "error": error })));
  let standing = held.work_orders.get(&item).cloned();
  let leased = held.items.get(&item).is_some_and(|item| item["state"] == "leased");
  let given = change["steps"].as_array().cloned();

  let plan: Vec<Value> = match &given {
    Some(steps) => steps.iter().map(step_of).collect(),
    None => standing
      .as_ref()
      .map(|order| order["steps"].as_array().cloned().unwrap_or_default().iter().map(step_of).collect())
      .unwrap_or_default(),
  };

  if given.is_some() {
    if leased && bearer != "supervisors-token" {
      return refused(
        StatusCode::FORBIDDEN,
        "steps-supervisor",
        "The steps of a leased item are a supervising caller's to change, and only ahead of the work."
          .to_owned(),
      );
    }

    let held_tasks = held.tasks.get(&item).cloned().unwrap_or_default();
    let bounds = standing.as_ref().and_then(|order| order["steps"].as_array()).map_or(0, Vec::len) as i64;
    let reached = held_tasks
      .iter()
      .filter(|task| task["state"].as_str() != Some("waiting"))
      .filter_map(|task| task["stage"].as_i64())
      .filter(|stage| *stage <= bounds)
      .max()
      .unwrap_or_default();

    for stage in 1..=reached {
      let place = match usize::try_from(stage - 1) {
        Ok(place) if place < plan.len() => place,
        _ => {
          return refused(
            StatusCode::CONFLICT,
            "conflict",
            format!("Step {stage} has been reached by the work, and the plan you name ends before it."),
          );
        }
      };
      let worked = match held_tasks.iter().find(|task| task["stage"].as_i64() == Some(stage)) {
        Some(task) => task,
        None => continue,
      };
      let alike = worked["title"] == plan[place]["title"]
        && worked["repository"].clone() == plan[place]["repository"]
        && worked["examined"].as_bool().unwrap_or(true)
          == plan[place]["examined"].as_bool().unwrap_or(true);

      if !alike {
        return refused(
          StatusCode::CONFLICT,
          "conflict",
          format!(
            "Step {stage} ({}) has been reached by the work and stands where it is.",
            worked["title"].as_str().unwrap_or_default()
          ),
        );
      }
    }

    // A plan of no steps is judged by none: the step that ends it has no work to examine.
    if let Some(last) = plan.last()
      && !last["examined"].as_bool().unwrap_or(true)
    {
      return refused(
        StatusCode::BAD_REQUEST,
        "bad-request",
        format!(
          "The plan's last step, {} ({}), is not examined.",
          plan.len(),
          last["title"].as_str().unwrap_or_default()
        ),
      );
    }
  }

  let standing = standing.unwrap_or(Value::Null);
  let mark = match change.get("liveStage") {
    Some(given) => given.clone(),
    None => standing["liveStage"].clone(),
  };
  let open = match change.get("open") {
    Some(given) => given.as_bool().unwrap_or(false),
    None => standing["open"].as_bool().unwrap_or(false),
  };

  if mark.is_number() {
    let stage = mark.as_i64().unwrap_or_default();

    if stage < 1 || stage as usize > plan.len() {
      return refused(
        StatusCode::BAD_REQUEST,
        "bad-request",
        format!(
          "The plan holds {} step{}, so no stage {stage} of it works on the live system.",
          plan.len(),
          if plan.len() == 1 { "" } else { "s" }
        ),
      );
    }

    if stage > 1 && !plan[usize::try_from(stage - 2).unwrap()]["examined"].as_bool().unwrap_or(true) {
      return refused(
        StatusCode::BAD_REQUEST,
        "bad-request",
        format!(
          "Step {}, the step before the one that works on the live system, is not examined.",
          stage - 1
        ),
      );
    }
  }

  // A save naming no steps moves the plan's marks alone: every task stands where it stands, with its repository
  // and its examination, as the service leaves them.
  if given.is_none() {
    let titles: Vec<Value> = plan.iter().map(|step| step["title"].clone()).collect();
    let order = json!({
      "itemId": item,
      "purpose": standing["purpose"],
      "directive": standing["directive"],
      "steps": titles,
      "liveStage": mark,
      "open": open,
      "state": standing["state"],
      "changedAt": 2,
    });

    held.work_orders.insert(item, order.clone());

    return Ok((StatusCode::OK, order));
  }

  let old = held.tasks.get(&item).cloned().unwrap_or_default();
  let tasks: Vec<Value> = plan
    .iter()
    .enumerate()
    .map(|(place, step)| {
      let kept = old.iter().find(|task| task["title"] == step["title"]);

      json!({
        "id": kept.as_ref().and_then(|task| task["id"].as_i64()).unwrap_or(place as i64 + 1),
        "itemId": item,
        "stage": place as i64 + 1,
        "title": step["title"],
        "repository": step["repository"],
        "examined": step["examined"],
        "state": kept.and_then(|task| task["state"].as_str()).unwrap_or("waiting"),
        "assigneeName": kept.and_then(|task| task["assigneeName"].as_str()),
        "after": null,
        "changedAt": 1,
      })
    })
    .collect();
  // A save names the head of the order only where it makes one; every other save leaves its purpose, its
  // directive and its standing where they are.
  let said = |field: &str, fallback: &str| {
    [change.get(field), standing.get(field)]
      .into_iter()
      .flatten()
      .filter_map(Value::as_str)
      .next()
      .unwrap_or(fallback)
      .to_owned()
  };
  let titles: Vec<Value> = plan.iter().map(|step| step["title"].clone()).collect();
  let order = json!({
    "itemId": item,
    "purpose": said("purpose", ""),
    "directive": said("directive", ""),
    "steps": titles,
    "liveStage": mark,
    "open": open,
    "state": said("state", "saved"),
    "changedAt": 2,
  });

  held.work_orders.insert(item, order.clone());
  held.tasks.insert(item, tasks);

  Ok((if whole && standing.is_null() { StatusCode::CREATED } else { StatusCode::OK }, order))
}

fn query_of(uri: &Uri) -> BTreeMap<String, String> {
  uri
    .query()
    .unwrap_or_default()
    .split('&')
    .filter_map(|pair| pair.split_once('='))
    .map(|(key, value)| (key.to_owned(), value.replace("%2C", ",").replace("%2c", ",")))
    .collect()
}

// The answer is made with no await in it, so the stand-in's lock is never held across one; a pause a test asked
// for is waited out after it.
async fn answer(
  State(peers): State<Peers>,
  method: Method,
  uri: Uri,
  headers: HeaderMap,
  body: Bytes,
) -> axum::response::Response {
  let answered = respond(&peers, &method, &uri, &headers, &body);
  let opens = uri.path().ends_with("/closes")
    && serde_json::from_slice::<Value>(&body).is_ok_and(|asked| {
      asked["closes"]
        .as_array()
        .is_some_and(|moves| moves.iter().any(|moved| moved["phase"] == "open"))
    });
  let pause = if opens { peers.lock().unwrap().pausing.take() } else { None };

  if let Some((reached, release)) = pause {
    reached.notify_one();
    release.notified().await;
  }

  answered
}

fn respond(
  peers: &Peers,
  method: &Method,
  uri: &Uri,
  headers: &HeaderMap,
  body: &Bytes,
) -> axum::response::Response {
  let body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
  let mut held = peers.lock().unwrap();
  let query = query_of(uri);

  held.calls.push(Heard {
    method: method.clone(),
    path: uri.path().to_owned(),
    query: uri.query().unwrap_or_default().to_owned(),
    body: body.clone(),
    bearer: headers
      .get("authorization")
      .and_then(|value| value.to_str().ok())
      .and_then(|value| value.strip_prefix("Bearer "))
      .map(str::to_owned),
  });

  let path = uri.path().to_owned();

  if held.failing.contains(&path) {
    return StatusCode::SERVICE_UNAVAILABLE.into_response();
  }

  let answered = match (method.as_str(), path.as_str()) {
    ("POST", "/instructions") => {
      held.instructions += 1;
      (StatusCode::CREATED, axum::Json(json!({ "id": held.instructions }))).into_response()
    }
    ("DELETE", path) if path.starts_with("/instructions/") => StatusCode::NO_CONTENT.into_response(),
    ("GET", "/owner") => match &held.owner {
      Some(senders) => axum::Json(json!({ "sender": senders.first(), "senders": senders })).into_response(),
      None => (
        StatusCode::NOT_FOUND,
        axum::Json(json!({ "code": "owner-missing", "error": "the deployment names no owner" })),
      )
        .into_response(),
    },
    ("GET", path) if path.starts_with("/accounts/") && path.ends_with("/private-room") => {
      let account: i64 =
        path["/accounts/".len()..path.len() - "/private-room".len()].parse().unwrap_or_default();

      match held.private_rooms.get(&account) {
        Some(room) => axum::Json(json!({ "room": room })).into_response(),
        None => (
          StatusCode::NOT_FOUND,
          axum::Json(
            json!({ "code": "private-room-missing", "error": "the account keeps no private room" }),
          ),
        )
          .into_response(),
      }
    }
    ("GET", path) if path.starts_with("/instructions/") => {
      let id: i64 = path.trim_start_matches("/instructions/").parse().unwrap_or_default();

      match held.dropped.contains(&id) {
        true => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
        false => axum::Json(json!({ "id": id, "state": "delivered" })).into_response(),
      }
    }
    ("PUT", path) if path.starts_with("/label-values/") => axum::Json(body.clone()).into_response(),
    ("POST", path) if path.starts_with("/items/") && path.ends_with("/closes") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/closes")
        .parse()
        .unwrap_or_default();
      let Some(record) = held.items.get(&item).map(|item| item["closeRecord"].clone()) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response();
      };
      let mut entries: Vec<Value> = record.as_array().cloned().unwrap_or_default();

      for moved in body["closes"].as_array().cloned().unwrap_or_default() {
        let repository = moved["repository"].clone();
        let holds = entries
          .iter()
          .position(|entry| entry.get("repository").cloned().unwrap_or(Value::Null) == repository);

        match moved["phase"].as_str() {
          None => {
            if let Some(place) = holds {
              entries.remove(place);
            }
          }
          Some(phase) => {
            let entry = json!({ "repository": repository, "phase": phase, "commit": moved["commit"] });

            match holds {
              Some(place) => entries[place] = entry,
              None => entries.push(entry),
            }
          }
        }
      }

      if let Some(held) = held.items.get_mut(&item) {
        held["closeRecord"] = json!(entries);
      }

      axum::Json(json!(entries)).into_response()
    }
    ("GET", "/queues") => {
      axum::Json(json!({ "items": held.queues.clone(), "more": false })).into_response()
    }
    ("GET", "/items") => {
      let states: Vec<&str> =
        query.get("state").map(|states| states.split(',').collect()).unwrap_or_default();
      let asked: Vec<i64> = query
        .get("ids")
        .map(|ids| ids.split(',').filter_map(|id| id.trim().parse().ok()).collect())
        .unwrap_or_default();
      let items: Vec<Value> = held
        .items
        .values()
        .filter(|item| states.is_empty() || states.contains(&item["state"].as_str().unwrap_or_default()))
        .filter(|item| asked.is_empty() || asked.contains(&item["id"].as_i64().unwrap_or_default()))
        .cloned()
        .collect();

      axum::Json(json!({ "items": items, "more": false })).into_response()
    }
    ("PATCH", "/items") => {
      // Several items' labels merged at once (the job service's docs/api.md, `PATCH /items`): each item the
      // stand-in holds takes the merge whole, a key given null taken off it, and every one answers as it now
      // stands with nothing refused.
      let mut changed = Vec::new();

      for id in body["ids"].as_array().cloned().unwrap_or_default() {
        let Some(item) = held.items.get_mut(&id.as_i64().unwrap_or_default()) else {
          continue;
        };

        if item.get("labels").is_none() {
          item["labels"] = json!({});
        }

        if let Some(labels) = item["labels"].as_object_mut() {
          for (key, value) in body["labels"].as_object().into_iter().flatten() {
            // A merge's value is a string set to it, or null taken off; nothing else reaches this route.
            match value.as_str() {
              Some(said) => {
                labels.insert(key.clone(), json!(said));
              }
              None => {
                labels.remove(key);
              }
            }
          }
        }

        changed.push(item.clone());
      }

      axum::Json(json!({ "changed": changed, "refused": [] })).into_response()
    }
    ("POST", path) if path.starts_with("/items/") && path.ends_with("/notes") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/notes")
        .parse()
        .unwrap_or_default();
      let labels = body["labels"].clone();

      held.note(item, body["text"].as_str().unwrap_or_default(), labels);
      (StatusCode::CREATED, axum::Json(held.notes[&item].last().cloned())).into_response()
    }
    ("POST", path) if path.starts_with("/items/") && path.ends_with("/reviews") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/reviews")
        .parse()
        .unwrap_or_default();
      // The job service reads an entry's labels as metadata of strings and refuses the whole body where a value
      // is anything else, so the stand-in reads them the same way: a review writing a structure leaves the move
      // it records with no entry at all, which only a stand-in as strict as the real service shows.
      if let Some((key, _)) =
        body["labels"].as_object().into_iter().flatten().find(|(_, value)| !value.is_string())
      {
        return (
          StatusCode::BAD_REQUEST,
          axum::Json(json!({ "code": "bad-request", "error": format!("labels.{key}: expected a string") })),
        )
          .into_response();
      }

      let entries = held.reviews.entry(item).or_default();
      let entry = json!({
        "id": entries.len() as i64 + 1,
        "itemId": item,
        "kind": body["kind"],
        "body": body["body"],
        "actorName": body["actorName"],
        "ref": body["ref"],
        "stage": body["stage"],
        "round": body["round"],
        "labels": body["labels"],
      });

      entries.push(entry.clone());
      (StatusCode::CREATED, axum::Json(entry)).into_response()
    }
    ("GET", path) if path.starts_with("/items/") && path.ends_with("/reviews") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/reviews")
        .parse()
        .unwrap_or_default();
      let entries = held.reviews.get(&item).cloned().unwrap_or_default();

      axum::Json(json!({ "items": entries, "more": false })).into_response()
    }
    ("GET", path) if path.starts_with("/items/") && path.ends_with("/notes") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/notes")
        .parse()
        .unwrap_or_default();
      let notes = held.notes.get(&item).cloned().unwrap_or_default();

      axum::Json(json!({ "items": notes, "more": false })).into_response()
    }
    ("PATCH", path) if path.contains("/work-order/tasks/") => {
      let task = path.rsplit('/').next().unwrap_or_default().parse::<i64>().unwrap_or_default();
      let item = number(path, &format!("/work-order/tasks/{task}"));
      let Some(tasks) = held.tasks.get_mut(&item) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "no-task" }))).into_response();
      };
      let Some(moved) = tasks.iter_mut().find(|one| one["id"].as_i64() == Some(task)) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "no-task" }))).into_response();
      };

      moved["state"] = body["state"].clone();

      (StatusCode::OK, axum::Json(moved.clone())).into_response()
    }
    ("GET", path) if path.ends_with("/work-order/tasks") => {
      let item = number(path, "/work-order/tasks");

      match held.work_orders.get(&item) {
        Some(_) => axum::Json(json!({
          "items": held.tasks.get(&item).cloned().unwrap_or_default(),
          "more": false,
        }))
        .into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not-found" }))).into_response(),
      }
    }
    (verb, path) if (verb == "PUT" || verb == "PATCH") && path.ends_with("/work-order") => {
      let item = number(path, "/work-order");
      let bearer = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_owned();
      match save_plan(&mut held, item, &body, verb == "PUT", &bearer) {
        Ok((status, order)) => (status, axum::Json(order)).into_response(),
        Err((status, refusal)) => (status, axum::Json(refusal)).into_response(),
      }
    }
    ("GET", path) if path.starts_with("/items/") && path.ends_with("/work-order") => {
      let item: i64 = path
        .trim_start_matches("/items/")
        .trim_end_matches("/work-order")
        .parse()
        .unwrap_or_default();

      match held.work_orders.get(&item) {
        Some(order) => axum::Json(order.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not_found" }))).into_response(),
      }
    }
    ("GET", path) if path.starts_with("/items/") => {
      let id: i64 = path.trim_start_matches("/items/").parse().unwrap_or_default();

      match held.items.get(&id) {
        Some(item) => axum::Json(item.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not_found" }))).into_response(),
      }
    }
    ("PATCH", path) if path.starts_with("/leases/") => {
      let id: i64 = path.trim_start_matches("/leases/").parse().unwrap_or_default();

      if held.leases.contains(&id) {
        axum::Json(json!({ "id": id })).into_response()
      } else {
        (StatusCode::GONE, axum::Json(json!({ "code": "gone" }))).into_response()
      }
    }
    ("POST", "/leases") => match held.next_lease {
      Some(lease) => (StatusCode::CREATED, axum::Json(json!({ "id": lease }))).into_response(),
      None => (StatusCode::CONFLICT, axum::Json(json!({ "code": "conflict" }))).into_response(),
    },
    ("GET", "/events") => {
      let after: i64 = query.get("after").and_then(|after| after.parse().ok()).unwrap_or(0);

      if after > 0 && after < held.window_from {
        return (StatusCode::GONE, axum::Json(json!({ "code": "gone" }))).into_response();
      }

      let kinds: Vec<&str> = query.get("kinds").map(|kinds| kinds.split(',').collect()).unwrap_or_default();
      let events: Vec<Value> = held
        .events
        .iter()
        .filter(|event| event["id"].as_i64().unwrap_or_default() > after)
        .filter(|event| event["id"].as_i64().unwrap_or_default() >= held.window_from)
        .filter(|event| kinds.is_empty() || kinds.contains(&event["kind"].as_str().unwrap_or_default()))
        .cloned()
        .collect();

      axum::Json(json!({ "items": events, "more": false })).into_response()
    }
    ("POST", "/questions") => (StatusCode::CREATED, axum::Json(held.ask(&body))).into_response(),
    ("GET", path) if path.ends_with("/replies") && path.starts_with("/questions/") => {
      let id: i64 = path["/questions/".len()..path.len() - "/replies".len()].parse().unwrap_or_default();

      axum::Json(held.replies_of(id)).into_response()
    }
    ("GET", path) if path.starts_with("/questions/") => {
      let id: i64 = path.trim_start_matches("/questions/").parse().unwrap_or_default();

      match held.questions.iter().find(|asked| asked["id"] == id) {
        Some(question) => axum::Json(question.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, axum::Json(json!({ "code": "not_found" }))).into_response(),
      }
    }
    ("GET", "/questions") => {
      let questions: Vec<Value> = held
        .questions
        .iter()
        .filter(|asked| {
          query.get("itemId").is_none_or(|item| item.parse().ok() == asked["itemId"].as_i64())
        })
        .filter(|asked| query.get("state").is_none_or(|state| asked["state"] == state.as_str()))
        .cloned()
        .collect();

      axum::Json(json!({ "items": questions, "more": false })).into_response()
    }
    _ => StatusCode::NOT_FOUND.into_response(),
  };

  if held.lost.contains(&format!("{method} {path}")) {
    return StatusCode::SERVICE_UNAVAILABLE.into_response();
  }

  answered
}

/// The stand-in served, with the settings that name it as both the job service and the receiver.
pub async fn stand() -> (Peers, BTreeMap<String, String>) {
  let peers: Peers = Arc::default();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().fallback(answer).with_state(peers.clone());

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

  let vars = [
    ("BMO_JOB_URL".to_owned(), address.clone()),
    ("BMO_JOB_TOKEN".to_owned(), "job-token".to_owned()),
    ("BMO_JOB_CHAT_TOKEN".to_owned(), "supervisors-token".to_owned()),
    ("BMO_RECEIVER_URL".to_owned(), address),
    ("BMO_RECEIVER_TOKEN".to_owned(), "receiver-token".to_owned()),
  ]
  .into();

  (peers, vars)
}

/// An item as the job service answers it.
pub fn item(id: i64, state: &str, extra: Value) -> Value {
  let mut item = json!({ "id": id, "title": format!("item {id}"), "state": state, "queueName": "todo" });

  if let (Some(item), Some(extra)) = (item.as_object_mut(), extra.as_object()) {
    item.extend(extra.clone());
  }

  item
}
