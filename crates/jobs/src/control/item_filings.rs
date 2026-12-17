//! An item a supervisor files (docs/api.md, 「assignments and jobs」): raised in the job service under the room
//! the filing names, or in the queue the room's owner answers (「Hook points」), for the account the supervisor is
//! filed under and as that person's own raise, labelled with the supervisor that filed it, and carrying the words
//! of the send that asked as the item's own conversation — the room and the message numbers the ask carries were
//! read off the run record agency wrote for the calling program, so what the item says of where it was asked, who
//! asked and in what words is agency's record and none of it the model's to write. Of the three texts an item
//! holds the model writes two, its goal and where it says one its background, and never a `brief`; the repository
//! it names goes where a launch reads it, the item's `assigneeName`.

use std::collections::BTreeMap;

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{ConversationPiece, ItemFiled, ItemFilingAsk};
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};

use agency_server::control::{Call, Refused, Route, answer};
use agency_server::peers::named::address;
use agency_server::peers::named::service_credential;
use agency_server::peers::named::token;
use agency_server::places::Ground;
use agency_server::queue::orderer::{ORDERED_BY, SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE};
use agency_server::queue::room_queue::{RoomPlace, RoomQueue, RoomQueueAnswer, RoomQueueAsk};

/// The label naming the account whose supervisor filed the item, agency's alone.
pub const ACCOUNT: &str = "account";

/// A name the ask gives, trimmed; none where it is left out or blank.
fn given(name: Option<&String>) -> Option<&str> {
  name.map(|name| name.trim()).filter(|name| !name.is_empty())
}

/// Where the item goes: the repository the ask names, which a launch reads as the item's `assigneeName`, else
/// the assignee it names; none for host work. An ask naming an assignee other than its repository is refused.
pub fn assignee_of(ask: &ItemFilingAsk) -> Result<Option<&str>, String> {
  match (given(ask.repository.as_ref()), given(ask.assignee_name.as_ref())) {
    (Some(repository), Some(assignee)) if assignee != repository => {
      Err(format!("assigneeName {assignee} is not the repository {repository} the item names"))
    }
    (Some(repository), _) => Ok(Some(repository)),
    (None, assignee) => Ok(assignee),
  }
}

/// The item the job service is asked to raise: the ask as it came with its own words — the goal, the background
/// where it names one, and `conversation` as the caller or the send's messages gave them — its queue the `place`
/// the room's owner answered or the ask's own, and its scope that place's or the room the ask names, left out
/// where neither gives one; its `account` and `ordered-by` labels agency's alone, and its `assigneeName` the
/// repository it names. A `brief` is written nowhere: an item raised from now holds three texts of its own, and
/// the words that asked for it are the conversation, not a summary of them (`docs/api.md`, 「assignments and
/// jobs」).
pub fn item_of(
  ask: &ItemFilingAsk,
  conversation: &[ConversationPiece],
  place: Option<&RoomPlace>,
) -> Result<Value, String> {
  let assignee = assignee_of(ask)?;
  let mut labels: BTreeMap<String, String> = ask
    .labels
    .iter()
    .filter(|(key, _)| !matches!(key.as_str(), ACCOUNT | ORDERED_BY))
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();

  let agent = ask.agent_name.trim();

  if !agent.is_empty() {
    labels.insert(ORDERED_BY.to_owned(), agent.to_owned());
  }

  let mut item = json!({
    "title": ask.title,
    "goal": ask.goal,
    "queueName": place.map_or(&ask.queue_name, |place| &place.queue_name),
    "labels": labels,
  });

  if let Some(scope) =
    place.map(|place| place.scope.clone()).or_else(|| ask.room.map(|room| room.to_string()))
  {
    item["scope"] = Value::from(scope);
  }

  for (field, value) in [
    ("priority", ask.priority.map(Value::from)),
    ("assigneeName", assignee.map(Value::from)),
    ("requesterName", ask.requester_name.clone().map(Value::from)),
  ] {
    if let Some(value) = value {
      item[field] = value;
    }
  }

  if let Some(background) = ask.background.as_deref().map(str::trim).filter(|said| !said.is_empty()) {
    item["background"] = json!(background);
  }

  if let Some(found) = ask.found.as_deref().map(str::trim).filter(|said| !said.is_empty()) {
    item["found"] = json!(found);
  }

  if !conversation.is_empty() {
    item["conversation"] = json!(conversation);
  }

  Ok(item)
}

/// Why a filing naming an item's one older text is refused, and what the filer writes instead: nothing writes a
/// `brief` any more, so the words go where the item keeps them — its goal, its background, its conversation.
pub fn refuse_brief(named: bool) -> Option<Refused> {
  named.then(|| {
    Refused::new(
      StatusCode::BAD_REQUEST,
      "an item's filing names a `brief`, which nothing writes any more: an item says what its work is to reach in \
       `goal`, what stands around it in `background`, and the words it was asked in stand in `conversation`, which \
       agency writes from this send".to_owned(),
    )
    .with_code("bad-request")
    .with_recourse(None, Some("File `goal` (and `background` where the goal cannot hold it all).".to_owned()))
  })
}

/// The words an item was asked in, as the send that asked said them.
///
/// Pieces the caller names stand as it gave them. Left to agency, the messages the ask names are read from the
/// receiver in the room it names, in the order they were numbered, each piece its message's number, its speaker,
/// the moment it was said and its words as said; an agent's own answer is copied under the name it is archived
/// under, and a message whose words the record cleared carries no piece. Where the ask names no room or no
/// messages, or the receiver gave nothing to read them at, the pieces come back empty, with the sentence saying
/// which it was where the reading failed: the item is filed either way, and its filer is told
/// (`docs/api.md`, 「assignments and jobs」).
pub async fn asked_words(
  vars: &BTreeMap<String, String>,
  named: &[ConversationPiece],
  room: Option<i64>,
  messages: &[i64],
) -> (Vec<ConversationPiece>, Option<String>) {
  if !named.is_empty() {
    return (named.to_vec(), None);
  }

  let Some(room) = room.filter(|_| !messages.is_empty()) else {
    return (vec![], None);
  };

  let Some(receiver) = agency_server::outbox::Receiver::of(vars) else {
    return (
      vec![],
      Some("no receiver is named to read the send's messages from — set BMO_RECEIVER_URL and BMO_RECEIVER_TOKEN".to_owned()),
    );
  };

  let mut numbers = messages.to_vec();

  numbers.sort_unstable();

  let mut pieces = Vec::new();
  let mut missed = Vec::new();

  for number in numbers {
    match receiver.message(room, number).await {
      Ok(Some(message)) => {
        if let Some(said) = piece(&message) {
          pieces.push(ConversationPiece {
            message_id: Some(number),
            ..said
          });
        }
      }
      Ok(None) => continue,
      Err(why) => missed.push(format!("{number}: {why}")),
    }
  }

  if missed.is_empty() {
    return (pieces, None);
  }

  let said = format!("the send's messages were not all read: {}", missed.join("; "));

  (if pieces.is_empty() { vec![] } else { pieces }, Some(said))
}

// One message of a room as a conversation piece: its speaker (the agent whose own answer the receiver archived,
// else the sender as the room knows them), the moment it was said and its words. None where it carries no words.
fn piece(message: &Value) -> Option<ConversationPiece> {
  let text = message["text"].as_str().map(str::trim).filter(|said| !said.is_empty())?;

  Some(ConversationPiece {
    message_id: None,
    speaker_name: message["agentName"]
      .as_str()
      .or_else(|| message["senderName"].as_str())
      .unwrap_or("someone")
      .to_owned(),
    at: message["sentAt"].as_i64(),
    text: text.to_owned(),
  })
}

/// The item for the account the filing supervisor is filed under, where it is filed under one (docs/api.md,
/// 「agent filings」): the job service's `account`, whose owner relation it writes, and the label of the same name;
/// an item of a supervisor of the platform's carries neither.
pub fn with_account(mut item: Value, account: Option<i64>) -> Value {
  if let Some(account) = account {
    item["account"] = Value::from(account);
    item["labels"][ACCOUNT] = Value::from(account.to_string());
  }

  item
}

/// What a filing or a launch whose model has no candidate is answered with (docs/repositories.md, 「An agent an
/// item names」): where agents of the role run the model and none is one the launch of `account` may take, each of
/// them with why; else that no agent of the role runs it. Answers the sentence and those agents' lines, empty for
/// the second.
pub async fn no_candidate(
  ground: &Ground,
  item: &str,
  role: &str,
  model: &str,
  account: Option<i64>,
  place: &str,
) -> Result<(String, String), Refused> {
  let agents = agency_server::role_agents::listing(&ground.db, role).await?;
  let untaken = agency_server::role_agents::untaken(ground, role, model, account, place).await?;
  let wording = if untaken.is_empty() {
    &JOB_REVIEW.no_candidate
  } else {
    &JOB_REVIEW.no_candidate_untaken
  };
  let sentence = fill_marks(
    wording,
    &[
      ("item", item),
      ("model", model),
      ("role", role),
      ("agents", &agents),
      ("untaken", &untaken),
    ],
  );

  Ok((sentence, untaken))
}

/// One item filed for the supervisor named in the ask.
pub struct FileItem;

impl Route for FileItem {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/item-filings";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: ItemFilingAsk = serde_json::from_value(call.body().await?).map_err(|why| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's filing: {why}")).with_code("bad-request")
    })?;

    if let Some(refused) = refuse_brief(ask.brief.is_some()) {
      return Err(refused);
    }

    // The words the item was asked in are read before it is raised, so the item stands with them or is filed
    // without them saying why they did not come.
    let (conversation, words_refused) =
      asked_words(call.ground().vars(), &ask.conversation, ask.room, &ask.messages).await;
    let raised_from = conversation.is_empty().then(|| ConversationPiece {
      message_id: None,
      speaker_name: ask.agent_name.clone(),
      at: Some(agency_server::now_ms()),
      text: ask.goal.clone(),
    });
    let unfit = |why: String| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's filing: {why}")).with_code("bad-request")
    };
    let goes_to = assignee_of(&ask).map_err(unfit)?;

    if let Some(repository) = given(ask.repository.as_ref())
      && agency_server::repositories::named(&call.ground().db, repository).await?.is_none()
    {
      return Err(
        Refused::new(StatusCode::UNPROCESSABLE_ENTITY, format!("no repository is named {repository}"))
          .with_code("unknown-repository"),
      );
    }

    // The repositories a change reaching several is lent at its launch, each one the store holds and no more than
    // one job's bound of checkouts (docs/api.md, 「assignments and jobs」).
    let lent = agency_server::repositories::named_repositories(
      &serde_json::to_value(&ask.labels).unwrap_or_default(),
    );
    let own = given(ask.repository.as_ref());

    for name in &lent {
      if agency_server::repositories::named(&call.ground().db, name).await?.is_none() {
        return Err(
          Refused::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("no repository is named {name}, in repositories"),
          )
          .with_code("unknown-repository"),
        );
      }
    }

    let checkouts = lent.iter().filter(|name| Some(name.as_str()) != own).count() + 1;

    // A supervisor files work on the repositories of its own account alone, and a supervisor of the platform's side
    // on the platform's (docs/api.md, 「assignments and jobs」).
    let account = agency_server::supervisors::named(&call.ground().db, &ask.agent_name)
      .await?
      .and_then(|supervisor| supervisor.owner_account);

    for name in goes_to.into_iter().chain(lent.iter().map(String::as_str)) {
      agency_server::access::works_on(call.ground(), account, name).await?;
    }

    if !lent.is_empty() && checkouts > policy::workers::WORKERS.job_checkouts_most {
      return Err(crate::control::loans::too_many(policy::workers::WORKERS.job_checkouts_most));
    }

    let upstream = |why: String| Refused::new(StatusCode::BAD_GATEWAY, why).with_code("upstream-failed");
    // Which queue a filing's room belongs to is the room's owner's to answer; a filing naming no room asks
    // no queue hook and is raised without a scope.
    let place = match ask.room {
      Some(room) => {
        let asked = RoomQueueAsk {
          room,
          account,
          repository: goes_to.map(str::to_owned),
          repositories: lent.clone(),
        };

        match call.ground().hooks.ask::<RoomQueue>(asked).await {
          RoomQueueAnswer::Place(place) => Some(place),
          RoomQueueAnswer::Nowhere => None,
          RoomQueueAnswer::Declined(declined) => {
            return Err(
              Refused::new(StatusCode::UNPROCESSABLE_ENTITY, declined.error)
                .with_code(declined.code)
                .with_recourse(None, declined.next),
            );
          }
          RoomQueueAnswer::Unanswered => {
            return Err(upstream(
              "the room's owner did not answer which queue the item goes to".to_owned(),
            ));
          }
        }
      }
      None => None,
    };
    let item = item_of(&ask, &conversation, place.as_ref()).map_err(unfit)?;
    let item = with_account(item, account);

    let vars = call.ground().vars();
    let (Some(url), Some(credential)) = (address(vars, "BMO_JOB_URL"), filing_credential(vars)) else {
      return Err(Refused::failed("no job service is named").with_code("upstream-failed"));
    };

    // The plan and its mark are read before anything is filed, so an item is never raised onto a plan it would
    // have to be mended off (docs/job-review.md, 「A stage that works on the live system」).

    let request = agency_server::transport_road::client(&url).post(format!("{url}/items"));
    // The item is raised as the account owner's own word, so it opens at once.
    let request = match account {
      Some(person) => request.header(bmo_job_client::ACTING_HEADER, person.to_string()),
      None => request,
    };
    let answered = credential
      .send(request.json(&item))
      .await
      .map_err(|why| upstream(format!("the job service: {why}")))?;
    let status = answered.status();
    let body: Value = answered.json().await.unwrap_or(Value::Null);

    if !status.is_success() {
      let said = body["error"].as_str().map_or_else(|| status.to_string(), str::to_owned);

      // A refusal of the item itself, a label naming what agency does not hold among them (docs/agent-control.md,
      // 「A label agency does not hold is refused as it is set」), is the caller's to mend, and keeps its status
      // and its code.
      if status.is_client_error() {
        let refused = Refused::new(status, format!("the job service refused the item: {said}"));

        return Err(match body["code"].as_str() {
          Some(code) => refused.with_code(code),
          None => refused,
        });
      }

      return Err(upstream(format!("the job service refused the item: {said}")));
    }

    let id = body["id"].as_i64().unwrap_or_default();
    let filed = ItemFiled {
      id,
      state: body["state"].as_str().unwrap_or_default().to_owned(),
      scope: body["scope"].as_str().map(str::to_owned),
      labels: body["labels"].clone(),
      conversation,
      raised_from,
      words_refused,
    };

    Ok(answer(StatusCode::CREATED, serde_json::to_value(filed).unwrap_or_default()))
  }
}

/// The credential an item is filed under: agency's key, with an old token behind it that a refusal of the key is
/// asked again under, the supervisors' own where the deployment names one and the deployment's shared token else.
pub fn filing_credential(vars: &BTreeMap<String, String>) -> Option<credential::Credential> {
  let (variable, file) = if token(vars, SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE).is_some() {
    (SUPERVISORS_TOKEN, SUPERVISORS_TOKEN_FILE)
  } else {
    ("BMO_JOB_TOKEN", "BMO_JOB_TOKEN_FILE")
  };

  service_credential(vars, agency_server::queue::orderer::JOB_SERVICE, variable, file)
}

agency_server::moved!(FileItem);
