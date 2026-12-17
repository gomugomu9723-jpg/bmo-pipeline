//! A further instruction put on an item filed already (docs/api.md, 「assignments and jobs」): its own words
//! rewritten and the words of the send the instruction arrived in added to its conversation, asked of the job service
//! once. The words a rewrite takes out of the item become one row of its history there, answered
//! where no job is launched from, and the save stops nothing that runs: what it leaves to the orderer's judgement
//! is answered with it.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{ConversationPiece, ItemRewriteAsk, ItemRewritten};
use policy::fill_marks;
use policy::job_review::JOB_REVIEW;
use serde_json::{Value, json};

use crate::control::item_filings::asked_words;
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::queue::orderer::JobService;

/// Why a rewrite naming none of an item's own words is refused: it would save the item exactly as it stands.
pub fn unsaid(item: i64) -> Refused {
  Refused::new(
    StatusCode::BAD_REQUEST,
    format!(
      "item #{item}'s instruction: name the goal, the background or what was found that it rewrites; naming nothing saves the item as it stands."
    ),
  )
  .with_code("bad-request")
}

fn upstream(why: String) -> Refused {
  Refused::new(StatusCode::BAD_GATEWAY, why).with_code("upstream-failed")
}

/// Why no rewrite can be saved where the deployment names no caller that supervises the work.
fn no_caller(item: i64) -> Refused {
  Refused::new(
    StatusCode::BAD_GATEWAY,
    format!(
      "item #{item}'s instruction waits: no supervisors' token is named to save it — name BMO_JOB_CHAT_TOKEN, or \
       BMO_JOB_CHAT_TOKEN_FILE holding a file that does."
    ),
  )
  .with_code("upstream-failed")
}

/// The job service's refusal of a save, kept as it came: its status, its code and its sentence, since the item
/// stands exactly where it stood and the orderer has the service's own words to work from.
fn refused(status: u16, answered: &Value, item: i64) -> Refused {
  let said = answered["error"].as_str().map_or_else(|| status.to_string(), str::to_owned);
  let refused = Refused::new(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), said);

  match answered["code"].as_str() {
    Some(code) => refused.with_code(code),
    None => refused.with_code("upstream-failed").with_recourse(
      None,
      Some(format!("item #{item} stands as it stood; ask again once the job service answers.")),
    ),
  }
}

/// The body the job service is asked to save with: the words the instruction names and the pieces this send added. A
/// field the instruction leaves out is written nowhere, which is what lets it stand (docs/api.md, 「assignments and
/// jobs」).
pub fn save_of(actor: &str, ask: &ItemRewriteAsk, pieces: &[ConversationPiece]) -> Value {
  let mut body = json!({ "actorName": actor });

  if let Some(goal) = ask.goal.as_deref() {
    body["goal"] = json!(goal);
  }

  if let Some(background) = ask.background.as_deref() {
    body["background"] = json!(background);
  }

  if let Some(found) = ask.found.as_deref() {
    body["found"] = json!(found);
  }

  if !pieces.is_empty() {
    body["conversation"] = json!(pieces);
  }

  body
}

/// A further instruction on an item, for the supervisor named in the ask.
pub struct RewriteItem;

impl Route for RewriteItem {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/item-rewrites";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: ItemRewriteAsk = serde_json::from_value(call.body().await?).map_err(|why| {
      Refused::new(StatusCode::BAD_REQUEST, format!("an item's further instruction: {why}"))
        .with_code("bad-request")
    })?;
    if ask.goal.is_none() && ask.background.is_none() && ask.found.is_none() && ask.conversation.is_empty()
    {
      return Err(unsaid(ask.item_id));
    }

    let vars = call.ground().vars();

    // The words of this instruction's send are read before anything is asked, so the item takes them with the
    // rewrite rather than a later reader guessing which send asked for it.
    let (pieces, words_refused) = asked_words(vars, &ask.conversation, ask.room, &ask.messages).await;

    // An instruction that arrived as room words and whose words could not be read has nothing left to save: the
    // item is left standing and the orderer is told which reading failed.
    let nothing_else =
      pieces.is_empty() && ask.goal.is_none() && ask.background.is_none() && ask.found.is_none();

    if let (Some(why), true) = (words_refused.as_deref(), nothing_else) {
      return Err(
        Refused::new(
          StatusCode::BAD_GATEWAY,
          format!("item #{}'s instruction was not saved: {why}", ask.item_id),
        )
        .with_code("upstream-failed"),
      );
    }

    let Some(service) = JobService::of_supervisor(vars) else {
      return Err(no_caller(ask.item_id));
    };

    let body = save_of(&ask.agent_name, &ask, &pieces);

    let path = format!("/items/{}/rewrites", ask.item_id);
    let (status, answered) = service
      .asked(Method::POST, &path, Some(&body))
      .await
      .map_err(|why| upstream(format!("item #{}'s instruction was not saved: {why}", ask.item_id)))?;

    if !(200..=299).contains(&status) {
      return Err(refused(status, &answered, ask.item_id));
    }

    let goal = agency_server::item_words::goal(&answered).to_owned();
    let owes = fill_marks(&JOB_REVIEW.rewrite_owes, &[("goal", goal.as_str())]);

    let rewritten = ItemRewritten {
      item: ask.item_id,
      title: answered["title"].as_str().unwrap_or_default().to_owned(),
      conversation: serde_json::from_value(answered["conversation"].clone()).unwrap_or_default(),
      background: agency_server::item_words::background(&answered).map(str::to_owned),
      found: agency_server::item_words::found(&answered).map(str::to_owned),
      running_work: answered["runningWork"].as_str().map(str::to_owned),
      words_refused,
      goal,
      owes,
    };

    Ok(answer(StatusCode::OK, serde_json::to_value(rewritten).unwrap_or_default()))
  }
}

agency_server::moved!(RewriteItem);
