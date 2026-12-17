//! A further instruction put on an item filed already (docs/api.md, 「assignments and jobs」): one save writes the
//! item's own words and the words the instruction was said in; what it names alone moves, what it leaves stands, and
//! the answer carries the judgement the save cannot make.

use agency_jobs::control::item_rewrites::{save_of, unsaid};
use axum::http::StatusCode;
use bmo_agency_client::{ConversationPiece, ItemRewriteAsk};
use policy::job_review::JOB_REVIEW;

fn ask(named: &[(&str, &str)]) -> ItemRewriteAsk {
  let words = |key: &str| named.iter().find(|(at, _)| *at == key).map(|(_, said)| (*said).to_owned());

  ItemRewriteAsk {
    agent_name: "chat-agent".to_owned(),
    room: None,
    messages: vec![],
    item_id: 4546,
    goal: words("goal"),
    background: words("background"),
    found: words("found"),
    conversation: vec![],
  }
}

fn piece(number: i64, said: &str) -> ConversationPiece {
  ConversationPiece {
    message_id: Some(number),
    speaker_name: "tester".to_owned(),
    at: Some(1_700_000_000_000 + number),
    text: said.to_owned(),
  }
}

/// The instruction's own words and the pieces this send added go in one body, and the actor is the supervisor the
/// send was carried by — never a name the model wrote; a field left out is written nowhere, so it stands.
#[test]
fn its_words_and_its_send_s_messages_are_one_save_and_what_it_leaves_out_stands() {
  let given = ask(&[
    ("goal", "The console shows the three first."),
    ("background", "It shows them at a phone's width."),
    ("found", "The console sorts by name in its list view."),
  ]);
  let body = save_of("chat-agent", &given, &[piece(31, "show the three first")]);

  assert_eq!(body["actorName"], "chat-agent");
  assert_eq!(body["goal"], "The console shows the three first.");
  assert_eq!(body["background"], "It shows them at a phone's width.");
  assert_eq!(body["found"], "The console sorts by name in its list view.");
  assert_eq!(body["conversation"][0]["messageId"], 31);

  let bare = save_of("chat-agent", &ask(&[]), &[]);

  assert_eq!(bare, serde_json::json!({ "actorName": "chat-agent" }), "only the actor is said: {bare}");
}

#[test]
fn an_instruction_naming_nothing_says_what_to_name() {
  let refused = unsaid(4546);

  assert_eq!(refused.status, StatusCode::BAD_REQUEST);
  assert!(
    refused.error.contains("goal")
      && refused.error.contains("background")
      && refused.error.contains("found"),
    "{}",
    refused.error
  );
}

/// The rule the save leaves to its orderer is said with the goal as the save left it, and it names the three
/// judgements: the stage standing, the work behind the work, and a new item where the goal cannot hold the ask.
#[test]
fn the_answer_carries_the_judgement_the_save_cannot_make() {
  let owes =
    policy::fill_marks(&JOB_REVIEW.rewrite_owes, &[("goal", "The console shows the three first.")]);

  assert!(owes.contains("The console shows the three first."), "{owes}");
  assert!(owes.contains("stage under way stands"), "{owes}");
  assert!(owes.contains("stop_job"), "{owes}");
  assert!(owes.contains("new item"), "{owes}");
  assert!(owes.contains("widens no step"), "a note is told as well: {owes}");
  assert!(!owes.contains('{'), "every mark is filled: {owes}");
}
