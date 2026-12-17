//! The prompt every stage of a job opens on carries one text of its item — what its work is to reach. The item's
//! background and conversation are added to the investigation's send alone, never to this base prompt
//! (docs/api.md, 「assignments and jobs」; `docs/job-review.md`, 「The sends the review asks for」).

use agency_jobs::control::work::prompt_of;
use serde_json::json;

#[test]
fn the_goal_stands_under_its_heading() {
  let prompt = prompt_of(
    &json!({ "id": 12, "title": "Mend the guard", "goal": "The guard refuses a good command once." }),
    None,
  );

  assert!(prompt.starts_with("# Mend the guard"), "{prompt}");
  assert!(prompt.contains("Job#12"), "the item's number is named: {prompt}");
  assert!(prompt.contains("## Goal\n\nThe guard refuses a good command once.\n"), "{prompt}");
}

/// An item raised before a goal was one of its fields is answered as it was written, so its job opens on the one
/// text it holds.
#[test]
fn an_item_with_no_goal_is_carried_with_the_one_text_it_has() {
  let prompt =
    prompt_of(&json!({ "title": "An older row", "brief": "The text it was raised with." }), None);

  assert!(prompt.contains("The text it was raised with."), "{prompt}");
}

/// The words the item was asked in, what stands around its work, its notes and any step it held reach no base
/// prompt: the investigation's send adds the first two of those itself, and no stage takes them from here.
#[test]
fn nothing_else_the_item_says_of_itself_reaches_a_prompt() {
  let prompt = prompt_of(
    &json!({
      "title": "Quiet",
      "goal": "Nothing beside it reaches the work.",
      "stage": "A step an older filing wrote.",
      "notes": ["a note told beside the item"],
      "workOrder": { "steps": ["a step already worked"] },
      "conversation": [{ "speakerName": "tester", "text": "the words it was asked in" }],
      "background": "what stands around the work",
    }),
    None,
  );

  for said in [
    "a note told beside the item",
    "a step already worked",
    "A step an older filing wrote.",
    "the words it was asked in",
    "what stands around the work",
    "Work order",
    "Notes",
  ] {
    assert!(!prompt.contains(said), "{said} stands in the prompt: {prompt}");
  }
}
