mod access;
mod front;
mod item_filings;
mod item_rewrites;
mod item_states;
mod job_branches;
mod job_cut;
mod job_end;
mod job_move_sends;
mod job_moves;
mod job_prompt;
mod job_reaper;
pub(super) mod job_restart;
mod job_resume;
mod job_reviews;
mod job_roads;
mod job_stops;
mod jobs;
mod loans;
mod node_stages;
mod pane_death;
mod picked_up_road_wait;
mod pickup_restart;
mod pipeline_pins;
mod pipelines;
mod preamble;
mod resumed_launches;
mod run_acting;
mod run_ground_routes;
mod support_growth;

use serde_json::Value;

// The keys the tool's own output schema requires of a job: the schema `tool` is listed with, not one made
// again, so a key the listing demands and the answer lacks fails here as it fails a caller.
fn assert_answers_the_job_schema(tool: &str, answer: &Value) {
  let client = bmo_agency_client::AgencyClient::new("http://127.0.0.1:1", "secret").unwrap();
  let listed = agency_server::mcp::AgencyServer::new(client, Some("listing-chat-agent")).listed();
  let listing = listed.iter().find(|listing| listing.name == tool).expect("the tool is listed");
  let schema =
    Value::Object(listing.output_schema.as_ref().expect("the tool has an output schema").as_ref().clone());
  let required: Vec<&str> = schema["$defs"]["Job"]["required"]
    .as_array()
    .expect("the schema's Job requires keys")
    .iter()
    .filter_map(Value::as_str)
    .collect();

  assert!(required.contains(&"jobWaiting"), "{schema}");

  let missing: Vec<&str> = required.into_iter().filter(|key| answer.get(*key).is_none()).collect();

  assert!(missing.is_empty(), "the {tool} answer lacks {missing:?}: {answer}");
}
