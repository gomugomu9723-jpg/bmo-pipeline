//! What is owed once an item's job ends: the memories the orderer's brain holds about the item, added to the
//! order of the notice that says it ended, so that the supervisor's send carries them.

use agency_server::outbox::one_line;
use agency_server::peers::PeerFault;
use agency_server::peers::brain::Brain;
use policy::fill_marks;
use policy::job_notices::JOB_NOTICES;
use serde_json::Value;

/// `body` with the item's memories on its order, or the line saying they went unread; as it was where the brain
/// holds none.
pub fn with_memories(mut body: Value, item: i64, memories: Result<Vec<(i64, String)>, PeerFault>) -> Value {
  let number = item.to_string();
  let line = match memories {
    Ok(memories) if memories.is_empty() => return body,
    Ok(memories) => {
      let said: Vec<String> = memories
        .iter()
        .map(|(id, text)| {
          fill_marks(&JOB_NOTICES.after_work_memory, &[("id", &id.to_string()), ("text", text)])
        })
        .collect();

      fill_marks(&JOB_NOTICES.after_work_order, &[("item", &number), ("memories", &said.join("\n"))])
    }
    Err(_) => fill_marks(&JOB_NOTICES.after_work_unread, &[("item", &number)]),
  };
  let order = body["said"]["order"].as_str().unwrap_or_default();

  body["said"]["order"] = Value::String(format!("{order}; {}", one_line(line)));

  body
}

/// `body` with what the supervisor's brain holds about each of `items`, and whether anything was added, the
/// unread line included. Nothing is read where no supervisor is named.
pub async fn attached(
  brain: &dyn Brain,
  supervisor: Option<&str>,
  items: &[i64],
  mut body: Value,
) -> (Value, bool) {
  let Some(supervisor) = supervisor else {
    return (body, false);
  };
  let before = body["said"]["order"].clone();

  for &item in items {
    let memories = brain.item_memories(supervisor, item).await;

    if let Err(why) = &memories {
      eprintln!("agency: what {supervisor} keeps about item #{item} was not read: {why}");
    }

    body = with_memories(body, item, memories);
  }

  let added = body["said"]["order"] != before;

  (body, added)
}
