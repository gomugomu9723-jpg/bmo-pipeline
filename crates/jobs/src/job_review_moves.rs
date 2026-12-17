//! A job's review as its log tells it (docs/job-review.md, 「The record」): each move the review makes is one note
//! in the job's own log, its sentence in English and its facts in the line's `jobReview` metadata — the move's
//! code, the stage and round it was made at, and who made it — so a screen words it by the code rather than by the
//! sentence.

use sea_orm::DatabaseConnection;
use serde_json::json;

use agency_server::run_log::json::Json;

/// A report handed to its orderer for the check it stands at.
pub const HANDED: &str = "handed";
/// A send's answer to the orderer's question handed back for the check.
pub const ANSWER_HANDED: &str = "answer-handed";
/// A verifier's failed verdict taken as the orderer's check, the work having been sent back as often as the
/// ceiling allows.
pub const VERIFIER_HANDED: &str = "verifier-handed";
/// The check due told to the orderer again, raised to the owner's room, or the checkout given up for a review
/// long waited.
pub const RETOLD: &str = "retold";
pub const RAISED: &str = "raised";
pub const GAVE_UP: &str = "gave-up";
/// A question put to the work, and a correction or a sending back written for it.
pub const ASKED: &str = "asked";
pub const CORRECTED: &str = "corrected";
pub const REJECTED: &str = "rejected";
pub const VERIFIER_REJECTED: &str = "verifier-rejected";
/// A pass that went back for files no commit took.
pub const REJECTED_OPEN: &str = "rejected-open";
/// The report passed: by the orderer, by the owner, by the verifier, or by agency where nothing examines it.
pub const PASSED: &str = "passed";
pub const VERIFIER_PASSED: &str = "verifier-passed";
pub const RAN_ON: &str = "ran-on";
/// The work put to the owner, and the owner's ruling on it.
pub const ESCALATED: &str = "escalated";
pub const RULED: &str = "ruled";
/// The close's send handed over after the examination reached it.
pub const CLOSE_HANDED: &str = "close-handed";

/// The words a code is written with; `{who}` stands for the one who made the move.
fn phrase(code: &str) -> &'static str {
  match code {
    HANDED => "the report was handed to its supervisor for its check",
    ANSWER_HANDED => "the answer was handed to its supervisor for its check",
    VERIFIER_HANDED => {
      "the failed verification was handed to its supervisor, the work having been sent back as often as it may be"
    }
    RETOLD => "the check still waits and its supervisor was told again",
    RAISED => "the check has waited long and the owner was told",
    GAVE_UP => "the check has waited past its span and the job gave its checkout up",
    ASKED => "the {who} asked the work a question",
    CORRECTED => "the {who} corrected the report's sentences",
    REJECTED => "the {who} sent the work back",
    VERIFIER_REJECTED => "the {who} failed the verification and sent the implementation back",
    REJECTED_OPEN => "the {who} sent the work back for files no commit took",
    PASSED => "the {who} passed the report",
    VERIFIER_PASSED => "the {who} passed the verification",
    RAN_ON => "the stage ran on without an examination",
    ESCALATED => "the {who} put the work to the owner",
    RULED => "the {who} answered the question put to the owner",
    CLOSE_HANDED => "the close was handed to the job",
    _ => "the review moved",
  }
}

/// One move of a job's review written into the job's log. `stage` and `round` are where the review stood when it
/// was made; `who` is `supervisor`, `owner`, `verifier` or `agency`.
pub async fn moved(
  db: &DatabaseConnection,
  id: i64,
  code: &str,
  who: &str,
  stage: Option<i64>,
  round: i64,
) {
  let at = stage.map_or_else(String::new, |stage| format!("stage {stage}, "));
  let text = format!("Review, {at}round {round}: {}.", phrase(code).replace("{who}", who));
  let metadata = serde_json::from_value::<Json>(json!({
    "jobReview": { "code": code, "stage": stage, "round": round, "actor": who },
  }))
  .ok();

  crate::control::work::noted_with(db, id, &text, metadata).await;
}
