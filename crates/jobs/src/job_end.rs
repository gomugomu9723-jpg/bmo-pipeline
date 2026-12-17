//! A job's end giving back its slot, reaching its orderer, and its lease kept for the item's close or given
//! back (docs/api.md, 「assignments and jobs」): the slot every request of the job's run held, given back
//! whatever its lease is bound to; the report a run left, owed to the item's orderer in agency's outbox, which
//! queues it through the receiver's instruction route, and a failure in another room owed to the owner as well; the job service's lease on the
//! item kept standing where the job ended, so the item stays leased until its close ends the lease, and given
//! back where it was stopped, so the item is open again for a rerun; and the item told, at this moment, why it
//! waits, kept under its `wait-reason` label on either road the end takes. A run's end is written where the run
//! ends, so neither the room's session being replaced nor the harness that launched the job being gone loses
//! it: the outbox keeps the notice until the receiver takes it, and the receiver keeps it until a send does.

use std::collections::BTreeMap;

use sea_orm::DatabaseConnection;
use serde_json::{Value, json};
use store::run;

use crate::after_work;
use agency_server::outbox::{Keep, Notice};
use agency_server::peers::brain::Brain;
use agency_server::peers::named::test_ground;
use agency_server::places::Ground;

/// The label a waiting item keeps its waiting reason under: the reason kept at the moment a job's end was
/// delivered, or a hold taken off, so an item back in the queue is never left without one (docs/api.md,
/// 「item states」). Agency writes the two codes below at a job's end, and the console writes `hold-released`
/// under the same label when it takes an item off its hold; the reading of where items stand answers the
/// label's words as they stand and never rewrites them.
pub const WAIT_REASON_LABEL: &str = "wait-reason";

/// The reason a job that ended keeps for its item: the item is not closed, and no job of it ends that either,
/// for its close does.
pub const REASON_CLOSE_WAIT: &str = "close-wait";

/// The reason a job that ended any other way keeps for its item: it went back to the queue where it was, for a
/// rerun.
pub const REASON_JOB_STOPPED: &str = "job-stopped";

/// The waiting reason a job's end keeps for its item: `close-wait` where the job ended, `job-stopped` where it
/// ended any other way. The reading of where the item stands derives the same reason of an item's last ended
/// job where no label was kept (docs/api.md, 「item states」).
pub fn reason_of(state: &str) -> &'static str {
  if state == "ended" { REASON_CLOSE_WAIT } else { REASON_JOB_STOPPED }
}

/// Whether a job's end keeps its item's lease standing for the item's close: a job that ended, holding a
/// lease. A stopped job's item is open again for a rerun.
pub fn keeps_lease(member: &Value) -> bool {
  member["state"].as_str() == Some("ended") && member["leaseId"].as_i64().is_some_and(|lease| lease > 0)
}

/// A job's end delivered: its lease kept for the item's close where it ended, which the lease pass renews
/// until the close ends it, or given back to the job service where it was stopped; and its report queued for
/// the room's supervisor. Each call stands on its own, and a call that fails is said and never fails the job.
pub async fn delivered(ground: &Ground, member: &Value) {
  if keeps_lease(member)
    && let Err(why) = run(
      &ground.db,
      r#"UPDATE "jobs" SET "lease_kept" = true WHERE "id" = $1"#,
      vec![id_of(member).into()],
    )
    .await
  {
    eprintln!("job {}: its lease was not kept for the item's close: {why:?}", id_of(member));
  }

  if ground.testing() {
    eprintln!("job {}: its end was not delivered: the ground is a test's", id_of(member));

    return;
  }

  delivered_with(&ground.db, ground.vars(), &*ground.peers.brain, member).await;
}

/// The same, kept from the settings the deployment names, so a test reaches it with a map of its own.
pub async fn delivered_with(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  member: &Value,
) {
  if test_ground(vars) {
    eprintln!("job {}: its end was not delivered: the ground is a test's", id_of(member));

    return;
  }

  item_told_why(vars, member).await;
  if let Some(item) = member["itemId"].as_i64().filter(|item| *item > 0) {
    permission_withdrawn(vars, id_of(member), item, "with its end").await;
  }

  if !keeps_lease(member) {
    return_lease(vars, member).await;
  }

  tell_room(db, vars, brain, member).await;
}

/// The item told why it waits, as its job's end is delivered: the reason kept under the label at this moment,
/// on either road the end takes, the lease kept for the close or given back, so the item is never back in the
/// queue, or kept for its close, without one (docs/api.md, 「item states」). A service that names none and a
/// merge it refuses are said and never fail the end: the reading of where the item stands derives the same
/// reason of the job's own end where the label never stood.
async fn item_told_why(vars: &BTreeMap<String, String>, member: &Value) {
  let Some(item) = member["itemId"].as_i64().filter(|item| *item > 0) else {
    return;
  };
  let Some(service) = agency_server::queue::orderer::JobService::of(vars) else {
    eprintln!(
      "job {}: its item #{} was not told why it waits: no job service is named",
      id_of(member),
      item
    );

    return;
  };
  let reason = reason_of(member["state"].as_str().unwrap_or_default());

  if let Err(why) = service.merge_labels(&[item], &[(WAIT_REASON_LABEL, Some(reason))]).await {
    eprintln!("job {}: its item #{} was not told why it waits: {why}", id_of(member), item);
  }
}

/// The merge permission a job holds on `item` and never used taken back from the item's record of closes: an entry
/// still `open` or `testing` names a close that never merged, and left standing it keeps the item reading as
/// closing with no job to close it (docs/job-review.md, 「The job's end」). A job's end takes it back before the
/// lease is given back, so a job raised again cannot be permitted in between. An entry waiting for its deployment
/// is left. A move the service refuses is said and never fails the caller; `when` names the moment in the log.
pub(crate) async fn permission_withdrawn(vars: &BTreeMap<String, String>, job: i64, item: i64, when: &str) {
  let Some(service) = agency_server::queue::orderer::JobService::of(vars) else {
    eprintln!("job {job}: its item #{item}'s permission was not withdrawn: no job service is named");

    return;
  };

  match crate::watches::closes::withdrawn(&service, item).await {
    Ok(taken) => {
      for close in taken {
        println!(
          "job {job}: its item #{item}'s {} permission of {} was taken back {when}",
          close.phase(),
          close.repository.as_deref().unwrap_or("the repository")
        );
      }
    }
    Err(why) => eprintln!("job {job}: its item #{item}'s permission was not withdrawn: {why}"),
  }
}

/// The lease a stopped job's item was held by, given back, so the item is open again for a rerun. A lease
/// already gone is no failure.
async fn return_lease(vars: &BTreeMap<String, String>, member: &Value) {
  let lease = member["leaseId"].as_i64().unwrap_or_default();

  if lease <= 0 {
    return;
  }

  let Some(service) = agency_server::queue::orderer::JobService::of(vars) else {
    eprintln!("job {}: its lease {lease} was not returned: no job service is named", id_of(member));
    return;
  };

  let answer = service
    .send(service.request(reqwest::Method::DELETE, &format!("/leases/{lease}")))
    .await;

  match answer {
    Ok(answer) if answer.status().is_success() => {}
    Ok(answer) if answer.status() == reqwest::StatusCode::NOT_FOUND => {}
    Ok(answer) => {
      eprintln!("job {}: its lease {lease} was not returned: {}", id_of(member), answer.status())
    }
    Err(why) => eprintln!("job {}: its lease {lease} was not returned: {why}", id_of(member)),
  }
}

/// The job's report owed to the item's orderer: an instruction that waits in the receiver for the next send,
/// naming the item and carrying the report whole, with what the orderer's brain holds about the item, in the room
/// the item was asked in, else in the private room of the account whose supervisor ordered it; and a failure in a
/// room other than that account's own owed to that account as well. Once both rows are written the job's end is
/// marked owed, so the sender owes no end twice and owes one a stop cut off. No receiver named is a deployment that carries none, and then no one is told.
async fn tell_room(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
  member: &Value,
) {
  if agency_server::outbox::Receiver::of(vars).is_none() {
    eprintln!("job {}: its end was not told to the room: no receiver is named", id_of(member));

    return;
  }

  let mut orderer = agency_server::queue::orderer::orderer_of_job(vars, member).await;
  let heard_apart = crate::job_notices::owner_hears_failure(member, &orderer);
  let owner_room = agency_server::outbox::Receiver::room_of(vars, owning_account(db, &orderer).await).await;

  orderer.room = orderer.room.or(owner_room);

  let items: Vec<i64> = member["itemId"].as_i64().filter(|item| *item > 0).into_iter().collect();
  let supervisor = orderer.ordered_by.as_deref();
  let (body, _) = after_work::attached(brain, supervisor, &items, instruction_body(member, &orderer)).await;
  let ended = Notice::instruction(body, Keep::Once);
  let mut owed = true;

  if let Err(why) = agency_server::outbox::owe(db, vars, ended).await {
    eprintln!("job {}: its end was not owed to the room: {why}", id_of(member));
    owed = false;
  }

  if heard_apart && owner_room != orderer.room {
    // Keyed by the job, so the orderer's own `job-ended` and another failure of the item are never replaced by it.
    let body = crate::job_notices::failed(member, owner_room);
    let (body, _) = after_work::attached(brain, supervisor, &items, body).await;
    let failed = Notice::instruction(body, Keep::Once).keyed(format!("job-failed:{}@owner", id_of(member)));

    if let Err(why) = agency_server::outbox::owe(db, vars, failed).await {
      eprintln!("job {}: its failure was not owed to the owner's room: {why}", id_of(member));
      owed = false;
    }
  }

  if owed
    && let Err(why) =
      run(db, r#"UPDATE "jobs" SET "end_owed" = true WHERE "id" = $1"#, vec![id_of(member).into()]).await
  {
    eprintln!("job {}: its end was not marked owed: {}", id_of(member), why.detail);
  }
}

/// The ends no notice is owed for yet, owed (docs/agent-control.md, 「An item's change is told to its orderer」):
/// each job ended at least `owe_grace_seconds` ago whose end's notice was not written — a stop of agency's cut it
/// off, the store refused it, or the end was written where no server told it. Answers how many were owed.
pub async fn unowed_ends(
  db: &DatabaseConnection,
  vars: &BTreeMap<String, String>,
  brain: &dyn Brain,
) -> Result<usize, String> {
  if agency_server::outbox::Receiver::of(vars).is_none() {
    return Ok(0);
  }

  let grace = agency_server::notice_settings::NOTICE_OWE_GRACE_SECONDS.millis(db).await;
  let rows = store::all(
    db,
    r#"SELECT "id" FROM "jobs" WHERE NOT "end_owed" AND "ended_at" <= $1
         AND "state" NOT IN ('starting', 'running', 'reviewing')
       ORDER BY "id""#,
    vec![(agency_server::now_ms() - grace).into()],
  )
  .await
  .map_err(|why| why.detail)?;
  let mut owed = 0;

  for row in rows {
    let id: i64 = row.try_get("", "id").map_err(|why| why.to_string())?;
    let (member, _) = crate::control::work::job(db, id).await.map_err(|why| why.error)?;

    tell_room(db, vars, brain, &member).await;
    println!("job {id}: its end owed, no notice of it having been written");
    owed += 1;
  }

  Ok(owed)
}

/// The account a job's notices belong to: that of the supervisor that ordered its item, none where no supervisor
/// is named, the store holds none of that name, or it is filed under no account.
pub async fn owning_account(
  db: &DatabaseConnection,
  orderer: &agency_server::queue::orderer::Orderer,
) -> Option<i64> {
  let name = orderer.ordered_by.as_deref()?;

  match agency_server::supervisors::named(db, name).await {
    Ok(held) => held.and_then(|supervisor| supervisor.owner_account),
    Err(why) => {
      eprintln!("the supervisor {name} was not read: {}", why.detail);
      None
    }
  }
}

fn id_of(member: &Value) -> i64 {
  member["id"].as_i64().unwrap_or_default()
}

/// What the room's supervisor is told: the item and how the job ended, `done` for a job that ended and `stopped`
/// for one stopped, else its state and its outcome, and why its send ended short where a code was kept
/// (docs/api.md, 「assignments and jobs」). The line carries no report and no lease: the report is read with the
/// job's record and the lease with the item (docs/job-review.md, 「The job's end」).
pub fn order(member: &Value) -> String {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let state = member["state"].as_str().unwrap_or_default();
  let outcome = member["outcome"].as_str().map(str::trim).filter(|why| !why.is_empty());
  let ended = match (state, outcome) {
    ("ended", None) => "done".to_owned(),
    ("stopped", None) => "stopped".to_owned(),
    (state, Some(outcome)) if outcome == state => state.to_owned(),
    (_, Some(outcome)) => outcome.to_owned(),
    (state, None) => state.to_owned(),
  };

  // Why its send ended short, as a code, where one was kept (docs/api.md, 「assignments and jobs」).
  match member["endCause"].as_str().filter(|cause| !cause.is_empty()) {
    Some(cause) => format!("Job#{item} {ended}: ended short, {cause}"),
    None => format!("Job#{item} {ended}"),
  }
}

/// The instruction queued for the orderer: the order, the item it names as news of the queue, the orderer's
/// room, the receiver's choice where it names none, the supervisor that ordered the item that room was found
/// on, and the run it was. It is a job's status notice, an order under the sort `job`.
pub fn instruction_body(member: &Value, orderer: &agency_server::queue::orderer::Orderer) -> Value {
  let item = member["itemId"].as_i64().unwrap_or_default();
  let run = member["runId"].as_i64().filter(|run| *run != 0);
  agency_server::outbox::tagged(json!({
    "room": orderer.room,
    "said": { "order": order(member) },
    "agentName": orderer.ordered_by,
    "sort": "job",
    "kind": format!("job-ended:{item}"),
    "summary": format!("The job of Job#{item} ended"),
    "events": [format!("job-ended:#{item}")],
    "run": run,
  }))
}
