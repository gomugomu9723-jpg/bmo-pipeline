//! A running job's word that the step its send works is done (docs/api.md, 「assignments and jobs」;
//! docs/job-review.md, 「The worker's word that the work is done」). The job's own program says it with `bmo job
//! done` and its session token, since it holds no control token, and says it only for the job running in its own
//! checkout. The word is kept for the send's end to take, which is where the review reads it; nothing is judged here
//! but the files no commit took.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{WorkDone, WorkDoneAsk};
use policy::job_review::JOB_REVIEW;
use sea_orm::DatabaseConnection;
use store::one;

use crate::job_review::WAIT_BRANCHES;
use crate::pipeline_graph::{Progress, State};

use agency_server::control::{Bearer, Call, Refused, Route, answer};
use agency_server::job_facts::kept;
use agency_server::places::Ground;
use agency_server::relations::{Kind, Relation};
use agency_server::run_acting::{self, Needs};

fn refused(status: StatusCode, code: &str, error: String) -> Refused {
  Refused::new(status, error).with_code(code)
}

/// The job working in a run, as a route a job's own program calls finds it: a starting or running job by its own
/// run, or a job waiting on its branches by the run of one, with its id, the checkout it runs in and its holder. A
/// run no such job works in is 404 `no-job`, and a session token whose holder is not the checkout the job runs in
/// 403 `not-this-job`.
pub struct RunningJob {
  pub id: i64,
  pub checkout: String,
  pub holder: String,
  /// The run in the ledger its row or its branch names, none where none is named.
  pub run: Option<i64>,
  /// The node of the branch working in the run; none for the job's own run.
  pub node: Option<String>,
}

pub async fn running_job(ground: &Ground, bearer: &Bearer, run_name: &str) -> Result<RunningJob, Refused> {
  let job = one(
    &ground.db,
    r#"SELECT "id", "worker_name", "holder_name", "run_id" FROM "jobs"
       WHERE "run_name" = $1 AND "state" IN ('starting', 'running')
       ORDER BY "id" DESC LIMIT 1"#,
    vec![run_name.into()],
  )
  .await?;
  let running = match job {
    Some(job) => Some(RunningJob {
      id: job.try_get("", "id")?,
      checkout: job.try_get("", "worker_name")?,
      holder: job.try_get("", "holder_name")?,
      run: job.try_get("", "run_id").ok().flatten(),
      node: None,
    }),
    None => branch_job(&ground.db, run_name).await?,
  }
  .ok_or_else(|| refused(StatusCode::NOT_FOUND, "no-job", format!("no job runs under {run_name}")))?;

  if let Bearer::Run { holder, .. } = bearer
    && *holder != running.checkout
  {
    return Err(refused(
      StatusCode::FORBIDDEN,
      "not-this-job",
      format!(
        "the session token is {holder}'s, and the job working in {run_name} runs in {}",
        running.checkout
      ),
    ));
  }

  Ok(running)
}

// The job whose branch works in the run `run_name`, `job-{id}-branch-{node}`: it waits on its branches, and that
// node is running in that run.
async fn branch_job(db: &DatabaseConnection, run_name: &str) -> Result<Option<RunningJob>, Refused> {
  let named = run_name.strip_prefix("job-").and_then(|rest| rest.split_once("-branch-"));
  let Some((Ok(id), node)) = named.map(|(id, node)| (id.parse::<i64>(), node)) else {
    return Ok(None);
  };
  let Some(job) = one(
    db,
    r#"SELECT "worker_name", "holder_name", "review_nodes" FROM "jobs"
       WHERE "id" = $1 AND "state" = 'reviewing' AND "review_waits" = $2"#,
    vec![id.into(), WAIT_BRANCHES.into()],
  )
  .await?
  else {
    return Ok(None);
  };
  let nodes: Option<Progress> = kept(job.try_get("", "review_nodes")?, "review_nodes")
    .map_err(|why| Refused::failed(format!("job {id}: {why}")))?;
  let Some(at) = nodes
    .and_then(|mut nodes| nodes.nodes.remove(node))
    .filter(|at| at.state == State::Running && at.run.as_deref() == Some(run_name))
  else {
    return Ok(None);
  };

  Ok(Some(RunningJob {
    id,
    checkout: job.try_get("", "worker_name")?,
    holder: job.try_get("", "holder_name")?,
    run: at.ledger,
    node: Some(node.to_owned()),
  }))
}

fn bad(why: String) -> Refused {
  refused(StatusCode::BAD_REQUEST, "bad-request", why)
}

/// Each entry trimmed; refused where one is empty, there are more than `most`, or one holds more than `chars`.
fn trimmed_list(
  list: &[String],
  most: usize,
  chars: usize,
  empty: &str,
  too_many: String,
  too_long: String,
) -> Result<Vec<String>, Refused> {
  let list: Vec<String> = list.iter().map(|entry| entry.trim().to_owned()).collect();

  if list.iter().any(String::is_empty) {
    return Err(bad(empty.to_owned()));
  }

  if list.len() > most {
    return Err(bad(too_many));
  }

  if list.iter().any(|entry| entry.chars().count() > chars) {
    return Err(bad(too_long));
  }

  Ok(list)
}

/// The word that the step the job working in the run the ask names is done.
pub struct SayDone;

impl Route for SayDone {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/work-done";
  const TAKES_RUN_TOKEN: bool = true;

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: WorkDoneAsk = serde_json::from_value(call.body().await?)
      .map_err(|why| bad(format!("a word that work is done: {why}")))?;
    let run_name = ask.run_name.trim();

    if run_name.is_empty() {
      return Err(bad("a word that work is done names its runName".to_owned()));
    }

    let live_checks = trimmed_list(
      &ask.live_checks,
      JOB_REVIEW.live_checks_most,
      JOB_REVIEW.live_check_chars,
      "a check owed once the change is live says what is to be checked",
      format!(
        "a word that work is done names at most {} checks owed once the change is live",
        JOB_REVIEW.live_checks_most
      ),
      format!(
        "a check owed once the change is live holds at most {} characters",
        JOB_REVIEW.live_check_chars
      ),
    )?;
    let parts = trimmed_list(
      &ask.parts,
      JOB_REVIEW.parts_most,
      JOB_REVIEW.part_chars,
      "a part of the work says what it covers",
      format!("an investigation names at most {} parts of the work", JOB_REVIEW.parts_most),
      format!("a part of the work holds at most {} characters", JOB_REVIEW.part_chars),
    )?;

    for (at, part) in parts.iter().enumerate() {
      if parts[..at].contains(part) {
        return Err(bad(format!("the part {part} is named more than once")));
      }
    }

    let blocked = ask.blocked.as_deref().map(str::trim).map(str::to_owned);

    if blocked.as_deref().is_some_and(str::is_empty) {
      return Err(bad(
        "a word that the work cannot pass says what stands outside the code in its way".to_owned(),
      ));
    }

    if blocked.is_some() && !(live_checks.is_empty() && parts.is_empty()) {
      return Err(bad(
        "a word that the work cannot pass names no check owed once live and no part".to_owned(),
      ));
    }

    let ground = call.ground();
    let job = running_job(ground, call.bearer(), run_name).await?;
    let job_id = job.id;

    // A run's program says it only for a run that is open and stands for an owner who edits the job's holder.
    if matches!(call.bearer(), Bearer::Run { .. }) {
      let kind = match agency_server::supervisors::named(&ground.db, &job.holder).await? {
        Some(_) => Kind::Supervisor,
        None => Kind::Agent,
      };
      let runs = run_acting::of_job(ground, job.run, &job.checkout, run_name).await?;

      run_acting::judge(ground, &runs, &Needs::on(Relation::Editor, &kind.object(&job.holder))).await?;
    }

    let heads = crate::job_review::say_done(
      ground,
      job_id,
      job.node.as_deref(),
      live_checks.clone(),
      parts.clone(),
      blocked.clone(),
    )
    .await?;
    let said = WorkDone {
      job_id,
      heads,
      live_checks,
      parts,
      blocked,
    };

    println!("job {job_id}: its send said the work is done");

    Ok(answer(StatusCode::CREATED, serde_json::to_value(said).map_err(Refused::failed)?))
  }
}

agency_server::moved!(SayDone);
