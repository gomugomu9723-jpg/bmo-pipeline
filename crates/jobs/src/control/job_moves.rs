//! A running job's stage moved to another seat (docs/api.md, 「assignments and jobs」): by the job's id or by its
//! item, whoever or whatever the supervisor's send was answering when it asked. The seat is judged as a launch
//! judges one, and what the job kept of its launch is rewritten with the item's labels that name it, so the
//! stage's next send goes out on it.

use axum::http::{Method, StatusCode};
use axum::response::Response;
use bmo_agency_client::{JobMoveAsk, JobMoved};
use policy::job_review::Pipeline;
use store::{one, run};

use crate::agency::RunStops;
use crate::control::job_stops;
use crate::control::work::{StageSeats, orderer_has_road, orderer_of_job, standing};
use agency_server::control::{Call, Refused, Route, answer};
use agency_server::places::Ground;
use agency_server::repositories::{StageSeat, stage_agent_label, stage_model_label};
use agency_server::role_agents::ItemSeats;

/// One job's stage moved to a seat for the supervisor named in the ask.
pub struct MoveJob;

impl Route for MoveJob {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/job-moves";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let ask: JobMoveAsk =
      serde_json::from_value(call.body().await?).map_err(|why| bad(format!("a job's move: {why}")))?;
    let seat = Wanted::of(&ask)?;

    let id = match (ask.job_id, ask.item_id) {
      (Some(job), None) => job,
      (None, Some(item)) => job_stops::running_job_of(call.store(), item).await?,
      _ => return Err(bad("a job's move names exactly one of jobId and itemId".to_owned())),
    };
    let moved = moved(call.ground(), &RunStops::of_call(&call), id, ask.stage.as_deref(), &seat).await?;

    Ok(answer(StatusCode::OK, serde_json::to_value(moved).unwrap_or_default()))
  }
}

fn bad(why: String) -> Refused {
  Refused::new(StatusCode::BAD_REQUEST, why).with_code("bad-request")
}

// The seat a move names: an agent or a model, exactly one, neither `auto` nor blank.
pub(crate) enum Wanted {
  Agent(String),
  Model(String),
}

impl Wanted {
  fn of(ask: &JobMoveAsk) -> Result<Self, Refused> {
    match (said(ask.agent.as_deref()), said(ask.model.as_deref())) {
      (Some(_), Some(_)) | (None, None) => {
        Err(bad("a job's move names exactly one of agent and model".to_owned()))
      }
      (Some(named), None) | (None, Some(named)) if named == agency_server::repositories::AUTO => {
        Err(bad("a job's move names a seat; auto names none".to_owned()))
      }
      (Some(agent), None) => Ok(Self::Agent(agent.to_owned())),
      (None, Some(model)) => Ok(Self::Model(model.to_owned())),
    }
  }
}

// What a field of the ask says, trimmed; none for a blank one.
fn said(text: Option<&str>) -> Option<&str> {
  text.map(str::trim).filter(|text| !text.is_empty())
}

// The stage numbers a plan of `stages` steps holds for `key`, counted from 1 (docs/job-review.md, 「Parts」).
fn numbers_of<'a>(pipeline: &'a Pipeline, key: &'a str, stages: i64) -> impl Iterator<Item = i64> + 'a {
  let count = usize::try_from(stages).unwrap_or_default();

  (1..=stages).filter(move |number| crate::job_review::stage_key(pipeline, *number, count) == Some(key))
}

/// What a stage's seat was moved to and what it named before, as `seat_moved` writes it.
pub(crate) struct SeatMoved {
  pub item: i64,
  pub role: String,
  pub agent: Option<String>,
  pub model: Option<String>,
  pub previous_agent: Option<String>,
  pub previous_model: Option<String>,
}

/// A stage's seat judged and written on the job, with the item's labels that name it: the seat judged as a launch
/// judges one, the item's labels written through the job's lease, and `stage_seats` updated where it still holds
/// what was read (docs/job-review.md, 「A stage moved to another seat」).
pub(crate) async fn seat_moved(
  ground: &Ground,
  id: i64,
  key: &str,
  wanted: &Wanted,
) -> Result<SeatMoved, Refused> {
  let Some(row) = one(
    &ground.db,
    r#"SELECT "item_id", "lease_id", "stage_seats", "worker_name", "item_agent", "review_nodes"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await?
  else {
    return Err(Refused::new(StatusCode::NOT_FOUND, format!("no job {id} stands")).with_code("no-job"));
  };
  let item: i64 = row.try_get("", "item_id")?;
  let lease: i64 = row.try_get("", "lease_id")?;
  let kept: Option<String> = row.try_get("", "stage_seats")?;
  let worker: String = row.try_get("", "worker_name")?;
  let agent_held: Option<String> = row.try_get("", "item_agent")?;
  let pipeline = crate::job_review::pipeline_kept(row.try_get("", "review_nodes")?)
    .map_err(|why| Refused::failed(format!("job {id}: {why}")))?;
  let role = pipeline.find(key).map(|node| node.agent.clone()).unwrap_or_default();
  let Some(mut config) = StageSeats::read(id, kept.as_deref())
    .map_err(|why| Refused::new(StatusCode::CONFLICT, why).with_code("no-seats"))?
  else {
    return Err(
      Refused::new(StatusCode::CONFLICT, format!("job {id} kept no stage seats from its launch"))
        .with_code("no-seats"),
    );
  };
  let named = judged(
    ground,
    &Stage {
      id,
      item,
      key,
      role: &role,
    },
    &worker,
    &config,
    wanted,
  )
  .await?;
  let previous = config.stages.get(key).cloned();
  let seat = StageSeat {
    agent: named.0.clone(),
    model: named.1.clone(),
    role: Some(role.clone()),
  };

  config.stages.insert(key.to_owned(), seat);

  let labels = [(stage_agent_label(key), named.0.clone()), (stage_model_label(key), named.1.clone())];

  let held = agent_held.as_deref();

  crate::job_leases::move_stage_labels(ground.vars(), id, item, lease, held, &pipeline, &labels)
    .await
    .map_err(|why| {
      Refused::new(
        StatusCode::BAD_GATEWAY,
        format!("job {id}'s {key} stage was not moved: the item's labels were not written: {why}"),
      )
      .with_code("upstream-failed")
    })?;

  let written = serde_json::to_string(&config).map_err(|why| Refused::failed(why.to_string()))?;
  let changed = run(
    &ground.db,
    r#"UPDATE "jobs" SET "stage_seats" = $1 WHERE "id" = $2 AND "stage_seats" IS NOT DISTINCT FROM $3"#,
    vec![written.into(), id.into(), kept.into()],
  )
  .await?;

  if changed == 0 {
    return Err(Refused::new(
      StatusCode::CONFLICT,
      format!("job {id}'s stage seats changed while the move was made; ask again"),
    ));
  }

  println!("job {id}: its {key} stage moved to {}", describe(&named));

  Ok(SeatMoved {
    item,
    role,
    previous_agent: previous.as_ref().and_then(|seat| seat.agent.clone()),
    previous_model: previous.and_then(|seat| seat.model),
    agent: named.0,
    model: named.1,
  })
}

async fn moved(
  ground: &Ground,
  stops: &RunStops,
  id: i64,
  stage: Option<&str>,
  wanted: &Wanted,
) -> Result<JobMoved, Refused> {
  let Some(row) = one(
    &ground.db,
    r#"SELECT "state", "review_stage", "review_stages", "review_nodes", "review_waits"
       FROM "jobs" WHERE "id" = $1"#,
    vec![id.into()],
  )
  .await?
  else {
    return Err(Refused::new(StatusCode::NOT_FOUND, format!("no job {id} stands")).with_code("no-job"));
  };
  let state: String = row.try_get("", "state")?;

  if !matches!(state.as_str(), "starting" | "running" | "reviewing") {
    return Err(Refused::new(StatusCode::CONFLICT, format!("job {id} is {state}")));
  }

  let waits: Option<String> = row.try_get("", "review_waits")?;

  if state == "reviewing" && waits.as_deref() == Some(crate::job_review::WAIT_BRANCHES) {
    return Err(
      Refused::new(
        StatusCode::CONFLICT,
        format!("job {id} runs the branches of its fork, so no stage of it moves until they join"),
      )
      .with_code("branches-under-way"),
    );
  }

  let under: Option<i64> = row.try_get("", "review_stage")?;
  let plan: Vec<String> = row
    .try_get::<Option<String>>("", "review_stages")?
    .and_then(|text| serde_json::from_str(&text).ok())
    .unwrap_or_default();
  let pipeline = crate::job_review::pipeline_kept(row.try_get("", "review_nodes")?)
    .map_err(|why| Refused::failed(format!("job {id}: {why}")))?;
  let keys: Vec<&str> = pipeline.node.iter().map(|node| node.key.as_str()).collect();
  // A job whose plan is not opened yet stands at its first stage; one at its final report stands at none.
  let total = i64::try_from(plan.len().max(keys.len())).unwrap_or_default();
  let at_report = under.is_none() && !plan.is_empty();
  let current = under.unwrap_or(1);
  let key = match stage.map(str::trim).filter(|key| !key.is_empty()) {
    Some(key) => keys.iter().copied().find(|held| *held == key).ok_or_else(|| {
      bad(format!(
        "a job's move names the stage {key}, and the plan's stages are {}",
        keys.join(", ")
      ))
    })?,
    None => crate::job_review::stage_key(&pipeline, current, usize::try_from(total).unwrap_or_default())
      .filter(|_| !at_report)
      .ok_or_else(|| stage_passed(id, "the stage under way"))?,
  };

  if at_report || numbers_of(&pipeline, key, total).all(|number| number < current) {
    return Err(stage_passed(id, key));
  }

  let seat = seat_moved(ground, id, key, wanted).await?;
  let named = (seat.agent.clone(), seat.model.clone());

  // The stage under way goes on at its new seat now: the send carrying it is cut at once, its work dropped, and the
  // same stage is handed back from the words it went out with (docs/job-review.md, 「A stage moved to another
  // seat」).
  let under_way = !at_report
    && crate::job_review::stage_key(&pipeline, current, usize::try_from(total).unwrap_or_default())
      == Some(key);
  let asked = under_way
    && crate::control::work::move_send(
      ground,
      stops,
      id,
      &format!("The owner moved the {key} stage to {}.", describe(&named)),
    )
    .await?;

  Ok(JobMoved {
    job_id: id,
    item_id: seat.item,
    stage: key.to_owned(),
    role: seat.role,
    agent: seat.agent,
    model: seat.model,
    previous_agent: seat.previous_agent,
    previous_model: seat.previous_model,
    under_way,
    running_work: asked.then(|| "graceful-resume".to_owned()),
  })
}

fn describe(named: &(Option<String>, Option<String>)) -> String {
  match named {
    (Some(agent), _) => format!("the agent {agent}"),
    (None, Some(model)) => format!("the model {model}"),
    (None, None) => "no seat".to_owned(),
  }
}

fn stage_passed(id: i64, what: &str) -> Refused {
  Refused::new(
    StatusCode::CONFLICT,
    format!(
      "job {id} has no {what} left to move: the stages it names have run, or it stands at its final report"
    ),
  )
  .with_code("stage-passed")
}

// The stage a move is judged for: the job, its item, the stage's key and the role it runs as.
struct Stage<'a> {
  id: i64,
  item: i64,
  key: &'a str,
  role: &'a str,
}

// The seat judged as a launch judges one (docs/role-agents.md, 「Which agent a run takes」), and as the stage's own
// send judges it when it goes out: for the job's account and place, the role the stage runs as, and the node the
// job's checkout stands on. The agent and the model it is kept as, a model naming no agent.
async fn judged(
  ground: &Ground,
  stage: &Stage<'_>,
  worker: &str,
  config: &StageSeats,
  wanted: &Wanted,
) -> Result<(Option<String>, Option<String>), Refused> {
  let Stage {
    id,
    item,
    key,
    role,
  } = *stage;
  let (label, model) = match wanted {
    Wanted::Agent(agent) => (Some(agent.as_str()), None),
    Wanted::Model(model) => (None, Some(model.as_str())),
  };
  let node = agency_server::queue::workers::worker_row(&ground.db, worker)
    .await?
    .and_then(|worker| worker.node)
    .filter(|node| !node.trim().is_empty());
  let orderer = orderer_of_job(ground, id).await.map_err(Refused::failed)?;
  let follow = orderer_has_road(ground, Some(orderer.as_str())).await?;
  let called = format!("Job#{item}");
  let refused =
    |status: StatusCode, code: &str, why: String| Refused::new(status, why).with_code(code.to_owned());
  let seats = agency_server::role_agents::item_seats(
    ground,
    label,
    model,
    role,
    config.account,
    &config.place,
    follow,
  )
  .await?;

  match seats {
    Ok(ItemSeats::Named(agent)) => {
      if agent.role != role {
        return Err(refused(
          StatusCode::UNPROCESSABLE_ENTITY,
          "wrong-role",
          format!(
            "the agent {} is of the {} role, and the {key} stage of job {id} runs as the {role} role",
            agent.name, agent.role
          ),
        ));
      }

      if agent.entry().is_none() && !follow {
        return Err(refused(
          StatusCode::UNPROCESSABLE_ENTITY,
          "agent-names-no-road",
          format!(
            "the agent {} follows a supervisor's road, and the supervisor that ordered job {id} names no road",
            agent.name
          ),
        ));
      }

      if let (Some(home), Some(node)) = (agent.home_node.as_deref(), node.as_deref())
        && home != node
      {
        return Err(refused(
          StatusCode::UNPROCESSABLE_ENTITY,
          "agent-elsewhere",
          format!(
            "the agent {} stands on node {home}, and job {id}'s checkout stands on node {node}",
            agent.name
          ),
        ));
      }

      Ok((Some(agent.name.clone()), None))
    }
    Ok(ItemSeats::Model { model, candidates }) => {
      if candidates.is_empty() {
        let (sentence, _) = crate::control::item_filings::no_candidate(
          ground,
          &called,
          role,
          &model,
          config.account,
          &config.place,
        )
        .await?;

        return Err(refused(StatusCode::UNPROCESSABLE_ENTITY, "no-candidate", sentence));
      }

      if standing(candidates, node.as_deref()).is_empty() {
        return Err(refused(
          StatusCode::UNPROCESSABLE_ENTITY,
          "no-candidate",
          format!(
            "no agent of the {role} role that runs the model {model} stands on node {}, where job {id}'s checkout stands",
            node.as_deref().unwrap_or_default()
          ),
        ));
      }

      Ok((None, Some(model)))
    }
    Ok(ItemSeats::Role { .. }) => Err(bad("a job's move names exactly one of agent and model".to_owned())),
    Err(unseated) => match unseated.refusal(&called) {
      Some((code, sentence)) => Err(refused(StatusCode::UNPROCESSABLE_ENTITY, code, sentence)),
      None => Err(bad("a job's move names a seat".to_owned())),
    },
  }
}

agency_server::moved!(MoveJob);
