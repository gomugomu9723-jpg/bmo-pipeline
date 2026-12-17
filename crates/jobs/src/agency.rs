//! What the pipeline reads or asks of agency's process: the cancel of a run, words offered to a working send,
//! the supply a job's send was chosen and what each run waits on. In agency's own process each is read
//! there; a pipeline standing apart reaches the agency it stands beside over its routes
//! (docs/api.md, 「executions」, 「asides」, 「supply choices」, 「run waits」 and 「tool calls」).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use agency_server::control::{Call, Refused, tool_calls};
use agency_server::door::aside;
use agency_server::door::resident::AsideOutcome;
use agency_server::places::Ground;
use agency_server::queue::stops::Stops;
use agency_server::run_waits::{HOLDING_COMMAND, HOLDING_WORK};
use agency_server::supply::Chosen;
use axum::http::StatusCode;
use bmo_agency_client::{
  AgencyClient, AsideAsk, AsideSaid, ClientFailure, ExecutionChange, RunWait, SupplyChoice, ToolCallAsk,
  ToolCalled,
};
use policy::fill_marks;
use policy::job_review::{JOB_REVIEW, NodeTool};
use serde_json::Value;

// Filled by the pipeline's own program alone.
static APART: OnceLock<AgencyClient> = OnceLock::new();

/// Stands this process apart from the agency whose routes are at `base`.
pub fn stand(base: &str, token: &str) -> Result<(), String> {
  let client = AgencyClient::new(base, token)?;

  APART.get_or_init(|| client);
  Ok(())
}

/// The agency this process stands apart from; none where the pipeline runs inside agency's.
pub fn apart() -> Option<&'static AgencyClient> {
  APART.get()
}

/// What cancels the runs of the jobs' sends.
pub enum RunStops {
  Here(Stops),
  Over(AgencyClient),
}

impl RunStops {
  pub fn of_call(call: &Call) -> Self {
    apart().map_or_else(|| Self::Here(call.stops()), |agency| Self::Over(agency.clone()))
  }

  pub fn of_ground(ground: &Ground) -> Self {
    apart().map_or_else(|| Self::Here(Stops::of(ground, None)), |agency| Self::Over(agency.clone()))
  }

  /// The run and every execution it owns cancelled.
  pub async fn cancel(&self, run: &str) -> Result<(), Refused> {
    match self {
      Self::Here(stops) => {
        stops.cancel(run).await?;
      }
      Self::Over(agency) => {
        let cancel = ExecutionChange {
          cancelled: Some(true),
        };

        crate::sessions::asked("run stop", || agency.change_execution(run, &cancel))
          .await
          .map_err(unanswered)?;
      }
    }

    Ok(())
  }
}

/// Words offered to the run's working send, answered once a look of the send says what became of them; none
/// where no door of the run listens for words.
pub async fn offer_aside(run: &str, words: &str) -> Option<AsideOutcome> {
  match apart() {
    Some(agency) => offer_over(agency, run, words).await,
    None => {
      let offer = aside::offer(run, words)?;

      Some(offer.answer.await.unwrap_or(AsideOutcome::Refused))
    }
  }
}

/// `offer_aside` to the agency given, asked once: words asked again after a cut could reach the program twice.
pub async fn offer_over(agency: &AgencyClient, run: &str, words: &str) -> Option<AsideOutcome> {
  let ask = AsideAsk {
    run: run.to_owned(),
    words: words.to_owned(),
  };

  match agency.create_asides(&ask).await {
    Ok(taken) => Some(match taken.said {
      AsideSaid::Delivered => AsideOutcome::Delivered,
      AsideSaid::Waiting => AsideOutcome::Waiting,
      AsideSaid::Refused => AsideOutcome::Refused,
    }),
    Err(ClientFailure::Answered {
      answer: Some(answer),
      ..
    }) if answer.code == "not-listening" => None,
    Err(failure) => {
      eprintln!("agency: words for the run {run} were not offered: {failure}");

      None
    }
  }
}

/// The supply a job's send was chosen, told under each name its launch reads it by to the agency this process
/// stands apart from; in agency's own process the launch reads what the choice kept there.
pub async fn tell_supply(names: &[&str], chosen: &Chosen) -> Result<(), String> {
  match apart() {
    Some(agency) => supply_over(agency, names, chosen).await,
    None => Ok(()),
  }
}

/// `tell_supply` to the agency given.
pub async fn supply_over(agency: &AgencyClient, names: &[&str], chosen: &Chosen) -> Result<(), String> {
  let choice = SupplyChoice::from(chosen);

  for name in names {
    crate::sessions::asked("supply choice", || agency.put_supply_choice(name, &choice))
      .await
      .map_err(|why| format!("the job's supply was not told to agency: {why}"))?;
  }

  Ok(())
}

/// What each run's send waited on at one reading.
#[derive(Clone, Debug, Default)]
pub struct RunWaits(BTreeMap<String, RunWait>);

impl RunWaits {
  fn of(items: Vec<RunWait>) -> Self {
    Self(items.into_iter().map(|wait| (wait.run.clone(), wait)).collect())
  }

  /// The waits this process's own watches read now.
  pub fn here() -> Self {
    Self::of(agency_server::run_waits::snapshot())
  }

  pub fn run(&self, run: &str) -> Option<&RunWait> {
    self.0.get(run)
  }

  /// Which part of the reading holds the run, by its code; none where no part names it.
  pub fn holding(&self, run: &str) -> Option<&'static str> {
    let wait = self.run(run)?;

    if wait.parked {
      Some(HOLDING_WORK)
    } else if wait.in_command {
      Some(HOLDING_COMMAND)
    } else {
      None
    }
  }

  /// The runs waiting on their own background work alone.
  pub fn parked(&self) -> BTreeSet<String> {
    self.named(|wait| wait.parked)
  }

  /// The runs whose wait stands on shell commands alone.
  pub fn in_command(&self) -> BTreeSet<String> {
    self.named(|wait| wait.in_command)
  }

  fn named(&self, holds: impl Fn(&RunWait) -> bool) -> BTreeSet<String> {
    self.0.values().filter(|wait| holds(wait)).map(|wait| wait.run.clone()).collect()
  }
}

/// The run waits as they stand now.
pub async fn run_waits() -> Result<RunWaits, String> {
  match apart() {
    Some(agency) => waits_over(agency).await,
    None => Ok(RunWaits::here()),
  }
}

/// `run_waits` of the agency given.
pub async fn waits_over(agency: &AgencyClient) -> Result<RunWaits, String> {
  agency
    .list_run_waits()
    .await
    .map(|list| RunWaits::of(list.items))
    .map_err(|why| format!("the run waits were not read: {why}"))
}

/// `run_waits` for a reading that only tells what is waited on: one that failed is said and tells no wait.
pub async fn waits_told() -> RunWaits {
  run_waits().await.unwrap_or_else(|why| {
    eprintln!("agency: {why}");

    RunWaits::default()
  })
}

/// Who a tool node's call is made for: the job's run, as the agent that ordered it and the role it holds, in the
/// checkout it works in.
pub struct ToolCaller<'a> {
  pub agent: &'a str,
  pub role: &'a str,
  pub checkout: &'a str,
  pub run: &'a str,
}

/// The tool a node names called with its arguments. Its report is what the tool wrote: the text of its content, else
/// its structured content as JSON. Where the call was refused, did not answer or the tool says it failed, the report
/// is the policy's `tool_failed` words, as the error.
pub async fn call_tool(
  ground: &Ground,
  caller: &ToolCaller<'_>,
  tool: &NodeTool,
) -> Result<String, String> {
  let named = format!("{}/{}", tool.namespace, tool.name);
  let failed = |why: &str| fill_marks(&JOB_REVIEW.tool_failed, &[("tool", &named), ("why", why)]);
  let input = match serde_json::to_value(&tool.input) {
    Ok(Value::Object(input)) => input,
    Ok(_) => return Err(failed("its input is not a table")),
    Err(why) => return Err(failed(&format!("its input does not read: {why}"))),
  };

  for (empty, what) in [
    (caller.agent.is_empty(), "the job has no supervisor that ordered it to call for"),
    (caller.checkout.is_empty(), "the job's checkout names no directory"),
  ] {
    if empty {
      return Err(failed(what));
    }
  }

  let ask = ToolCallAsk {
    agent: caller.agent.to_owned(),
    role: caller.role.to_owned(),
    checkout: caller.checkout.to_owned(),
    run: caller.run.to_owned(),
    namespace: tool.namespace.clone(),
    name: tool.name.clone(),
    input,
  };
  let called = match apart() {
    Some(agency) => agency.create_tool_calls(&ask).await.map_err(|why| why.to_string()),
    None => tool_calls::tool_called(ground, ask).await.map_err(|refused| refused.error),
  };

  match called {
    Ok(called) => told(&called).map_err(|why| failed(&why)),
    Err(why) => Err(failed(&why)),
  }
}

// What a tool's result says: its text, else its structured content; the tool's own words where it says it failed.
fn told(called: &ToolCalled) -> Result<String, String> {
  let result = &called.result;
  let text = result
    .content
    .iter()
    .filter(|part| part["type"] == "text")
    .filter_map(|part| part["text"].as_str())
    .collect::<Vec<_>>()
    .join("\n");
  let said = match (&result.structured_content, text.is_empty()) {
    (Some(content), true) => content.to_string(),
    _ => text,
  };

  if result.is_error == Some(true) { Err(said) } else { Ok(said) }
}

// A call agency refused or did not answer, as the pipeline's own route answers it.
fn unanswered(failure: ClientFailure) -> Refused {
  Refused::new(StatusCode::BAD_GATEWAY, failure.to_string()).with_code("upstream-failed")
}
