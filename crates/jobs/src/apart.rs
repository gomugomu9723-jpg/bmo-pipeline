//! The pipeline as a program of its own beside agency's server, on its machine and data root: the jobs' routes
//! answered on a port of its own, their sends, seats and events over agency's routes, its points registered at
//! agency by address, and the pipeline's clocks (docs/api.md, 「The control port」).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use agency_server::clock::every;
use agency_server::control::{self, Front, Route};
use agency_server::events::Event;
use agency_server::hooks::HookPoint;
use agency_server::job_listener::{
  AgentsChanged, JobMoment, JobMomentTold, JobRoadLeft, SessionHandedOver,
};
use agency_server::places::Ground;
use agency_server::queue::settings;
use agency_server::verbs::{CONTROL_PORT, CONTROL_TOKEN, DEFAULT_CONTROL_PORT};
use agency_server::{drain, hooks, program, verbs};
use bmo_agency_client::{AgencyClient, HookRegistration};
use clap::Parser;
use policy::job_notices::JOB_NOTICES;

use crate::control::job_hooks::AnswerJobHook;
use crate::control::work;
use crate::events::{EventsRead, Heard};
use crate::{clocks, job_moments, seats, sessions, watches};

// The setting that keeps the number of the last moment read off agency's stream.
const MOMENTS_READ: &str = "job-moments-read";

// How often what no process carries any more is ended, and agency's kept registrations are followed.
const RECONCILE_PASS: Duration = Duration::from_secs(60);

/// Where the pipeline stands.
#[derive(Parser)]
#[command(
  name = "agency-pipeline",
  about = "Agency's job pipeline in a process of its own, beside its server."
)]
struct Args {
  /// The data root the server it stands beside stands on.
  #[arg(long, env = "BMO_DATA_DIR")]
  data_root: Option<PathBuf>,
  /// The port the jobs' routes are answered on, which the server's `AGENCY_JOB_ROUTES` names.
  #[arg(long, env = "AGENCY_PIPELINE_PORT")]
  port: u16,
  /// The server's control port, on this machine's loopback.
  #[arg(long, env = CONTROL_PORT, default_value_t = DEFAULT_CONTROL_PORT)]
  control_port: u16,
  /// The server's control token, which the pipeline calls it with and lets its own callers in by.
  #[arg(long, env = CONTROL_TOKEN, hide_env_values = true)]
  token: Option<String>,
}

/// The program itself.
pub async fn run() -> ExitCode {
  match serve(Args::parse()).await {
    // Drained: the process ends now; the sends it waited on go on in agency and are waited on again.
    Ok(()) => {
      println!("agency-pipeline: drained");
      std::process::exit(0)
    }
    Err(why) => {
      eprintln!("agency-pipeline: {why}");
      ExitCode::FAILURE
    }
  }
}

async fn serve(args: Args) -> Result<(), String> {
  let token = args
    .token
    .filter(|token| !token.is_empty())
    .ok_or(format!("{CONTROL_TOKEN} is not set"))?;
  let data_root = match args.data_root {
    Some(data_root) => data_root,
    None => verbs::data_root()?,
  };
  let ground = program::apart_ground(&data_root).await?;
  let base = format!("http://127.0.0.1:{}", args.control_port);
  let agency = AgencyClient::new(&base, token.clone())?;

  drain::on_stop(ground.drain.clone()).map_err(|why| format!("the stop signals: {why}"))?;

  // Before anything publishes: this process's bus has no reader but agency's stream.
  crate::events::stand(&base, &token);
  forwarded(&ground);
  crate::agency::stand(&base, &token)?;
  sessions::stand_over(&ground, &base, &token);
  seats::stand_over(&base, &token);

  // Agency answers once it has brought the store both stand on to its shape.
  tokio::select! {
    answered = sessions::asked("first", || agency.list_hooks()) => {
      answered.map_err(|why| format!("agency did not answer: {why}"))?;
    }
    () = ground.drain.begun() => return Ok(()),
  }

  // Its own points are held here before agency's kept registrations are read, its own among them.
  job_moments::wire(&ground);
  follow_kept(&ground).await;

  let listener = control::bind(args.port).await.map_err(|why| format!("the jobs' routes' port: {why}"))?;
  let address = listener.local_addr().map_err(|why| why.to_string())?;
  let front = Front::new(token.clone(), ground.clone())?
    .narrowed(crate::ROUTES)?
    .with_address(address);
  let front = Arc::new(front);
  let served = tokio::spawn(control::serve(listener, front.clone()));

  println!("agency-pipeline: the jobs' routes are served on http://{address}");

  // Registered before any job is taken up, so what its send asks finds the pipeline.
  tokio::select! {
    registered = registered(&agency, address, &token) => registered?,
    () = ground.drain.begun() => return Ok(()),
  }

  // The stream stands before anything is taken up, so no moment of a send launched here passes unread.
  let moments = moments(&ground, agency).await;

  clocks::take_up(&ground, &front).await;
  clocks::keep(&ground, &front);
  keep_apart(&ground);
  tokio::spawn(hear(ground.clone(), moments));
  println!("agency-pipeline: the jobs are taken up");

  match served.await {
    Ok(served) => served.map_err(|why| format!("the jobs' routes' port: {why}")),
    Err(why) => Err(format!("the jobs' routes are no longer served: {why}")),
  }
}

// Every event published on this process's bus handed to agency, which publishes it on its stream.
fn forwarded(ground: &Ground) {
  let mut published = ground.events.subscribe_wire(None);

  tokio::spawn(async move {
    while let Some(event) = published.next().await {
      if let Some(over) = crate::events::over() {
        over.publish(&event.name, event.body);
      }
    }
  });
}

// The pipeline's points registered at agency by this process's address, asked until agency answers. Agency
// refuses them where the pipeline stands in its own process, and two of them must not run.
async fn registered(agency: &AgencyClient, address: SocketAddr, token: &str) -> Result<(), String> {
  let here = HookRegistration {
    url: format!("http://{address}{}", AnswerJobHook::PATH),
    token: Some(token.to_owned()),
  };

  for point in [JobMoment::NAME, JobRoadLeft::NAME, SessionHandedOver::NAME, AgentsChanged::NAME] {
    sessions::asked("hook registration", || agency.put_hook(point, &here))
      .await
      .map_err(|why| format!("the point {point} was not registered at agency: {why}"))?;
  }

  Ok(())
}

async fn follow_kept(ground: &Ground) {
  if let Err(why) = hooks::follow_kept(&ground.hooks, &ground.db).await {
    eprintln!("agency-pipeline: the kept hook registrations: {why}");
  }
}

// The moments of the jobs' sends agency publishes, from the one after the last read on.
async fn moments(ground: &Ground, agency: AgencyClient) -> EventsRead {
  let after = match settings::get(&ground.db, MOMENTS_READ).await {
    Ok(read) => read.and_then(|read| read.parse().ok()),
    Err(why) => {
      eprintln!("agency-pipeline: the last moment read was not found: {}", why.detail);
      None
    }
  };
  let again = Duration::from_secs(drain::retry_after());
  let mut read = EventsRead::new(agency, &[JobMomentTold::NAME], after, again);

  read.open().await;
  read
}

async fn hear(ground: Arc<Ground>, mut moments: EventsRead) {
  loop {
    match moments.next().await {
      Heard::Event(event) => {
        match serde_json::from_value::<JobMomentTold>(event.data) {
          Ok(told) => {
            ground.hooks.ask::<JobMoment>((told.job, told.moment)).await;
          }
          Err(why) => eprintln!("agency-pipeline: the moment numbered {} did not read: {why}", event.id),
        }

        if let Err(why) = settings::set(&ground.db, MOMENTS_READ, &event.id.to_string()).await {
          eprintln!("agency-pipeline: the last moment read was not kept: {}", why.detail);
        }
      }
      Heard::Missed(missed) => {
        eprintln!("agency-pipeline: moments of the jobs' sends are no longer kept: {missed:?}");
      }
    }
  }
}

// What agency's clocks ask of a pipeline in its process, on clocks of this one's own.
fn keep_apart(ground: &Arc<Ground>) {
  let owed = ground.clone();
  let period = Duration::from_secs(JOB_NOTICES.send_seconds);

  tokio::spawn(async move {
    every("notices owed", Duration::ZERO, period, move || {
      let ground = owed.clone();

      async move {
        watches::notices_owed::pass(&ground.db, ground.vars(), &*ground.peers.brain).await;

        Ok::<(), String>(())
      }
    })
    .await
  });

  let reconciled = ground.clone();

  tokio::spawn(async move {
    every("jobs left running", RECONCILE_PASS, RECONCILE_PASS, move || {
      let ground = reconciled.clone();

      async move {
        follow_kept(&ground).await;
        work::reap_stale(&ground).await.map(drop).map_err(|why| why.error)
      }
    })
    .await
  });
}
