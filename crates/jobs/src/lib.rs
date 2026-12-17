//! The job pipeline: a job carried through its stages, from the take of its item to the report its end leaves
//! (docs/job-review.md). It stands above agency, which carries each of its sends through the session contract and
//! tells it their moments at hook points (`job_moments`); agency names nothing here.

pub mod after_work;
pub mod agency;
pub mod apart;
pub mod clocks;
pub mod events;
pub mod item_states;
pub mod job_branches;
pub mod job_checks;
pub mod job_end;
pub mod job_handoff;
pub mod job_leases;
pub mod job_moments;
pub mod job_notices;
pub mod job_review;
pub mod job_review_moves;
pub mod job_rows;
pub mod job_run_failing;
pub mod job_stall;
pub mod job_waits;
pub mod job_wake;
pub mod job_words;
pub mod node_agents;
pub mod pipeline_graph;
pub mod pipeline_store;
pub mod seats;
pub mod sessions;
pub mod words;

pub mod control {
  pub mod borrowings;
  pub mod item_filings;
  pub mod item_rewrites;
  pub mod item_states;
  pub mod job_hooks;
  pub mod job_moves;
  pub mod job_stops;
  pub mod loans;
  pub mod pipelines;
  pub mod preamble;
  pub mod run_ground_routes;
  pub mod support_growth;
  pub mod words;
  pub mod work;
  pub mod work_done;
}

pub mod places {
  pub mod item_sweep;
}

pub mod queue {
  pub mod stage_waits;
  pub mod take;
}

pub mod watches {
  pub mod closes;
  pub mod deploy_failures;
  pub mod deploy_flush;
  pub mod deploy_stalls;
  pub mod job_events;
  pub mod notices_owed;
  pub mod queue_idle;
  pub mod resting;
}

use std::sync::Arc;

use agency_server::control::Front;
use agency_server::places::Ground;
use agency_server::program::{Above, Asked};

// The module the pipeline's own routes are written in.
const ROUTES: &str = module_path!();

/// The pipeline as the server program stands it above the service.
pub struct Pipeline;

impl Above for Pipeline {
  fn stand(&self, ground: &Arc<Ground>) {
    job_moments::wire(ground);
  }

  fn take_up<'a>(&'a self, ground: &'a Arc<Ground>, front: &'a Arc<Front>) -> Asked<'a> {
    sessions::stand(ground, front);
    seats::stand(ground, front);
    Box::pin(clocks::take_up(ground, front))
  }

  fn keep(&self, ground: &Arc<Ground>, front: &Arc<Front>) {
    clocks::keep(ground, front);
  }

  fn owe<'a>(&'a self, ground: &'a Arc<Ground>) -> Asked<'a> {
    Box::pin(watches::notices_owed::pass(&ground.db, ground.vars(), &*ground.peers.brain))
  }

  fn reconciled<'a>(&'a self, ground: &'a Arc<Ground>) -> Asked<'a, Result<(), String>> {
    Box::pin(async { control::work::reap_stale(ground).await.map(drop).map_err(|refusal| refusal.error) })
  }

  fn carries<'a>(&'a self, job: i64) -> Asked<'a, bool> {
    Box::pin(async move { control::work::is_carrying(job) })
  }

  fn routes_of(&self) -> Option<&'static str> {
    Some(ROUTES)
  }
}
