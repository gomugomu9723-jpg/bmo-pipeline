//! The ground as the server stands it with the job pipeline above the service.

use std::sync::Arc;

use agency_server::places::Ground;

/// A ground the job pipeline stands on as the server stands it: told the moments of every job's send.
pub fn piped(ground: Ground) -> Arc<Ground> {
  let ground = Arc::new(ground);

  agency_jobs::job_moments::wire(&ground);

  ground
}
