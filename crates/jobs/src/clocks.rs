//! The jobs the process before left, taken up again as the server starts, and the pipeline's own clocks.

use std::sync::Arc;
use std::time::Duration;

use agency_server::clock::every;
use agency_server::control::Front;
use agency_server::places::Ground;
use policy::job_notices::JOB_NOTICES;
use policy::machine_room::MACHINE_ROOM;
use policy::queue_idle::QUEUE_IDLE;
use policy::resting::RESTING;

use crate::control::work;
use crate::places::item_sweep::{StoreCluster, Sweep};
use crate::watches::{deploy_failures, deploy_flush, queue_idle, resting};
use crate::{job_branches, job_leases, job_review, pipeline_store, queue, sessions};

/// The jobs the process before left taken up as this one starts, before the routes stand.
pub async fn take_up(ground: &Arc<Ground>, front: &Front) {
  // The pipelines the store holds are stood before any job is read, so a job finds the version it began on; the
  // policy's own is written first where nobody has written one under its name.
  if let Err(why) = pipeline_store::install_default(&ground.db).await {
    eprintln!("agency: the default pipeline: {why}");
  }

  match pipeline_store::load_all(&ground.db).await {
    Ok(left_out) => left_out.iter().for_each(|why| eprintln!("agency: a pipeline version left out: {why}")),
    Err(why) => eprintln!("agency: the pipelines the store holds: {why}"),
  }

  // A job whose send had not gone out when the last process went away is launched again from what its row
  // keeps, before the pass that ends a job left running reads it (docs/api.md, 「assignments and jobs」).
  let resumed = work::resume_launches(ground, sessions::of_front(front)).await;

  if resumed > 0 {
    println!("agency: {resumed} jobs whose send had not gone out launched again");
  }

  if let Some(sessions) = sessions::of_front(front) {
    job_branches::take_up(ground, sessions).await;
  }

  if let Err(why) = work::reap_stale(ground).await {
    eprintln!("agency: the jobs left running: {}", why.error);
  }

  // A running job keeps its item's lease, whatever the harness that took it does; the same pass runs on its own
  // clock.
  if let Err(why) = job_leases::pass(&ground.db, ground.vars()).await {
    eprintln!("agency: the running jobs' leases: {}", why.detail);
  }
}

// A clock of its own: the pass run at each beat on clones of what it stands on.
macro_rules! on {
  ($name:literal, $first:expr, $period:expr, [$($held:ident),+], $pass:expr) => {{
    let (first, period) = ($first, $period);
    $(let $held = $held.clone();)+

    tokio::spawn(async move {
      every($name, first, period, move || {
        $(let $held = $held.clone();)+

        async move { $pass }
      })
      .await
    });
  }};
}

/// The pipeline's clocks, each for as long as the process runs.
pub fn keep(ground: &Arc<Ground>, front: &Arc<Front>) {
  let at_once = Duration::ZERO;
  let beat = Duration::from_secs;
  let leases = beat(policy::job_leases::JOB_LEASES.renew_seconds);
  let deployments = beat(JOB_NOTICES.deploy_read_seconds);
  let flush = beat(JOB_NOTICES.deploy_flush_read_seconds);
  let take = beat(QUEUE_IDLE.take_seconds);
  let minute = beat(QUEUE_IDLE.check_seconds);

  on!("running jobs' leases", leases, leases, [ground], {
    job_leases::pass(&ground.db, ground.vars()).await.map(drop).map_err(|why| why.detail)
  });

  // A review waiting on its close send, or on a stage that works on the live system, is read again at the resting
  // pace and handed over by itself (docs/job-review.md, 「The close's send」).
  let sessions = sessions::of_front(front);

  on!("resting jobs", at_once, beat(RESTING.read_seconds), [ground, sessions], {
    resting::pass(&ground).await;
    // A report standing at a check this policy holds not is passed over before its waits are read again, so the
    // review goes on from where that pass leaves it (docs/job-review.md, 「The checks」).
    job_review::self_review(ground.clone(), sessions.clone()).await;
    job_review::pass_unheld_checks(ground.clone(), sessions.clone()).await;
    job_review::owed_sends(ground, sessions).await;

    Ok(())
  });

  // Every deployment that ended without going live, told to the orderers of the items it carries.
  on!("deploy watch", at_once, deployments, [ground], {
    deploy_failures::pass(&ground.db, ground.vars(), &*ground.peers.brain, &ground.roots.home).await;

    Ok(())
  });

  // A repository of a change whose one before it went live is asked for at once, not at the next flush.
  on!("deploy follow", deployments, deployments, [ground], {
    deploy_flush::followed(&ground).await;

    Ok(())
  });

  // The whole deploy queue put live once the flush minutes have passed since the last flush.
  on!("deploy flush", flush, flush, [ground], {
    deploy_flush::pass(&ground).await;

    Ok(())
  });

  // The ordered take looks at the queue on its own short clock, so a seat that freed and the top item of its place
  // come together in seconds (docs/agent-control.md, 「A free seat asks for the top item of its place」).
  on!("ordered take", take, take, [front], queue::take::look(&front).await);

  on!("queue's minute pass", minute, minute, [ground, front], {
    queue_idle::pass(
      &ground.db,
      ground.vars(),
      &ground.peers.gate,
      &ground.roots.data,
      ground.peers.node.as_ref(),
      &front,
    )
    .await
  });

  let sweep = Arc::new(Sweep::default());

  on!(
    "item scratch sweep",
    at_once,
    beat(MACHINE_ROOM.clocks.item_sweep_seconds),
    [ground, sweep],
    {
      sweep
        .sweep(&ground, &StoreCluster(&ground.db))
        .await
        .map(drop)
        .map_err(|refusal| refusal.detail)
    }
  );
}
