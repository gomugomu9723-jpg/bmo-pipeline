//! The job pipeline's answers at the points a job's send tells its moments at (`job_listener`): a stall, a wake, a
//! failing run and a looping check told to the orderer of the job's item, and the road the send moved to kept.

use std::sync::{Arc, Weak};

use serde_json::Value;

use crate::job_wake::Telling;
use crate::{job_checks, job_handoff, job_review, job_rows, job_run_failing, job_stall, job_wake};
use agency_server::door::stall::StallChange;
use agency_server::job_listener::{
  AgentsChanged, JobMoment, JobRoadLeft, Marked, Moment, RoadLeft, SessionHandedOver,
};
use agency_server::places::Ground;

/// The pipeline registered at the points, on the ground its jobs stand on.
pub fn wire(ground: &Arc<Ground>) {
  let kept = Arc::downgrade(ground);

  ground.hooks.register::<JobMoment, _, _>(move |(job, moment)| {
    let kept = Weak::clone(&kept);

    async move { heard(kept.upgrade()?.as_ref(), job, moment).await }
  });

  let kept = Arc::downgrade(ground);

  ground.hooks.register::<JobRoadLeft, _, _>(move |left| {
    let kept = Weak::clone(&kept);

    async move {
      match kept.upgrade() {
        Some(ground) => road_left(&ground, left).await,
        None => <JobRoadLeft as agency_server::hooks::HookPoint>::default_answer(left),
      }
    }
  });
  let kept = Arc::downgrade(ground);

  ground.hooks.register::<SessionHandedOver, _, _>(move |session| {
    let kept = Weak::clone(&kept);

    async move {
      if let Some(ground) = kept.upgrade()
        && let Some(sessions) = crate::sessions::of_ground(&ground)
      {
        crate::control::work::handed_over(&ground, sessions.as_ref(), &session).await;
      }

      true
    }
  });

  let kept = Arc::downgrade(ground);

  ground.hooks.register::<AgentsChanged, _, _>(move |()| {
    let kept = Weak::clone(&kept);

    async move {
      if let Some(ground) = kept.upgrade() {
        crate::watches::queue_idle::agents_changed(&ground.db, ground.peers.node.as_ref(), ground.vars())
          .await;
      }
    }
  });
}

/// One moment of a job's send carried to what follows it; the mark of a check going round in a loop answered, for
/// the send to be told.
pub async fn heard(ground: &Ground, job: i64, moment: Moment) -> Option<Marked> {
  let (db, vars) = (&ground.db, ground.vars());

  match moment {
    Moment::RunFinished(run) => {
      let looping = job_checks::finished(db, vars, job, &run).await?;

      return Some(Marked {
        words: looping.words(),
        note: looping.note(),
      });
    }
    Moment::Looped => {
      if let Err(why) = job_rows::ended_by_loop(db, job).await {
        eprintln!("job {job}: its loop was not kept as why it ended: {}", why.detail);
      }
    }
    Moment::Stall(StallChange::Stalled(stall)) => {
      job_stall::tell(db, vars, &member(ground, job).await?, &stall).await;
    }
    Moment::Stall(StallChange::Resumed) => job_stall::withdraw(db, vars, item(ground, job).await?).await,
    Moment::RunFailing(one) => job_run_failing::tell(db, vars, &member(ground, job).await?, &one).await,
    Moment::Woken(stood) => {
      job_wake::tell(db, vars, &member(ground, job).await?, &stood, Telling::Woken).await;
    }
    Moment::Killed(stood) => {
      job_wake::tell(db, vars, &member(ground, job).await?, &stood, Telling::Killed).await;
    }
    Moment::Waits { hold, begins } => crate::control::work::hold_job(ground, job, Some(hold), begins).await,
    Moment::WaitsNoMore => crate::control::work::hold_job(ground, job, None, false).await,
    Moment::Resumes { worked, words } => job_review::keep_resumption(db, job, &worked, &words).await,
    Moment::PickedUpEnded {
      worked,
      end,
      prefix,
    } => {
      // A branch's end writes nothing of the job's own line.
      if let Some(key) = crate::job_branches::branch_of(job, &end.run) {
        let key = key.to_owned();

        crate::job_branches::picked_up(job, &key, *end);

        return None;
      }

      // A pipeline standing apart outlives agency's restart: it may wait on this very send under its key, or have
      // heard its end already.
      if crate::agency::apart().is_some() && !crate::control::work::end_unheard(ground, job).await {
        return None;
      }

      if let Some(worked) = &worked {
        job_review::session_picked_up(db, job, worked).await;
      }

      let end = agent_session::SendEnd { prefix, ..*end };

      crate::control::work::job_send_ended(ground, job, end).await;
    }
    Moment::Ended => {
      let item = item(ground, job).await?;

      job_stall::withdraw(db, vars, item).await;
      job_wake::withdraw(db, vars, item).await;
      job_run_failing::withdraw(db, vars, item).await;
    }
  }

  None
}

// The job as its row stands; none where it cannot be read.
async fn member(ground: &Ground, job: i64) -> Option<Value> {
  match crate::control::work::job(&ground.db, job).await {
    Ok((member, _)) => Some(member),
    Err(why) => {
      eprintln!("job {job}: its row was not read for a moment of its send: {}", why.error);

      None
    }
  }
}

async fn item(ground: &Ground, job: i64) -> Option<i64> {
  member(ground, job).await?["itemId"].as_i64().filter(|item| *item > 0)
}

// The login left cannot be asked for the session's handoff: the job's run log stands for it, opening the send on the
// next login (docs/sessions.md, 「The handoff a job's session leaves」).
async fn road_left(ground: &Ground, left: RoadLeft) -> String {
  crate::control::work::add_road(ground, left.job, &left.to, &left.why).await;

  let handoff = job_handoff::road_stopped(ground, left.job).await;

  job_handoff::ahead(&handoff.text, &agency_server::road::continued(&left.from, &left.why, &left.prompt))
}
