//! The seats the pipeline's sends go out on: the line of its own process, or agency's slot routes over HTTP
//! where `AGENCY_JOB_SLOTS=http` asks for them (docs/api.md, 「Sessions」).

use std::sync::{Arc, OnceLock};

use agency_server::control::Front;
use agency_server::order_run::dispatch::{self, Asked, Request};
use agency_server::places::Ground;
use bmo_agency_client::{
  AgencyClient, Answer, ClientFailure, OwnerReleaseQuery, SlotRequest, SlotRequestAsk, SlotRequestMove,
  SlotRequestMoved, SlotRequestsQuery,
};

const VARIABLE: &str = "AGENCY_JOB_SLOTS";

/// What the key of a branch's slot request holds, which keeps it apart from those of the job's own line of sends.
pub const BRANCH_KEY: &str = "-branch-";

// Filled by the server program's pipeline alone, as it takes up what the last process left.
static OVER: OnceLock<Arc<AgencySeats>> = OnceLock::new();

/// The line the pipeline's sends ask their seats of.
pub enum Seats<'a> {
  Here(&'a Ground),
  Over(Arc<AgencySeats>),
}

/// The line of an agency reached by its slot routes with the control token.
pub struct AgencySeats {
  client: AgencyClient,
}

/// Has the pipeline reach its seats over HTTP, on the front's own control port, where the variable asks.
pub fn stand(ground: &Ground, front: &Front) {
  let Some(base) = crate::sessions::over_asked(ground, front, VARIABLE, "seats") else {
    return;
  };
  stand_over(&base, front.token());
}

/// Has the pipeline reach its seats over the slot routes of the agency at `base`.
pub(crate) fn stand_over(base: &str, token: &str) {
  let over = AgencySeats::new(base, token).expect("a bound address reads");

  OVER.get_or_init(|| Arc::new(over));
  println!("agency: the jobs' seats are reached over {base}");
}

pub fn of(ground: &Ground) -> Seats<'_> {
  OVER.get().map_or(Seats::Here(ground), |over| Seats::Over(over.clone()))
}

impl Seats<'_> {
  /// A slot asked of its role's line under the jobs' source.
  pub async fn ask(&self, asked: &Asked<'_>) -> Result<Request, String> {
    match self {
      Self::Here(ground) => dispatch::enqueue(ground, asked, dispatch::JOB, async |_, _| Ok(())).await,
      Self::Over(over) => {
        let body = body(asked);
        let held = crate::sessions::asked("slot", || over.client.create_slot_request(&body)).await;

        read_as(held.map_err(said)?)
      }
    }
  }

  /// Whether a slot asked so would wait at its first ask. Asked once: it is asked while a route answers.
  pub async fn first_waits(&self, asked: &Asked<'_>) -> Result<bool, String> {
    match self {
      Self::Here(ground) => dispatch::first_ask_waits(ground, asked, dispatch::JOB).await,
      Self::Over(over) => over
        .client
        .judge_slot_request(&body(asked))
        .await
        .map(|judged| judged.waits)
        .map_err(said),
    }
  }

  /// The request as the line lets it in, none while it waits or once it is given back.
  pub async fn admit(&self, held: &Request) -> Result<Option<Request>, String> {
    match self {
      Self::Here(ground) => dispatch::acquire(ground, held).await,
      Self::Over(over) => {
        let admission = SlotRequestMove::default();
        let moved =
          crate::sessions::asked("slot", || over.client.move_slot_request(&held.token, &admission)).await;

        match held_there(moved)? {
          Some(SlotRequestMoved::Admission(admitted)) => admitted.request.map(read_as).transpose(),
          Some(_) => Err("The slot request's admission was not answered as one".to_owned()),
          None => Ok(None),
        }
      }
    }
  }

  /// The request a token names.
  pub async fn read(&self, token: &str) -> Result<Option<Request>, String> {
    match self {
      Self::Here(ground) => dispatch::request(&ground.db, token).await,
      Self::Over(over) => {
        let read = crate::sessions::asked("slot", || over.client.get_slot_request(token)).await;

        held_there(read)?.map(read_as).transpose()
      }
    }
  }

  /// An owner's newest request standing in `state`, a branch's own left out.
  pub async fn newest(&self, owner: &str, state: &str) -> Result<Option<Request>, String> {
    match self {
      Self::Here(ground) => {
        let row = store::one(
          &ground.db,
          r#"SELECT "token" FROM "role_slot_requests"
              WHERE "owner" = $1 AND "state" = $2 AND strpos("request_key", $3) = 0
              ORDER BY "sequence" DESC LIMIT 1"#,
          vec![owner.into(), state.into(), BRANCH_KEY.into()],
        )
        .await
        .map_err(|why| why.detail)?;
        let token = row.and_then(|row| row.try_get::<String>("", "token").ok());

        match token {
          Some(token) => dispatch::request(&ground.db, &token).await,
          None => Ok(None),
        }
      }
      Self::Over(over) => {
        let query = SlotRequestsQuery {
          owner: Some(owner.to_owned()),
          ..SlotRequestsQuery::default()
        };
        // The open requests come in the order they were asked, so the last is the newest.
        let page = crate::sessions::asked("slot", || over.client.list_slot_requests(&query)).await;

        page
          .map_err(said)?
          .items
          .into_iter()
          .rfind(|held| held.state == state && !held.request_key.contains(BRANCH_KEY))
          .map(read_as)
          .transpose()
      }
    }
  }

  /// A request given back by its holder, cancelled with `outcome`; one already gone is left so.
  pub async fn give_back(&self, token: &str, outcome: &str) -> Result<(), String> {
    match self {
      Self::Here(ground) => {
        dispatch::finish(&ground.db, &ground.events, token, outcome, true).await.map(drop)
      }
      Self::Over(over) => {
        let finished = SlotRequestMove {
          state: Some("finished".to_owned()),
          outcome: Some(outcome.to_owned()),
          cancel: Some(true),
          ..SlotRequestMove::default()
        };
        let moved =
          crate::sessions::asked("slot", || over.client.move_slot_request(token, &finished)).await;

        held_there(moved).map(drop)
      }
    }
  }

  /// Everything a job holds given back as its end gives it back; what is not taken is said and fails nothing.
  pub async fn job_ended(&self, id: i64, why: &str) {
    match self {
      Self::Here(ground) => dispatch::slot_given_back(&ground.db, &ground.events, id, why).await,
      Self::Over(over) => over.job_ended(id, why).await,
    }
  }

  /// `job_ended` for the take-up and the reap: over the routes the release goes aside, since the take-up runs
  /// before the routes are served and would wait on its answer for good.
  pub async fn job_ended_aside(&self, id: i64, why: &str) {
    match self {
      Self::Here(_) => self.job_ended(id, why).await,
      Self::Over(over) => {
        let (over, why) = (over.clone(), why.to_owned());

        tokio::spawn(async move { over.job_ended(id, &why).await });
      }
    }
  }
}

impl AgencySeats {
  pub fn new(base: &str, token: &str) -> Result<Self, String> {
    Ok(Self {
      client: AgencyClient::new(base, token)?,
    })
  }

  // Asked once: a job's end is written while agency drains, which refuses every new call, and what is left
  // held is given back by the next take-up.
  async fn job_ended(&self, id: i64, why: &str) {
    let query = OwnerReleaseQuery {
      owner: format!("{}{id}", dispatch::JOB_OWNER),
      outcome: Some(dispatch::job_end_reason(why)),
    };

    match self.client.release_owner_slots(&query).await {
      Ok(done) if done.released + done.cancelled + done.reservations > 0 => {
        println!(
          "job {id}: its slot given back with its end: {} let in, {} waiting, {} reservations",
          done.released, done.cancelled, done.reservations
        );
      }
      Ok(_) => {}
      Err(failure) => eprintln!("job {id}: its slot was not given back with its end: {failure}"),
    }
  }
}

// An ask as the routes read it: the road by its provider, model and effort, which is all the line keeps of it.
fn body(asked: &Asked<'_>) -> SlotRequestAsk {
  let road = asked.wanted.fixed.as_ref();
  let owned = |text: Option<&str>| text.map(str::to_owned);

  SlotRequestAsk {
    request_key: asked.request_key.clone(),
    owner: asked.owner.clone(),
    role: Some(asked.wanted.role.to_owned()),
    source: Some(dispatch::JOB.to_owned()),
    path: owned(asked.wanted.path),
    provider: road.map(|road| road.provider.clone()),
    model: road.map(|road| road.model.clone()),
    effort: road.map(|road| road.effort.clone().unwrap_or_default()),
    agent: owned(asked.wanted.agent),
    account: owned(asked.account),
    place_key: owned(asked.place_key),
    seat_place: owned(asked.seat_place),
    yielding: Some(asked.yielding),
    token: owned(asked.token),
    session: owned(asked.session),
    title: owned(asked.title),
    asked_by: owned(asked.asked_by),
  }
}

// A request as the routes answer it, read as the line holds it: the two are one shape on the wire.
fn read_as(held: SlotRequest) -> Result<Request, String> {
  serde_json::to_value(held)
    .and_then(serde_json::from_value)
    .map_err(|why| format!("The slot request did not read: {why}"))
}

// A token no request holds reads as none, as the line's own store answers it.
fn held_there<T>(answered: Answer<T>) -> Result<Option<T>, String> {
  match answered {
    Ok(held) => Ok(Some(held)),
    Err(ClientFailure::Answered { status: 404, .. }) => Ok(None),
    Err(failure) => Err(said(failure)),
  }
}

// The line's own words where the route answered them.
fn said(failure: ClientFailure) -> String {
  match failure {
    ClientFailure::Answered {
      answer: Some(answer),
      ..
    } => answer.error,
    other => other.to_string(),
  }
}
