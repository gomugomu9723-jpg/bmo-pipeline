//! What carries the pipeline's sends: the session backend of its own process, or agency's session routes over
//! HTTP where `AGENCY_JOB_SESSIONS=http` asks for them (docs/api.md, 「Sessions」).

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use agency_server::control::{Call, Front};
use agency_server::herdr_backend::Shared;
use agency_server::places::Ground;
use agent_session::{
  Answer, Apart, Aside, Context, Conversation, Fault, FaultKind, JobMark, Output, Resume, Scope, Send,
  SendContext, SendEnd, Session, SessionId, Sessions, Start, State,
};
use bmo_agency_client::{
  AgencyClient, Answer as Answered, ClientFailure, FoldAsk, ListSessionsQuery, RoadParts, SendAsk,
  SendWords, SessionChange, SessionScope, SessionStart, WordsSaid,
};
use serde_json::{Value, json};

const VARIABLE: &str = "AGENCY_JOB_SESSIONS";

// Filled by the server program's pipeline alone, as it takes up what the last process left.
static OVER: OnceLock<Arc<JobSessions>> = OnceLock::new();

/// The session contract the pipeline's sends go through.
pub enum JobSessions {
  Here(Shared),
  Over(AgencySessions),
}

/// Has the pipeline reach its sessions over HTTP, on the front's own control port, where the variable asks.
pub fn stand(ground: &Arc<Ground>, front: &Front) {
  let Some(base) = over_asked(ground, front, VARIABLE, "sessions") else { return };

  stand_over(ground, &base, front.token());
}

/// Has the pipeline reach its sessions over the routes of the agency at `base`.
pub(crate) fn stand_over(ground: &Arc<Ground>, base: &str, token: &str) {
  let over = AgencySessions::new(base, token, ground.clone()).expect("a bound address reads");

  OVER.get_or_init(|| Arc::new(JobSessions::Over(over)));
  println!("agency: the jobs' sessions are reached over {base}");
}

/// The base of the front's own control port where `variable` asks the pipeline to reach its `what` over HTTP.
pub(crate) fn over_asked(ground: &Ground, front: &Front, variable: &str, what: &str) -> Option<String> {
  match ground.vars().get(variable).map(String::as_str) {
    Some("http") => {}
    Some("") | None => return None,
    Some(other) => {
      eprintln!("agency: {variable} reads http or nothing, not {other}: the jobs' {what} stay in process");
      return None;
    }
  }

  let address = front.address().expect("the control port is bound before anything is taken up");

  Some(format!("http://{address}"))
}

pub fn of_call(call: &Call) -> Option<Arc<JobSessions>> {
  standing(|| call.sessions())
}

pub fn of_front(front: &Front) -> Option<Arc<JobSessions>> {
  standing(|| front.sessions())
}

pub fn of_ground(ground: &Ground) -> Option<Arc<JobSessions>> {
  standing(|| ground.sessions.shared())
}

fn standing(here: impl FnOnce() -> Option<Shared>) -> Option<Arc<JobSessions>> {
  OVER.get().cloned().or_else(|| here().map(|here| Arc::new(JobSessions::Here(here))))
}

impl JobSessions {
  /// The agent and scope the sessions hold one under.
  pub async fn held_scope(&self, session: &SessionId) -> Result<(String, Scope), Fault> {
    match self {
      Self::Here(here) => here.held_scope(session).await,
      Self::Over(over) => {
        let held = member_session(over.member(session).await?);

        Ok((held.agent, held.scope))
      }
    }
  }

  /// The run a session carries now, none while it carries none.
  pub async fn run_going(&self, session: &SessionId) -> Result<Option<String>, Fault> {
    match self {
      Self::Here(here) => Ok(here.run_going(session)),
      Self::Over(over) => Ok(over.member(session).await?.run_going),
    }
  }

  /// The routes the sessions are reached by; none where this process stands them.
  pub(crate) fn over(&self) -> Option<&AgencySessions> {
    match self {
      Self::Here(_) => None,
      Self::Over(over) => Some(over),
    }
  }

  /// The ground the sessions' places or callers stand on.
  pub fn ground(&self) -> Arc<Ground> {
    match self {
      Self::Here(here) => here.shared_ground(),
      Self::Over(over) => over.ground.clone(),
    }
  }
}

macro_rules! delegated {
  ($self:ident.$operation:ident($($given:ident),*)) => {
    match $self {
      Self::Here(here) => here.$operation($($given),*).await,
      Self::Over(over) => over.$operation($($given),*).await,
    }
  };
}

impl Sessions for JobSessions {
  async fn start(&self, request: Start) -> Result<Session, Fault> {
    delegated!(self.start(request))
  }

  async fn switch(
    &self,
    session: &SessionId,
    provider: Option<&str>,
    model: Option<&str>,
  ) -> Result<Session, Fault> {
    delegated!(self.switch(session, provider, model))
  }

  async fn send(&self, send: Send) -> Result<SendEnd, Fault> {
    delegated!(self.send(send))
  }

  async fn push(&self, session: &SessionId, words: &str, files: &[String]) -> Result<Aside, Fault> {
    delegated!(self.push(session, words, files))
  }

  async fn read_state(&self, session: &SessionId, model: Option<&str>) -> Result<State, Fault> {
    delegated!(self.read_state(session, model))
  }

  async fn answer(&self, session: &SessionId, question: &str, answer: Answer) -> Result<(), Fault> {
    delegated!(self.answer(session, question, answer))
  }

  async fn output(&self, session: &SessionId) -> Result<Output, Fault> {
    delegated!(self.output(session))
  }

  async fn interrupt(&self, session: &SessionId) -> Result<(), Fault> {
    delegated!(self.interrupt(session))
  }

  async fn fold(&self, session: &SessionId) -> Result<(), Fault> {
    delegated!(self.fold(session))
  }

  async fn end(&self, session: &SessionId) -> Result<(), Fault> {
    delegated!(self.end(session))
  }

  async fn list(&self) -> Result<Vec<Session>, Fault> {
    delegated!(self.list())
  }
}

/// The sessions of an agency reached by its routes with the control token, as the job pipeline drives them: it
/// starts a role's session and carries a job's sends, and refuses what the routes would not carry whole.
pub struct AgencySessions {
  client: AgencyClient,
  ground: Arc<Ground>,
}

impl AgencySessions {
  pub fn new(base: &str, token: &str, ground: Arc<Ground>) -> Result<Self, String> {
    Ok(Self {
      client: AgencyClient::new(base, token)?,
      ground,
    })
  }

  async fn asked<T, Asking>(&self, call: impl Fn() -> Asking) -> Result<T, Fault>
  where
    Asking: Future<Output = Answered<T>>,
  {
    asked("session", call).await.map_err(faulted)
  }

  async fn member(&self, session: &SessionId) -> Result<bmo_agency_client::Session, Fault> {
    self.asked(|| self.client.get_session(&session.0)).await
  }

  /// The end of the job's send that went out into a session, waited for under its key or answered as kept: a send
  /// repeated under a key begins no send of its own.
  pub(crate) async fn attach(
    &self,
    session: &SessionId,
    job: JobMark,
    words: String,
  ) -> Result<SendEnd, Fault> {
    let body = SendAsk {
      prompt: words,
      key: Some(send_key(job.job, &session.0)),
      job: Some(job.job),
      item: job.item,
      ..SendAsk::default()
    };
    let sent = self.asked(|| self.client.create_sessions_messages(&session.0, &body)).await?;

    ended(sent)
  }
}

/// The key a job's send goes out under, its session standing for that one send.
pub(crate) fn send_key(job: i64, session: &str) -> String {
  format!("job-{job}-{session}")
}

// A call asked again, for as long as it takes, while agency drains or does not answer: a draining server
// refuses a call before anything of it is done, and a call made again under its key is answered as the first.
pub(crate) async fn asked<T, Asking>(what: &str, call: impl Fn() -> Asking) -> Answered<T>
where
  Asking: Future<Output = Answered<T>>,
{
  asked_after(what, Duration::from_secs(agency_server::drain::retry_after()), call).await
}

// `asked`, waiting `again` between one ask and the next.
pub(crate) async fn asked_after<T, Asking>(
  what: &str,
  again: Duration,
  call: impl Fn() -> Asking,
) -> Answered<T>
where
  Asking: Future<Output = Answered<T>>,
{
  let mut said = false;

  loop {
    match call().await {
      Err(failure) if asked_again(&failure) => {
        if !said {
          eprintln!("agency: a job's {what} call is asked again: {failure}");
          said = true;
        }

        tokio::time::sleep(again).await;
      }
      answered => return answered,
    }
  }
}

fn asked_again(failure: &ClientFailure) -> bool {
  match failure {
    ClientFailure::Unreachable(_) => true,
    ClientFailure::Answered {
      answer: Some(answer),
      ..
    } => answer.code == agency_server::drain::STOPPING,
    _ => false,
  }
}

fn faulted(failure: ClientFailure) -> Fault {
  match failure {
    ClientFailure::Answered {
      answer: Some(answer),
      ..
    } => Fault::new(kind_of(&answer.code), answer.error),
    ClientFailure::Unreachable(why) => Fault::new(FaultKind::Unreachable, why),
    other => refused(other.to_string()),
  }
}

fn kind_of(code: &str) -> FaultKind {
  [
    FaultKind::Unknown,
    FaultKind::NoRun,
    FaultKind::RunEnded,
    FaultKind::Busy,
    FaultKind::Unreachable,
  ]
  .into_iter()
  .find(|kind| kind.code() == code)
  .unwrap_or(FaultKind::Refused)
}

fn refused(why: impl Into<String>) -> Fault {
  Fault::new(FaultKind::Refused, why)
}

// The composed start of a role's session (docs/api.md, 「Sessions」), the one start the pipeline makes.
fn composed(request: &Start) -> Result<SessionStart, Fault> {
  let Scope::Apart(apart) = &request.scope else {
    return Err(refused("the pipeline starts a role's session alone"));
  };
  let carried = Apart {
    provider: apart.provider.clone(),
    model: apart.model.clone(),
    effort: apart.effort.clone(),
    cwd: apart.cwd.clone(),
    role: apart.role.clone(),
    resume: apart.resume.clone(),
    fresh: apart.fresh,
    resume_else: apart.resume_else.clone(),
    resume_prefix: apart.resume_prefix.clone(),
    road: apart.road.clone(),
    ..Apart::default()
  };

  if carried != *apart {
    return Err(refused("the start names a part a composed start does not carry"));
  }

  Ok(SessionStart {
    composed: Some(true),
    scope: json!("role"),
    agent_name: Some(request.agent.clone()),
    provider: Some(carried.provider),
    model: Some(carried.model),
    effort: carried.effort,
    cwd: Some(carried.cwd),
    role: carried.role,
    continues: carried.resume,
    fresh: Some(carried.fresh),
    continues_else: carried.resume_else,
    continues_prefix: carried.resume_prefix,
    road: carried.road.map(|road| RoadParts {
      answer_tokens: road.answer_tokens,
      thinking: road.thinking,
      thinking_budget: road.thinking_budget,
      accounts: Some(road.accounts),
    }),
    ..SessionStart::default()
  })
}

fn resume_named(resume: &Resume) -> Option<Value> {
  match resume {
    Resume::Auto => None,
    Resume::Fresh => Some(json!({ "kind": "fresh" })),
    Resume::Session { id } => Some(json!({ "kind": "session", "id": id })),
  }
}

// The end a send's answer carries whole, or the fault of a send the backend refused once it had begun.
fn ended(sent: bmo_agency_client::SendEnd) -> Result<SendEnd, Fault> {
  let fault = sent.refused.as_deref().map(kind_of);
  let reason = sent.reason.clone().unwrap_or_default();
  let value =
    serde_json::to_value(&sent).map_err(|why| refused(format!("the send's end did not read: {why}")))?;
  let end: SendEnd =
    serde_json::from_value(value).map_err(|why| refused(format!("the send's end did not read: {why}")))?;

  match fault {
    Some(kind) => Err(Fault::new(kind, reason)),
    None => Ok(end),
  }
}

// A session as its member answers it; the member names no more of a role's session than its road and folder.
fn member_session(member: bmo_agency_client::Session) -> Session {
  let (provider, model, cwd) = (member.provider, member.model, member.place.unwrap_or_default());
  let scope = match member.scope {
    SessionScope::Room => Scope::Room(member.room_id.unwrap_or_default().to_string()),
    SessionScope::Agent => Scope::Agent,
    SessionScope::Role => Scope::Apart(Apart {
      provider,
      model,
      cwd,
      ..Apart::default()
    }),
    SessionScope::Conversation => Scope::Conversation(Conversation {
      provider,
      model,
      cwd,
    }),
  };

  Session {
    id: SessionId(member.id),
    agent: member.agent_name,
    scope,
  }
}

impl Sessions for AgencySessions {
  async fn start(&self, request: Start) -> Result<Session, Fault> {
    let body = composed(&request)?;
    let started = self.asked(|| self.client.create_sessions(&body)).await?;

    Ok(Session {
      id: SessionId(started.id),
      agent: started.agent_name,
      scope: request.scope,
    })
  }

  async fn switch(
    &self,
    session: &SessionId,
    provider: Option<&str>,
    model: Option<&str>,
  ) -> Result<Session, Fault> {
    let body = SessionChange {
      provider: provider.map(str::to_owned),
      model: model.map(str::to_owned),
      options: None,
      holder: None,
      prefix_change_reason: None,
    };

    self.asked(|| self.client.change_session(&session.0, &body)).await.map(member_session)
  }

  // A job's send goes out under a key of its job and session, its session standing for that one send. The
  // road, effort and folder are the session's, and the route lays the named orderer's own variables on the
  // send, so none of them crosses here.
  async fn send(&self, send: Send) -> Result<SendEnd, Fault> {
    let carried = SendContext {
      job: send.context.job,
      work: send.context.work.clone(),
      ..SendContext::default()
    };
    let (Some(job), Some(work), true) = (send.context.job, &send.context.work, send.context == carried)
    else {
      return Err(refused("the pipeline sends a job's work send alone"));
    };
    let orderer = crate::control::work::orderer_of_job(&self.ground, job.job).await.map_err(refused)?;
    let session = send.session.0;
    let body = SendAsk {
      prompt: send.prompt,
      key: Some(send_key(job.job, &session)),
      job: Some(job.job),
      item: job.item,
      name: Some(work.name.clone()),
      title: Some(work.title.clone()),
      chat: Some(work.chat),
      unit: work.unit.clone(),
      user: work.user.clone(),
      resume: resume_named(&work.resume),
      hears_words: Some(work.hears_words),
      orderer: Some(orderer),
      ..SendAsk::default()
    };
    let sent = self.asked(|| self.client.create_sessions_messages(&session, &body)).await?;

    ended(sent)
  }

  // Asked once: words asked again after a cut could reach the program twice.
  async fn push(&self, session: &SessionId, words: &str, files: &[String]) -> Result<Aside, Fault> {
    let body = SendWords {
      words: words.to_owned(),
      files: Some(files.to_vec()),
    };
    let input = self.client.create_sessions_words(&session.0, &body).await.map_err(faulted)?;

    Ok(match input.said {
      WordsSaid::Delivered => Aside::Delivered,
      WordsSaid::Waiting => Aside::Waiting,
      _ => Aside::Refused,
    })
  }

  // The member carries no run, line, question or continued session, so those read as none.
  async fn read_state(&self, session: &SessionId, _model: Option<&str>) -> Result<State, Fault> {
    let member = self.member(session).await?;
    let context = member.context.and_then(|context| {
      Some(Context {
        carried: context["carried"].as_u64()?,
        window: context["window"].as_u64()?,
      })
    });

    Ok(State::standing(
      SessionId(member.id),
      member.provider,
      member.model,
      member.place.unwrap_or_default(),
      u64::try_from(member.generation).unwrap_or_default(),
      context,
    ))
  }

  async fn interrupt(&self, session: &SessionId) -> Result<(), Fault> {
    self.asked(|| self.client.create_sessions_interrupt(&session.0)).await.map(drop)
  }

  async fn fold(&self, session: &SessionId) -> Result<(), Fault> {
    self
      .asked(|| self.client.create_sessions_folds(&session.0, &FoldAsk {}))
      .await
      .map(drop)
  }

  async fn end(&self, session: &SessionId) -> Result<(), Fault> {
    self.asked(|| self.client.delete_session(&session.0)).await
  }

  async fn list(&self) -> Result<Vec<Session>, Fault> {
    let query = ListSessionsQuery::default();
    let page = self.asked(|| self.client.list_sessions(&query)).await?;

    Ok(page.items.into_iter().map(member_session).collect())
  }
}
