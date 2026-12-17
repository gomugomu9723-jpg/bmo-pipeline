//! A backend of a test's own over the session contract, standing in for herdr where a test carries a job's sends:
//! what it was asked to start and handed, and the answers it gives in order.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use agent_session::{
  Fault, FaultKind, Outcome, Reply, Scope, Send, SendEnd, Session, SessionId, Sessions, Start, State,
};

/// A backend of the test's own over the session contract: it keeps every session it was asked to start and
/// every send it was handed, and answers each send, in order, with the words and the harness session given. Where
/// it is given the key every command stands under now, a send naming a session opened under another key is put
/// back before anything goes in, as a line puts back a send whose prefix moved.
#[derive(Default)]
pub struct StandIn {
  pub started: Mutex<Vec<Start>>,
  pub sent: Mutex<Vec<Send>>,
  pub answers: Mutex<VecDeque<(String, String)>>,
  pub prefix: Mutex<Option<String>>,
  /// A job whose stage is marked moved as the first send handed is going out, so the move lands on a send at work.
  pub moving: Mutex<Option<(sea_orm::DatabaseConnection, i64)>>,
  /// Where set, a send stands until `release` names the run it went out in, and answers with those words.
  pub held: Mutex<Option<BTreeMap<String, String>>>,
  released: tokio::sync::Notify,
}

impl StandIn {
  pub fn answering(answers: &[(&str, &str)]) -> Arc<Self> {
    Arc::new(Self {
      answers: Mutex::new(
        answers
          .iter()
          .map(|(words, session)| ((*words).to_owned(), (*session).to_owned()))
          .collect(),
      ),
      ..Self::default()
    })
  }

  pub fn holding() -> Arc<Self> {
    Arc::new(Self {
      held: Mutex::new(Some(BTreeMap::new())),
      ..Self::default()
    })
  }

  pub fn release(&self, run: &str, words: &str) {
    self
      .held
      .lock()
      .unwrap()
      .as_mut()
      .expect("the stand-in holds its sends")
      .insert(run.into(), words.into());
    self.released.notify_waiters();
  }

  // The run each send handed went out in, with its words.
  pub fn runs(&self) -> Vec<(String, String)> {
    let run = |send: &Send| send.context.work.as_ref().map(|work| work.name.clone()).unwrap_or_default();

    self.sent.lock().unwrap().iter().map(|send| (run(send), send.prompt.clone())).collect()
  }

  // The answer a held send of `run` waits for.
  async fn answered_for(&self, run: &str) -> String {
    loop {
      let released = self.released.notified();
      tokio::pin!(released);
      released.as_mut().enable();

      if let Some(words) = self.held.lock().unwrap().as_mut().and_then(|held| held.remove(run)) {
        return words;
      }

      released.await;
    }
  }

  // Each send handed, with the session it was started on: its road and the harness session it resumes.
  pub fn sends(&self) -> Vec<(String, Option<String>, String)> {
    let started = self.started.lock().unwrap();

    self
      .sent
      .lock()
      .unwrap()
      .iter()
      .map(|send| {
        let number: usize = send.session.0.trim_start_matches("stand-in-").parse().unwrap();
        let Scope::Apart(apart) = &started[number].scope else {
          panic!("a job's send goes on an apart session")
        };

        (apart.provider.clone(), apart.resume.clone(), send.prompt.clone())
      })
      .collect()
  }
}

impl Sessions for StandIn {
  async fn start(&self, request: Start) -> Result<Session, Fault> {
    let mut started = self.started.lock().unwrap();
    let id = SessionId(format!("stand-in-{}", started.len()));

    started.push(request.clone());

    Ok(Session {
      id,
      agent: request.agent,
      scope: request.scope,
    })
  }

  async fn switch(&self, _: &SessionId, _: Option<&str>, _: Option<&str>) -> Result<Session, Fault> {
    Err(Fault::new(FaultKind::Refused, "the stand-in does not switch"))
  }

  async fn send(&self, sent: Send) -> Result<SendEnd, Fault> {
    let prefix = self.prefix.lock().unwrap().clone();
    let number: usize = sent.session.0.trim_start_matches("stand-in-").parse().unwrap_or(usize::MAX);
    let moved = self.started.lock().unwrap().get(number).is_some_and(|start| match &start.scope {
      Scope::Apart(apart) => {
        apart.resume.is_some()
          && apart.resume_prefix.is_some()
          && prefix.is_some()
          && apart.resume_prefix != prefix
      }
      _ => false,
    });

    let run = sent.context.work.as_ref().map(|work| work.name.clone()).unwrap_or_default();
    let holds = self.held.lock().unwrap().is_some();

    self.sent.lock().unwrap().push(sent);

    if holds {
      let words = self.answered_for(&run).await;

      return Ok(SendEnd::answered("job-run", words));
    }

    let moving = self.moving.lock().unwrap().take();

    if let Some((db, job)) = moving {
      agency_server::queue::stops::mark_job_moved(&db, job, "The owner moved the stage.")
        .await
        .unwrap();
    }

    if moved {
      return Ok(SendEnd::of("job-run", Outcome::Reprepared));
    }

    let (words, session) = self
      .answers
      .lock()
      .unwrap()
      .pop_front()
      .ok_or_else(|| Fault::new(FaultKind::Refused, "no answer left"))?;
    let reply = Reply {
      mode: "stand-in".into(),
      model: None,
      effort: None,
      text: words.clone(),
      session_id: Some(session),
      account: None,
      context_ratio: None,
      context_tokens: None,
      session_usage: None,
      spend: vec![],
      live_tasks: vec![],
      workflows: vec![],
      upstream: None,
      request_usages: None,
    };

    Ok(SendEnd {
      reply: Some(Box::new(reply)),
      prefix,
      ..SendEnd::answered("job-run", words)
    })
  }

  async fn read_state(&self, _: &SessionId, _: Option<&str>) -> Result<State, Fault> {
    Err(Fault::new(FaultKind::Refused, "the stand-in keeps no state"))
  }

  async fn interrupt(&self, _: &SessionId) -> Result<(), Fault> {
    Ok(())
  }

  async fn fold(&self, _: &SessionId) -> Result<(), Fault> {
    Ok(())
  }

  async fn end(&self, _: &SessionId) -> Result<(), Fault> {
    Ok(())
  }

  async fn list(&self) -> Result<Vec<Session>, Fault> {
    Ok(Vec::new())
  }
}
