//! The routes a pipeline answers for an agency whose process holds none of it (docs/api.md, 「Hook points」 and
//! 「assignments and jobs」): each hook point asked at its address, and whether it carries a send of a job.

use std::sync::{Arc, Mutex};

use agency_server::hooks::{Hooks, Remote, register_remote};
use agency_server::job_listener::{
  AgentsChanged, JobMoment, JobRoadLeft, Marked, Moment, RoadLeft, SessionHandedOver,
};
use agency_server::road::Road;
use bmo_agency_client::{AgencyClient, ClientFailure, JobHookAsk};
use serde_json::{Value, json};

use crate::support::access::{self, TOKEN};
use crate::support::scratch::Scratch;

#[tokio::test(flavor = "multi_thread")]
async fn each_point_asked_at_the_pipeline_s_address_is_answered_by_its_own_answer() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let heard: Arc<Mutex<Vec<String>>> = Arc::default();
  let marked = Marked {
    words: "stop going round".to_owned(),
    note: "a loop".to_owned(),
  };

  let (told, mark) = (heard.clone(), marked.clone());
  ground.hooks.register::<JobMoment, _, _>(move |(job, moment)| {
    told.lock().unwrap().push(format!("{job} {moment:?}"));

    let mark = mark.clone();

    async move { Some(mark) }
  });
  let told = heard.clone();
  ground.hooks.register::<JobRoadLeft, _, _>(move |left| {
    told.lock().unwrap().push(format!("left {} {}", left.job, left.why));

    async move { "go on".to_owned() }
  });
  let told = heard.clone();
  ground.hooks.register::<SessionHandedOver, _, _>(move |session| {
    told.lock().unwrap().push(format!("handed {session}"));

    async { true }
  });
  let told = heard.clone();
  ground.hooks.register::<AgentsChanged, _, _>(move |()| {
    told.lock().unwrap().push("agents".to_owned());

    async {}
  });

  let port = access::front(ground.clone()).await;
  let agency = Hooks::default();
  let remote = Remote {
    url: format!("http://127.0.0.1:{port}/job-hooks"),
    token: Some(TOKEN.to_owned()),
  };

  register_remote::<JobMoment>(&agency, remote.clone()).unwrap();
  register_remote::<JobRoadLeft>(&agency, remote.clone()).unwrap();
  register_remote::<SessionHandedOver>(&agency, remote.clone()).unwrap();
  register_remote::<AgentsChanged>(&agency, remote).unwrap();

  let road = Road {
    provider: "claude-code".to_owned(),
    model: "model-a".to_owned(),
    account: None,
  };
  let left = RoadLeft {
    job: 7,
    from: road.clone(),
    to: road,
    why: "spent".to_owned(),
    prompt: "do it".to_owned(),
  };

  assert_eq!(agency.ask::<JobMoment>((7, Moment::WaitsNoMore)).await, Some(marked));
  assert_eq!(agency.ask::<JobRoadLeft>(left).await, "go on");
  // Unanswered, the point reads not taken: a true answer is the pipeline's own.
  assert!(agency.ask::<SessionHandedOver>("session-7".to_owned()).await);
  agency.ask::<AgentsChanged>(()).await;

  assert_eq!(*heard.lock().unwrap(), ["7 WaitsNoMore", "left 7 spent", "handed session-7", "agents"]);
}

fn refused<T: std::fmt::Debug>(answered: Result<T, ClientFailure>) -> u16 {
  match answered {
    Err(ClientFailure::Answered { status, .. }) => status,
    other => panic!("a refusal was due: {other:?}"),
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_no_pipeline_answers_here_is_refused() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let (ground, _stub) = access::ground(&scratch, home.path()).await;
  let port = access::front(ground).await;
  let client = AgencyClient::new(&format!("http://127.0.0.1:{port}"), TOKEN).unwrap();
  let ask = |point: &str, ask: Value| JobHookAsk {
    point: point.to_owned(),
    ask,
  };

  let unheld = ask("job-session-handed-over", json!("session-7"));
  let unknown = ask("room-title", json!({}));

  assert_eq!(refused(client.create_job_hooks(&unheld).await), 503);
  assert_eq!(refused(client.create_job_hooks(&unknown).await), 404);

  let carried = client.get_job_carried(7).await.expect("the pipeline says what it carries");

  assert!(!carried.carried);
}
