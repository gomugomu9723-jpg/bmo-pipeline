//! The pipeline as a program of its own beside agency's server: a job ends there as one run in the server's process
//! does and is taken from its intake to its close, a supervisor stops it over agency's address whoever that
//! supervisor's send was answering, and the pipeline's points and the moments of the jobs' sends cross between the
//! two.

use std::time::Duration;

use agency_server::hooks::KEPT_PREFIX;
use agency_server::job_hold::{CARD, Hold};
use agency_server::job_listener::{JobMomentTold, Moment};
use agency_server::queue::settings;
use agent_session::SendEnd;
use bmo_agency_client::{AgencyClient, JobStopAsk, PublishedEvent};
use reqwest::Method;
use serde_json::{Value, json};

use super::pipeline_restarts::{Scene, TOKEN, done};
use super::sessions_over::{Prepared, Ran, ended_on, keyed, prepared, run_to_its_end};
use crate::support::connections::Seat;
use crate::support::standing;

// One job run to its end by a server whose pipeline stands apart as its program.
async fn run_apart_to_its_end() -> Ran {
  let Prepared {
    scratch,
    home,
    data,
    host,
  } = prepared().await;
  let _relations = crate::support::relations::Stub::on(scratch.db(), &data).await;
  let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
  let routes = format!("http://127.0.0.1:{port}");
  let host = host.to_string_lossy();
  let variables = [("BMO_MCP_HOST_SOCKET", &*host), ("BMO_MCP_HOST_ISSUER_TOKEN", "issuer")];
  let server = standing::stand_server_seated(
    Seat::take_of(2),
    home.path(),
    &data,
    &scratch.address(),
    TOKEN,
    &[("AGENCY_JOB_ROUTES", &routes), variables[0], variables[1]],
  );
  let _pipeline = standing::stand_pipeline(
    home.path(),
    &data,
    &scratch.address(),
    TOKEN,
    (port, server.port),
    &variables,
  );
  let (id, end) = ended_on(server.port, &scratch, home.path(), false).await;

  Ran {
    end,
    id,
    said: server.said.clone(),
    scratch,
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_of_a_pipeline_apart_ends_as_one_run_in_process() {
  let here = run_to_its_end(("AGENCY_JOB_ROUTES", ""), false).await;
  let apart = run_apart_to_its_end().await;

  assert_eq!(here.end.0, "ended", "{}", here.end.2);
  assert_eq!(apart.end, here.end);
  assert_eq!(keyed(&apart).await, 1, "the job's send went over agency's routes");
}

fn client(port: u16) -> AgencyClient {
  AgencyClient::new(&format!("http://127.0.0.1:{port}"), TOKEN).unwrap()
}

// Waited on until `query` counts `wanted` rows of the scene's store.
async fn counted(scene: &Scene, query: &str, value: sea_orm::Value, wanted: i64) {
  tokio::time::timeout(Duration::from_secs(60), async {
    while scene.prepared.scratch.count(query, vec![value.clone()]).await != wanted {
      tokio::time::sleep(Duration::from_millis(20)).await;
    }
  })
  .await
  .unwrap_or_else(|_| panic!("{wanted} rows came of {query}"));
}

async fn carried(scene: &Scene) -> bool {
  client(scene.ports.0).get_job_carried(scene.job).await.unwrap().carried
}

async fn job(scene: &Scene) -> Value {
  scene.call(Method::GET, &format!("/jobs/{}", scene.job), None).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_of_a_pipeline_apart_is_taken_from_its_intake_to_its_close() {
  let mut scene = Scene::new().await;
  let db = scene.prepared.scratch.db();
  let mut named = serde_json::Map::new();

  // Each stage names an agent, so none waits for its supervisor to give it one.
  for role in ["investigation", "implementation", "verification"] {
    let agent_role = match role {
      "investigation" => "scout",
      "implementation" => "coder",
      _ => "verifier",
    };
    let name: String = store::one(
      db,
      r#"SELECT "name" FROM "role_agents"
         WHERE "role" = $1 AND "declared" = 0 AND "enabled" = 1
         ORDER BY "name" LIMIT 1"#,
      vec![agent_role.into()],
    )
    .await
    .unwrap()
    .unwrap()
    .try_get("", "name")
    .unwrap();

    named.insert(role.to_owned(), json!(name));
  }

  let row = store::one(db, r#"SELECT "stage_seats" FROM "jobs" WHERE "id" = $1"#, vec![scene.job.into()])
    .await
    .unwrap()
    .unwrap();
  let mut seats: Value =
    serde_json::from_str(&row.try_get::<Option<String>>("", "stage_seats").unwrap().unwrap()).unwrap();

  for (key, agent) in &named {
    seats["stages"][key.as_str()]["agent"] = agent.clone();
  }

  scene
    .prepared
    .scratch
    .run(
      r#"UPDATE "jobs" SET "stage_seats" = $2 WHERE "id" = $1"#,
      vec![scene.job.into(), seats.to_string().into()],
    )
    .await;

  scene.open();

  // Each stage's send says its step done, as its program does, and answers: the investigation and the
  // implementation run on, and the verification's word passes the work.
  for role in ["scout", "coder", "verifier"] {
    let send = scene.sent().await;
    let running = job(&scene).await;

    assert_eq!(running["roleName"], role, "{running}");
    assert!(carried(&scene).await, "the pipeline says it carries the send it sent");

    let said = json!({ "runName": running["runName"] });

    scene.call(Method::POST, "/work-done", Some(said)).await;
    send.answered(done());
  }

  // With nothing to merge, the verification's report is the final one, and the pass of it closes the job.
  counted(
    &scene,
    r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "state" = 'reviewing' AND "review_check" IS NOT NULL"#,
    scene.job.into(),
    1,
  )
  .await;
  scene.call(Method::POST, &format!("/jobs/{}/owner-pass", scene.job), None).await;

  let closed = job(&scene).await;

  assert_eq!(closed["state"], "ended", "{closed}");
  assert!(!carried(&scene).await);
  assert_eq!(closed["outcome"], Value::Null, "{closed}");
  assert_eq!(closed["report"], "All done.", "{closed}");
  counted(
    &scene,
    r#"SELECT COUNT(*) FROM "runs" WHERE "work_unit" = $1 AND "finished_at" IS NULL"#,
    closed["runName"].as_str().unwrap().into(),
    0,
  )
  .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_supervisor_stops_a_job_the_pipeline_apart_carries() {
  let mut scene = Scene::new().await;

  scene.open();

  let send = scene.sent().await;
  let run = job(&scene).await["runName"].as_str().unwrap().to_owned();
  let ask = JobStopAsk {
    agent_name: "harness".to_owned(),
    job_id: Some(scene.job),
    item_id: None,
    reason: "no longer wanted".to_owned(),
  };
  let server = client(scene.agency.port);

  // The supervisor carries no send of its own: the stop is made as its own, over agency's address.
  let stopping = tokio::spawn(async move { server.create_job_stops(&ask).await.map(drop) });

  // The stop answers once the send it cancelled over agency's route has ended.
  counted(
    &scene,
    r#"SELECT COUNT(*) FROM "settings" WHERE "key" = $1"#,
    format!("execution_cancel:{run}").into(),
    1,
  )
  .await;
  send.answered(SendEnd::failed("run", "cancelled", None));
  tokio::time::timeout(Duration::from_secs(60), stopping)
    .await
    .expect("the stop answered")
    .unwrap()
    .unwrap();

  let stopped = job(&scene).await;

  assert_eq!(stopped["state"], "stopped", "{stopped}");
  assert!(!carried(&scene).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pipeline_apart_registers_its_points_and_hears_the_moments_agency_publishes() {
  let mut scene = Scene::new().await;

  scene.open();

  // Held unanswered, so nothing but the moments moves the job's row.
  let _send = scene.sent().await;
  let server = client(scene.agency.port);
  let asked_at = format!("http://127.0.0.1:{}/job-hooks", scene.ports.0);
  let listed = server.list_hooks().await.unwrap().items;

  for point in ["job-moment", "job-road-left", "job-session-handed-over", "agents-changed"] {
    assert!(
      listed.iter().any(|hook| hook.point == point && hook.url == "registered"),
      "{point}: {listed:?}"
    );

    let kept = settings::get(scene.prepared.scratch.db(), &format!("{KEPT_PREFIX}{point}"))
      .await
      .unwrap();

    assert!(
      kept.as_ref().is_some_and(|kept| kept.contains(&asked_at)),
      "{point} is kept as {kept:?}"
    );
  }

  let told = async |moment: Moment| {
    let told = JobMomentTold {
      job: scene.job,
      moment,
    };
    let event = PublishedEvent {
      kind: "job.moment".to_owned(),
      data: json!(told),
    };

    server.create_events(&event).await.unwrap();
  };
  let held = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_for" = 'waiting on a card'"#;
  let free = r#"SELECT COUNT(*) FROM "jobs" WHERE "id" = $1 AND "held_for" IS NULL"#;

  told(Moment::Waits {
    hold: Hold::naming(CARD, "a-service", "waiting on a card".to_owned()),
    begins: false,
  })
  .await;
  counted(&scene, held, scene.job.into(), 1).await;
  told(Moment::WaitsNoMore).await;
  counted(&scene, free, scene.job.into(), 1).await;
}
