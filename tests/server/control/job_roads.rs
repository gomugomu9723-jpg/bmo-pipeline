//! A job carried across its roads (docs/cache-fallback.md, 「One road resolution」; docs/api.md, 「assignments
//! and jobs」): a send whose road stopped answering carried again on the next road, the same job, its prompt
//! opened with the line saying it continues the work and its report saying where it ran; at most once on
//! each provider; a failure of the work itself moving nothing; and a job whose item names its model carried
//! on that model alone, over the repository's pin, waiting for it rather than falling back; and a job's send on
//! Claude Code carried by the account walk itself, going out on the next account where the first answers with
//! the firewall's 403, the refusal named in its log and its roads, and ending on the login failure a person
//! settles where every account refuses, rather than waiting; a job whose Codex login meets its limit going on on the
//! next Codex login; and a job's session resumed only on the login it was opened on.

use std::collections::{HashMap, VecDeque};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};

use crate::support::grounds::{OrderEntry, deepseek_balance, set_provider_order, signed_in};
use agency_jobs::control::work::{Carried, Carrier, carry_job};
use agency_server::Service;
use agency_server::config::Config;
use agency_server::control::claude_accounts::{Account, CREDENTIAL_FILE, machine_config_dir};
use agency_server::door::record::Reply;
use agency_server::job_run::claude::failure::{Failure as ClaudeFailure, of_unanswered};
use agency_server::job_run::claude::renewal::Renewing;
use agency_server::job_run::claude::send::{Beside, JobMoves, Settled, ended};
use agency_server::job_run::claude::walk::{Attempt, PassedOver, Walking, on_accounts};
use agency_server::order::Entry;
use agency_server::places::Ground;
use agency_server::queue::routes::{clear_block_by_id, kept_blocks};
use agency_server::rest::{DeploymentResting, RestKind};
use agency_server::road::Road;
use agency_server::road::continued;
use agency_server::run_log::{RunLog, Target};
use agency_server::seeds::deployment;
use agent_session::{Failure, Opened, SendEnd, SpannedAnswer};
use harness_providers::Machine;
use sea_orm::DatabaseConnection;
use serde_json::json;
use std::time::Duration;

use crate::support::rows::{repository, supports};
use crate::support::scratch::Scratch;

fn ground_on(db: DatabaseConnection, home: &std::path::Path) -> Ground {
  ground_naming(db, home, &std::collections::BTreeMap::new())
}

// A ground as `ground_on` stands it, with the peers a test stands in for named beside its own variables.
fn ground_naming(
  db: DatabaseConnection,
  home: &std::path::Path,
  peers: &std::collections::BTreeMap<String, String>,
) -> Ground {
  let variables: HashMap<String, String> = HashMap::new();
  let service = Service::new(db, Config::read(|name| variables.get(name).cloned()).unwrap());
  let mut env = vec![
    ("HOME".to_owned(), home.to_string_lossy().into_owned()),
    ("PATH".to_owned(), "/nowhere".to_owned()),
  ];

  env.extend(peers.iter().map(|(name, value)| (name.clone(), value.clone())));

  Ground::new(&service, &Machine::with_env(env, home.join("data")), None)
}

fn limit() -> SendEnd {
  SendEnd {
    failure: Some(Failure::Limit {
      resets_at: None,
      account: None,
      silenced: false,
      model: None,
    }),
    ..SendEnd::failed("job-7", "the login's window is full", None)
  }
}

/// A stand-in for the worker's session: each send it is handed kept, each answered by the next end it holds.
struct Ends {
  ends: VecDeque<SendEnd>,
  sends: Vec<(Road, Entry, String)>,
}

impl Carrier for Ends {
  async fn carry(&mut self, taken: &Road, entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    self.sends.push((taken.clone(), entry.clone(), prompt.to_owned()));

    self.ends.pop_front().ok_or_else(|| "no end is left".to_owned())
  }
}

// What the resident program left where the API's firewall refused its request, as the jobs it ended wrote it.
const CLOUDFLARE: &str = "Please run /login · API Error: 403 Attention Required! | Cloudflare";

// The model the job's item names, which its Claude Code road goes out on.
const ITEM_MODEL: &str = "item-model";

// A job's send on Claude Code carried by the account walk itself: each login the send goes out on kept with
// the prompt it went out with, the logins named answering with the firewall's refusal and any other with the
// work done, and every login passed over told and kept as a job's send tells and keeps it.
struct Walked<'g> {
  ground: &'g Ground,
  refusing: Vec<&'static str>,
  went_out: Vec<(String, String)>,
  prompt: String,
  log: RunLog,
}

impl Renewing for Walked<'_> {}

impl Attempt<String> for Walked<'_> {
  async fn attempt(&mut self, account: Option<Account>) -> Result<String, ClaudeFailure> {
    let id = account.expect("a login").id;

    self.went_out.push((id.clone(), self.prompt.clone()));

    if self.refusing.contains(&id.as_str()) {
      return Err(of_unanswered(CLOUDFLARE, "coder"));
    }

    Ok("Done.".to_owned())
  }

  async fn passed_over(&mut self, passed: &PassedOver<'_>) {
    let mut moves = JobMoves::of(self.ground, &mut self.log, Some(7), ITEM_MODEL);

    if let Some(prompt) = moves.passed_over(passed, &self.prompt.clone()).await {
      self.prompt = prompt;
    }
  }
}

// The job's sends, each carried account by account by the walk, its end the send's end as a job's send ends.
struct Walks<'g> {
  ground: &'g Ground,
  refusing: Vec<&'static str>,
  sends: Vec<Vec<(String, String)>>,
}

impl Carrier for Walks<'_> {
  async fn carry(&mut self, taken: &Road, _entry: &Entry, prompt: &str) -> Result<SendEnd, String> {
    let mut walked = Walked {
      ground: self.ground,
      refusing: self.refusing.clone(),
      went_out: vec![],
      prompt: prompt.to_owned(),
      log: RunLog::new(Target {
        agent: "helper".to_owned(),
        kind: agency_server::run_log::AgentKind::Unnamed,
        run: "job-7".to_owned(),
        chat_id: None,
        job_id: Some(7),
      }),
    };
    let end = match on_accounts(
      &Walking {
        accounts: Default::default(),
        ground: self.ground,
        model: &taken.model,
      },
      "coder",
      Some(crate::support::grounds::SEED_OWNER),
      &mut walked,
    )
    .await
    {
      Ok(answer) => SendEnd::answered("job-7", answer),
      Err(failure) => ended("job-7", Err(failure), Beside::default()),
    };

    self.sends.push(walked.went_out);
    Ok(end)
  }
}

// The store standing, its seeded login named as the owner names his first and a second login after it, each
// signed in with a credential an hour from its moment, which lifts a mark of waiting for a person at once; and
// the job's item naming Claude Code's model, so the job has no other provider to move to.
async fn two_logins(scratch: &Scratch, home: &Path) -> Arc<Ground> {
  let ground = crate::piped::piped(standing(scratch, home).await);
  let ends = chrono::Utc::now().timestamp_millis() + 3_600_000;

  for (id, name, place) in [("default", "claude-01", 1_i64), ("second", "second", 2)] {
    let login = home.join("logins").join(id);

    std::fs::create_dir_all(&login).unwrap();
    std::fs::write(
      login.join(CREDENTIAL_FILE),
      json!({ "claudeAiOauth": { "accessToken": "a", "refreshToken": "r", "expiresAt": ends } })
        .to_string(),
    )
    .unwrap();
    scratch
      .run(
        r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at",
             "owner_account")
           VALUES ($1, $2, $3, 1, 'directory', $4, 1, $5)
           ON CONFLICT ("id") DO UPDATE SET "name" = $2, "place" = $3, "credential_path" = $4, "owner_account" = $5"#,
        vec![
          id.into(),
          name.into(),
          place.into(),
          login.to_string_lossy().into_owned().into(),
          crate::support::grounds::SEED_OWNER.into(),
        ],
      )
      .await;
  }

  item_names(scratch, "claude-code", ITEM_MODEL).await;
  ground
}

// The notes the job's log holds, in the order they were written.
async fn job_notes(scratch: &Scratch) -> Vec<String> {
  store::all(
    scratch.db(),
    r#"SELECT "text" FROM "agent_log" WHERE "job_id" = 7 AND "kind" = 'note' ORDER BY "id""#,
    vec![],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| row.try_get("", "text").unwrap())
  .collect()
}

// A job whose first Claude account answers with the firewall's 403 goes out again, in the same send, on the
// next account: the refusing account rests alone, the job's log names it and its words, its roads keep the
// account it moved to with that refusal as the reason, its prompt there says it continues the work, and its
// report says where it ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_first_account_answers_a_403_goes_out_on_the_next_with_the_refusal_named() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let mut carrier = Walks {
    ground: &ground,
    refusing: vec!["default"],
    sends: vec![],
  };

  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None), "the job answered on the next account");

  let send = &carrier.sends[..];
  let refused = format!("Claude account claude-01 (default) refused the send: \"{CLOUDFLARE}\"");

  assert_eq!(send.len(), 1, "one send, carried across the accounts inside it");
  assert_eq!(send[0].iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ["default", "second"]);
  assert_eq!(send[0][0].1, job().prompt, "the first account takes the job's own prompt");
  // The login left cannot be asked, so its run log stands as the handoff the next login's send opens on.
  assert!(send[0][1].1.starts_with("## The last session's handoff"), "{}", send[0][1].1);
  assert!(
    send[0][1].1.contains("\n\nThis job already ran on claude-code · item-model (default)"),
    "{}",
    send[0][1].1
  );
  assert!(send[0][1].1.contains(&refused), "{}", send[0][1].1);
  assert!(send[0][1].1.ends_with(job().prompt), "{}", send[0][1].1);

  assert_eq!(
    job_notes(&scratch).await,
    [format!("{refused}. The job goes out again on Claude account second.")]
  );

  let roads: serde_json::Value =
    serde_json::from_str(&job_column(&scratch, "roads").await.unwrap()).unwrap();

  assert_eq!(roads[0]["account"], "default");
  assert_eq!(roads[1]["account"], "second");
  assert_eq!(roads[1]["model"], ITEM_MODEL);
  assert_eq!(roads[1]["reason"], refused.as_str());

  let report = report.unwrap_or_default();

  assert!(report.starts_with("Done."), "{report}");
  assert!(
    report.contains("claude-code · item-model (default) until it stopped answering"),
    "{report}"
  );

  let rest: Option<String> = store::one(
    scratch.db(),
    r#"SELECT "value" FROM "settings" WHERE "key" = 'rest_until:default'"#,
    vec![],
  )
  .await
  .unwrap()
  .map(|row| row.try_get("", "value").unwrap());

  assert!(rest.is_some(), "the refusing account rests");
  assert_eq!(
    store::one(
      scratch.db(),
      r#"SELECT 1 AS "one" FROM "settings" WHERE "key" = 'rest_until:second'"#,
      vec![]
    )
    .await
    .unwrap()
    .map(|_| ()),
    None,
    "no other account rests for it"
  );
}

// A job every Claude account of which answers with the firewall's 403 ends failed, on the login failure naming
// each account and its words and saying a person must sign in, never on the last refusal's bare line and never
// waiting for the refusals' rests to end; its log names each refusal, that no account is left, and the
// failure its road stopped on.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_every_claude_account_of_which_refuses_ends_on_the_login_failure_a_person_settles() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  seat_holds_no_road(&scratch).await;
  let mut carrier = Walks {
    ground: &ground,
    refusing: vec!["default", "second"],
    sends: vec![],
  };

  let ended = tokio::time::timeout(Duration::from_secs(20), carry_job(&ground, &job(), &mut carrier)).await;
  let (state, outcome, report, _) =
    ended.expect("the job ends rather than waits").unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome.as_deref()), ("ended", Some("failed")));
  assert_eq!(carrier.sends.len(), 1, "one send, on every account");
  assert_eq!(
    carrier.sends[0].iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
    ["default", "second"]
  );

  let report = report.unwrap_or_default();
  let failure = format!(
    "claude coder: every Claude account of the road refused this run, and a person must sign in to each \
     again: claude-01 (default) answered \"{CLOUDFLARE}\"; second answered \"{CLOUDFLARE}\""
  );

  assert!(report.starts_with(&failure), "{report}");
  let refused = |account: &str| format!("Claude account {account} refused the send: \"{CLOUDFLARE}\"");

  assert_eq!(
    job_notes(&scratch).await,
    [
      format!("{}. The job goes out again on Claude account second.", refused("claude-01 (default)")),
      format!("{}. No Claude account of the road is left.", refused("second")),
      format!("The job's road claude-code · item-model (second) stopped answering: {failure}"),
    ]
  );
  assert_eq!(job_column(&scratch, "held_for").await, None, "it never waited");
}

// A store whose order is DeepSeek, its key in place, then Claude Code on its one seeded login, and a job in a
// repository's checkout on it; every other provider is missing on a machine with nothing on its path.
async fn standing(scratch: &Scratch, home: &std::path::Path) -> Ground {
  standing_naming(scratch, home, &std::collections::BTreeMap::new()).await
}

// The worker seats and the seeded Claude login are one person's, and job 7 runs on the first seat where no test names
// another: a job walks the logins of its seat's owner (docs/supply.md, 「Who owns a login」).
async fn owned_by_one_person(scratch: &Scratch) {
  crate::support::grounds::own_seeded_login(scratch.db()).await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "owner_account" = $1 WHERE "role" = 'worker' AND "owner_unit" IS NULL"#,
      vec![crate::support::grounds::SEED_OWNER.into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" =
           (SELECT "name" FROM "role_agents" WHERE "role" = 'worker' ORDER BY "name" LIMIT 1)
         WHERE "id" = 7 AND "item_agent" IS NULL"#,
      vec![],
    )
    .await;
}

// The seat job 7 runs on holds no road of its own, so the job has no road of its seat's to move along.
async fn seat_holds_no_road(scratch: &Scratch) {
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL, "fallbacks" = '[]'
         WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
      vec![],
    )
    .await;
}

// The same store and job, on a ground that names the peers a test stands in for.
async fn standing_naming(
  scratch: &Scratch,
  home: &std::path::Path,
  peers: &std::collections::BTreeMap<String, String>,
) -> Ground {
  let data = home.join("data");
  let env = data.join("env");

  std::fs::create_dir_all(&env).unwrap();
  for (name, key) in [("deepseek.key", "a key\n"), ("llm-gateway.key", "a key\n")] {
    let file = env.join(name);

    std::fs::write(&file, key).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
  }

  let members = data.join("llm-gateway");

  std::fs::create_dir_all(&members).unwrap();
  std::fs::write(
    members.join("members.json"),
    r#"[{"name":"deepseek-flash","road":"deepseek","provider":"deepseek","model":"deepseek-flash","api_base":"https://api.deepseek.com/v1","key_file":"deepseek.key","context_tokens":1048576,"answer_tokens":32768,"thinking":true}]"#,
  )
  .unwrap();

  let order: Vec<OrderEntry> = ["deepseek", "claude-code", "codex", "openrouter", "registered"]
    .iter()
    .map(|name| OrderEntry {
      name: (*name).to_owned(),
      enabled: true,
    })
    .collect();

  // A road through agency's gateway is looked at there before a job goes out on it again; the gateway is a
  // stand-in that answers, never the machine's own.
  let gateway = gateway_answering(Arc::new(AtomicU16::new(200)), Arc::default()).await;
  let mut peers = peers.clone();

  peers.insert("BMO_LLM_GATEWAY_URL".to_owned(), gateway);

  let ground = ground_naming(scratch.db().clone(), home, &peers);

  store::seed::settle(scratch.db(), &deployment(&ground.machine())).await.unwrap();
  signed_in(&machine_config_dir(&ground.machine()));
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  set_provider_order(scratch.db(), &order).await.unwrap();
  std::fs::create_dir_all(home.join("helper")).unwrap();
  repository(scratch.db(), "helper", &home.join("helper").to_string_lossy(), &[]).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "token_count", "started_at", "prompt")
         VALUES (7, 70, 1, 'harness', 1, 'helper', 'running', 0, 0, '# An item')"#,
      vec![],
    )
    .await;
  owned_by_one_person(scratch).await;

  ground
}

// A stand-in for agency's model gateway whose model list answers the status `status` holds at each look, the
// looks counted in `looks`.
async fn gateway_answering(status: Arc<AtomicU16>, looks: Arc<AtomicUsize>) -> String {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let app = axum::Router::new().route(
    "/v1/models",
    axum::routing::get(move || async move {
      looks.fetch_add(1, Ordering::SeqCst);

      axum::http::StatusCode::from_u16(status.load(Ordering::SeqCst)).unwrap()
    }),
  );

  tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
  base
}

fn job() -> Carried<'static> {
  Carried {
    id: 7,
    worker: "helper",
    holder: "harness",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_road_that_stopped_answering_leaves_the_job_s_run_log_as_the_handoff_the_next_road_opens_on() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-7".to_owned(),
    chat_id: None,
    job_id: Some(7),
  });

  // The first road's session logged where the work stood before its road stopped answering.
  log
    .write(
      scratch.db(),
      agency_server::run_log::lines::Line {
        kind: "text",
        text: "Edited src/area.rs; its tests still fail.".to_owned(),
        ..Default::default()
      },
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  // The send on the next road opens on the handoff, ahead of the line saying it continues the work.
  let next = &carrier.sends[1].2;
  let opened = next.find("## The last session's handoff").expect("the handoff opens the send");

  assert!(next.contains("Edited src/area.rs; its tests still fail."), "{next}");
  assert!(opened < next.find("already ran on deepseek").unwrap(), "{next}");
  assert!(next.ends_with(job().prompt), "{next}");

  // The handoff stands on the item as a note of its own kind, said to come from the run log.
  let notes = peers.lock().unwrap().notes.get(&70).cloned().unwrap_or_default();

  assert_eq!(notes.len(), 1, "{notes:?}");
  assert_eq!(notes[0]["labels"], json!({ "kind": "handoff", "job": "7", "source": "log" }));
  assert!(
    notes[0]["text"].as_str().unwrap().contains("Edited src/area.rs; its tests still fail."),
    "{notes:?}"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_send_whose_road_stopped_answering_goes_out_again_on_the_next_road_and_says_so() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(
    carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
    vec!["deepseek", "claude-code"]
  );
  assert_eq!(carrier.sends[0].2, job().prompt, "the first road takes the job's own prompt");
  assert!(carrier.sends[1].2.contains("already ran on deepseek"), "{}", carrier.sends[1].2);
  assert!(carrier.sends[1].2.ends_with(job().prompt), "{}", carrier.sends[1].2);

  let report = report.unwrap_or_default();

  assert!(report.starts_with("Done."), "{report}");
  assert!(report.contains("The job ran on deepseek"), "{report}");

  let roads: String = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "roads")
    .unwrap();
  let roads: serde_json::Value = serde_json::from_str(&roads).unwrap();

  assert_eq!(roads[0]["provider"], "deepseek");
  assert_eq!(roads[0]["reason"], serde_json::Value::Null);
  assert_eq!(roads[1]["provider"], "claude-code");
  assert_eq!(roads[1]["reason"], "the login's window is full");
}

// A job carried with one send its carrier answers `answer` with: the outcome and report that send leaves.
async fn ended_with(answer: &str) -> (Option<String>, String) {
  ended_as(SendEnd::answered("job-7", answer)).await
}

// A job carried with one send that ends as `end`: the outcome and report that send leaves.
async fn ended_as(end: SendEnd) -> (Option<String>, String) {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([end]),
    sends: vec![],
  };
  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  (outcome, report.unwrap_or_default())
}

/// an answer that is a tool call written as text is no report, and an ordinary answer still stands as one
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_written_as_a_tool_call_leaves_no_report_and_an_ordinary_answer_stands() {
  let raw = "<tool_call><function=Read><parameter=file_path>/tmp/one</parameter></function></tool_call>";
  let (outcome, report) = ended_with(raw).await;

  assert_eq!(outcome.as_deref(), Some("failed"));
  assert!(!report.contains("<tool_call>"), "the call's own text is no report: {report}");
  assert!(report.contains("tool call written as text"), "{report}");

  let (outcome, report) = ended_with("The work is done.").await;

  assert_eq!(outcome, None);
  assert_eq!(report, "The work is done.");
}

/// a round whose sends ended on the job's own background work, each woken by that work's notice, reports, through
/// the Claude Code carrier's end, the words its last send ended on alone
#[tokio::test(flavor = "multi_thread")]
async fn a_round_of_sends_ended_on_background_work_reports_its_last_send_alone() {
  let sends = [
    ("Leaving the check running; ending the send.", Opened::Handed),
    ("The check returned exit 0. Leaving the close running.", Opened::Program),
    ("The work is done.", Opened::Program),
  ];
  let reply = Reply {
    text: sends.iter().map(|(text, _)| *text).collect::<Vec<_>>().join("\n\n"),
    answers: sends
      .iter()
      .map(|(text, opened)| SpannedAnswer {
        text: (*text).into(),
        opened: *opened,
      })
      .collect(),
    ..Reply::default()
  };
  let end = ended("job-7", Ok(Settled::Answered(Box::new(reply))), Beside::default());

  assert_eq!(ended_as(end).await, (None, "The work is done.".to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_out_at_most_once_on_each_provider_and_then_ends_as_its_last_send_did() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), limit(), SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 2, "each provider once");
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert!(report.unwrap_or_default().contains("The job ran on deepseek"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_of_the_work_itself_moves_nothing() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", "the tests failed: 3 of 40", None)]),
    sends: vec![],
  };

  let (_, outcome, report, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 1);
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert_eq!(report.as_deref(), Some("the tests failed: 3 of 40"));
}

// The job's row naming the model its item names, and its repository pinned to DeepSeek.
async fn item_names(scratch: &Scratch, provider: &str, model: &str) {
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_provider" = $1, "item_model" = $2 WHERE "id" = 7"#,
      vec![provider.to_owned().into(), model.to_owned().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "repositories" SET "pinned_provider" = 'deepseek', "pinned_model" = 'deepseek-flash'
         WHERE "name" = 'helper'"#,
      vec![],
    )
    .await;
}

async fn job_column(scratch: &Scratch, column: &str) -> Option<String> {
  store::one(scratch.db(), &format!(r#"SELECT "{column}" FROM "jobs" WHERE "id" = 7"#), vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", column)
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_item_names_its_model_goes_out_on_it_over_the_pin_and_never_moves_off_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([limit(), SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  item_names(&scratch, "claude-code", "item-model").await;
  seat_holds_no_road(&scratch).await;

  let (_, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("claude-code", "item-model")],
    "the item's model alone, over the pin, and nothing after its road stopped answering"
  );
  assert_eq!(outcome.as_deref(), Some("failed"));
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("item"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_item_s_model_cannot_answer_is_held_with_the_reason_and_never_falls_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "never asked")]),
    sends: vec![],
  };

  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 0.0).await;

  let waited =
    tokio::time::timeout(std::time::Duration::from_secs(3), carry_job(&ground, &job(), &mut carrier)).await;

  assert!(waited.is_err(), "the job waits for its item's model");
  assert!(carrier.sends.is_empty(), "no send went out on another road: {:?}", carrier.sends);

  let held = job_column(&scratch, "held_for").await.unwrap_or_default();

  assert!(held.contains("balance is spent"), "{held}");
}

// A job whose road cannot answer as it starts waits held with the reason, its item's orderer told once, and
// goes out as soon as a quota move says its road answers again, not at the policy's clock.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_road_cannot_answer_is_told_once_and_goes_out_as_its_road_reopens() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let _ = standing(&scratch, home.path()).await;
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = {
    let service = Service::new(scratch.db().clone(), Config::read(|_| None).unwrap());
    let mut env = vec![
      ("HOME".to_owned(), home.path().to_string_lossy().into_owned()),
      ("PATH".to_owned(), "/nowhere".to_owned()),
    ];

    env.extend(vars);
    Ground::new(&service, &Machine::with_env(env, home.path().join("data")), None)
  };
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", serde_json::json!({ "scope": "-400" })));
  item_names(&scratch, "deepseek", "deepseek-flash").await;
  deepseek_balance(&ground, 0.0).await;

  let started = std::time::Instant::now();
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    deepseek_balance(&ground, 5.0).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "login-a",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen);
  let (_, outcome, _, _) = carried.unwrap().expect("an end");

  assert_eq!(outcome, None, "the send answered: {:?}", carrier.sends);
  assert_eq!(carrier.sends.len(), 1);
  assert!(
    started.elapsed() < std::time::Duration::from_secs(30),
    "woken by the move, not the clock"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(told[0]["kind"], "job-waiting:70");
  assert!(told[0]["said"]["order"].as_str().unwrap().contains("balance is spent"), "{told:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_its_role_s_order_or_its_repository_s_pin_says_which_chose_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let answered = || Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let mut carrier = answered();

  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("order"));

  scratch
    .run(
      r#"UPDATE "repositories" SET "pinned_provider" = 'claude-code', "pinned_model" = 'pinned-model'
         WHERE "name" = 'helper'"#,
      vec![],
    )
    .await;

  let mut carrier = answered();

  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");
  assert_eq!(carrier.sends[0].0.model, "pinned-model");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("pin"));
}

// A job of a role whose switched-on agents all name no road goes out on the road of the supervisor that asks
// it, at that supervisor's effort, and the road it went out on is kept on the job
// (docs/provider-order.md, 「Runs on another's road」; docs/role-agents.md, 「Which agent
// a run takes」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_of_a_role_whose_agents_name_no_road_goes_out_on_the_road_of_the_supervisor_that_asks_it() {
  use crate::support::supply::Consumer;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  // The asking supervisor is a person's, whose job goes out on their own key, the source their order holds.
  let consumer = Consumer::stand().await;

  consumer.register(&ground);
  consumer.answers("order", json!({ "sources": ["personal"] }));
  scratch
    .run(
      r#"INSERT INTO "personal_supply" ("owner_account", "road", "secret", "place", "added_at")
         VALUES ($1, 'deepseek', 'key', 1, 0)"#,
      vec![crate::support::rows::OWNER.into()],
    )
    .await;

  // The worker's agents are switched on and name no road.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = NULL, "model" = NULL WHERE "role" = 'worker'"#,
      vec![],
    )
    .await;
  // The supervisor that asks stands on DeepSeek's flash model at the high effort.
  crate::support::rows::supervisor(
    scratch.db(),
    "asking",
    &[
      ("provider", "deepseek".into()),
      ("model", "deepseek-flash".into()),
      ("effort", "high".into()),
    ],
  )
  .await;
  scratch
    .run(r#"UPDATE "jobs" SET "holder_name" = 'asking' WHERE "id" = 7"#, vec![])
    .await;
  deepseek_balance(&ground, 5.0).await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let carried = Carried {
    id: 7,
    worker: "helper",
    holder: "asking",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  };
  let (state, outcome, _, _) = carry_job(&ground, &carried, &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));

  let (taken, entry, _) = &carrier.sends[0];

  assert_eq!((taken.provider.as_str(), taken.model.as_str()), ("deepseek", "deepseek-flash"));
  assert_eq!(entry.effort.as_deref(), Some("high"), "the supervisor's effort");
  assert_eq!(job_column(&scratch, "chosen_by").await.as_deref(), Some("order"));

  let roads: String = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "roads")
    .unwrap();
  let roads: serde_json::Value = serde_json::from_str(&roads).unwrap();

  assert_eq!(roads[0]["provider"], "deepseek");
  assert_eq!(roads[0]["model"], "deepseek-flash");
  consumer.down().await;
}

// A job on a registered model whose send answers the bench-lock 503 holds rather than ending: the provider's
// sentence stands as its `heldFor`, its item's lease is renewed while it holds, and once the answer's block
// opens it goes out again on the same road and the same session, opening on the line that it continues its
// work, and answers (docs/cache-fallback.md, 「Who receives that failure」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_registered_road_answers_503_holds_and_goes_out_again_on_it() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let busy = "API Error: 503 litellm.ServiceUnavailableError: DeepseekException - Service is too busy.";

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", json!({ "scope": "-400" })));
  peers.lock().unwrap().leases.insert(1);
  registered(&scratch, &home.path().join("data"), "a-registration").await;
  item_names(&scratch, "registered", "a-registration").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", busy, None), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };

  let carried_job = job();

  let (carried, held) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let held = job_column(&scratch, "held_for").await.unwrap_or_default();

    // The item's lease is renewed while the job holds, as the pass does on its clock.
    let renewed = agency_jobs::job_leases::pass(scratch.db(), &vars).await.unwrap();

    assert_eq!(renewed, vec![(7, agency_jobs::job_leases::Kept::Renewed)]);
    assert!(
      peers
        .lock()
        .unwrap()
        .calls
        .iter()
        .any(|call| call.method.as_str() == "PATCH" && call.path == "/leases/1"),
      "the lease on the item stands through the wait"
    );

    // The provider answers again: the block its answer wrote is opened, and the road fact wakes the wait.
    for block in kept_blocks(scratch.db()).await.unwrap() {
      clear_block_by_id(scratch.db(), block.id).await.unwrap();
    }

    ground.events.publish(DeploymentResting::of(RestKind::Limit, "login-a", 0));
    held
  });

  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert!(held.contains("registered"), "the wait names the provider's road: {held}");
  assert!(held.contains("503"), "the wait names the provider's sentence: {held}");
  assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
  assert_eq!(report.as_deref(), Some("Done."));
  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("registered", "a-registration"), ("registered", "a-registration")],
    "the same road twice: the job never moved"
  );
  assert!(
    carrier.sends[1].2.contains("already ran on registered"),
    "the send it goes on with continues the work in the checkout: {}",
    carrier.sends[1].2
  );
  assert!(carrier.sends[1].2.ends_with(carried_job.prompt));
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_registered_road_s_block_opens_while_the_gateway_cannot_serve_holds_until_it_answers() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let status = Arc::new(AtomicU16::new(200));
  let looks = Arc::new(AtomicUsize::new(0));
  let gateway = gateway_answering(status.clone(), looks.clone()).await;
  let ground = standing_naming(&scratch, home.path(), &vars)
    .await
    .with_var("BMO_LLM_GATEWAY_URL", Some(&gateway))
    .with_road_wait(Duration::from_millis(20));
  let no_table = "API Error: 503 the gateway has no table to serve yet";

  peers
    .lock()
    .unwrap()
    .items
    .insert(70, crate::support::peers::item(70, "leased", json!({ "scope": "-400" })));
  peers.lock().unwrap().leases.insert(1);
  registered(&scratch, &home.path().join("data"), "a-registration").await;
  item_names(&scratch, "registered", "a-registration").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::failed("job-7", no_table, None), SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let carried_job = job();

  let (carried, ()) = tokio::join!(carry_job(&ground, &carried_job, &mut carrier), async {
    let bounded = tokio::time::timeout(Duration::from_secs(30), async {
      while job_column(&scratch, "held_for").await.is_none() {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }

      // The gateway restarts with no table yet as the road's own block opens: the job stays held.
      status.store(503, Ordering::SeqCst);

      let before = looks.load(Ordering::SeqCst);

      for block in kept_blocks(scratch.db()).await.unwrap() {
        clear_block_by_id(scratch.db(), block.id).await.unwrap();
      }

      while looks.load(Ordering::SeqCst) < before + 3 {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }

      assert!(
        job_column(&scratch, "held_for").await.is_some(),
        "the job holds while the gateway cannot serve its road"
      );

      // The gateway answers again: the next look lets the job go out.
      status.store(200, Ordering::SeqCst);
    });

    bounded.await.expect("the job held and the gateway was looked at within the bound");
  });

  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
  assert_eq!(report.as_deref(), Some("Done."));
  assert_eq!(
    carrier
      .sends
      .iter()
      .map(|(road, _, _)| (road.provider.as_str(), road.model.as_str()))
      .collect::<Vec<_>>(),
    vec![("registered", "a-registration"), ("registered", "a-registration")],
    "the same road twice: the job waited for the gateway and never moved"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// The registration a job's item names, with an address, so its provider offers it.
async fn registered(scratch: &Scratch, data: &Path, name: &str) {
  use agency_server::control::registry::change;

  let save = json!({
    "action": "save", "name": name, "model": "m", "contextTokens": 32_768, "answerTokens": 4_096,
  });
  let address = json!({
    "action": "set-address", "name": name, "node": "alpha",
    "url": "http://[::1]:9/v1/chat/completions", "key": null,
  });

  change(scratch.db(), data, &save).await.unwrap().unwrap();
  change(scratch.db(), data, &address).await.unwrap().unwrap();
}

#[test]
fn a_job_launched_again_is_told_it_continues_the_work_in_the_checkout() {
  let from = Road {
    provider: "deepseek".into(),
    model: "deepseek-v4-pro".into(),
    account: None,
  };
  let prompt = continued(&from, "its balance is spent", "# An item");

  assert!(prompt.contains("deepseek · deepseek-v4-pro"), "{prompt}");
  assert!(prompt.contains("its balance is spent"), "{prompt}");
  assert!(prompt.contains("checkout"), "{prompt}");
  assert!(prompt.ends_with("# An item"), "{prompt}");
}

// A git command in a directory, with the identity a machine without one configured still commits under.
fn git(path: &Path, args: &[&str]) -> String {
  let done = Command::new("git")
    .arg("-C")
    .arg(path)
    .args(args)
    .env("GIT_AUTHOR_NAME", "tester")
    .env("GIT_AUTHOR_EMAIL", "tester@example.com")
    .env("GIT_COMMITTER_NAME", "tester")
    .env("GIT_COMMITTER_EMAIL", "tester@example.com")
    .output()
    .unwrap();

  assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));

  String::from_utf8_lossy(&done.stdout).trim().to_owned()
}

fn at(path: &Path) -> String {
  path.to_string_lossy().into_owned()
}

// A repository whose base checkout stands on main and whose one support worktree is not there yet, and a job
// in that support checkout: the first road that can answer is the pane program's.
async fn support_standing(scratch: &Scratch, home: &Path) -> (Ground, PathBuf, PathBuf, String) {
  let data = home.join("data");
  let env = data.join("env");

  std::fs::create_dir_all(&env).unwrap();
  for (name, key) in [("deepseek.key", "a key\n"), ("llm-gateway.key", "a key\n")] {
    let file = env.join(name);

    std::fs::write(&file, key).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
  }

  let members = data.join("llm-gateway");

  std::fs::create_dir_all(&members).unwrap();
  std::fs::write(
    members.join("members.json"),
    r#"[{"name":"deepseek-flash","road":"deepseek","provider":"deepseek","model":"deepseek-flash","api_base":"https://api.deepseek.com/v1","key_file":"deepseek.key","context_tokens":1048576,"answer_tokens":32768,"thinking":true}]"#,
  )
  .unwrap();

  let order: Vec<OrderEntry> = ["deepseek", "claude-code", "codex", "openrouter", "registered"]
    .iter()
    .map(|name| OrderEntry {
      name: (*name).to_owned(),
      enabled: true,
    })
    .collect();
  let ground = ground_on(scratch.db().clone(), home);

  store::seed::settle(scratch.db(), &deployment(&ground.machine())).await.unwrap();
  signed_in(&machine_config_dir(&ground.machine()));
  crate::support::rows::seated_on_order(scratch.db(), "worker").await;
  // The job names no account, so it walks the platform's seats alone.
  scratch
    .run(r#"UPDATE "role_agents" SET "owner_account" = NULL WHERE "role" = 'worker'"#, vec![])
    .await;
  set_provider_order(scratch.db(), &order).await.unwrap();

  let base = home.join("web");
  let cwd = home.join("web-w2");
  let mut init = Command::new("git");

  init.args(["init", "-q", "-b", "main"]).arg(&base);

  let done = init.output().unwrap();

  assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));

  std::fs::write(base.join("README.md"), "# The base\n").unwrap();
  std::fs::write(
    base.join("package.json"),
    r#"{"name":"support-test","scripts":{"worktree:setup":"touch setup-ran"}}"#,
  )
  .unwrap();
  git(&base, &["add", "-A"]);
  git(&base, &["commit", "-q", "-m", "the base"]);

  let head = git(&base, &["rev-parse", "HEAD"]);

  repository(scratch.db(), "web", &at(&base), &[]).await;
  supports(scratch.db(), "web", 1).await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "token_count", "started_at", "prompt")
         VALUES (8, 80, 1, 'harness', 1, 'web-w2', 'running', 0, 0, '# An item')"#,
      vec![],
    )
    .await;

  (ground, base, cwd, head)
}

// A stand-in for the session: it takes the send only where the worktree already stands at the base's head.
struct Standing {
  at: PathBuf,
  head: String,
  providers: Vec<String>,
  stood: bool,
}

impl Carrier for Standing {
  async fn carry(&mut self, taken: &Road, _entry: &Entry, _prompt: &str) -> Result<SendEnd, String> {
    self.providers.push(taken.provider.clone());
    self.stood = self.at.join(".git").exists() && git(&self.at, &["rev-parse", "HEAD"]) == self.head;

    Ok(SendEnd::answered("job-8", "Done."))
  }
}

// A first launch on a fresh support makes its worktree from the base's main, sets it up by the
// repository's own script, and only then stands the pane program the first road goes through
// (docs/worker-slots.md, 「Names and places」); a worktree gone is made again at the next launch.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_launch_on_a_fresh_support_makes_its_worktree_before_the_pane_road_takes_the_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (ground, base, cwd, head) = support_standing(&scratch, home.path()).await;
  let job = || Carried {
    id: 8,
    worker: "web-w2",
    holder: "harness",
    prompt: "# An item\n\nDo the work.",
    branch: None,
  };
  let mut carrier = Standing {
    at: cwd.clone(),
    head: head.clone(),
    providers: vec![],
    stood: false,
  };
  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(carrier.providers, vec!["deepseek"], "the first road is the pane program's");
  assert!(carrier.stood, "the worktree stood before the pane road's send was taken");
  assert!(cwd.join(".git").exists());
  assert!(cwd.join("setup-ran").exists(), "the repository's own setup ran in it");
  assert_eq!(git(&cwd, &["rev-parse", "HEAD"]), head, "detached at the base's main");

  // The worktree gone, the next launch makes it again by the same cut.
  git(&base, &["worktree", "remove", "--force", &at(&cwd)]);
  assert!(!cwd.exists());

  let mut again = Standing {
    at: cwd.clone(),
    head: head.clone(),
    providers: vec![],
    stood: false,
  };

  carry_job(&ground, &job(), &mut again).await.unwrap().expect("an end");

  assert!(again.stood, "a missing worktree is made again at the next launch");
  assert!(cwd.join(".git").exists());
  assert_eq!(git(&cwd, &["rev-parse", "HEAD"]), head);
}

// A checkout keeping a session with runs behind it gets its launch's send: the carrier the launch hands it
// writes `start` rather than the launch sitting silently in a program already carrying another send
// (docs/agent-control.md, 「A worker's pane lock」).
struct Starts {
  lines: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl Carrier for Starts {
  async fn carry(&mut self, _taken: &Road, _entry: &Entry, _prompt: &str) -> Result<SendEnd, String> {
    self.lines.lock().unwrap().push("start".to_owned());

    Ok(SendEnd::answered("job-7", "Done."))
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_on_a_worker_with_runs_writes_start() {
  use std::sync::{Arc, Mutex};
  use std::time::{Duration, Instant};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;

  agency_server::worker_session::records::record(
    scratch.db(),
    "helper",
    "claude-opus-5",
    "",
    "kept",
    None,
    None,
  )
  .await
  .unwrap();

  let started = Arc::new(Mutex::new(Vec::new()));
  let mut carrier = Starts {
    lines: started.clone(),
  };

  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  let began = Instant::now();

  while started.lock().unwrap().is_empty() && began.elapsed() < Duration::from_secs(60) {
    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  assert_eq!(&*started.lock().unwrap(), &["start".to_owned()]);
}

// A job whose agent's own road cannot answer for a clear reason — its key file gone, read before anything goes out —
// moves onto the agent's fallback road, opening its send on the run log's handoff and keeping the road it moved
// to on its row; a job whose road refuses for no clear reason moves nowhere (docs/role-agents.md, 「An agent's
// fallback roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_agent_s_road_cannot_answer_for_a_clear_reason_goes_on_on_its_fallback_with_the_handoff()
 {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "fallbacks" = '[{"provider":"claude-code","model":"claude-opus-4-6","effort":"high"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = 'deepseek', "item_model" = 'deepseek-flash'
         WHERE "id" = 7"#,
      vec![agent.clone().into()],
    )
    .await;

  let mut log = RunLog::new(Target {
    agent: "helper".to_owned(),
    kind: agency_server::run_log::AgentKind::Unnamed,
    run: "job-7".to_owned(),
    chat_id: None,
    job_id: Some(7),
  });

  log
    .write(
      scratch.db(),
      agency_server::run_log::lines::Line {
        kind: "text",
        text: "Wrote the parser; the fixture still fails.".to_owned(),
        ..Default::default()
      },
    )
    .await;
  // The agent's own road has no credential on this machine now: a clear reason.
  std::fs::remove_file(home.path().join("data").join("env").join("deepseek.key")).unwrap();

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  let (taken, entry, prompt) = &carrier.sends[0];

  assert_eq!((taken.provider.as_str(), taken.model.as_str()), ("claude-code", "claude-opus-4-6"));
  assert_eq!(entry.effort.as_deref(), Some("high"), "the fallback's own effort goes with it");
  assert!(prompt.contains("## The last session's handoff"), "{prompt}");
  assert!(prompt.contains("Wrote the parser; the fixture still fails."), "{prompt}");
  assert!(prompt.contains("fallback road claude-code/claude-opus-4-6"), "{prompt}");
  assert!(prompt.ends_with(job().prompt), "{prompt}");

  let row = store::one(
    scratch.db(),
    r#"SELECT "item_provider", "item_model" FROM "jobs" WHERE "id" = 7"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap();

  assert_eq!(
    (
      row.try_get::<String>("", "item_provider").unwrap(),
      row.try_get::<String>("", "item_model").unwrap()
    ),
    ("claude-code".to_owned(), "claude-opus-4-6".to_owned()),
    "the job's row names the road it stands on now"
  );
  assert!(
    peers
      .lock()
      .unwrap()
      .notes
      .get(&70)
      .is_some_and(|notes| notes.iter().any(|note| note["labels"]["kind"] == "handoff")),
    "the handoff stands on the item"
  );
}

// Job 7 with a stage naming no agent, on two seats of the worker role: the first, by name, one its account may not
// take, the second its account's own, the first login ahead of the second.
async fn unnamed_on_two_logins(scratch: &Scratch, home: &Path) -> Arc<Ground> {
  let ground = two_logins(scratch, home).await;
  // Another person's login, signed in and open.
  let another = home.join("logins").join("another");

  std::fs::create_dir_all(&another).unwrap();
  std::fs::copy(home.join("logins").join("second").join(CREDENTIAL_FILE), another.join(CREDENTIAL_FILE))
    .unwrap();
  scratch
    .run(
      r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at",
           "owner_account")
         VALUES ('another', 'another', 3, 1, 'directory', $1, 1, $2)"#,
      vec![another.to_string_lossy().into_owned().into(), (crate::support::grounds::SEED_OWNER + 1).into()],
    )
    .await;

  crate::support::rows::seats(
    scratch.db(),
    "worker",
    &[("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL)],
  )
  .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'another', "owner_account" = $1 WHERE "name" = 'worker-01'"#,
      vec![(crate::support::grounds::SEED_OWNER + 1).into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'default',
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = 'worker-02'"#,
      vec![],
    )
    .await;
  let seats = json!({ "place": "todo", "account": crate::support::grounds::SEED_OWNER, "stages": {} });

  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = NULL, "stage_seats" = $1 WHERE "id" = 7"#,
      vec![seats.to_string().into()],
    )
    .await;

  ground
}

// The login rests at its limit for a day: a clear reason, read before anything goes out.
async fn rests(scratch: &Scratch, login: &str) {
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ($1, $2) ON CONFLICT ("key") DO UPDATE SET "value" = $2"#,
      vec![format!("rest_until:{login}").into(), until.to_string().into()],
    )
    .await;
}

// A job whose stage names no agent, its first login resting at its limit, moves on to the next road of the seats
// it may be let in on rather than waiting: the second login of its own account's seat, never the login of a seat
// its account may not take (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_stage_names_no_agent_falls_back_to_the_next_login_of_its_role_s_seats() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = unnamed_on_two_logins(&scratch, home.path()).await;

  rests(&scratch, "default").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  tokio::time::timeout(Duration::from_secs(60), carry_job(&ground, &job(), &mut carrier))
    .await
    .expect("the job does not wait for its first login")
    .unwrap()
    .expect("an end");

  let (taken, _, prompt) = &carrier.sends[0];

  assert_eq!(taken.account.as_deref(), Some("second"), "the next login the job may walk");
  assert!(prompt.contains("fallback road claude-code/item-model"), "{prompt}");
  assert_eq!(job_column(&scratch, "held_for").await, None);

  let notes = job_notes(&scratch).await;

  assert!(
    notes.iter().any(|note| note.contains("fallback road claude-code/item-model")),
    "{notes:?}"
  );
}

// A job held with every login of its seats resting goes out as soon as a later login reopens, the first still
// resting.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_waiting_on_every_login_goes_out_as_a_later_one_reopens() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = unnamed_on_two_logins(&scratch, home.path()).await;

  rests(&scratch, "default").await;
  rests(&scratch, "second").await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let reopen = async {
    while job_column(&scratch, "held_for").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    scratch.run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:second'"#, vec![]).await;
    ground.events.publish(agency_server::rest::DeploymentResting::of(
      agency_server::rest::RestKind::Limit,
      "second",
      0,
    ));
  };
  let carried_job = job();
  let (carried, ()) = tokio::time::timeout(Duration::from_secs(60), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("the job goes out as its second login reopens");

  carried.unwrap().expect("an end");

  assert_eq!(carrier.sends[0].0.account.as_deref(), Some("second"));
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// A job whose item names a model another agent of the role holds first, on a login resting at its limit, goes out
// on its own agent's road for that model from its first send, with no line of moving and no handoff: the item's model
// is read off the role's first agent by name, whose login need not be the job's own agent's (docs/role-agents.md,
// 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_goes_out_first_on_its_own_agent_s_road_for_its_item_s_model() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;

  // Two agents of the role on the item's model: the first, by name, on the first login, whose road the item's
  // model is read from; the job's own on the second login first, the first login behind it.
  crate::support::rows::seats(
    scratch.db(),
    "worker",
    &[("claude-code", ITEM_MODEL), ("claude-code", ITEM_MODEL)],
  )
  .await;
  scratch
    .run(r#"UPDATE "role_agents" SET "account" = 'default' WHERE "name" = 'worker-01'"#, vec![])
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = 'second',
           "fallbacks" = '[{"provider":"claude-code","account":"default","model":"item-model"}]'
         WHERE "name" = 'worker-02'"#,
      vec![],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = 'worker-02' WHERE "id" = 7"#, vec![])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  let (taken, _, prompt) = &carrier.sends[0];

  assert_eq!(
    taken.account.as_deref(),
    Some("second"),
    "the job goes out on its own agent's road, which answers"
  );
  assert!(!prompt.contains("fallback road"), "no line of moving: {prompt}");
  assert!(!prompt.contains("## The last session's handoff"), "no handoff: {prompt}");
}

// A job that moved onto its agent's fallback road stands on it to its end: where the road it left is the same
// provider and model on another login, still resting at its limit, the job's next send goes out on the fallback's
// login again, with no second handoff and no second line of moving (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_on_its_agent_s_fallback_login_goes_out_on_it_again_on_its_next_send() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  // The agent's own road is Claude Code's model on the first login, its fallback the same model on the second.
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $1 WHERE "id" = 7"#, vec![agent.clone().into()])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut first = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut first).await.unwrap().expect("an end");

  assert_eq!(
    first.sends[0].0.account.as_deref(),
    Some("second"),
    "the first send moved onto the fallback"
  );
  assert!(first.sends[0].2.contains("fallback road"), "{}", first.sends[0].2);

  let mut next = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done again.")]),
    sends: vec![],
  };
  carry_job(&ground, &job(), &mut next).await.unwrap().expect("an end");

  let (taken, _, prompt) = &next.sends[0];

  assert_eq!(taken.account.as_deref(), Some("second"), "the job stays on the login it moved onto");
  assert!(!prompt.contains("## The last session's handoff"), "no second handoff: {prompt}");
  assert!(!prompt.contains("fallback road"), "no second line of moving: {prompt}");
}

// A send its provider refused for the credit spent — the Anthropic API's words, with no status — moves the job onto
// its agent's fallback road for the send after it, opening on the handoff, and the job goes on there to its end
// (docs/role-agents.md, 「An agent's fallback roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_send_its_provider_refused_for_spent_credit_goes_on_on_its_agent_s_fallback() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = standing_naming(&scratch, home.path(), &vars).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "fallbacks" = '[{"provider":"claude-code","model":"claude-opus-4-6"}]' WHERE "name" = $1"#,
      vec![agent.clone().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "jobs" SET "item_agent" = $1, "item_provider" = 'deepseek', "item_model" = 'deepseek-flash' WHERE "id" = 7"#,
      vec![agent.into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([
      SendEnd::failed("job-7", "Credit balance is too low", None),
      SendEnd::answered("job-7", "Done."),
    ]),
    sends: vec![],
  };
  let ended = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!(carrier.sends.len(), 2, "the refused send, then one on the fallback");
  assert_eq!(carrier.sends[0].0.provider, "deepseek");
  assert_eq!(
    (carrier.sends[1].0.provider.as_str(), carrier.sends[1].0.model.as_str()),
    ("claude-code", "claude-opus-4-6")
  );
  assert!(carrier.sends[1].2.contains("## The last session's handoff"), "{}", carrier.sends[1].2);
  assert_eq!(ended.0, "ended", "the job ends as its send on the fallback did");
  let kept = store::one(scratch.db(), r#"SELECT "roads" FROM "jobs" WHERE "id" = 7"#, vec![])
    .await
    .unwrap()
    .unwrap();
  let roads: serde_json::Value =
    serde_json::from_str(&kept.try_get::<String>("", "roads").unwrap()).unwrap();
  assert!(
    roads[1]["reason"]
      .as_str()
      .is_some_and(|why| why.contains("fallback road claude-code/claude-opus-4-6")),
    "the road it moved to says why: {roads}"
  );
  assert!(ended.2.as_deref().is_some_and(|report| report.contains("Done.")), "{:?}", ended.2);
}

// A job whose send on the fallback road it moved onto ends on a question nobody is coming to answer is not ended:
// it leaves that road, waits for its agent's first road held with the road wait while that road rests, and goes
// out on it once it reopens, opening on the handoff (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_its_fallback_road_cannot_carry_waits_for_its_first_road_and_goes_on_there() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;
  scratch
    .run(r#"UPDATE "jobs" SET "item_agent" = $1 WHERE "id" = 7"#, vec![agent.into()])
    .await;
  // The first login rests at its limit for a day: a clear reason, read before anything goes out.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([
      SendEnd {
        failure: Some(Failure::Person),
        ..SendEnd::of("job-7", agent_session::Outcome::Blocked)
      },
      SendEnd::answered("job-7", "Done."),
    ]),
    sends: vec![],
  };
  let reopen = async {
    while job_column(&scratch, "held_kind").await.is_none() {
      tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let held = (job_column(&scratch, "held_kind").await, job_column(&scratch, "state").await);

    scratch
      .run(r#"DELETE FROM "settings" WHERE "key" = 'rest_until:default'"#, vec![])
      .await;
    ground.events.publish(DeploymentResting::of(RestKind::Limit, "default", 0));
    held
  };
  let carried_job = job();
  let (carried, held) = tokio::time::timeout(Duration::from_secs(30), async {
    tokio::join!(carry_job(&ground, &carried_job, &mut carrier), reopen)
  })
  .await
  .expect("woken by the road reopening, not the clock");
  let (_, outcome, report, _) = carried.unwrap().expect("an end");

  assert_eq!(held.0.as_deref(), Some("road"), "the job rests on the road wait");
  assert_ne!(held.1.as_deref(), Some("ended"), "the job did not end while it waited");
  assert_eq!(carrier.sends.len(), 2, "{:?}", carrier.sends);
  assert_eq!(
    carrier.sends[0].0.account.as_deref(),
    Some("second"),
    "the first send went out on the fallback"
  );
  assert_eq!(
    carrier.sends[1].0.account.as_deref(),
    Some("default"),
    "the job went back to its first road"
  );
  assert!(carrier.sends[1].2.contains("## The last session's handoff"), "{}", carrier.sends[1].2);
  assert_eq!(outcome, None, "the job ends on its answer, never blocked");
  assert!(report.as_deref().is_some_and(|report| report.contains("Done.")), "{report:?}");
  assert_eq!(
    job_column(&scratch, "standing_road").await,
    None,
    "the job no longer stands on the fallback"
  );
  assert_eq!(job_column(&scratch, "held_for").await, None);
}

// The job's agent's first road names a key of an organisation's that the person's order keeps them off, which holds
// their own supply alone: the job leaves that road before anything goes out, for the reason the supply gives, and goes
// out on the next road of its list on the source its order holds, the seat owner's own login (docs/supply.md, 「A road
// naming a credential」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_road_names_a_credential_its_order_keeps_it_off_goes_out_on_the_next_road() {
  use crate::support::supply::Consumer;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = standing(&scratch, home.path()).await;
  let consumer = Consumer::stand().await;
  let key: i64 = store::one(
    scratch.db(),
    r#"INSERT INTO "personal_supply" ("owner_unit", "road", "secret", "place", "added_at")
       VALUES (4, 'deepseek', gen_random_uuid()::text, 1, 0) RETURNING "id""#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "id")
  .unwrap();

  // The job is one person's: its holder's and its seat's, whose own login the next road goes out on.
  crate::support::rows::supervisor(scratch.db(), "harness", &[]).await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "account" = $1 WHERE "role" = 'worker' AND "provider" = 'deepseek'"#,
      vec![format!("key:{key}").into()],
    )
    .await;
  consumer.register(&ground);
  consumer.answers("order", json!({ "sources": ["personal"] }));

  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
    sends: vec![],
  };
  let (state, outcome, report, _) =
    carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(
    carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
    vec!["claude-code"],
    "nothing went out on the road naming the organisation's key"
  );
  assert!(report.unwrap_or_default().starts_with("Done."));
  consumer.down().await;
}

// A seat is let in on the login its road names, judged as the run that goes out there walks it, never on the logins
// no person owns: an agent whose own road names a person's login resting at its limit is let in on its fallback road
// naming another login of theirs that answers, while the one login no person owns waits for a person
// (docs/role-agents.md, 「An agent's roads」).
#[tokio::test(flavor = "multi_thread")]
async fn a_seat_is_judged_on_the_login_its_road_names_and_falls_back_to_the_next_that_answers() {
  use agency_server::order_run::dispatch;
  use agency_server::order_run::dispatch::{Asked, Wanted, enqueue};

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = two_logins(&scratch, home.path()).await;
  let agent: String = store::one(
    scratch.db(),
    r#"SELECT "name" FROM "role_agents" WHERE "role" = 'worker' AND "provider" = 'deepseek' ORDER BY "name" LIMIT 1"#,
    vec![],
  )
  .await
  .unwrap()
  .unwrap()
  .try_get("", "name")
  .unwrap();

  // Both logins are the seat owner's own; the one login no person owns is offered to no run.
  scratch
    .run(
      r#"INSERT INTO "claude_accounts" ("id", "name", "place", "enabled", "credential_kind", "credential_path", "added_at")
         VALUES ('spare', 'spare', 3, 1, 'directory', $1, 1)"#,
      vec![home.path().join("logins").join("spare").to_string_lossy().into_owned().into()],
    )
    .await;
  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'claude-code', "account" = 'default', "model" = $2,
           "fallbacks" = '[{"provider":"claude-code","account":"second","model":"item-model"}]'
         WHERE "name" = $1"#,
      vec![agent.clone().into(), ITEM_MODEL.into()],
    )
    .await;

  // A request asks with no road or with the road its agent stands on named, as a job's launch does.
  let named = Entry {
    provider: "claude-code".to_owned(),
    account: None,
    model: ITEM_MODEL.to_owned(),
    effort: None,
    thinking: None,
    thinking_budget: None,
    answer_tokens: None,
    advisor: None,
  };
  let owner = crate::support::grounds::SEED_OWNER.to_string();
  let seat = async |key: &str, fixed: Option<Entry>| {
    let asked = Asked {
      request_key: format!("seat:{key}"),
      owner: format!("seat:{key}"),
      wanted: Wanted {
        role: "worker",
        path: None,
        fixed,
        agent: Some(&agent),
      },
      account: Some(&owner),
      ..Asked::default()
    };
    let held = enqueue(&ground, &asked, "job", async |_, _| Ok(())).await.unwrap();
    let role = agency_server::agent_roles::named(&ground.db, "worker").await.unwrap().unwrap();
    let seats = dispatch::seats_for(&ground, &held, &role).await.unwrap();

    dispatch::cancel_waiting(&ground.db, &ground.events, std::slice::from_ref(&held.token), "judged")
      .await
      .unwrap();
    seats.into_iter().find(|seat| seat.agent == agent).expect("the named agent's seat")
  };

  for (key, fixed) in [("answers", None), ("answers-named", Some(named.clone()))] {
    let first = seat(key, fixed).await;

    assert_eq!(
      first.road.as_ref().map(|road| road.account.as_deref()),
      Ok(Some("default")),
      "{key}: the login its own road names answers, so the seat takes it: {first:?}"
    );
  }

  // The first login rests at its limit for a day: a clear reason, so the seat takes the next road that answers.
  let until = chrono::Utc::now().timestamp() + 86_400;

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:default', $1)
         ON CONFLICT ("key") DO UPDATE SET "value" = $1"#,
      vec![until.to_string().into()],
    )
    .await;

  for (key, fixed) in [("rests", None), ("rests-named", Some(named.clone()))] {
    let moved = seat(key, fixed).await;

    assert_eq!(
      moved.road.as_ref().map(|road| road.account.as_deref()),
      Ok(Some("second")),
      "{key}: the seat falls back to the login of its next road: {moved:?}"
    );
    assert!(
      moved.fell_back.as_deref().is_some_and(|why| why.contains("(fallback 1)")),
      "{key}: {:?}",
      moved.fell_back
    );
  }
}

// 「Organisation supply」: a person who holds no Claude login of their own, under a unit that holds one and whose
// organisation supply the platform opens, has their job go out on Claude Code's road as the run's own start walks
// it, on the unit's login; with no organisation supply in their order the road carries none of it and the job goes
// out on nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_person_s_job_goes_out_on_their_organisation_s_login_where_their_own_carry_none() {
  for (sources, goes) in [(json!(["personal", "organisation"]), true), (json!(["personal"]), false)] {
    let scratch = Scratch::new().await;
    let home = tempfile::tempdir().unwrap();
    crate::support::grounds::standalone(&home.path().join("data"));
    let (address, serving) = crate::support::supply::account_service().await;
    let vars = std::collections::BTreeMap::from([
      ("WEB_ADDRESS".to_owned(), address),
      ("WEB_TOKEN".to_owned(), "chain".to_owned()),
    ]);
    let ground = standing_naming(&scratch, home.path(), &vars).await;
    let consumer = crate::support::supply::Consumer::stand().await;
    let mut carrier = Ends {
      ends: VecDeque::from([SendEnd::answered("job-7", "Done.")]),
      sends: vec![],
    };

    // The job's seat is the person's, who holds no login of their own; the seeded login is the unit's on their path.
    scratch
      .run(
        r#"UPDATE "role_agents" SET "owner_account" = $1
           WHERE "name" = (SELECT "item_agent" FROM "jobs" WHERE "id" = 7)"#,
        vec![crate::support::supply::PERSON.into()],
      )
      .await;
    scratch
      .run(
        r#"UPDATE "claude_accounts" SET "owner_account" = NULL, "owner_unit" = 4 WHERE "id" = $1"#,
        vec![agency_server::control::claude_accounts::SEED_ACCOUNT.into()],
      )
      .await;
    item_names(&scratch, "claude-code", ITEM_MODEL).await;
    seat_holds_no_road(&scratch).await;
    consumer.register(&ground);
    consumer.answers("order", json!({ "sources": sources }));
    consumer.answers(
      "reserve:organisation",
      json!({ "accepted": true, "reservation": "r-org", "amountUsd": 1.0, "expiresAt": agency_server::now_ms() + 3_600_000 }),
    );

    let ended =
      tokio::time::timeout(Duration::from_secs(20), carry_job(&ground, &job(), &mut carrier)).await;

    if goes {
      let (_, outcome, _, _) = ended.expect("the job ends rather than waits").unwrap().expect("an end");

      assert_eq!(
        carrier.sends.iter().map(|(road, _, _)| road.provider.as_str()).collect::<Vec<_>>(),
        ["claude-code"],
        "the unit's login carries the person's job"
      );
      assert_eq!(outcome, None, "the job went on and answered: {:?}", carrier.sends);
    } else {
      assert!(
        carrier.sends.is_empty(),
        "no login of the person's carries the job: {:?}",
        carrier.sends
      );
    }

    consumer.down().await;
    serving.abort();
  }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_stage_was_asked_to_move_goes_out_on_no_road() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = standing(&scratch, home.path()).await;
  let mut carrier = Ends {
    ends: VecDeque::from([SendEnd::answered("job-7", "done")]),
    sends: vec![],
  };

  agency_server::queue::stops::mark_job_moved(&ground.db, 7, "The owner moved the stage.")
    .await
    .unwrap();

  let ended = carry_job(&ground, &job(), &mut carrier).await.unwrap();

  assert!(ended.is_none(), "the job is handed back to its send's end, which hands the stage on");
  assert!(carrier.sends.is_empty(), "no send went out");
}

// A job on a Codex seat whose turn meets its login's limit goes out again on the next Codex login of the same road,
// not off Codex: a Codex run carries one turn on one login, so the job leaves that login alone (agency's
// docs/cache-fallback.md, 「A run goes out on one road's account」).
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_codex_login_meets_its_limit_goes_on_on_the_next_codex_login() {
  use agency_server::control::claude_account_changes::{
    BasePromptGiven, CredentialGiven, Owning, add_owned,
  };
  use agency_server::control::claude_accounts::CredentialKind;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let bin = home.path().join("bin");

  std::fs::create_dir_all(&bin).unwrap();
  std::fs::write(bin.join("codex"), "#!/bin/sh\nexit 0\n").unwrap();
  std::fs::set_permissions(bin.join("codex"), std::fs::Permissions::from_mode(0o700)).unwrap();

  let peers =
    std::collections::BTreeMap::from([("PATH".to_owned(), format!("{}:/usr/bin:/bin", bin.display()))]);
  let ground = standing_naming(&scratch, home.path(), &peers).await;
  let mut ids = vec![];

  for name in ["codex-first", "codex-second"] {
    let dir = home.path().join(name);

    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("auth.json"), r#"{"tokens":{"access_token":"test"}}"#).unwrap();
    ids.push(
      add_owned(
        scratch.db(),
        "codex",
        name,
        &CredentialGiven {
          kind: Some(CredentialKind::Directory),
          path: Some(dir.to_string_lossy().into_owned()),
          ..Default::default()
        },
        BasePromptGiven::Keep,
        &Owning {
          owner_account: Some(crate::support::grounds::SEED_OWNER),
          ..Default::default()
        },
      )
      .await
      .unwrap(),
    );
  }

  scratch
    .run(
      r#"UPDATE "role_agents" SET "provider" = 'codex', "model" = 'gpt-5.6-sol', "account" = NULL, "fallbacks" = '[]'
         WHERE "role" = 'worker'"#,
      vec![],
    )
    .await;

  let mut carrier = Ends {
    ends: VecDeque::from([limit(), TurnEnd::answered("job-7", "Done.")]),
    turns: vec![],
  };
  let (state, outcome, _, _) = carry_job(&ground, &job(), &mut carrier).await.unwrap().expect("an end");
  let went: Vec<(String, Option<String>)> = carrier
    .turns
    .iter()
    .map(|(road, _, _)| (road.provider.clone(), road.account.clone()))
    .collect();

  assert_eq!((state.as_str(), outcome), ("ended", None));
  assert_eq!(
    went,
    vec![("codex".to_owned(), Some(ids[0].clone())), ("codex".to_owned(), Some(ids[1].clone()))]
  );
}

fn kept_session(provider: &str, account: Option<&str>) -> agency_server::job_listener::Resumed {
  agency_server::job_listener::Resumed {
    provider: provider.to_owned(),
    account: account.map(str::to_owned),
    model: ITEM_MODEL.to_owned(),
    session: "11111111-2222-3333-4444-555555555555".to_owned(),
    effort: None,
    prefix: None,
  }
}

fn on_road(provider: &str, account: Option<&str>) -> Road {
  Road {
    provider: provider.to_owned(),
    model: ITEM_MODEL.to_owned(),
    account: account.map(str::to_owned),
  }
}

// A job's session is resumed only where its turn runs on the login the session was opened on, so a later stage that
// moved to another account opens a fresh session on the handoff rather than resuming one under another login's home:
// a Claude Code turn walks the session's login first, so it resumes while that login is open and among those the
// turn walks, and a Codex turn goes out on its road's one login, which must be the session's.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_s_session_is_resumed_only_on_the_login_it_was_opened_on() {
  use agency_jobs::control::work::resumes_on_its_login;

  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let ground = two_logins(&scratch, home.path()).await;
  let claude = on_road("claude-code", Some("default"));
  let on_second = kept_session("claude-code", Some("second"));

  // The session stands on the second login, which is open: the turn walks it first, whatever login the road judged.
  assert!(resumes_on_its_login(&ground, &on_second, &claude, &[]).await);
  assert!(
    resumes_on_its_login(&ground, &on_second, &claude, &["default".to_owned(), "second".to_owned()]).await
  );

  // A turn whose road names only other logins does not run on the session's.
  assert!(!resumes_on_its_login(&ground, &on_second, &claude, &["default".to_owned()]).await);

  // A session of no login, opened on the machine's own, goes on only where the road names none.
  assert!(!resumes_on_its_login(&ground, &kept_session("claude-code", None), &claude, &[]).await);
  assert!(
    resumes_on_its_login(&ground, &kept_session("claude-code", None), &on_road("claude-code", None), &[])
      .await
  );

  // The second login rests: the turn goes out on another, so the session is not resumed.
  let until = (chrono::Utc::now().timestamp() + 3_600).to_string();

  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('rest_until:second', $1)"#,
      vec![until.into()],
    )
    .await;
  assert!(!resumes_on_its_login(&ground, &on_second, &claude, &[]).await);

  // A Codex turn goes out on its road's own login: the session's alone is resumed.
  let on_codex = kept_session("codex", Some("codex-first"));

  assert!(resumes_on_its_login(&ground, &on_codex, &on_road("codex", Some("codex-first")), &[]).await);
  assert!(!resumes_on_its_login(&ground, &on_codex, &on_road("codex", Some("codex-second")), &[]).await);

  // A provider that holds no logins has no login to keep.
  assert!(
    resumes_on_its_login(&ground, &kept_session("deepseek", None), &on_road("deepseek", None), &[]).await
  );
}
