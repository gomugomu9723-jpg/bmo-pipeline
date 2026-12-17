//! Checkouts lent to a job (docs/worker-slots.md, 「A checkout lent to a job」, 「Loans across a job's review」):
//! a launch lending a support checkout of each repository its item names on the job's branch and naming them in
//! its prompt, a launch waiting while a checkout standing on the job's branch is held and going on once it frees,
//! the loans standing through a review round, a paused job parking them and taking them again, the bound of
//! checkouts one job holds, a base never lent, `bmo job borrow --wait` waiting for the checkout on the job's
//! branch instead of being refused, and the job trees of a lent library and its lent consumer linking one another
//! until they are given back.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agency_jobs::control::loans::{Borrower, Lending, lend_job, wire_job};
use agency_jobs::control::work::{launched, publish};
use agency_server::now_ms;
use agency_server::places::loan_branch::standing_branch;
use agency_server::queue::holds::release_ended;
use agency_server::queue::workers::workers;
use policy::workers::WORKERS;
use serde_json::json;

use crate::support::git::{at, git};
use crate::support::grounds::seeded_with;
use crate::support::rows::{checkout_at, repository, supports};
use crate::support::scratch::Scratch;
use crate::support::stand_in::StandIn;
use crate::support::{binary, standing};

// A repository of one commit on main, committing under a neutral author.
fn made_repository(path: &Path) {
  std::fs::create_dir_all(path).unwrap();

  let here = at(path);

  git(&["-C", &here, "init", "--quiet", "--initial-branch", "main"]);

  for (key, value) in [
    ("user.name", "tester"),
    ("user.email", "tester@example.com"),
    ("commit.gpgsign", "false"),
  ] {
    git(&["-C", &here, "config", key, value]);
  }

  std::fs::write(path.join("README.md"), "base\n").unwrap();
  git(&["-C", &here, "add", "."]);
  git(&["-C", &here, "commit", "--quiet", "--message", "base"]);
}

// The repository's support worktree at slot 2, made on the branch given and recorded, as an earlier loan of that
// branch would have left it: the one checkout git lets take the branch.
async fn on_branch(scratch: &Scratch, name: &str, base: &Path, branch: &str) -> String {
  let support = format!("{}-w2", at(base));

  git(&["-C", &at(base), "worktree", "add", "--quiet", "-b", branch, &support]);
  supports(scratch.db(), name, 1).await;

  support
}

// A job working in the checkout `helper`, of the item given, in the state given, its item naming the repositories
// to be lent.
async fn job(scratch: &Scratch, id: i64, item: i64, state: &str, named: Option<&str>) {
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $2, 'harness', 'helper', 'running', $3, $3)"#,
      vec![id.into(), item.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "run_name", "started_at", "prompt", "item_agent", "named_repositories")
         VALUES ($1, $2, 1, 'harness', $1, 'helper', $3, $4, $5, $6, 'worker-01', $7)"#,
      vec![
        id.into(),
        item.into(),
        state.into(),
        format!("job-{id}").into(),
        now.into(),
        format!("# item {item}\n\nDo the work.").into(),
        named.map(str::to_owned).into(),
      ],
    )
    .await;
}

// Another job at work in the checkout given, which it holds.
async fn holding(scratch: &Scratch, id: i64, checkout: &str) {
  let now = now_ms();

  scratch
    .run(
      r#"INSERT INTO "assignments" ("id", "item_id", "holder_name", "worker_name", "state", "created_at",
           "changed_at")
         VALUES ($1, $1, 'harness', $2, 'running', $3, $3)"#,
      vec![id.into(), checkout.into(), now.into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "jobs" ("id", "item_id", "lease_id", "holder_name", "assignment_id", "worker_name", "state",
           "started_at", "prompt")
         VALUES ($1, $1, 1, 'harness', $1, $2, 'running', $3, 'other work')"#,
      vec![id.into(), checkout.into(), now.into()],
    )
    .await;
}

// The checkouts the job's loans hold now.
async fn lent_to(scratch: &Scratch, id: i64) -> Vec<String> {
  store::all(
    scratch.db(),
    r#"SELECT "worker_name" FROM "assignments" WHERE "holder_name" = $1 AND "state" = 'held' ORDER BY "worker_name""#,
    vec![format!("job:{id}").into()],
  )
  .await
  .unwrap()
  .iter()
  .map(|row| row.try_get("", "worker_name").unwrap())
  .collect()
}

async fn held_for(scratch: &Scratch, id: i64) -> Option<String> {
  store::one(scratch.db(), r#"SELECT "held_for" FROM "jobs" WHERE "id" = $1"#, vec![id.into()])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "held_for")
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_lends_each_repository_its_item_names_on_the_job_s_branch_and_names_them_in_its_prompt() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let (web, ui) = (home.path().join("web"), home.path().join("ui"));

  // The job's own checkout is a plain base on main, so its prompt carries no bundle above the lent checkouts.
  made_repository(&home.path().join("helper"));
  made_repository(&web);
  made_repository(&ui);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "web", &at(&web), &[]).await;
  repository(scratch.db(), "ui", &at(&ui), &[]).await;
  supports(scratch.db(), "ui", 1).await;
  job(&scratch, 21, 210, "starting", Some("web,ui")).await;

  let sessions = StandIn::answering(&[("Done.", "s-1")]);

  launched(&ground, Some(sessions.clone()), 21, None)
    .await
    .unwrap()
    .expect("the send's end");

  // A support worktree of each, the one recorded already and the other's made for the loan, each on the job's
  // branch.
  let (web_support, support) =
    (checkout_at(scratch.db(), "web-w2").await, checkout_at(scratch.db(), "ui-w2").await);

  assert_eq!(lent_to(&scratch, 21).await, vec!["ui-w2".to_owned(), "web-w2".to_owned()]);
  assert_eq!(standing_branch(&web_support).as_deref(), Some("work/210"));
  assert_eq!(standing_branch(&support).as_deref(), Some("work/210"));

  // The send's prompt opens, under its title, with each lent repository, its path and its branch, and the job
  // keeps that prompt.
  let sends = sessions.sends();
  let prompt = &sends[0].2;

  assert!(prompt.starts_with("# item 210\n\n## Checkouts lent to this job\n"), "{prompt}");
  assert!(prompt.contains(&format!("- `web`: `{web_support}`, on `work/210`")), "{prompt}");
  assert!(prompt.contains(&format!("- `ui`: `{support}`, on `work/210`")), "{prompt}");

  let kept: String = store::one(scratch.db(), r#"SELECT "prompt" FROM "jobs" WHERE "id" = 21"#, vec![])
    .await
    .unwrap()
    .unwrap()
    .try_get("", "prompt")
    .unwrap();

  assert!(kept.contains("## Checkouts lent to this job"), "{kept}");
}

// A checkout already standing on the job's branch is the only one git lets the loan take, so while another job
// holds it the launch waits, taking none of its loans, and goes on once it frees.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_waits_while_its_branch_stands_in_a_held_checkout_taking_none_and_goes_on_once_it_frees() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = Arc::new(seeded_with(scratch.db(), home.path(), &Default::default()).await);
  let (web, ui) = (home.path().join("web"), home.path().join("ui"));

  made_repository(&web);
  made_repository(&ui);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "web", &at(&web), &[]).await;
  repository(scratch.db(), "ui", &at(&ui), &[]).await;
  job(&scratch, 22, 220, "starting", Some("ui,web")).await;
  on_branch(&scratch, "web", &web, "work/220").await;
  holding(&scratch, 30, "web-w2").await;

  let lending = {
    let ground = ground.clone();

    tokio::spawn(async move { lend_job(&ground, 22).await })
  };

  // The job waits, named for what it waits on, and holds none of its loans meanwhile.
  let mut waits = None;

  for _ in 0..400 {
    waits = held_for(&scratch, 22).await;

    if waits.is_some() {
      break;
    }

    tokio::time::sleep(Duration::from_millis(25)).await;
  }

  assert!(waits.as_deref().is_some_and(|why| why.contains("web")), "{waits:?}");
  assert!(
    lent_to(&scratch, 22).await.is_empty(),
    "a launch that waits holds nothing it could not take whole"
  );

  // The job holding the checkout ends; its end wakes the wait, which lends both.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 30"#, vec![]).await;
  publish(&ground, "job.ended", json!({ "id": 30 }));

  let lent = tokio::time::timeout(Duration::from_secs(30), lending)
    .await
    .expect("the launch goes on once the checkout frees")
    .unwrap()
    .unwrap()
    .expect("lent");

  assert_eq!(lent.len(), 2);
  assert_eq!(lent_to(&scratch, 22).await, vec!["ui-w2".to_owned(), "web-w2".to_owned()]);
  assert_eq!(held_for(&scratch, 22).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn loans_stand_through_a_review_round_and_a_paused_job_parks_them_and_takes_the_same_ones_again() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let (web, ui) = (home.path().join("web"), home.path().join("ui"));

  made_repository(&web);
  made_repository(&ui);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "web", &at(&web), &[]).await;
  repository(scratch.db(), "ui", &at(&ui), &[]).await;
  supports(scratch.db(), "ui", 1).await;
  job(&scratch, 23, 230, "running", Some("web,ui")).await;

  lend_job(&ground, 23).await.unwrap().expect("lent");

  let (web_support, support) =
    (checkout_at(scratch.db(), "web-w2").await, checkout_at(scratch.db(), "ui-w2").await);

  std::fs::write(Path::new(&web_support).join("notes.md"), "the job's work\n").unwrap();
  std::fs::write(Path::new(&support).join("README.md"), "changed\n").unwrap();

  // A review round keeps every loan.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'reviewing' WHERE "id" = 23"#, vec![]).await;
  release_ended(scratch.db()).await.unwrap();

  assert_eq!(lent_to(&scratch, 23).await, vec!["ui-w2".to_owned(), "web-w2".to_owned()]);

  // Paused, the job gives them back: what each held open parked on its branch, and each worktree left on the
  // branch.
  scratch.run(r#"UPDATE "jobs" SET "review_parked" = true WHERE "id" = 23"#, vec![]).await;
  release_ended(scratch.db()).await.unwrap();

  assert!(lent_to(&scratch, 23).await.is_empty());

  for worktree in [&web_support, &support] {
    assert_eq!(standing_branch(worktree).as_deref(), Some("work/230"), "{worktree}");
    assert_eq!(git(&["-C", worktree, "status", "--porcelain"]), "", "{worktree}");
    assert!(git(&["-C", worktree, "log", "-1", "--format=%s"]).starts_with("Park "), "{worktree}");
  }

  // Taken up again, it is lent the same worktrees, which still stand on its branch with its work.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parked" = false, "state" = 'running' WHERE "id" = 23"#,
      vec![],
    )
    .await;

  let lent = lend_job(&ground, 23).await.unwrap().expect("lent again");

  assert!(lent.iter().all(|lent| lent.fresh));
  assert_eq!(lent_to(&scratch, 23).await, vec!["ui-w2".to_owned(), "web-w2".to_owned()]);
  assert_eq!(
    std::fs::read_to_string(Path::new(&web_support).join("notes.md")).unwrap(),
    "the job's work\n"
  );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_is_lent_no_checkout_past_its_bound() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;

  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "web", &at(&home.path().join("web")), &[]).await;
  job(&scratch, 24, 240, "running", None).await;

  // Its own checkout and every loan but one already held.
  for loan in 0..WORKERS.job_checkouts_most - 1 {
    scratch
      .run(
        r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
           VALUES (240, 'job:24', $1, 'held', 0, 0)"#,
        vec![format!("held-{loan}").into()],
      )
      .await;
  }

  let borrower = Borrower::of_job(&ground, 24).await.unwrap().unwrap();
  let known = workers(scratch.db()).await.unwrap();
  let refused = match borrower.lend(&ground, &known, "web").await {
    Err(refused) => refused,
    Ok(Lending::Lent(lent)) => panic!("lent {} past the bound", lent.checkout.name),
    Ok(Lending::Busy(_, why)) => panic!("busy rather than refused: {why}"),
  };

  assert_eq!(refused.code.as_deref(), Some("too-many-checkouts"), "{}", refused.error);
}

// A job holding as many checkouts as its bound lets, its own among them, whose send is launched again under review
// is lent the very loans it holds: a loan it was refused earlier, let go at once, is neither asked for again nor
// counted against the bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_at_its_bound_launched_again_is_lent_the_loans_it_holds_and_none_it_never_kept() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;

  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  job(&scratch, 26, 260, "reviewing", None).await;

  let mut holds: Vec<String> = vec![];

  for loan in 0..WORKERS.job_checkouts_most - 1 {
    let name = format!("lent-{loan:02}");

    repository(scratch.db(), &name, &at(&home.path().join(&name)), &[]).await;
    supports(scratch.db(), &name, 1).await;
    holds.push(format!("{name}-w2"));
  }

  // The loan it was refused: taken and let go at once, with no give-back begun.
  repository(scratch.db(), "refused", &at(&home.path().join("refused")), &[]).await;
  supports(scratch.db(), "refused", 1).await;
  scratch
    .run(
      r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
         VALUES (260, 'job:26', 'refused-w2', 'released', 0, 0)"#,
      vec![],
    )
    .await;

  for checkout in &holds {
    scratch
      .run(
        r#"INSERT INTO "assignments" ("item_id", "holder_name", "worker_name", "state", "created_at", "changed_at")
           VALUES (260, 'job:26', $1, 'held', 0, 0)"#,
        vec![checkout.clone().into()],
      )
      .await;
  }

  let lent = lend_job(&ground, 26).await.expect("lent again within its bound").expect("lent");
  let mut names: Vec<String> = lent.iter().map(|lent| lent.checkout.name.clone()).collect();

  names.sort();

  assert!(lent.iter().all(|lent| !lent.fresh));
  assert_eq!(names, holds);
  assert_eq!(lent_to(&scratch, 26).await, holds);
}

// A base on this machine is never lent, so a person's edit open in it is never taken: the loan is a support
// checkout of its own, and the base stays on main with the edit as it stood.
#[tokio::test(flavor = "multi_thread")]
async fn a_base_is_never_lent_and_a_loan_is_a_support_checkout_of_its_own() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let web = home.path().join("web");

  made_repository(&web);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "web", &at(&web), &[]).await;
  job(&scratch, 25, 250, "running", None).await;
  std::fs::write(web.join("draft.md"), "a person's edit\n").unwrap();

  let borrower = Borrower::of_job(&ground, 25).await.unwrap().unwrap();
  let known = workers(scratch.db()).await.unwrap();
  let lent = match borrower.lend(&ground, &known, "web").await {
    Ok(Lending::Lent(lent)) => lent,
    Ok(Lending::Busy(_, why)) => panic!("busy: {why}"),
    Err(refused) => panic!("refused: {}", refused.error),
  };

  assert_eq!(lent.checkout.name, "web-w2");
  assert_eq!(standing_branch(&at(&web)).as_deref(), Some("main"));
  assert!(web.join("draft.md").exists());
}

// A process the test started, taken down where the test ends before it does.
struct Started(std::process::Child);

impl Drop for Started {
  fn drop(&mut self) {
    let _ = self.0.kill();
    let _ = self.0.wait();
  }
}

// A borrowing whose branch stands in a checkout another job holds waits for that checkout, saying so, and is lent
// it once it frees.
#[tokio::test(flavor = "multi_thread")]
async fn a_borrowing_that_waits_says_what_it_waits_for_and_is_lent_once_the_checkout_frees() {
  let scratch = Scratch::new().await;
  crate::support::rows::harness(scratch.db()).await;
  let home = tempfile::tempdir().unwrap();
  let data = home.path().join("data");
  let token = "secret";
  let other = home.path().join("other");

  std::fs::create_dir_all(&data).unwrap();
  made_repository(&other);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "other", &at(&other), &[]).await;

  // The server answers a waiting borrowing within a tenth of a second, so the verb says it still waits at once.
  crate::support::grounds::standalone(&data);
  let server = standing::stand_server_with(
    home.path(),
    &data,
    &scratch.address(),
    token,
    &[("BMO_BORROW_WAIT_MS", "100")],
  );

  // The jobs run from here on: one standing as the server starts, with no run behind it, is reaped.
  job(&scratch, 3, 41, "running", None).await;

  on_branch(&scratch, "other", &other, "work/41").await;

  holding(&scratch, 4, "other-w2").await;

  let mut borrowing = std::process::Command::new(binary::path("bmo-agency"));

  borrowing
    .env_clear()
    .env("PATH", std::env::var("PATH").unwrap_or_default())
    .env("HOME", home.path())
    .env("BMO_DATA_DIR", &data)
    .env("BMO_RUN_NAME", "job-3")
    .env("AGENCY_CONTROL_TOKEN", token)
    .env("AGENCY_CONTROL_PORT", server.port.to_string())
    .args(["job", "borrow", "other", "--wait"])
    .stdin(std::process::Stdio::null())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped());

  let mut started = Started(borrowing.spawn().unwrap());
  let out = started.0.stdout.take().unwrap();
  let (said, lines) = std::sync::mpsc::channel::<String>();

  std::thread::spawn(move || {
    use std::io::BufRead;

    for line in std::io::BufReader::new(out).lines().map_while(Result::ok) {
      if said.send(line).is_err() {
        break;
      }
    }
  });

  let first = lines.recv_timeout(Duration::from_secs(30)).expect("a line from the waiting borrowing");

  assert!(first.contains("waiting for a checkout of other"), "{first}");

  // The job holding the checkout ends, and the next ask is lent it, on the borrowing job's branch.
  scratch.run(r#"UPDATE "jobs" SET "state" = 'ended' WHERE "id" = 4"#, vec![]).await;

  let mut lent = None;

  while let Ok(line) = lines.recv_timeout(Duration::from_secs(30)) {
    if line.contains("is this job's until it ends") {
      lent = Some(line);
      break;
    }
  }

  let support = checkout_at(scratch.db(), "other-w2").await;

  assert!(lent.as_deref().is_some_and(|line| line.contains(&support)), "{lent:?}");

  let mut ended = None;

  for _ in 0..600 {
    ended = started.0.try_wait().unwrap();

    if ended.is_some() {
      break;
    }

    std::thread::sleep(Duration::from_millis(50));
  }

  assert_eq!(ended.and_then(|status| status.code()), Some(0));
  assert_eq!(standing_branch(&support).as_deref(), Some("work/41"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lent_library_and_its_lent_consumer_reach_one_another_until_they_are_given_back() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  let ground = seeded_with(scratch.db(), home.path(), &Default::default()).await;
  let (library, consumer) = (home.path().join("bmo/base/lib"), home.path().join("bmo/services/app"));

  made_repository(&home.path().join("helper"));
  made_repository(&library);
  made_repository(&consumer);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "lib", &at(&library), &[]).await;
  repository(scratch.db(), "app", &at(&consumer), &[]).await;
  job(&scratch, 26, 260, "running", Some("lib,app")).await;

  lend_job(&ground, 26).await.unwrap().expect("lent");
  wire_job(&ground, 26).await.unwrap();

  let (lent_library, lent_consumer) =
    (checkout_at(scratch.db(), "lib-w2").await, checkout_at(scratch.db(), "app-w2").await);
  let (lent_library, lent_consumer) = (Path::new(&lent_library), Path::new(&lent_consumer));
  let linked = |path: std::path::PathBuf| std::fs::read_link(path).ok();

  assert_eq!(linked(lent_consumer.join("../../base/lib")), Some(lent_library.to_path_buf()));
  assert_eq!(linked(lent_library.join("../../services/app")), Some(lent_consumer.to_path_buf()));

  // Paused, the job gives them back, and each tree reads the base checkouts again.
  scratch
    .run(
      r#"UPDATE "jobs" SET "review_parked" = true, "state" = 'reviewing' WHERE "id" = 26"#,
      vec![],
    )
    .await;
  release_ended(scratch.db()).await.unwrap();

  assert_eq!(linked(lent_consumer.join("../../base")), Some(home.path().join("bmo/base")));
  assert_eq!(linked(lent_library.join("../../services")), Some(home.path().join("bmo/services")));
  assert_eq!(git(&["-C", &at(&library), "status", "--porcelain"]), "");
}

// A loan to a job already running adds no job, so a machine at its count of jobs still makes the checkout the loan
// needs: the count holds back launches, not the work of the jobs it already let in.
#[tokio::test(flavor = "multi_thread")]
async fn a_machine_at_its_count_of_jobs_still_makes_a_checkout_for_a_loan() {
  let scratch = Scratch::new().await;
  let home = tempfile::tempdir().unwrap();
  crate::support::grounds::standalone(&home.path().join("data"));
  let (_peers, vars) = crate::support::peers::stand().await;
  let ground = seeded_with(scratch.db(), home.path(), &vars).await;
  let ui = home.path().join("ui");

  made_repository(&home.path().join("helper"));
  made_repository(&ui);
  repository(scratch.db(), "helper", &at(&home.path().join("helper")), &[]).await;
  repository(scratch.db(), "ui", &at(&ui), &[]).await;
  job(&scratch, 23, 230, "starting", Some("ui")).await;
  // The machine already carries one job at work, and the owner's count is one.
  scratch
    .run(
      r#"INSERT INTO "agent_executions" ("id", "body") VALUES ('e1', $1)"#,
      vec![json!({ "id": "e1", "agent": "helper", "endedAt": null }).to_string().into()],
    )
    .await;
  scratch
    .run(
      r#"INSERT INTO "settings" ("key", "value") VALUES ('machine_limit:launch_jobs', '1')"#,
      vec![],
    )
    .await;

  let sessions = StandIn::answering(&[("Done.", "s-1")]);

  launched(&ground, Some(sessions.clone()), 23, None)
    .await
    .unwrap()
    .expect("the send's end");

  assert_eq!(lent_to(&scratch, 23).await, vec!["ui-w2".to_owned()], "the loan made its checkout");
}
