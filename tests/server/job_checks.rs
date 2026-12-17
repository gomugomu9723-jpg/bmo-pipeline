//! The checks a job runs, kept so a send holding its seat over a check failing again and again with nothing of its
//! checkouts changed is noticed (docs/agent-control.md, 「A check run again over a checkout that did not change」):
//! which command is the same check, when a run of it counts, the policy's runs and minutes that mark the job, what
//! clears the mark, how the checkouts a job holds are read, and the standing notice and the marks the reads answer.

use agency_jobs::job_checks::{
  Checkouts, Ledger, Looping, Marks, is_check, key_of_command, read_held, tell, withdraw,
};
use agency_jobs::job_stall;
use agency_server::door::tool_clock::{Counts, FinishedRun};
use serde_json::json;

use crate::support::git::{at, git};
use crate::support::peers::{item, stand};
use crate::support::scratch::Scratch;
use crate::support::wording::assert_no_instruction;

const MINUTE: i64 = 60_000;
const BEGAN: i64 = 1_795_000_000_000;
const BROWSER: &str = "bmo-testbed bun test tests/browser/todo.test.ts";

fn run(command: &str, minute: i64, failed: u64) -> FinishedRun {
  FinishedRun {
    command: command.to_owned(),
    started_at: BEGAN + minute * MINUTE - 30_000,
    at: BEGAN + minute * MINUTE,
    rested: false,
    errored: Some(failed > 0),
    counts: Some(Counts { passed: 7, failed }),
  }
}

fn checkouts(print: &str, changed: i64) -> Checkouts {
  Checkouts {
    print: print.to_owned(),
    changed_at: BEGAN + changed * MINUTE,
    stood: vec![],
  }
}

#[test]
fn the_same_check_is_the_command_line_before_its_first_pipe() {
  let plain = key_of_command("bmo-testbed bun test tests/browser/todo.test.ts");

  assert_eq!(
    key_of_command("bmo-testbed bun test   tests/browser/todo.test.ts 2>&1 | tail -30"),
    plain
  );
  assert_eq!(
    key_of_command("bmo-testbed bun test tests/browser/todo.test.ts | rg 'fail' | head"),
    plain
  );
  assert_ne!(key_of_command("bmo-testbed bun test tests/browser/other.test.ts | tail -30"), plain);
  assert_eq!(
    key_of_command("cd /tmp/x && cargo test -p a | tail"),
    key_of_command("cd /tmp/x && cargo test -p a | head"),
    "a step before the run is part of the check"
  );
}

#[test]
fn a_command_is_a_check_by_its_runners_counts_or_by_a_word_of_the_policy() {
  let mut named = run("bmo check", 0, 1);

  named.counts = None;
  assert!(is_check(&named), "a command the policy names");

  let mut printing = run("./run-it.sh", 0, 1);

  assert!(is_check(&printing), "a command whose runner counted cases");

  printing.counts = None;
  assert!(!is_check(&printing), "an unnamed command that counted nothing is no check");

  let mut unread = run("bmo check", 0, 0);

  unread.counts = None;
  unread.errored = None;
  assert!(!is_check(&unread), "a run that says nothing of how it went ends no check");

  let mut tail = run("cat tests/cargo-test-notes.txt", 0, 1);

  tail.counts = None;
  assert!(!is_check(&tail), "a word inside a path is not a word of the line");
}

#[test]
fn a_check_failing_again_over_checkouts_nobody_changed_marks_the_job_once() {
  let mut ledger = Ledger::default();
  let still = checkouts("one", 0);

  // Five runs over four minutes cross the count and not the span.
  for minute in 0..5 {
    let done = ledger.record(&run(BROWSER, minute, 2), &still);

    assert_eq!((done.marked, done.put_away), (None, false), "run at minute {minute}");
  }

  // Past the span the sixth run marks it, with the facts of the streak.
  let done = ledger.record(&run(&format!("{BROWSER} 2>&1 | tail -5"), 11, 2), &still);
  let looping = done.marked.expect("six runs over eleven minutes mark the job");

  assert_eq!(looping.command, key_of_command(BROWSER));
  assert_eq!((looping.runs, looping.failed), (6, Some(2)));
  assert_eq!(looping.since, BEGAN - 30_000, "from the start of the first failed run");
  assert_eq!(looping.changed_at, BEGAN, "the moment a checkout last changed");

  // A job is marked once; a further failure adds nothing to say.
  let again = ledger.record(&run(BROWSER, 17, 2), &still);

  assert_eq!((again.marked, again.put_away), (None, false));
}

#[test]
fn a_changed_checkout_a_pass_or_a_run_of_another_check_leaves_no_mark_standing_wrongly() {
  let still = checkouts("one", 0);

  let marked = |ledger: &mut Ledger| {
    for minute in [0, 3, 6, 9, 12] {
      ledger.record(&run(BROWSER, minute, 3), &still);
    }
  };

  // A checkout that changed begins every count again, and puts the mark away.
  let mut ledger = Ledger::default();

  marked(&mut ledger);

  let done = ledger.record(&run(BROWSER, 15, 3), &checkouts("two", 14));

  assert_eq!((done.marked, done.put_away), (None, true), "the change cleared the mark and its count");

  for minute in [16, 17, 18, 19] {
    assert!(ledger.record(&run(BROWSER, minute, 3), &checkouts("two", 14)).marked.is_none());
  }

  // The marked check passing puts the mark away.
  let mut ledger = Ledger::default();

  marked(&mut ledger);

  let done = ledger.record(&run(BROWSER, 15, 0), &still);

  assert_eq!((done.marked, done.put_away), (None, true));

  // Another check passing leaves it standing, and another check failing is a streak of its own.
  let mut ledger = Ledger::default();

  marked(&mut ledger);

  assert!(!ledger.record(&run("bmo check", 15, 0), &still).put_away);
  assert!(
    ledger.record(&run("bmo check", 16, 3), &still).marked.is_none(),
    "one run of another check"
  );
}

#[tokio::test]
async fn the_checkouts_a_job_holds_are_read_by_their_head_and_their_files() {
  let dir = tempfile::tempdir().unwrap();
  let repo = dir.path().join("work");

  std::fs::create_dir_all(&repo).unwrap();
  git(&["-C", &at(&repo), "init", "-q", "-b", "main"]);
  std::fs::write(repo.join("a.txt"), "one\n").unwrap();
  git(&["-C", &at(&repo), "add", "."]);
  git(&["-C", &at(&repo), "commit", "-q", "-m", "first"]);

  let held = || vec![("work".to_owned(), repo.clone())];
  let clean = read_held(held()).await.expect("a repository git answers about");

  assert_eq!(clean.stood.len(), 1);
  assert_eq!((clean.stood[0].name.as_str(), clean.stood[0].dirty), ("work", false));
  assert_eq!(clean.stood[0].head, git(&["-C", &at(&repo), "rev-parse", "HEAD"]));

  let same = read_held(held()).await.unwrap();

  assert_eq!(same.print, clean.print, "nothing changed, the same print");

  // A file edited and another that stands untracked are each a change, and an edit again is one more.
  std::fs::write(repo.join("a.txt"), "two\n").unwrap();

  let edited = read_held(held()).await.unwrap();

  assert!(edited.stood[0].dirty);
  assert_ne!(edited.print, clean.print);

  std::fs::write(repo.join("a.txt"), "three more\n").unwrap();

  assert_ne!(
    read_held(held()).await.unwrap().print,
    edited.print,
    "an edit of a file already changed"
  );

  std::fs::write(repo.join("new.txt"), "x\n").unwrap();

  let untracked = read_held(held()).await.unwrap();

  assert!(untracked.changed_at >= edited.changed_at);

  // A commit moves the head, and a path git cannot be asked about leaves the whole reading unread.
  git(&["-C", &at(&repo), "add", "."]);
  git(&["-C", &at(&repo), "commit", "-q", "-m", "second"]);

  let committed = read_held(held()).await.unwrap();

  assert!(!committed.stood[0].dirty);
  assert_ne!(committed.print, untracked.print);
  assert!(read_held(vec![("gone".to_owned(), dir.path().join("none"))]).await.is_none());
  assert!(read_held(vec![]).await.is_none(), "a job holding no checkout has nothing to read");
}

#[tokio::test]
async fn a_marked_job_is_told_as_a_standing_notice_and_answered_with_its_moment_until_it_is_let_go() {
  let scratch = Scratch::new().await;
  let (peers, vars) = stand().await;
  let member = json!({ "id": 914, "itemId": 61, "workerName": "w2", "roomId": null, "state": "running" });
  let looping = Looping {
    command: key_of_command(BROWSER),
    runs: 24,
    failed: Some(2),
    since: BEGAN,
    changed_at: BEGAN - 5 * MINUTE,
  };
  let held = Checkouts {
    print: "p".to_owned(),
    changed_at: looping.changed_at,
    stood: vec![agency_jobs::job_checks::Stood {
      name: "bmo-web-w10".to_owned(),
      head: "0123456789abcdef0123".to_owned(),
      dirty: true,
    }],
  };

  peers.lock().unwrap().items.insert(61, item(61, "leased", json!({ "scope": "-610" })));
  tell(scratch.db(), &vars, &member, &looping, &held).await;

  let told = peers.lock().unwrap().instructed();

  assert_eq!(told.len(), 1, "{told:?}");
  assert_eq!(
    (&told[0]["kind"], &told[0]["events"], &told[0]["room"], &told[0]["sort"]),
    (&json!("job-looping:61"), &json!(["job-looping:#61"]), &json!(-610), &json!("job"))
  );

  let order = told[0]["said"]["order"].as_str().unwrap();

  for said in [
    "job 914",
    "Job#61",
    "w2",
    BROWSER,
    "24 times",
    "2 failed cases",
    "bmo-web-w10: head 0123456789ab, working tree changed",
    "no checkout changed since",
  ] {
    assert!(order.contains(said), "{said:?} in {order}");
  }

  assert_no_instruction(order);

  // The mark stands in the store the reads ask, with its moment, beside the send's stall.
  job_stall::tell(
    scratch.db(),
    &vars,
    &member,
    &agency_server::door::stall::Stalled {
      since: BEGAN + MINUTE,
      at: BEGAN + 20 * MINUTE,
      waits: vec![],
    },
  )
  .await;

  let marks = Marks::read(scratch.db()).await;
  let (stalled, carried) = marks.carried(61);

  assert_eq!(stalled, json!({ "since": BEGAN + MINUTE }));
  assert_eq!(
    carried,
    json!({
      "command": key_of_command(BROWSER),
      "runs": 24,
      "failed": 2,
      "since": BEGAN,
      "changedAt": BEGAN - 5 * MINUTE,
    })
  );
  assert_eq!(marks.carried(62), (json!(null), json!(null)), "another item holds no mark");

  withdraw(scratch.db(), &vars, 61).await;
  assert!(
    Marks::read(scratch.db()).await.looping.is_empty(),
    "let go once the check changes, passes or the job ends"
  );
}
