//! The rows a test lays down on the two axes' store: a supervisor, which every conversational agent is, and
//! a repository, the place a job's checkout is read off. Each is written with the columns its table requires
//! and whatever else the test names beside them.

use sea_orm::{DatabaseConnection, Value};

/// A row of a table, written with the columns named, in their order.
async fn insert(db: &DatabaseConnection, table: &str, columns: Vec<(&str, Value)>) {
  let names: Vec<String> = columns.iter().map(|(name, _)| format!("\"{name}\"")).collect();
  let places: Vec<String> = (1..=columns.len()).map(|at| format!("${at}")).collect();

  store::run(
    db,
    &format!(r#"INSERT INTO "{table}" ({}) VALUES ({})"#, names.join(", "), places.join(", ")),
    columns.into_iter().map(|(_, value)| value).collect(),
  )
  .await
  .unwrap_or_else(|why| panic!("the {table} row could not be written: {}", why.detail));
}

/// The account a supervisor the test names no owner for is filed under.
pub const OWNER: i64 = 1;

/// A supervisor: one session across every room, the window's sends and a road on Claude Code unless the test
/// names otherwise. A supervisor always names a road, so none is laid down without one, and is always someone's,
/// so one the test names no owner for is `OWNER`'s.
pub async fn supervisor(db: &DatabaseConnection, name: &str, with: &[(&str, Value)]) {
  let mut columns: Vec<(&str, Value)> = vec![("name", name.into())];

  for (column, default) in [
    ("session_scope", "agent"),
    ("prompt_shape", "window"),
    ("provider", "claude-code"),
    ("model", "claude-opus-5"),
  ] {
    if !with.iter().any(|(named, _)| *named == column) {
      columns.push((column, default.into()));
    }
  }

  if !with.iter().any(|(named, _)| *named == "owner_account") {
    columns.push(("owner_account", OWNER.into()));
  }

  columns.extend(with.iter().cloned());
  columns.extend([("created_at", 0i64.into()), ("updated_at", 0i64.into())]);
  insert(db, "supervisors", columns).await;
}

/// The holders a test's launches name, each a supervisor filed under `OWNER` as every holder is someone's and serving
/// the platform, so its work keeps this machine as the deployment's own supervisor's does (docs/supervisors.md,
/// 「Serving the platform」), and the store's own seats of no owner filed under `OWNER` too, so those launches take
/// them as seats of their account; laid once however often it is asked, beside a supervisor a test laid itself.
pub async fn holders(db: &DatabaseConnection, names: &[&str]) {
  for name in names {
    store::run(
      db,
      r#"INSERT INTO "supervisors" ("name", "session_scope", "prompt_shape", "provider", "model", "owner_account",
           "serves_platform", "created_at", "updated_at")
         VALUES ($1, 'agent', 'window', 'claude-code', 'claude-opus-5', $2, 1, 0, 0)
         ON CONFLICT ("name") DO NOTHING"#,
      vec![(*name).into(), OWNER.into()],
    )
    .await
    .unwrap();
  }

  store::run(
    db,
    r#"UPDATE "role_agents" SET "owner_account" = $1
       WHERE "owner_account" IS NULL AND "owner_unit" IS NULL AND "declared" = 0"#,
    vec![OWNER.into()],
  )
  .await
  .unwrap();
}

/// The holder the tests' launches name most, `harness` (`holders`).
pub async fn harness(db: &DatabaseConnection) {
  holders(db, &["harness"]).await;
}

/// A key of an account's own on a gateway road, its first: the personal supply a run of that account's on the road
/// goes out on (`docs/supply.md`, 「The sources」).
pub async fn own_key(db: &DatabaseConnection, account: i64, road: &str) {
  insert(
    db,
    "personal_supply",
    vec![
      ("owner_account", account.into()),
      ("road", road.into()),
      ("secret", "key".into()),
      ("place", 1i64.into()),
      ("added_at", 0i64.into()),
    ],
  )
  .await;
}

/// A repository whose base checkout stands at a path. A repository is always someone's, so one the test names no
/// owner for is `OWNER`'s.
pub async fn repository(db: &DatabaseConnection, name: &str, path: &str, with: &[(&str, Value)]) {
  let mut columns: Vec<(&str, Value)> = vec![("name", name.into()), ("path", path.into())];

  if !with.iter().any(|(named, _)| *named == "owner_account" || *named == "owner_unit") {
    columns.push(("owner_account", OWNER.into()));
  }

  columns.extend(with.iter().cloned());
  columns.extend([("created_at", 0i64.into()), ("updated_at", 0i64.into())]);
  insert(db, "repositories", columns).await;
}

/// Every seat freed to take work of its own. The store's default is rest, which is a person's switch on a seat
/// rather than a fact about one (`docs/role-agents.md`, 「A seat at rest」), so a test that lays seats down and
/// means them to ask for items says so here; a test that wants a seat resting sets it itself.
pub async fn taking_work(db: &DatabaseConnection) {
  store::run(db, r#"UPDATE "role_agents" SET "rest" = 0"#, vec![]).await.unwrap();
}

/// A role's agents laid down afresh, one a road named, named in the order named: its seats, each on one provider and
/// model (docs/role-agents.md), `OWNER`'s as a person's seats are. A role given none carries no run.
pub async fn seats(db: &DatabaseConnection, role: &str, roads: &[(&str, &str)]) {
  seats_of(db, role, roads, Some(OWNER)).await;
}

/// A role's agents laid down afresh as `seats` lays them, of no owner: the seats a run of no account, the
/// deployment's own, is let in on alone (docs/role-agents.md, 「What an agent is」).
pub async fn seats_of_no_owner(db: &DatabaseConnection, role: &str, roads: &[(&str, &str)]) {
  seats_of(db, role, roads, None).await;
}

async fn seats_of(db: &DatabaseConnection, role: &str, roads: &[(&str, &str)], owner: Option<i64>) {
  store::run(db, r#"DELETE FROM "role_agents" WHERE "role" = $1"#, vec![role.into()])
    .await
    .unwrap();

  for (place, (provider, model)) in roads.iter().enumerate() {
    store::run(
      db,
      r#"INSERT INTO "role_agents" ("name", "role", "provider", "model", "owner_account") VALUES ($1, $2, $3, $4, $5)"#,
      vec![
        format!("{role}-{:02}", place + 1).into(),
        role.into(),
        (*provider).into(),
        (*model).into(),
        owner.into(),
      ],
    )
    .await
    .unwrap();
  }

  settled(db).await;
  taking_work(db).await;
}

/// Every role's agents laid down afresh from what its row names, as the store gives a role its agents: as many
/// as its row's cap, each on its row's forced provider or its order's first entry. For a test that writes a
/// role's row itself.
pub async fn reseated(db: &DatabaseConnection) {
  store::run(db, r#"DELETE FROM "role_agents""#, vec![]).await.unwrap();
  store::run(db, store::seed::AGENTS_OF_ROLES, vec![]).await.unwrap();
  settled(db).await;
  taking_work(db).await;
}

/// Every agent given what its role's row holds of the sessions setting and the compaction threshold, as the
/// store gives a seeded role's agents theirs: for a test that lays agents down itself.
pub async fn settled(db: &DatabaseConnection) {
  store::run(db, store::seed::AGENT_SETTINGS, vec![]).await.unwrap();
}

/// The plan's stage roles laid down where a test's store holds none: the scout, the coder and the verifier, each a
/// row of its own (docs/job-review.md, 「Stages」).
pub async fn stage_roles(db: &DatabaseConnection) {
  for (name, label, position) in
    [("scout", "Scout", 0i64), ("coder", "Coder", 1), ("verifier", "Verifier", 2)]
  {
    store::run(
      db,
      r#"INSERT INTO "roles" ("name", "label", "max_concurrent", "prompt", "position", "created_at", "updated_at")
         VALUES ($1, $2, 1, '', $3, 0, 0) ON CONFLICT ("name") DO NOTHING"#,
      vec![name.into(), label.into(), position.into()],
    )
    .await
    .unwrap();
  }
}

/// A role's agents laid down afresh, one on each road its row's order names, in that order: a role whose runs
/// may go out on several roads, each a seat of its own.
pub async fn seated_on_order(db: &DatabaseConnection, role: &str) {
  store::run(db, r#"DELETE FROM "role_agents" WHERE "role" = $1"#, vec![role.into()])
    .await
    .unwrap();
  store::run(
    db,
    r#"INSERT INTO "role_agents"
         ("name", "role", "provider", "model", "effort", "thinking", "answer_tokens", "owner_account")
       SELECT r."name" || '-' || lpad(listed.place::text, 2, '0'), r."name", listed.entry ->> 'provider',
              listed.entry ->> 'model', listed.entry ->> 'effort', listed.entry ->> 'thinking',
              (listed.entry ->> 'answerTokens')::bigint, $2
       FROM "roles" r
       CROSS JOIN LATERAL jsonb_array_elements(r."provider_order"::jsonb) WITH ORDINALITY AS listed(entry, place)
       WHERE r."name" = $1"#,
    vec![role.into(), OWNER.into()],
  )
  .await
  .unwrap();
  settled(db).await;
  taking_work(db).await;
}

/// A repository's support checkouts recorded at the first `count` slots from 2, as its launches would have made
/// them (docs/worker-slots.md, 「A checkout for every launch」).
pub async fn supports(db: &DatabaseConnection, repository: &str, count: i64) {
  for slot in 2..2 + count {
    insert(
      db,
      "support_checkouts",
      vec![("repository", repository.into()), ("slot", slot.into()), ("made_at", 0i64.into())],
    )
    .await;
  }
}

/// Where a checkout stands by its name, as its record reads now: a support checkout made under the data root's
/// workbench, or beside its base where its record names no folder (docs/worker-slots.md, 「Names and places」).
pub async fn checkout_at(db: &DatabaseConnection, name: &str) -> String {
  match agency_server::worker_session::records::checkout_path(db, name).await {
    Ok(Some(path)) => path,
    Ok(None) => panic!("{name} has no record"),
    Err(_) => panic!("{name}'s record cannot be read"),
  }
}
