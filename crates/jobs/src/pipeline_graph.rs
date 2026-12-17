//! The graph a job runs in (docs/job-review.md, 「Stages」): the pipelines standing under their names, the line a
//! graph's nodes stand in, where each node stands, and what comes after one that ended. A job's stage number is a
//! place on that line, counted from 1.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};

use agency_server::places::Ground;
use policy::fill_marks;
use policy::job_review::{Condition, Edge, JOB_REVIEW, Node, NodeKind, Pipeline};
use serde::{Deserialize, Serialize};

type Held = BTreeMap<(String, i64), Arc<Pipeline>>;

// The latest version of each pipeline by name, as it is run.
static INSTALLED: RwLock<BTreeMap<String, Arc<Pipeline>>> = RwLock::new(BTreeMap::new());

// Every version stood, as it is run, by name and version.
static VERSIONS: RwLock<Held> = RwLock::new(BTreeMap::new());

// Every version stood, as its definition was written, by name and version.
static FULL: RwLock<Held> = RwLock::new(BTreeMap::new());

static DEFAULT: LazyLock<Arc<Pipeline>> = LazyLock::new(|| Arc::new(runnable(&JOB_REVIEW.pipeline)));

static DEFAULT_FULL: LazyLock<Arc<Pipeline>> = LazyLock::new(|| Arc::new(JOB_REVIEW.pipeline.clone()));

/// The policy's own pipeline as it is run, its reviews that stand aside taken out.
pub fn default() -> Arc<Pipeline> {
  DEFAULT.clone()
}

/// `pipeline` as it is run: each review that stands aside is taken out, and the edges that led into it lead on to
/// where its `pass` edge led, on the same condition. A review with no `pass` edge ends the line behind it, so the
/// edge into it goes too; its `fail` edge goes with it, since it was taken only where the review put the work to
/// the orderer.
pub fn runnable(pipeline: &Pipeline) -> Pipeline {
  let mut view = pipeline.clone();
  let stands_aside = |node: &Node| node.kind == NodeKind::Review && node.aside;

  for aside in pipeline.node.iter().filter(|node| stands_aside(node)) {
    let on: Vec<String> = view
      .edge
      .iter()
      .filter(|edge| edge.from == aside.key && edge.when == Condition::Pass)
      .map(|edge| edge.to.clone())
      .collect();
    let mut edges = Vec::with_capacity(view.edge.len());

    for edge in view.edge {
      if edge.to == aside.key && forward(&edge) {
        edges.extend(on.iter().map(|to| Edge {
          from: edge.from.clone(),
          to: to.clone(),
          when: edge.when,
          max: edge.max,
        }));
      } else if edge.from != aside.key && edge.to != aside.key {
        edges.push(edge);
      }
    }

    view.edge = edges;
  }

  view.node.retain(|node| !stands_aside(node));
  view
}

/// The line a job runs for `pipeline`, its reviews that stand aside taken out, where both the definition as written
/// and that line can be run; else why not.
pub fn verify(pipeline: &Pipeline) -> Result<Pipeline, String> {
  check(pipeline)?;

  let view = runnable(pipeline);

  check(&view)?;
  Ok(view)
}

/// Stands `pipeline` under its name and version, where it can be run: its definition as written is checked, and so
/// is the line a job runs, which has its reviews that stand aside taken out.
pub fn install(pipeline: Pipeline) -> Result<(), String> {
  let view = Arc::new(verify(&pipeline)?);

  let key = (pipeline.name.clone(), pipeline.version);

  {
    let mut latest = INSTALLED.write().unwrap_or_else(PoisonError::into_inner);

    if latest.get(&key.0).is_none_or(|held| held.version <= key.1) {
      latest.insert(key.0.clone(), view.clone());
    }
  }

  VERSIONS.write().unwrap_or_else(PoisonError::into_inner).insert(key.clone(), view);
  FULL.write().unwrap_or_else(PoisonError::into_inner).insert(key, Arc::new(pipeline));

  Ok(())
}

/// Stands `pipeline` under its name and registers the agents its nodes declare, which are changed where the
/// pipeline stood before and removed where no node declares them now.
pub async fn stand(ground: &Ground, pipeline: Pipeline) -> Result<(), String> {
  install(pipeline.clone())?;
  crate::node_agents::declare(ground, &pipeline).await
}

/// Takes the pipeline named `name` off as the one its name stands for, with the agents its nodes declared and the
/// seats given of them. Its versions stay, so a job that began on one runs on it to its end.
pub async fn remove(ground: &Ground, name: &str) -> Result<(), String> {
  retire(name);
  crate::node_agents::withdraw(ground, name).await
}

/// Takes the pipeline named `name` off as the one its name stands for, keeping its versions.
pub fn retire(name: &str) {
  INSTALLED.write().unwrap_or_else(PoisonError::into_inner).remove(name);
}

/// The latest pipeline installed under `name`, else the policy's own.
pub fn named(name: &str) -> Arc<Pipeline> {
  let installed = INSTALLED.read().unwrap_or_else(PoisonError::into_inner);

  installed.get(name).unwrap_or(&DEFAULT).clone()
}

/// The pipeline a job runs: the version its nodes name, else the latest installed under that name, else the
/// policy's own.
pub fn of(kept: Option<&Progress>) -> Arc<Pipeline> {
  let Some(kept) = kept else {
    return default();
  };
  let held = VERSIONS
    .read()
    .unwrap_or_else(PoisonError::into_inner)
    .get(&(kept.pipeline.clone(), kept.version))
    .cloned();

  held.unwrap_or_else(|| named(&kept.pipeline))
}

/// How many times the work of the node `key` is sent back before it is put to the owner: the most of the `fail`
/// edge of the review that stands aside behind it in `pipeline`'s definition as written, else the policy's own
/// count.
pub fn send_back_most(pipeline: &Pipeline, key: &str) -> i64 {
  let written = FULL
    .read()
    .unwrap_or_else(PoisonError::into_inner)
    .get(&(pipeline.name.clone(), pipeline.version))
    .cloned()
    .or_else(|| {
      (pipeline.name == JOB_REVIEW.pipeline.name && pipeline.version == JOB_REVIEW.pipeline.version)
        .then(|| DEFAULT_FULL.clone())
    });

  written
    .and_then(|full| {
      full
        .node
        .iter()
        .filter(|node| node.kind == NodeKind::Review && node.aside)
        .filter(|node| before(&full, &node.key).is_some_and(|before| before.key == key))
        .find_map(|node| {
          full.edge.iter().find(|edge| edge.from == node.key && edge.when == Condition::Fail)?.max
        })
    })
    .unwrap_or(JOB_REVIEW.escalate_after)
}

/// One place on the line: the node standing there, and which of that node's runs it is, counted from 1.
#[derive(Clone, Copy)]
pub struct Slot<'a> {
  pub node: &'a Node,
  pub part: usize,
}

/// The places of a plan of `count` stages. Repeated nodes that follow one another alternate: each round of them
/// runs every one of the group once, in the order they stand, and a plan has as many rounds as the places the other
/// nodes leave allow, one at least. A plan shorter than the line ends where its count does.
pub fn layout(pipeline: &Pipeline, count: usize) -> Vec<Slot<'_>> {
  let groups = groups(line(pipeline));
  let repeating: usize = groups.iter().filter(|group| repeated(group)).map(Vec::len).sum();
  let outside = groups.iter().map(Vec::len).sum::<usize>() - repeating;
  let rounds = (count.saturating_sub(outside) / repeating.max(1)).max(1);
  let mut slots = Vec::new();

  for group in &groups {
    for part in 1..=if repeated(group) { rounds } else { 1 } {
      slots.extend(group.iter().map(|&node| Slot { node, part }));
    }
  }

  slots.truncate(count);
  slots
}

/// The node at stage `stage` of a plan of `count` stages; none for a number no stage stands at. A job that keeps
/// no plan has its first stage all the same.
pub fn node_at(pipeline: &Pipeline, stage: i64, count: usize) -> Option<&Node> {
  slot_at(pipeline, stage, count).map(|slot| slot.node)
}

/// The place at stage `stage` of a plan of `count` stages: its node and which of that node's runs it is.
pub fn slot_at(pipeline: &Pipeline, stage: i64, count: usize) -> Option<Slot<'_>> {
  let at = usize::try_from(stage).ok()?.checked_sub(1)?;

  layout(pipeline, count.max(1)).get(at).copied()
}

/// The node whose seat stage `stage` of a plan of `count` stages runs its sends on; none where no node does.
pub fn seat_node_at(pipeline: &Pipeline, stage: i64, count: usize) -> Option<&Node> {
  seat_node(pipeline, &node_at(pipeline, stage, count)?.key)
}

/// The words of each stage of a job whose investigation named `parts`: one for each node, and for nodes repeated by
/// parts one round of them for each part where there are two or more. A work node of a round says its part; any
/// other node says what it holds.
pub fn steps(pipeline: &Pipeline, parts: &[String]) -> Vec<String> {
  let count = parts.len().to_string();
  let part_step = |at: usize, part: &String| {
    let index = (at + 1).to_string();
    let fills = [("index", index.as_str()), ("count", count.as_str()), ("part", part.as_str())];

    fill_marks(&JOB_REVIEW.part_work, &fills)
  };
  let mut steps = Vec::new();

  for group in groups(line(pipeline)) {
    if repeated(&group) && parts.len() > 1 {
      for (at, part) in parts.iter().enumerate() {
        steps.extend(group.iter().map(|node| match node.kind {
          NodeKind::Work => part_step(at, part),
          _ => words(node),
        }));
      }
    } else {
      steps.extend(group.iter().map(|node| words(node)));
    }
  }

  steps
}

// What a node's stage says: its instruction, or for a tool node with none the tool it calls.
fn words(node: &Node) -> String {
  match &node.tool {
    Some(tool) if node.instruction.trim().is_empty() => format!("{}/{}", tool.namespace, tool.name),
    _ => node.instruction.clone(),
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
  #[default]
  Waiting,
  Running,
  Done,
  Failed,
}

/// Where one node stands: its state, which of its runs that is of, none while it waits, how many times its `fail`
/// edge was taken, and, for a node of a branch, what its own run holds: its session, its run's name, its seat's
/// request and its run in the ledger.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NodeProgress {
  pub state: State,
  pub part: usize,
  pub loops: i64,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub session: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub run: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub seat: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub ledger: Option<i64>,
}

/// Where each node of a job's pipeline stands, as the job's row keeps it in `review_nodes`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
  pub pipeline: String,
  pub version: i64,
  pub nodes: BTreeMap<String, NodeProgress>,
}

impl Progress {
  /// The nodes of a job that keeps `stage` of a plan of `count` stages, no stage being a plan run through. None
  /// for a job that keeps no plan, or a number no stage of its plan stands at.
  pub fn from_stage(pipeline: &Pipeline, stage: Option<i64>, count: usize) -> Option<Self> {
    if count == 0 {
      return None;
    }

    let slots = layout(pipeline, count);
    let under_way = match stage {
      Some(stage) => {
        let at = usize::try_from(stage).ok()?.checked_sub(1)?;

        Some((at, *slots.get(at)?))
      }
      None => None,
    };
    let nodes = pipeline
      .node
      .iter()
      .map(|node| {
        let runs = |slots: &[Slot]| slots.iter().filter(|slot| slot.node.key == node.key).count();
        let (state, part) = match under_way {
          None => (State::Done, runs(&slots).max(1)),
          Some((_, slot)) if slot.node.key == node.key => (State::Running, slot.part),
          Some((at, _)) if runs(&slots[..at]) > 0 => (State::Done, runs(&slots[..at])),
          Some(_) => (State::Waiting, 0),
        };

        (
          node.key.clone(),
          NodeProgress {
            state,
            part,
            ..NodeProgress::default()
          },
        )
      })
      .collect();

    Some(Self {
      pipeline: pipeline.name.clone(),
      version: pipeline.version,
      nodes,
    })
  }

  /// The nodes of a job whose row keeps `kept` beside `stage`: the kept ones where their running node stands at that
  /// stage, else those read from the stage, for a row that keeps no nodes or nodes of another stage.
  pub fn of_row(pipeline: &Pipeline, kept: Option<Self>, stage: Option<i64>, count: usize) -> Option<Self> {
    match kept {
      Some(kept) if kept.stage(pipeline, count) == stage => Some(kept),
      _ => Self::from_stage(pipeline, stage, count),
    }
  }

  /// Takes each node's count of loops from `kept`, the nodes of a job this one took up again.
  pub fn keep_loops(&mut self, kept: &Progress) {
    for (key, at) in &mut self.nodes {
      at.loops = kept.nodes.get(key).map_or(at.loops, |kept| kept.loops);
    }
  }

  /// The stage number of the running node in a plan of `count` stages, the join's while its branches run; none
  /// where no node runs.
  pub fn stage(&self, pipeline: &Pipeline, count: usize) -> Option<i64> {
    self.running(&layout(pipeline, count)).map(number)
  }

  fn running(&self, slots: &[Slot]) -> Option<usize> {
    let runs = |slot: &Slot| {
      self
        .nodes
        .get(&slot.node.key)
        .is_some_and(|at| at.state == State::Running && at.part == slot.part)
    };

    slots
      .iter()
      .position(|slot| slot.node.kind == NodeKind::Join && runs(slot))
      .or_else(|| slots.iter().position(runs))
  }

  // A node put under way starts a run of its own, which holds nothing of the one before.
  fn put(&mut self, slot: Slot, state: State) -> &mut NodeProgress {
    let at = self.nodes.entry(slot.node.key.clone()).or_default();

    if state == State::Running {
      *at = NodeProgress {
        loops: at.loops,
        ..NodeProgress::default()
      };
    }

    at.state = state;
    at.part = slot.part;
    at
  }

  /// Sets `key` back to waiting. What its run holds is left on it, for whoever stops that run.
  pub fn wait(&mut self, key: &str) {
    if let Some(at) = self.nodes.get_mut(key) {
      at.state = State::Waiting;
      at.part = 0;
    }
  }
}

/// How the running node ended: its step done, or its verdict on the work before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
  Done,
  Pass,
  Fail,
}

/// Where a job goes once a node ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
  /// Stage `stage` goes out.
  Run { stage: i64 },
  /// The work goes back along a `fail` edge to stage `stage`.
  Loop { stage: i64 },
  /// The work cannot go back once more: the ended node's `fail` edge was taken its most, or it has none.
  Bounded,
  /// No stage stands behind the one that ended.
  End,
  /// Several edges lead on at once: these nodes run side by side, and the job stands at the join they meet at.
  Fork { nodes: Vec<String> },
  /// The join still waits for a branch.
  Waits,
  /// The pipeline cannot be run, and why.
  Refused(String),
}

/// Moves `progress` on from its running node, which ended as `outcome` says, in a plan of `count` stages.
/// `Bounded` and `Refused` leave it as it stood.
pub fn next(pipeline: &Pipeline, progress: &mut Progress, count: usize, outcome: Outcome) -> Next {
  if let Err(why) = check(pipeline) {
    return Next::Refused(why);
  }

  let slots = layout(pipeline, count);
  let Some(at) = progress.running(&slots) else {
    return Next::End;
  };
  let ran = slots[at];

  if outcome == Outcome::Fail {
    return back(pipeline, progress, &slots, ran);
  }

  progress.put(ran, State::Done);

  // Within a group of repeated nodes the next place is the one that follows, whichever node stands there.
  if let Some(&on) =
    slots.get(at + 1).filter(|slot| ran.node.repeat.is_some() && slot.node.repeat.is_some())
  {
    progress.put(on, State::Running);

    return Next::Run {
      stage: number(at + 1),
    };
  }

  go_on(pipeline, progress, &slots, &ran.node.key)
}

/// Moves `progress` on from the node `key` of a branch, which ended as `outcome` says, in a plan of `count` stages.
/// `Waits` leaves the next node of its branch running where the branch goes on; `Bounded` and `Refused` leave
/// `progress` as it stood.
pub fn branch_ended(
  pipeline: &Pipeline,
  progress: &mut Progress,
  count: usize,
  key: &str,
  outcome: Outcome,
) -> Next {
  if let Err(why) = check(pipeline) {
    return Next::Refused(why);
  }

  let slots = layout(pipeline, count);
  let Some(&ran) = slots.iter().find(|slot| slot.node.key == key) else {
    return Next::End;
  };

  if outcome == Outcome::Fail {
    return back(pipeline, progress, &slots, ran);
  }

  progress.put(ran, State::Done);

  let on = after(pipeline, key)
    .next()
    .and_then(|edge| slots.iter().find(|slot| slot.node.key == edge.to));
  let Some(&on) = on else {
    return Next::End;
  };

  if on.node.kind != NodeKind::Join {
    progress.put(on, State::Running);

    return Next::Waits;
  }

  if !join_ready(pipeline, progress, &on.node.key) {
    return Next::Waits;
  }

  progress.put(on, State::Done);
  go_on(pipeline, progress, &slots, &on.node.key)
}

// Puts under way what the edges of `from`, which ended, lead on to: the one node behind it, or the first node of
// each branch and the join they meet at.
fn go_on(pipeline: &Pipeline, progress: &mut Progress, slots: &[Slot], from: &str) -> Next {
  let on: Vec<&str> = after(pipeline, from).map(|edge| edge.to.as_str()).collect();
  let place = |key: &str| slots.iter().position(|slot| slot.node.key == key);

  if on.len() > 1 {
    for (nodes, join) in on.iter().filter_map(|head| branch(pipeline, head).ok()) {
      // A node further down a branch may stand done from a round before, which the join would count.
      for node in &nodes {
        progress.wait(&node.key);
      }

      for at in [nodes.first().and_then(|head| place(&head.key)), place(&join.key)]
        .into_iter()
        .flatten()
      {
        progress.put(slots[at], State::Running);
      }
    }

    return Next::Fork {
      nodes: on.into_iter().map(str::to_owned).collect(),
    };
  }

  if let Some(join) =
    on.first().and_then(|key| pipeline.find(key)).filter(|node| node.kind == NodeKind::Join)
  {
    return meet(pipeline, progress, slots, &join.key);
  }

  match on.first().and_then(|key| place(key)) {
    Some(at) => {
      progress.put(slots[at], State::Running);

      Next::Run { stage: number(at) }
    }
    None => Next::End,
  }
}

// A node of a branch ended on a send of the job's own, as one put to the supervisor after it failed does: the job
// goes past the join where every branch is done, else the branches that were stopped go out again.
fn meet(pipeline: &Pipeline, progress: &mut Progress, slots: &[Slot], join: &str) -> Next {
  let Some(&at) = slots.iter().find(|slot| slot.node.key == join) else {
    return Next::End;
  };

  if join_ready(pipeline, progress, join) {
    progress.put(at, State::Done);

    return go_on(pipeline, progress, slots, join);
  }

  let done =
    |progress: &Progress, key: &str| progress.nodes.get(key).is_some_and(|at| at.state == State::Done);
  // The first node of each branch that is not done, the node before it being done.
  let due: Vec<Slot> = branches_of(pipeline, join)
    .into_iter()
    .filter(|node| !done(progress, &node.key))
    .filter(|node| before(pipeline, &node.key).is_some_and(|before| done(progress, &before.key)))
    .filter_map(|node| slots.iter().copied().find(|slot| slot.node.key == node.key))
    .collect();

  for &slot in &due {
    progress.put(slot, State::Running);
  }

  progress.put(at, State::Running);

  Next::Fork {
    nodes: due.iter().map(|slot| slot.node.key.clone()).collect(),
  }
}

// Takes the `fail` edge of `ran` where it has a loop left: the node failed, a run of the node the edge leads to goes
// out, and everything behind that one waits again. That run is the same part's where both nodes take turns in one
// group of repeated nodes, else the last.
fn back(pipeline: &Pipeline, progress: &mut Progress, slots: &[Slot], ran: Slot) -> Next {
  let taken = progress.nodes[&ran.node.key].loops;
  let back = pipeline
    .edge
    .iter()
    .find(|edge| edge.from == ran.node.key && edge.when == Condition::Fail)
    .filter(|edge| edge.max.is_some_and(|max| taken < max))
    .and_then(|edge| {
      let leads = |slot: &Slot| slot.node.key == edge.to;

      if in_one_group(pipeline, &ran.node.key, &edge.to) {
        slots.iter().position(|slot| leads(slot) && slot.part == ran.part)
      } else {
        slots.iter().rposition(leads)
      }
    });
  let Some(back) = back else {
    return Next::Bounded;
  };

  for key in reached(pipeline, &slots[back].node.key) {
    progress.wait(key);
  }

  progress.put(ran, State::Failed).loops += 1;
  progress.put(slots[back], State::Running);

  Next::Loop {
    stage: number(back),
  }
}

/// The stage number of the node `key` in a plan of `count` stages.
pub fn stage_of(pipeline: &Pipeline, key: &str, count: usize) -> Option<i64> {
  layout(pipeline, count).iter().position(|slot| slot.node.key == key).map(number)
}

/// The nodes of the branches that meet at the join `key`, in the order a job reaches them.
pub fn branches_of<'a>(pipeline: &'a Pipeline, key: &str) -> Vec<&'a Node> {
  let mut found = Vec::new();
  let mut from: Vec<&str> = into(pipeline, key).map(|edge| edge.from.as_str()).collect();

  while let Some(at) = from.pop() {
    if after(pipeline, at).count() > 1 {
      continue;
    }

    found.push(at);
    from.extend(into(pipeline, at).map(|edge| edge.from.as_str()));
  }

  line(pipeline).into_iter().filter(|node| found.contains(&node.key.as_str())).collect()
}

/// The nodes of branches that are under way, in the order a job reaches them.
pub fn under_way<'a>(pipeline: &'a Pipeline, progress: &Progress) -> Vec<&'a Node> {
  line(pipeline)
    .into_iter()
    .filter(|node| node.kind != NodeKind::Join && join_of(pipeline, &node.key).is_some())
    .filter(|node| progress.nodes.get(&node.key).is_some_and(|at| at.state == State::Running))
    .collect()
}

/// The join the branch holding the node `key` leads into; none for a node of no branch.
pub fn join_of<'a>(pipeline: &'a Pipeline, key: &str) -> Option<&'a Node> {
  branch(pipeline, key).ok().map(|(_, join)| join)
}

/// The stage of the node that forked, where stage `stage` of a plan of `count` stages stands at a node of a branch or
/// at the join they meet at.
pub fn fork_stage(pipeline: &Pipeline, stage: i64, count: usize) -> Option<i64> {
  let node = node_at(pipeline, stage, count)?;
  let join = match node.kind {
    NodeKind::Join => node,
    _ => join_of(pipeline, &node.key)?,
  };
  let head = *branches_of(pipeline, &join.key).first()?;

  stage_of(pipeline, &before(pipeline, &head.key)?.key, count)
}

/// The node an `always` or `pass` edge leads on to from `key`.
pub fn after_node<'a>(pipeline: &'a Pipeline, key: &str) -> Option<&'a Node> {
  after(pipeline, key).next().and_then(|edge| pipeline.find(&edge.to))
}

/// The node an `always` or `pass` edge leads into `key` from.
pub fn before<'a>(pipeline: &'a Pipeline, key: &str) -> Option<&'a Node> {
  into(pipeline, key).next().and_then(|edge| pipeline.find(&edge.from))
}

/// The node whose seat the sends of the node `key` run on: a work or check node, or an instruction node that names
/// its agent, is its own; a review node, and an instruction node that names none, take the seat of the nearest node
/// before them that has one. A tool node and a join run no send, so none stands for them, and none is found where
/// no node before has a seat.
pub fn seat_node<'a>(pipeline: &'a Pipeline, key: &str) -> Option<&'a Node> {
  let mut at = pipeline.find(key)?;

  if matches!(at.kind, NodeKind::Tool | NodeKind::Join) {
    return None;
  }

  for _ in 0..pipeline.node.len() {
    match at.kind {
      NodeKind::Work | NodeKind::Check => return Some(at),
      NodeKind::Instruction if !at.agent.trim().is_empty() => return Some(at),
      NodeKind::Join => return None,
      NodeKind::Instruction | NodeKind::Tool | NodeKind::Review => at = before(pipeline, &at.key)?,
    }
  }

  None
}

/// Whether every node an `always` or `pass` edge leads from into `key` is done, as a join waits for.
pub fn join_ready(pipeline: &Pipeline, progress: &Progress, key: &str) -> bool {
  into(pipeline, key).all(|edge| progress.nodes.get(&edge.from).is_some_and(|at| at.state == State::Done))
}

/// Why `pipeline` cannot be run, where it cannot.
pub fn check(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;
  let starts: Vec<&Node> =
    pipeline.node.iter().filter(|node| into(pipeline, &node.key).next().is_none()).collect();

  if starts.len() != 1 {
    let keys: Vec<&str> = starts.iter().map(|node| node.key.as_str()).collect();

    return Err(format!(
      "pipeline {name} has {} nodes it could start at, not one: {}",
      starts.len(),
      keys.join(", ")
    ));
  }

  for edge in &pipeline.edge {
    if let Some(key) = [&edge.from, &edge.to].into_iter().find(|key| pipeline.find(key).is_none()) {
      return Err(format!("pipeline {name} has an edge naming node {key}, which it does not have"));
    }

    if edge.when == Condition::Fail {
      if edge.max.is_none() {
        return Err(format!("pipeline {name} has a fail edge from {} with no most", edge.from));
      }

      // A node's count of loops is its one fail edge's.
      let failing = |other: &&Edge| other.from == edge.from && other.when == Condition::Fail;

      if pipeline.edge.iter().filter(failing).count() > 1 {
        return Err(format!("pipeline {name} has more than one fail edge from {}", edge.from));
      }
    }
  }

  check_loops(pipeline)?;
  check_kinds(pipeline)?;
  check_agents(pipeline)?;
  check_forks(pipeline)
}

// The `always` and `pass` edge that leads back to a node of the path it stands on, a loop with no most, since only a
// `fail` edge has one. With one start node and no such loop, every node is reached from the start and every path
// goes on to a node no such edge leaves, an end, so neither needs a check of its own.
fn check_loops(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;
  let mut finished: BTreeSet<&str> = BTreeSet::new();

  for root in &pipeline.node {
    if finished.contains(root.key.as_str()) {
      continue;
    }

    let mut path = vec![(root.key.as_str(), after(pipeline, &root.key))];

    while let Some((key, edges)) = path.last_mut() {
      let key = *key;

      match edges.next() {
        Some(edge) if path.iter().any(|(on, _)| *on == edge.to) => {
          return Err(format!(
            "pipeline {name} has a loop with no most along edge {} -> {}: only a fail edge, which has a most, \
             may lead back",
            edge.from, edge.to
          ));
        }
        Some(edge) => {
          if !finished.contains(edge.to.as_str()) {
            path.push((&edge.to, after(pipeline, &edge.to)));
          }
        }
        None => {
          finished.insert(key);
          path.pop();
        }
      }
    }
  }

  Ok(())
}

// Why a node cannot do what its kind says: the job starts on a work node, a tool node names its tool and no other
// node does, a work or check node names its role, an instruction node has a seat to run on and every node but a
// tool node has words, a review reviews the work or instruction node right before it and sends it back to it, and
// only a work node, or a review right after a repeated node, repeats.
fn check_kinds(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;

  if let Some(start) = pipeline.node.iter().find(|node| into(pipeline, &node.key).next().is_none())
    && start.kind != NodeKind::Work
  {
    return Err(format!("pipeline {name} starts at node {}, which is no work node", start.key));
  }

  for node in &pipeline.node {
    let key = &node.key;
    let kind = node.kind;

    if (kind == NodeKind::Tool) != node.tool.is_some() {
      return Err(format!(
        "pipeline {name} has node {key} {}",
        if kind == NodeKind::Tool {
          "calling no tool"
        } else {
          "holding a tool, and only a tool node calls one"
        }
      ));
    }

    if matches!(kind, NodeKind::Work | NodeKind::Check) && node.agent.trim().is_empty() {
      return Err(format!("pipeline {name} has node {key} with no agent"));
    }

    if kind == NodeKind::Instruction && seat_node(pipeline, key).is_none() {
      return Err(format!(
        "pipeline {name} has instruction node {key}, which no node before it gives a seat"
      ));
    }

    if kind != NodeKind::Tool && node.instruction.trim().is_empty() {
      return Err(format!("pipeline {name} has node {key} with no instruction"));
    }

    if node.aside && kind != NodeKind::Review {
      return Err(format!("pipeline {name} has node {key} standing aside, and only a review node does"));
    }

    if kind == NodeKind::Review {
      check_review(pipeline, node)?;
    }

    if node.repeat.is_some() {
      let after_repeated =
        kind == NodeKind::Review && before(pipeline, key).is_some_and(|before| before.repeat.is_some());

      if kind != NodeKind::Work && !after_repeated {
        return Err(format!(
          "pipeline {name} repeats node {key}, which is neither a work node nor a review right after a repeated node"
        ));
      }
    }
  }

  Ok(())
}

fn check_review(pipeline: &Pipeline, review: &Node) -> Result<(), String> {
  let name = &pipeline.name;
  let key = &review.key;

  if into(pipeline, key).count() != 1 {
    return Err(format!("pipeline {name} has review {key}, which not one edge leads into"));
  }

  // A review that stands aside also reviews a check node's verdict.
  let reviewed = before(pipeline, key).filter(|node| {
    matches!(node.kind, NodeKind::Work | NodeKind::Instruction)
      || (review.aside && node.kind == NodeKind::Check)
  });
  let Some(reviewed) = reviewed else {
    return Err(format!(
      "pipeline {name} has review {key} after a node that is no work{} or instruction node",
      if review.aside { ", check" } else { "" }
    ));
  };
  let back = pipeline.edge.iter().find(|edge| edge.from == *key && edge.when == Condition::Fail);

  if back.is_none_or(|edge| edge.to != reviewed.key) {
    return Err(format!(
      "pipeline {name} has review {key} with no fail edge back to node {}, the one it reviews",
      reviewed.key
    ));
  }

  if review.aside {
    let leaving: Vec<&Edge> = after(pipeline, key).collect();

    if let Some(edge) = leaving.iter().find(|edge| edge.when != Condition::Pass) {
      return Err(format!(
        "pipeline {name} has review {key} standing aside with an edge {key} -> {} that is no pass edge, the only \
         kind that leaves it",
        edge.to
      ));
    }

    if leaving.len() > 1 {
      return Err(format!("pipeline {name} has review {key} standing aside with more than one pass edge"));
    }
  }

  Ok(())
}

// Why a node's own agent cannot be taken: it names a reference and declares one, declares one with a part missing,
// or is a join, which runs no send.
fn check_agents(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;

  for node in &pipeline.node {
    let key = &node.key;

    if node.seat.is_some() && node.declare.is_some() {
      return Err(format!("pipeline {name} has node {key} naming an agent and declaring one"));
    }

    if node.kind == NodeKind::Join && (node.seat.is_some() || node.declare.is_some()) {
      return Err(format!("pipeline {name} has join {key} naming an agent, and a join runs no send"));
    }

    if matches!(node.kind, NodeKind::Tool | NodeKind::Review)
      && (node.seat.is_some() || node.declare.is_some())
    {
      return Err(format!(
        "pipeline {name} has {} {key} naming an agent, and it takes the seat of the node it follows",
        if node.kind == NodeKind::Tool { "tool" } else { "review" }
      ));
    }

    if node.seat.as_deref().is_some_and(|seat| seat.trim().is_empty()) {
      return Err(format!("pipeline {name} has node {key} naming an agent with no key"));
    }

    if let Some(agent) = &node.declare {
      for (part, text) in
        [("prompt", &agent.prompt), ("provider", &agent.provider), ("model", &agent.model)]
      {
        if text.trim().is_empty() {
          return Err(format!("pipeline {name} has node {key} declaring an agent with no {part}"));
        }
      }
    }
  }

  Ok(())
}

// Why the forks and joins of `pipeline` cannot be run: each fork's branches are lines of nodes that commit and
// repeat nothing and review none, all meeting at one join no other edge leads into, and no `fail` edge leaves one
// past its fork or leads into one.
fn check_forks(pipeline: &Pipeline) -> Result<(), String> {
  let name = &pipeline.name;

  for node in &pipeline.node {
    let led = into(pipeline, &node.key).count();

    if node.kind == NodeKind::Join && led < 2 {
      return Err(format!(
        "pipeline {name} has join {}, which fewer than two branches lead into",
        node.key
      ));
    }

    if node.kind != NodeKind::Join && led > 1 {
      return Err(format!("pipeline {name} has branches meeting at node {}, which is no join", node.key));
    }
  }

  // Each node of a branch, with the node that forked it.
  let mut forked: BTreeMap<&str, &str> = BTreeMap::new();

  for fork in &pipeline.node {
    let heads: Vec<&str> = after(pipeline, &fork.key).map(|edge| edge.to.as_str()).collect();

    if heads.len() < 2 {
      continue;
    }

    let mut met: Option<&Node> = None;

    for head in &heads {
      let (nodes, join) = branch(pipeline, head)?;

      if nodes.is_empty() {
        return Err(format!("pipeline {name} forks at node {} straight into join {}", fork.key, join.key));
      }

      if met.is_some_and(|met| met.key != join.key) {
        return Err(format!(
          "pipeline {name} forks at node {} into branches that meet at no one join",
          fork.key
        ));
      }

      met = Some(join);

      for node in nodes {
        if node.commits {
          return Err(format!(
            "pipeline {name} runs node {}, which commits, beside another: only nodes that commit nothing run in \
             parallel",
            node.key
          ));
        }

        if node.repeat.is_some() {
          return Err(format!("pipeline {name} repeats node {} beside another", node.key));
        }

        forked.insert(&node.key, &fork.key);
      }
    }

    if let Some(join) = met.filter(|join| into(pipeline, &join.key).count() != heads.len()) {
      return Err(format!(
        "pipeline {name} leads into join {} from outside the branches of node {}",
        join.key, fork.key
      ));
    }
  }

  if let Some(review) = pipeline
    .node
    .iter()
    .find(|node| node.kind == NodeKind::Review && forked.contains_key(node.key.as_str()))
  {
    return Err(format!("pipeline {name} runs review {} inside a branch", review.key));
  }

  for edge in pipeline.edge.iter().filter(|edge| !forward(edge)) {
    let joins = pipeline.find(&edge.to).is_some_and(|to| to.kind == NodeKind::Join);

    if joins || forked.contains_key(edge.to.as_str()) {
      return Err(format!("pipeline {name} has a fail edge from {} into a branch or a join", edge.from));
    }

    if let Some(&fork) = forked.get(edge.from.as_str())
      && !reached(pipeline, &edge.to).contains(&fork)
    {
      return Err(format!(
        "pipeline {name} has a fail edge from {}, a node of a branch, that leads neither to node {fork}, which \
         forked it, nor before it",
        edge.from
      ));
    }
  }

  Ok(())
}

// The branch a fork starts at `head`: its nodes in order and the join it ends before, or why it is no branch. It
// ends where no node is led into twice, as `check_forks` requires first.
fn branch<'a>(pipeline: &'a Pipeline, head: &str) -> Result<(Vec<&'a Node>, &'a Node), String> {
  let name = &pipeline.name;
  let missing = |key: &str| format!("pipeline {name} has no node {key}");
  let mut at = pipeline.find(head).ok_or_else(|| missing(head))?;
  let mut nodes = Vec::new();

  while at.kind != NodeKind::Join {
    let mut on = after(pipeline, &at.key);

    at = match (on.next(), on.next()) {
      (Some(edge), None) => {
        nodes.push(at);
        pipeline.find(&edge.to).ok_or_else(|| missing(&edge.to))?
      }
      (None, _) => {
        return Err(format!("pipeline {name} ends a branch at node {}, before any join", at.key));
      }
      _ => return Err(format!("pipeline {name} forks again at node {}, inside a branch", at.key)),
    };
  }

  Ok((nodes, at))
}

/// The node a job starts at.
pub fn start(pipeline: &Pipeline) -> Option<&Node> {
  line(pipeline).first().copied()
}

// The nodes in the order a job reaches them: those no `always` or `pass` edge leads into, then each node once
// every node such an edge leads into it from stands before it.
fn line(pipeline: &Pipeline) -> Vec<&Node> {
  let mut line: Vec<&Node> =
    pipeline.node.iter().filter(|node| into(pipeline, &node.key).next().is_none()).collect();
  let mut at = 0;

  while let Some(from) = line.get(at).copied() {
    for edge in after(pipeline, &from.key) {
      let stands = |key: &str, line: &[&Node]| line.iter().any(|node| node.key == key);

      if let Some(to) = pipeline.find(&edge.to)
        && !stands(&to.key, &line)
        && into(pipeline, &to.key).all(|edge| stands(&edge.from, &line[..=at]))
      {
        line.push(to);
      }
    }

    at += 1;
  }

  line
}

// `from` and every node the `always` and `pass` edges reach from it.
fn reached<'a>(pipeline: &'a Pipeline, from: &'a str) -> Vec<&'a str> {
  let mut reached = vec![from];
  let mut at = 0;

  while let Some(key) = reached.get(at).copied() {
    for edge in after(pipeline, key) {
      if !reached.contains(&edge.to.as_str()) {
        reached.push(&edge.to);
      }
    }

    at += 1;
  }

  reached
}

// The line in groups: each run of repeated nodes that follow one another, and each other node alone.
fn groups(line: Vec<&Node>) -> Vec<Vec<&Node>> {
  let mut groups: Vec<Vec<&Node>> = Vec::new();

  for node in line {
    match groups.last_mut() {
      Some(last) if node.repeat.is_some() && repeated(last) => last.push(node),
      _ => groups.push(vec![node]),
    }
  }

  groups
}

fn repeated(group: &[&Node]) -> bool {
  group.first().is_some_and(|node| node.repeat.is_some())
}

fn in_one_group(pipeline: &Pipeline, one: &str, other: &str) -> bool {
  let holds = |group: &Vec<&Node>, key: &str| group.iter().any(|node| node.key == key);

  groups(line(pipeline))
    .iter()
    .any(|group| repeated(group) && holds(group, one) && holds(group, other))
}

fn forward(edge: &Edge) -> bool {
  edge.when != Condition::Fail
}

fn after<'a>(pipeline: &'a Pipeline, key: &'a str) -> impl Iterator<Item = &'a Edge> {
  pipeline.edge.iter().filter(move |edge| edge.from == key && forward(edge))
}

fn into<'a>(pipeline: &'a Pipeline, key: &'a str) -> impl Iterator<Item = &'a Edge> {
  pipeline.edge.iter().filter(move |edge| edge.to == key && forward(edge))
}

fn number(at: usize) -> i64 {
  i64::try_from(at + 1).unwrap_or(i64::MAX)
}
