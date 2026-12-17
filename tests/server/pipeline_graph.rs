//! The graph executor over the default pipeline, `AHAS Dev`, and over graphs made from it.

use agency_jobs::pipeline_graph::{
  Next, Outcome, Progress, State, branch_ended, check, default, fork_stage, install, join_ready, layout,
  named, next, node_at, runnable, seat_node, send_back_most, steps,
};
use policy::job_review::{
  Condition, Edge, JOB_REVIEW, Node, NodeAgent, NodeKind, NodeTool, Pipeline, Repeat,
};
use serde_json::json;
use std::sync::{Arc, LazyLock};

const SCOUT: &str = "investigation";
const CODER: &str = "implementation";
const VERIFIER: &str = "verification";
const RELEASE: &str = "release";
const REVIEW_A: &str = "review_a";
const REVIEW_B: &str = "review_b";
const REVIEW_C: &str = "review_c";
const JOIN: &str = "join";
const PART_REVIEW: &str = "part_review";
const FORMAT: &str = "format";
const TOOL: &str = "tool";

type Break = fn(&mut Pipeline);
type Build = fn() -> Pipeline;

static DEV: LazyLock<Arc<Pipeline>> = LazyLock::new(default);

fn dev() -> &'static Pipeline {
  &DEV
}

// The state and run of the investigation, the implementation and the verification, in that order.
fn stands(progress: &Progress) -> [(State, usize); 3] {
  [SCOUT, CODER, VERIFIER].map(|key| (progress.nodes[key].state, progress.nodes[key].part))
}

fn always(from: &str, to: &str) -> Edge {
  Edge {
    from: from.to_owned(),
    to: to.to_owned(),
    when: Condition::Always,
    max: None,
  }
}

#[test]
fn a_stage_number_stands_at_the_node_of_its_place() {
  let plans: [&[&str]; 6] = [
    &[SCOUT],
    &[SCOUT, CODER],
    &[SCOUT, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, CODER, VERIFIER],
    &[SCOUT, CODER, CODER, CODER, CODER, VERIFIER],
  ];
  let key = |stage, count| node_at(dev(), stage, count).map(|node| node.key.as_str());

  for plan in plans {
    for stage in -1..=8_i64 {
      let expected = usize::try_from(stage - 1).ok().and_then(|at| plan.get(at)).copied();

      assert_eq!(key(stage, plan.len()), expected, "stage {stage} of {}", plan.len());
    }
  }

  for stage in -1..=3 {
    assert_eq!(key(stage, 0), (stage == 1).then_some(SCOUT), "stage {stage} of no plan");
  }
}

#[test]
fn a_kept_stage_number_is_read_as_its_nodes_and_back() {
  use State::{Done, Running, Waiting};

  let cases = [
    (Some(1), 3, [(Running, 1), (Waiting, 0), (Waiting, 0)]),
    (Some(2), 3, [(Done, 1), (Running, 1), (Waiting, 0)]),
    (Some(3), 3, [(Done, 1), (Done, 1), (Running, 1)]),
    (Some(3), 5, [(Done, 1), (Running, 2), (Waiting, 0)]),
    (Some(5), 5, [(Done, 1), (Done, 3), (Running, 1)]),
    (Some(1), 1, [(Running, 1), (Waiting, 0), (Waiting, 0)]),
    (Some(2), 2, [(Done, 1), (Running, 1), (Waiting, 0)]),
    (None, 3, [(Done, 1), (Done, 1), (Done, 1)]),
    (None, 4, [(Done, 1), (Done, 2), (Done, 1)]),
  ];

  for (stage, count, expected) in cases {
    let progress = Progress::from_stage(dev(), stage, count).unwrap();

    assert_eq!(stands(&progress), expected, "stage {stage:?} of {count}");
    assert_eq!(progress.stage(dev(), count), stage, "stage {stage:?} of {count}");
  }

  for (stage, count) in [(None, 0), (Some(1), 0), (Some(0), 3), (Some(4), 3)] {
    assert_eq!(Progress::from_stage(dev(), stage, count), None, "stage {stage:?} of {count}");
  }
}

#[test]
fn kept_nodes_are_read_where_they_stand_at_the_rows_stage() {
  let mut kept = Progress::from_stage(dev(), Some(2), 3).unwrap();

  kept.nodes.get_mut(CODER).unwrap().loops = 2;

  let read = |kept: Option<&Progress>, stage| Progress::of_row(dev(), kept.cloned(), stage, 3);

  assert_eq!(read(Some(&kept), Some(2)), Some(kept.clone()));

  // A row that keeps no nodes, and one whose stage moved on without them, are read from the stage.
  for stale in [None, Some(&kept)] {
    assert_eq!(read(stale, Some(3)), Progress::from_stage(dev(), Some(3), 3));
    assert_eq!(read(stale, None), Progress::from_stage(dev(), None, 3));
  }
}

#[test]
fn a_job_of_two_parts_runs_each_and_goes_back_on_a_failed_verdict() {
  let mut progress = Progress::from_stage(dev(), Some(1), 4).unwrap();
  let mut on = |outcome| {
    let went = next(dev(), &mut progress, 4, outcome);

    (went, progress.clone())
  };

  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 2 });
  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 3 });
  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 4 });

  let (went, back) = on(Outcome::Fail);

  assert_eq!(went, Next::Loop { stage: 3 });
  assert_eq!(
    serde_json::to_value(&back).unwrap(),
    json!({ "pipeline": "AHAS Dev", "version": 1, "nodes": {
      "investigation": { "state": "done", "part": 1, "loops": 0 },
      "implementation": { "state": "running", "part": 2, "loops": 0 },
      "verification": { "state": "failed", "part": 1, "loops": 1 },
    } })
  );

  assert_eq!(on(Outcome::Done).0, Next::Run { stage: 4 });

  let (went, ended) = on(Outcome::Pass);

  assert_eq!(went, Next::End);
  assert_eq!(stands(&ended), [(State::Done, 1), (State::Done, 2), (State::Done, 1)]);
  assert_eq!(ended.nodes[VERIFIER].loops, 1);
  assert_eq!(ended.stage(dev(), 4), None);
}

#[test]
fn a_failed_verdict_stops_at_the_most_of_its_edge() {
  let verifying = Progress::from_stage(dev(), Some(3), 3).unwrap();
  let failed = |loops| {
    let mut progress = verifying.clone();

    progress.nodes.get_mut(VERIFIER).unwrap().loops = loops;

    let went = next(dev(), &mut progress, 3, Outcome::Fail);

    (went, progress)
  };

  let (went, back) = failed(8);

  assert_eq!(went, Next::Loop { stage: 2 });
  assert_eq!(back.nodes[VERIFIER].loops, 9);

  let (went, stood) = failed(9);

  assert_eq!(went, Next::Bounded);
  assert_eq!(stood.nodes[VERIFIER].loops, 9);
  assert_eq!(stands(&stood), stands(&verifying));
}

// The implementation and a check of two loops at most, with a node its pass leads on to.
fn checked_then_released() -> Pipeline {
  let mut pipeline = dev().clone();
  let mut release = pipeline.find(CODER).unwrap().clone();

  release.key = RELEASE.to_owned();
  release.repeat = None;
  pipeline.node.push(release);
  pipeline
    .edge
    .iter_mut()
    .filter(|edge| edge.when == Condition::Fail)
    .for_each(|edge| edge.max = Some(2));
  pipeline.edge.push(Edge {
    from: VERIFIER.to_owned(),
    to: RELEASE.to_owned(),
    when: Condition::Pass,
    max: None,
  });

  pipeline
}

#[test]
fn a_loop_runs_to_the_most_of_its_edge_and_stops() {
  let graph = checked_then_released();
  let mut progress = Progress::from_stage(&graph, Some(3), 4).unwrap();
  let mut on = |outcome| next(&graph, &mut progress, 4, outcome);

  for _ in 0..2 {
    assert_eq!(on(Outcome::Fail), Next::Loop { stage: 2 });
    assert_eq!(on(Outcome::Done), Next::Run { stage: 3 });
  }

  assert_eq!(on(Outcome::Fail), Next::Bounded);
  assert_eq!(progress.stage(&graph, 4), Some(3));
  assert_eq!(progress.nodes[VERIFIER].loops, 2);
}

#[test]
fn a_passed_check_leaves_its_loop_along_the_pass_edge() {
  let graph = checked_then_released();

  assert_eq!(check(&graph), Ok(()));

  let mut progress = Progress::from_stage(&graph, Some(3), 4).unwrap();
  let mut on = |outcome| next(&graph, &mut progress, 4, outcome);

  assert_eq!(on(Outcome::Fail), Next::Loop { stage: 2 });
  assert_eq!(on(Outcome::Done), Next::Run { stage: 3 });
  assert_eq!(on(Outcome::Pass), Next::Run { stage: 4 });
  assert_eq!((progress.nodes[VERIFIER].state, progress.nodes[VERIFIER].loops), (State::Done, 1));
  assert_eq!(progress.nodes[RELEASE].state, State::Running);
}

#[test]
fn a_repeated_node_is_written_once_for_each_part() {
  let fixed: Vec<String> = dev().node.iter().map(|node| node.instruction.clone()).collect();
  let parts = ["the store".to_owned(), "the screen".to_owned()];

  assert_eq!(steps(dev(), &[]), fixed);
  assert_eq!(steps(dev(), &parts[..1]), fixed);

  let divided = steps(dev(), &parts);

  assert_eq!(divided.len(), 4);
  assert_eq!((&divided[0], &divided[3]), (&fixed[0], &fixed[2]));
  assert!(divided[1].contains("the store") && divided[2].contains("the screen"), "{divided:?}");
}

fn node(like: &str, key: &str) -> Node {
  let mut node = dev().find(like).unwrap().clone();

  node.key = key.to_owned();
  node
}

fn edge(from: &str, to: &str, when: Condition, max: Option<i64>) -> Edge {
  Edge {
    from: from.to_owned(),
    to: to.to_owned(),
    when,
    max,
  }
}

// The default pipeline with a check and a read-only work node run side by side between the investigation and the
// implementation: the check goes back to the investigation once.
pub(super) fn forked() -> Pipeline {
  let mut pipeline = dev().clone();
  let mut join = node(SCOUT, JOIN);

  join.kind = NodeKind::Join;
  pipeline.name = "Fork test".to_owned();
  pipeline.node.extend([node(VERIFIER, REVIEW_A), node(SCOUT, REVIEW_B), join]);
  pipeline.edge.retain(|edge| edge.from != SCOUT);
  pipeline.edge.extend([
    always(SCOUT, REVIEW_A),
    always(SCOUT, REVIEW_B),
    edge(REVIEW_A, JOIN, Condition::Pass, None),
    edge(REVIEW_A, SCOUT, Condition::Fail, Some(1)),
    always(REVIEW_B, JOIN),
    always(JOIN, CODER),
  ]);

  pipeline
}

// The fork graph whose second branch calls a tool in place of running a send.
pub(super) fn forked_with_tool() -> Pipeline {
  let mut pipeline = forked();

  pipeline.name = "Tool fork test".to_owned();
  pipeline.node.retain(|node| node.key != REVIEW_B);
  pipeline.node.push(tool(REVIEW_B));

  pipeline
}

// The same, with the work node's branch going on to a second node before the join.
fn forked_in_line() -> Pipeline {
  let mut pipeline = forked();

  pipeline.node.push(node(SCOUT, REVIEW_C));
  pipeline.edge.retain(|edge| edge.from != REVIEW_B);
  pipeline.edge.extend([always(REVIEW_B, REVIEW_C), always(REVIEW_C, JOIN)]);

  pipeline
}

fn state(progress: &Progress, key: &str) -> State {
  progress.nodes[key].state
}

#[test]
fn edges_that_lead_on_at_once_fork_the_job_and_a_join_waits_for_all() {
  let graph = forked();
  let mut progress = Progress::from_stage(&graph, Some(1), 6).unwrap();

  assert_eq!(
    next(&graph, &mut progress, 6, Outcome::Done),
    Next::Fork {
      nodes: vec![REVIEW_A.to_owned(), REVIEW_B.to_owned()]
    }
  );
  assert_eq!(
    [SCOUT, REVIEW_A, REVIEW_B, JOIN, CODER].map(|key| state(&progress, key)),
    [State::Done, State::Running, State::Running, State::Running, State::Waiting]
  );
  assert_eq!(progress.stage(&graph, 6), Some(4));
  assert_eq!(node_at(&graph, 4, 6).unwrap().key, JOIN);
  assert_eq!(Progress::of_row(&graph, Some(progress.clone()), Some(4), 6), Some(progress.clone()));
  assert!(!join_ready(&graph, &progress, JOIN));

  assert_eq!(branch_ended(&graph, &mut progress, 6, REVIEW_A, Outcome::Pass), Next::Waits);
  assert_eq!(progress.stage(&graph, 6), Some(4));
  assert!(!join_ready(&graph, &progress, JOIN));

  assert_eq!(branch_ended(&graph, &mut progress, 6, REVIEW_B, Outcome::Done), Next::Run { stage: 5 });
  assert_eq!(
    [REVIEW_A, REVIEW_B, JOIN, CODER].map(|key| state(&progress, key)),
    [State::Done, State::Done, State::Done, State::Running]
  );
  assert!(join_ready(&graph, &progress, JOIN));
}

#[test]
fn a_failed_branch_takes_its_siblings_back_until_its_loop_is_spent() {
  let graph = forked();
  let mut progress = Progress::from_stage(&graph, Some(1), 6).unwrap();

  next(&graph, &mut progress, 6, Outcome::Done);
  progress.nodes.get_mut(REVIEW_B).unwrap().session = Some("beside".to_owned());

  assert_eq!(branch_ended(&graph, &mut progress, 6, REVIEW_A, Outcome::Fail), Next::Loop { stage: 1 });
  assert_eq!(
    [SCOUT, REVIEW_A, REVIEW_B, JOIN].map(|key| state(&progress, key)),
    [State::Running, State::Failed, State::Waiting, State::Waiting]
  );
  assert_eq!(progress.nodes[REVIEW_A].loops, 1);
  assert_eq!(progress.stage(&graph, 6), Some(1));
  // The stopped sibling still names the session to be cancelled, until it runs anew.
  assert_eq!(progress.nodes[REVIEW_B].session.as_deref(), Some("beside"));

  assert!(matches!(next(&graph, &mut progress, 6, Outcome::Done), Next::Fork { .. }));
  assert_eq!(progress.nodes[REVIEW_B].session, None);

  let before = progress.clone();

  assert_eq!(branch_ended(&graph, &mut progress, 6, REVIEW_A, Outcome::Fail), Next::Bounded);
  assert_eq!(progress, before);
  // A branch with no fail edge has no way back at all.
  assert_eq!(branch_ended(&graph, &mut progress, 6, REVIEW_B, Outcome::Fail), Next::Bounded);
  assert_eq!(progress, before);
}

// A send of the job's own at a node of a branch, as one the supervisor asks for after that branch failed.
#[test]
fn a_send_of_the_job_s_own_in_a_branch_sends_the_stopped_ones_out_or_passes_the_join() {
  let graph = forked();
  let mut forked = Progress::from_stage(&graph, Some(1), 6).unwrap();

  next(&graph, &mut forked, 6, Outcome::Done);

  let mut alone = forked.clone();

  alone.wait(REVIEW_B);
  alone.wait(JOIN);
  assert_eq!(alone.stage(&graph, 6), Some(2));
  assert_eq!(
    next(&graph, &mut alone, 6, Outcome::Pass),
    Next::Fork {
      nodes: vec![REVIEW_B.to_owned()]
    }
  );
  assert_eq!(
    [REVIEW_A, REVIEW_B, JOIN].map(|key| state(&alone, key)),
    [State::Done, State::Running, State::Running]
  );

  branch_ended(&graph, &mut forked, 6, REVIEW_A, Outcome::Pass);
  forked.wait(JOIN);
  assert_eq!(next(&graph, &mut forked, 6, Outcome::Done), Next::Run { stage: 5 });
  assert_eq!(state(&forked, JOIN), State::Done);

  assert_eq!(
    [1, 2, 3, 4, 5].map(|stage| fork_stage(&graph, stage, 6)),
    [None, Some(1), Some(1), Some(1), None]
  );
}

#[test]
fn a_branch_of_two_nodes_runs_both_before_the_join_each_round() {
  let graph = forked_in_line();
  let mut progress = Progress::from_stage(&graph, Some(1), 7).unwrap();

  assert_eq!(check(&graph), Ok(()));
  // The join stands behind the whole of its longest branch.
  assert_eq!(node_at(&graph, 5, 7).unwrap().key, JOIN);

  for round in 0..2 {
    assert!(
      matches!(next(&graph, &mut progress, 7, Outcome::Done), Next::Fork { .. }),
      "round {round}"
    );
    assert_eq!(state(&progress, REVIEW_C), State::Waiting, "round {round}");
    assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_B, Outcome::Done), Next::Waits);
    assert_eq!(state(&progress, REVIEW_C), State::Running, "round {round}");

    if round == 0 {
      assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_C, Outcome::Done), Next::Waits);
      assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_A, Outcome::Fail), Next::Loop { stage: 1 });
    }
  }

  assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_A, Outcome::Pass), Next::Waits);
  assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_C, Outcome::Done), Next::Run { stage: 6 });
}

#[test]
fn an_installed_pipeline_is_read_by_its_name_and_a_refused_one_is_not_installed() {
  let mut refused = forked();

  refused.name = "Refused test".to_owned();
  refused
    .node
    .iter_mut()
    .filter(|node| node.key == REVIEW_B)
    .for_each(|node| node.commits = true);

  assert!(install(refused).is_err());
  assert_eq!(named("Refused test").name, dev().name);

  assert_eq!(install(forked()), Ok(()));
  assert_eq!(named("Fork test").node.len(), forked().node.len());
  assert_eq!(named(&dev().name).node.len(), dev().node.len());
}

#[test]
fn a_committing_node_beside_another_is_refused() {
  let mut graph = forked_in_line();

  // A node further down a branch runs beside the other branch too.
  graph
    .node
    .iter_mut()
    .filter(|node| node.key == REVIEW_C)
    .for_each(|node| node.commits = true);

  let why = check(&graph).unwrap_err();

  assert!(why.contains("only nodes that commit nothing run in parallel"), "{why}");

  let mut progress = Progress::from_stage(&graph, Some(1), 7).unwrap();
  let before = progress.clone();

  assert_eq!(next(&graph, &mut progress, 7, Outcome::Done), Next::Refused(why.clone()));
  assert_eq!(branch_ended(&graph, &mut progress, 7, REVIEW_A, Outcome::Pass), Next::Refused(why));
  assert_eq!(progress, before);
}

#[test]
fn a_fork_no_job_can_run_is_refused() {
  assert_eq!(check(&forked()), Ok(()));

  let broken: [(&str, Break); 9] = [
    ("which is no join", |pipeline| {
      pipeline
        .node
        .iter_mut()
        .filter(|node| node.key == JOIN)
        .for_each(|node| node.kind = NodeKind::Work);
    }),
    ("fewer than two branches", |pipeline| {
      pipeline
        .node
        .iter_mut()
        .filter(|node| node.key == VERIFIER)
        .for_each(|node| node.kind = NodeKind::Join);
    }),
    ("before any join", |pipeline| {
      pipeline.node.push(node(SCOUT, REVIEW_C));
      pipeline.edge.push(always(SCOUT, REVIEW_C));
    }),
    ("inside a branch", |pipeline| {
      pipeline.node.push(node(SCOUT, REVIEW_C));
      pipeline.edge.push(always(REVIEW_B, REVIEW_C));
    }),
    ("straight into join", |pipeline| pipeline.edge.push(always(SCOUT, JOIN))),
    ("meet at no one join", |pipeline| {
      let mut other = node(SCOUT, RELEASE);

      other.kind = NodeKind::Join;
      pipeline.node.extend([other, node(SCOUT, "review_d"), node(SCOUT, "review_e")]);
      pipeline.edge.extend([
        always(SCOUT, "review_d"),
        always(SCOUT, "review_e"),
        always("review_d", RELEASE),
        always("review_e", RELEASE),
      ]);
    }),
    ("repeats node review_b beside another", |pipeline| {
      let repeated = pipeline.node.iter_mut().filter(|node| node.key == REVIEW_B);

      repeated.for_each(|node| node.repeat = Some(Repeat::Parts));
    }),
    ("nor before it", |pipeline| {
      let failing = pipeline
        .edge
        .iter_mut()
        .filter(|edge| edge.from == REVIEW_A && edge.when == Condition::Fail);

      failing.for_each(|edge| edge.to = CODER.to_owned());
    }),
    ("into a branch or a join", |pipeline| {
      let failing = pipeline.edge.iter_mut().filter(|edge| edge.from == VERIFIER);

      failing.for_each(|edge| edge.to = REVIEW_B.to_owned());
    }),
  ];

  for (why, breaks) in broken {
    let mut pipeline = forked();

    breaks(&mut pipeline);

    let refused = check(&pipeline).unwrap_err();

    assert!(refused.contains(why), "{why}: {refused}");
  }
}

#[test]
fn the_default_pipeline_can_be_run_and_a_broken_one_is_refused() {
  assert_eq!(check(dev()), Ok(()));

  let broken: [(&str, Break); 5] = [
    ("two starts", |pipeline| pipeline.edge.retain(|edge| edge.from != SCOUT)),
    ("an edge to no node", |pipeline| pipeline.edge.push(always(SCOUT, "nowhere"))),
    ("a fail edge with no most", |pipeline| {
      pipeline.edge.iter_mut().for_each(|edge| edge.max = None)
    }),
    ("two fail edges from one node", |pipeline| {
      pipeline.edge.push(Edge {
        from: VERIFIER.to_owned(),
        to: SCOUT.to_owned(),
        when: Condition::Fail,
        max: Some(1),
      });
    }),
    ("a repeated check", |pipeline| {
      pipeline.node.iter_mut().for_each(|node| node.repeat = Some(Repeat::Parts));
    }),
  ];

  for (what, breaks) in broken {
    let mut pipeline = dev().clone();

    breaks(&mut pipeline);

    assert!(check(&pipeline).is_err(), "{what}");
  }
}

fn declaring(prompt: &str, provider: &str, model: &str) -> NodeAgent {
  NodeAgent {
    prompt: prompt.to_owned(),
    provider: provider.to_owned(),
    model: model.to_owned(),
    effort: None,
  }
}

fn at<'a>(pipeline: &'a mut Pipeline, key: &str) -> &'a mut Node {
  pipeline.node.iter_mut().find(|node| node.key == key).unwrap()
}

#[test]
fn a_node_naming_its_agent_wrongly_is_refused() {
  let broken: [(&str, Break); 7] = [
    ("naming an agent and declaring one", |pipeline| {
      let node = at(pipeline, REVIEW_A);

      node.seat = Some("critic".to_owned());
      node.declare = Some(declaring("p", "q", "m"));
    }),
    ("declaring an agent with no prompt", |pipeline| {
      at(pipeline, REVIEW_A).declare = Some(declaring(" ", "q", "m"));
    }),
    ("declaring an agent with no provider", |pipeline| {
      at(pipeline, REVIEW_A).declare = Some(declaring("p", "", "m"));
    }),
    ("declaring an agent with no model", |pipeline| {
      at(pipeline, REVIEW_A).declare = Some(declaring("p", "q", ""));
    }),
    ("naming an agent with no key", |pipeline| {
      at(pipeline, REVIEW_A).seat = Some(String::new())
    }),
    ("naming an agent, and a join runs no send", |pipeline| {
      at(pipeline, JOIN).seat = Some("critic".to_owned());
    }),
    ("naming an agent, and a join runs no send", |pipeline| {
      at(pipeline, JOIN).declare = Some(declaring("p", "q", "m"));
    }),
  ];

  let mut named = forked();

  at(&mut named, REVIEW_A).seat = Some("critic".to_owned());
  at(&mut named, REVIEW_B).declare = Some(declaring("p", "q", "m"));
  assert_eq!(check(&named), Ok(()));

  for (why, breaks) in broken {
    let mut pipeline = forked();

    breaks(&mut pipeline);

    let refused = check(&pipeline).unwrap_err();

    assert!(refused.contains(why), "{why}: {refused}");
  }
}

// The investigation, the implementation and a review of each part taking turns, and the verification: the review
// goes back to the implementation twice at most, and the verification three times.
pub(super) fn interleaved() -> Pipeline {
  let mut pipeline = dev().clone();
  let mut review = node(VERIFIER, PART_REVIEW);

  review.kind = NodeKind::Review;
  review.agent = String::new();
  review.repeat = Some(Repeat::Parts);
  review.instruction = "Review the part.".to_owned();
  pipeline.name = "Interleaved test".to_owned();
  pipeline.node.insert(2, review);
  pipeline.edge.retain(|edge| edge.from == SCOUT);
  pipeline.edge.extend([
    always(CODER, PART_REVIEW),
    edge(PART_REVIEW, VERIFIER, Condition::Pass, None),
    edge(PART_REVIEW, CODER, Condition::Fail, Some(2)),
    edge(VERIFIER, CODER, Condition::Fail, Some(3)),
  ]);

  pipeline
}

fn running(progress: &Progress) -> Vec<(&str, State, usize)> {
  progress
    .nodes
    .iter()
    .filter(|(_, at)| at.state == State::Running)
    .map(|(key, at)| (key.as_str(), at.state, at.part))
    .collect()
}

#[test]
fn nodes_that_repeat_in_turn_are_laid_out_and_worded_part_by_part() {
  let graph = interleaved();

  assert_eq!(check(&graph), Ok(()));

  let places = |count| {
    layout(&graph, count)
      .iter()
      .map(|slot| (slot.node.key.clone(), slot.part))
      .collect::<Vec<_>>()
  };
  let slot = |key: &str, part| (key.to_owned(), part);

  assert_eq!(
    places(6),
    [
      slot(SCOUT, 1),
      slot(CODER, 1),
      slot(PART_REVIEW, 1),
      slot(CODER, 2),
      slot(PART_REVIEW, 2),
      slot(VERIFIER, 1)
    ]
  );
  assert_eq!(places(4), [slot(SCOUT, 1), slot(CODER, 1), slot(PART_REVIEW, 1), slot(VERIFIER, 1)]);
  assert_eq!(places(10).len(), 10);
  assert_eq!(places(3), [slot(SCOUT, 1), slot(CODER, 1), slot(PART_REVIEW, 1)]);

  let parts = ["the store".to_owned(), "the screen".to_owned()];
  let divided = steps(&graph, &parts);
  let node = |key: &str| graph.find(key).unwrap().instruction.clone();

  assert_eq!(divided.len(), 6);
  assert!(divided[1].contains("the store") && divided[3].contains("the screen"), "{divided:?}");
  assert_eq!((divided[2].clone(), divided[4].clone()), (node(PART_REVIEW), node(PART_REVIEW)));
  assert_eq!(steps(&graph, &parts[..1]).len(), 4);
  assert_eq!(steps(&graph, &[]).len(), 4);

  // A kept stage is read as its node and part, with the nodes of the part before done.
  let progress = Progress::from_stage(&graph, Some(4), 6).unwrap();

  assert_eq!(running(&progress), [(CODER, State::Running, 2)]);
  assert_eq!(progress.nodes[PART_REVIEW].state, State::Done);
  assert_eq!(progress.nodes[PART_REVIEW].part, 1);
  assert_eq!(progress.stage(&graph, 6), Some(4));
}

#[test]
fn a_review_between_parts_sends_a_part_back_and_a_failed_verification_the_last_part() {
  let graph = interleaved();
  let mut progress = Progress::from_stage(&graph, Some(1), 6).unwrap();
  let mut on = |outcome| {
    let went = next(&graph, &mut progress, 6, outcome);

    (went, running(&progress).first().map(|(key, _, part)| (key.to_string(), *part)))
  };
  let at = |key: &str, part| Some((key.to_owned(), part));

  assert_eq!(on(Outcome::Done), (Next::Run { stage: 2 }, at(CODER, 1)));
  assert_eq!(on(Outcome::Done), (Next::Run { stage: 3 }, at(PART_REVIEW, 1)));
  // The review of part 1 sends it back to the part 1's implementation, not the last.
  assert_eq!(on(Outcome::Fail), (Next::Loop { stage: 2 }, at(CODER, 1)));
  assert_eq!(on(Outcome::Done), (Next::Run { stage: 3 }, at(PART_REVIEW, 1)));
  assert_eq!(on(Outcome::Pass), (Next::Run { stage: 4 }, at(CODER, 2)));
  assert_eq!(on(Outcome::Done), (Next::Run { stage: 5 }, at(PART_REVIEW, 2)));
  assert_eq!(on(Outcome::Fail), (Next::Loop { stage: 4 }, at(CODER, 2)));
  assert_eq!(on(Outcome::Done), (Next::Run { stage: 5 }, at(PART_REVIEW, 2)));
  assert_eq!(on(Outcome::Pass), (Next::Run { stage: 6 }, at(VERIFIER, 1)));
  // The verification goes back to the last part, whose review comes after it again.
  assert_eq!(on(Outcome::Fail), (Next::Loop { stage: 4 }, at(CODER, 2)));
  assert_eq!(on(Outcome::Done), (Next::Run { stage: 5 }, at(PART_REVIEW, 2)));
  assert_eq!(on(Outcome::Pass), (Next::Run { stage: 6 }, at(VERIFIER, 1)));

  let (went, _) = on(Outcome::Pass);

  assert_eq!(went, Next::End);
  assert_eq!(progress.nodes[PART_REVIEW].loops, 2);
  assert_eq!(progress.nodes[VERIFIER].loops, 1);
  assert_eq!(progress.stage(&graph, 6), None);
}

#[test]
fn the_loops_of_a_review_are_counted_over_every_part_and_stop_at_its_most() {
  let graph = interleaved();
  let mut progress = Progress::from_stage(&graph, Some(3), 6).unwrap();
  let mut on = |outcome| next(&graph, &mut progress, 6, outcome);

  assert_eq!(on(Outcome::Fail), Next::Loop { stage: 2 });
  assert_eq!(on(Outcome::Done), Next::Run { stage: 3 });
  assert_eq!(on(Outcome::Pass), Next::Run { stage: 4 });
  assert_eq!(on(Outcome::Done), Next::Run { stage: 5 });
  assert_eq!(on(Outcome::Fail), Next::Loop { stage: 4 });
  assert_eq!(on(Outcome::Done), Next::Run { stage: 5 });

  let before = progress.clone();

  assert_eq!(next(&graph, &mut progress, 6, Outcome::Fail), Next::Bounded);
  assert_eq!(progress, before);
  assert_eq!(progress.stage(&graph, 6), Some(5));
}

fn instruction(key: &str, agent: &str) -> Node {
  let mut node = node(SCOUT, key);

  node.kind = NodeKind::Instruction;
  node.agent = agent.to_owned();
  node
}

fn tool(key: &str) -> Node {
  let mut node = node(SCOUT, key);

  node.kind = NodeKind::Tool;
  node.agent = String::new();
  node.instruction = String::new();
  node.tool = Some(NodeTool {
    namespace: "bmo".to_owned(),
    name: "format".to_owned(),
    input: Default::default(),
  });
  node
}

// The investigation, a tool node, an instruction node that takes the investigation's seat, and the implementation.
pub(super) fn with_tool_and_instruction() -> Pipeline {
  let mut pipeline = dev().clone();

  pipeline.name = "Tool test".to_owned();
  pipeline.node.extend([tool(TOOL), instruction(FORMAT, "")]);
  pipeline.edge.retain(|edge| edge.from != SCOUT);
  pipeline.edge.extend([always(SCOUT, TOOL), always(TOOL, FORMAT), always(FORMAT, CODER)]);

  pipeline
}

#[test]
fn a_tool_and_an_instruction_node_run_in_line_and_a_seat_comes_from_the_node_before() {
  let graph = with_tool_and_instruction();

  assert_eq!(check(&graph), Ok(()));

  let mut progress = Progress::from_stage(&graph, Some(1), 5).unwrap();

  assert_eq!(next(&graph, &mut progress, 5, Outcome::Done), Next::Run { stage: 2 });
  assert_eq!(node_at(&graph, 2, 5).unwrap().key, TOOL);
  assert_eq!(next(&graph, &mut progress, 5, Outcome::Done), Next::Run { stage: 3 });
  assert_eq!(next(&graph, &mut progress, 5, Outcome::Done), Next::Run { stage: 4 });

  // A tool node's step reads as the tool it calls, an instruction node's as its instruction.
  let words = steps(&graph, &[]);

  assert_eq!(words[1], "bmo/format");
  assert_eq!(words[2], graph.find(FORMAT).unwrap().instruction);

  let seat = |graph: &Pipeline, key: &str| seat_node(graph, key).map(|node| node.key.clone());

  assert_eq!(seat(&graph, FORMAT).as_deref(), Some(SCOUT));
  assert_eq!(seat(&graph, SCOUT).as_deref(), Some(SCOUT));
  assert_eq!(seat(&graph, VERIFIER).as_deref(), Some(VERIFIER));
  assert_eq!(seat(&graph, TOOL), None);
  assert_eq!(seat(&graph, "nowhere"), None);

  let mut named = graph.clone();

  at(&mut named, FORMAT).agent = "coder".to_owned();
  assert_eq!(check(&named), Ok(()));
  assert_eq!(seat(&named, FORMAT).as_deref(), Some(FORMAT));

  let interleaved = interleaved();

  assert_eq!(seat(&interleaved, PART_REVIEW).as_deref(), Some(CODER));
}

#[test]
fn a_node_that_cannot_do_what_its_kind_says_is_refused() {
  let broken: [(&str, Build); 15] = [
    ("which is no work node", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, SCOUT).kind = NodeKind::Instruction;
      pipeline
    }),
    ("calling no tool", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, TOOL).tool = None;
      pipeline
    }),
    ("only a tool node calls one", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, FORMAT).tool = tool(TOOL).tool;
      pipeline
    }),
    ("tool tool naming an agent", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, TOOL).seat = Some("critic".to_owned());
      pipeline
    }),
    ("review part_review naming an agent", || {
      let mut pipeline = interleaved();

      at(&mut pipeline, PART_REVIEW).declare = Some(declaring("p", "q", "m"));
      pipeline
    }),
    ("with no agent", || {
      let mut pipeline = dev().clone();

      at(&mut pipeline, CODER).agent = " ".to_owned();
      pipeline
    }),
    ("which no node before it gives a seat", || {
      let mut pipeline = forked();

      pipeline.node.push(instruction("after_join", ""));
      pipeline.edge.retain(|edge| edge.from != JOIN);
      pipeline.edge.extend([always(JOIN, "after_join"), always("after_join", CODER)]);
      pipeline
    }),
    ("with no instruction", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, FORMAT).instruction = " ".to_owned();
      pipeline
    }),
    ("which not one edge leads into", || {
      let mut pipeline = interleaved();

      pipeline.edge.push(always(SCOUT, PART_REVIEW));
      pipeline
    }),
    ("after a node that is no work or instruction node", || {
      let mut pipeline = with_tool_and_instruction();
      let mut review = interleaved().find(PART_REVIEW).unwrap().clone();

      review.repeat = None;
      pipeline.node.push(review);
      pipeline.edge.retain(|edge| edge.from != TOOL);
      pipeline.edge.extend([always(TOOL, PART_REVIEW), always(PART_REVIEW, FORMAT)]);
      pipeline.edge.push(edge(PART_REVIEW, SCOUT, Condition::Fail, Some(1)));
      pipeline
    }),
    ("with no fail edge back to node implementation", || {
      let mut pipeline = interleaved();

      pipeline.edge.retain(|edge| !(edge.from == PART_REVIEW && edge.when == Condition::Fail));
      pipeline
    }),
    ("with no fail edge back to node implementation", || {
      let mut pipeline = interleaved();

      pipeline
        .edge
        .iter_mut()
        .filter(|edge| edge.from == PART_REVIEW && edge.when == Condition::Fail)
        .for_each(|edge| edge.to = SCOUT.to_owned());
      pipeline
    }),
    ("inside a branch", || {
      let mut pipeline = forked();
      let mut review = interleaved().find(PART_REVIEW).unwrap().clone();

      review.repeat = None;
      review.key = "branch_review".to_owned();
      pipeline.node.push(review);
      pipeline.edge.retain(|edge| edge.from != REVIEW_B);
      pipeline.edge.extend([
        always(REVIEW_B, "branch_review"),
        always("branch_review", JOIN),
        edge("branch_review", REVIEW_B, Condition::Fail, Some(1)),
      ]);
      pipeline
    }),
    ("neither a work node nor a review right after a repeated node", || {
      let mut pipeline = with_tool_and_instruction();

      at(&mut pipeline, FORMAT).repeat = Some(Repeat::Parts);
      pipeline
    }),
    ("neither a work node nor a review right after a repeated node", || {
      let mut pipeline = interleaved();

      at(&mut pipeline, CODER).repeat = None;
      pipeline
    }),
  ];

  for (why, build) in broken {
    let refused = check(&build()).unwrap_err();

    assert!(refused.contains(why), "{why}: {refused}");
  }
}

const ASIDE: &str = "verification-review";

fn aside_review(key: &str) -> Node {
  let mut node = node(SCOUT, key);

  node.kind = NodeKind::Review;
  node.agent = String::new();
  node.aside = true;
  node
}

// The default pipeline with a review that stands aside behind its verification.
fn aside_after_check(name: &str) -> Pipeline {
  let mut pipeline = dev().clone();

  pipeline.name = name.to_owned();
  pipeline.node.push(aside_review(ASIDE));
  pipeline.edge.extend([
    edge(VERIFIER, ASIDE, Condition::Pass, None),
    edge(ASIDE, VERIFIER, Condition::Fail, Some(3)),
  ]);
  pipeline
}

fn edges_of(pipeline: &Pipeline) -> Vec<(&str, &str, Condition, Option<i64>)> {
  pipeline
    .edge
    .iter()
    .map(|edge| (edge.from.as_str(), edge.to.as_str(), edge.when, edge.max))
    .collect()
}

#[test]
fn the_runnable_view_of_the_policy_pipeline_is_its_three_node_graph() {
  let full = &JOB_REVIEW.pipeline;
  let view = runnable(full);

  assert_eq!(check(full), Ok(()));
  assert_eq!(full.node.len(), 6);
  assert_eq!(
    view.node.iter().map(|node| node.key.as_str()).collect::<Vec<_>>(),
    [SCOUT, CODER, VERIFIER]
  );
  assert_eq!(
    format!("{:?}", view.node),
    format!("{:?}", full.node.iter().filter(|node| !node.aside).collect::<Vec<_>>())
  );
  assert_eq!(
    edges_of(&view),
    [
      (SCOUT, CODER, Condition::Always, None),
      (CODER, VERIFIER, Condition::Always, None),
      (VERIFIER, CODER, Condition::Fail, Some(9)),
    ]
  );
  assert_eq!((view.name.as_str(), view.version), (full.name.as_str(), full.version));
  assert_eq!(format!("{:?}", default()), format!("{view:?}"));
  assert_eq!(check(&view), Ok(()));
}

#[test]
fn a_pipeline_without_a_review_aside_runs_as_it_is_written() {
  let pipeline = interleaved();
  let view = runnable(&pipeline);

  assert_eq!(format!("{view:?}"), format!("{pipeline:?}"));
}

#[test]
fn a_review_aside_after_a_check_is_taken_and_one_that_does_not_stand_aside_is_refused() {
  let pipeline = aside_after_check("Aside after check test");

  assert_eq!(check(&pipeline), Ok(()));
  assert_eq!(edges_of(&runnable(&pipeline)), edges_of(dev()));

  let mut plain = pipeline.clone();

  at(&mut plain, ASIDE).aside = false;

  let why = check(&plain).unwrap_err();

  assert!(
    why.contains("review verification-review after a node that is no work or instruction node"),
    "{why}"
  );
}

#[test]
fn a_pipeline_with_a_node_or_an_edge_that_cannot_be_gone_through_is_refused_by_name() {
  let aside_on = |key: &str| {
    let mut pipeline = dev().clone();

    at(&mut pipeline, key).aside = true;
    pipeline
  };
  let mut forward_out = aside_after_check("Aside out test");
  let mut two_pass = aside_after_check("Aside two test");
  let mut cycle = dev().clone();
  let mut exitless = dev().clone();
  let mut detached = dev().clone();
  let mut two_starts = dev().clone();

  forward_out.node.push(node(CODER, RELEASE));
  forward_out.edge.push(always(ASIDE, RELEASE));
  two_pass.node.extend([node(CODER, RELEASE), node(CODER, "other")]);
  two_pass
    .edge
    .extend([edge(ASIDE, RELEASE, Condition::Pass, None), edge(ASIDE, "other", Condition::Pass, None)]);
  cycle.node.push(node(CODER, RELEASE));
  cycle
    .edge
    .extend([edge(VERIFIER, RELEASE, Condition::Pass, None), always(RELEASE, CODER)]);
  exitless.node.extend([node(CODER, "left"), node(CODER, "right")]);
  exitless.edge.extend([
    edge(VERIFIER, "left", Condition::Pass, None),
    always("left", "right"),
    always("right", "left"),
  ]);
  detached.node.extend([node(CODER, "left"), node(CODER, "right")]);
  detached.edge.extend([always("left", "right"), always("right", "left")]);
  two_starts.node.push(node(SCOUT, "second"));

  let broken: [(&str, Pipeline); 7] = [
    ("has node implementation standing aside, and only a review node does", aside_on(CODER)),
    ("edge verification-review -> release that is no pass edge", forward_out),
    ("review verification-review standing aside with more than one pass edge", two_pass),
    ("a loop with no most along edge release -> implementation", cycle),
    ("a loop with no most along edge right -> left", exitless),
    ("a loop with no most along edge right -> left", detached),
    ("2 nodes it could start at, not one: investigation, second", two_starts),
  ];

  for (why, pipeline) in broken {
    let refused = check(&pipeline).unwrap_err();

    assert!(refused.contains(why), "{why}: {refused}");
    assert!(install(pipeline).is_err(), "{why}");
  }
}

#[test]
fn the_work_goes_back_as_often_as_the_review_aside_behind_the_node_allows() {
  let mut written = JOB_REVIEW.pipeline.clone();

  written.name = "Send back test".to_owned();
  written
    .edge
    .iter_mut()
    .filter(|edge| edge.from == "implementation-review" && edge.when == Condition::Fail)
    .for_each(|edge| edge.max = Some(4));

  assert_eq!(install(written.clone()), Ok(()));

  let first = named("Send back test");

  assert_eq!(first.node.len(), 3);
  assert_eq!(
    [SCOUT, CODER, VERIFIER].map(|key| send_back_most(&first, key)),
    [JOB_REVIEW.escalate_after, 4, JOB_REVIEW.escalate_after]
  );
  assert_eq!(send_back_most(&first, "no-such-node"), JOB_REVIEW.escalate_after);
  assert_eq!(send_back_most(dev(), CODER), JOB_REVIEW.escalate_after);

  let mut renamed = dev().clone();

  renamed.name = "Never installed".to_owned();
  assert_eq!(send_back_most(&renamed, CODER), JOB_REVIEW.escalate_after);

  // A later version has its own most, and a job that began on the first keeps the first's.
  written.version = 2;
  written
    .edge
    .iter_mut()
    .filter(|edge| edge.from == "implementation-review" && edge.when == Condition::Fail)
    .for_each(|edge| edge.max = Some(7));
  assert_eq!(install(written), Ok(()));

  let on = |version| Progress {
    pipeline: "Send back test".to_owned(),
    version,
    nodes: Default::default(),
  };
  let most = |version| {
    let held = agency_jobs::pipeline_graph::of(Some(&on(version)));

    (held.version, send_back_most(&held, CODER))
  };

  assert_eq!(most(1), (1, 4));
  assert_eq!(most(2), (2, 7));
  // A version nothing holds is read as the latest under its name; a name nothing holds as the policy's own.
  assert_eq!(most(9), (2, 7));

  let unknown = Progress {
    pipeline: "Nobody's".to_owned(),
    ..on(1)
  };

  assert_eq!(agency_jobs::pipeline_graph::of(Some(&unknown)).name, dev().name);
  assert_eq!(agency_jobs::pipeline_graph::of(None).name, dev().name);
}
