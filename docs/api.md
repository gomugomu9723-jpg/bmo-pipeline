# The program and its road to agency

**The process is `agency-pipeline`**, the binary `bmo-pipeline`, on agency's server's machine and data root: its port
is `--port` or `AGENCY_PIPELINE_PORT`, the server's control port `AGENCY_CONTROL_PORT` on the loopback, and the token
`AGENCY_CONTROL_TOKEN`. It reaches sessions, seats, events, a run's cancel, words for a working run
and the run waits over the server's routes, registers its four points at agency by its own `POST /job-hooks`
(agency's docs/api.md, 「Hooks」), follows the store's kept registrations each minute, reads `job.moment` on from the
number kept in the setting `job-moments-read`, and runs its take-up and clocks. Started again under a job's send, it
asks again under that send's key and writes the end the send answers, the send going in the job's session or its end
kept; the words that went out with the send, kept by their ids in the setting `job-words-carried:<job>`, are settled
by that end. A send answered `let-go`, agency having restarted under the send, ends no job: the pipeline launches it
again as agency's own process does after its pickup.

**Its routes** stand on its own port, and agency sends their callers' requests there where `AGENCY_JOB_ROUTES` in
its settings names that port (agency's docs/api.md, 「Sessions」). The pipeline judges each caller as agency's control
port does, and answers `GET /jobs/{jobId}/carried`. It publishes its events through agency's `POST /events`, one at
a time in the order they happened, a post a draining agency refuses or nothing answers asked again. It reads off
`GET /events` the changes a wait for a checkout or for a road looks again on, resuming after a cut from the last
number it read, and off `GET /sessions/{sessionId}` whose a run's session is and the run it carries.

It waits for agency's server to answer before it takes anything up, since that server alone brings the store both
stand on to its shape.

## The roads of a pipeline in agency's process

A test stands the pipeline in agency's server process, where its sends and seats go through the process itself. The
environment moves each onto the routes the program takes.

**The road to its sessions** is the session contract in agency's process, or, with `AGENCY_JOB_SESSIONS=http` in the
server's environment, agency's session routes on its control port under its control token: a composed start, then
the send under the key `job-<job>-<session>` with its `orderer`. A call a draining server refuses, or one
nothing answers, is asked again after the drain's `Retry-After` span. The tests that start the server take this road
where their own environment names it, as
`bmo-testbed cargo test --config 'env.AGENCY_JOB_SESSIONS="http"' -p bmo-pipeline --test main` does.

**The road to its seats** is the line in agency's process, or, with `AGENCY_JOB_SLOTS=http` in the server's
environment, the slot routes on its control port under its control token (agency's docs/api.md, 「slots, reservations
and places」): a judgement of a first ask, an ask, its admission asked again until the line lets it in, a request
given back by its token, and an owner's release as the job ends, with the same owners, reasons and order as in
process. A call for a waiting seat is asked again as a session's is. A judgement and a job's end are asked once:
what an end's release left held, the take-up of jobs left running gives back with the reason the job ended with, and
the release that take-up makes is not waited on, since the routes are served after it. The tests take this road
where their environment names it, as
`bmo-testbed cargo test --config 'env.AGENCY_JOB_SLOTS="http"' -p bmo-pipeline --test main` does.

## Pipelines

A job runs on a pipeline: a graph of nodes and the edges between them. The store keeps every pipeline by name and
every version written under it; a version is never changed once written. The routes below define them, and they are
served on the pipeline's port like its other routes (agency's docs/api.md, 「Sessions」).

### The definition

A definition is `node` and `edge` lists, in JSON with camelCase field names. The name and the version stand on the
record, not in the definition.

A node:

| Field | Meaning |
| --- | --- |
| `key` | The name the edges and the item's `agent-<key>` and `model-<key>` labels use. |
| `name` | The name it is shown by. |
| `kind` | `work`, `instruction`, `tool`, `review`, `check` or `join`. |
| `agent` | The role its run holds; a `work` or `check` node names one. |
| `instruction` | The words its send works by; every node but a `tool` node has them. |
| `tool` | `namespace`, `name` and an `input` object, on a `tool` node and no other. |
| `repeat` | `parts`: the node runs once for each part the investigation named. |
| `commits` | The node's work ends in commits, so it runs beside no other. |
| `seat` | An agent of the deployment, by key or label, that the node's run takes. |
| `declare` | An agent the node holds in itself: `prompt`, `provider`, `model` and `effort`; the pipeline registers it with agency under the pipeline's and the node's name. |
| `aside` | On a `review` node: the review stands aside. |

- A `work` node runs a send and goes on once its step is done. An `instruction` node does the same on the report
  before it and takes the seat of the node it follows where it names no `agent`. A `tool` node calls its tool in
  place of a send and hands on the result. A `check` node rules on the work before it by its own verdict. A `review`
  node has the report before it reviewed by the orderer (pass, send back, ask the owner, put in the correction, or
  raise it to the owner). A `join` waits for every branch into it and runs no send.
- A node names a `seat` or declares an agent, never both, and a `join` names neither.
- A `review` with `aside` set holds no stage. Where the work before it passes cleanly the job runs on past it; the
  report that falls short is what the orderer is asked to rule on there. Its `fail` edge's `max` is the most times
  that work is sent back before the question goes to the owner, and without such a review the policy's
  `escalate_after` is. The job runs the definition with its aside reviews taken out: an edge into one leads on to
  where its `pass` edge led, on the same condition, and its `fail` edge goes.

An edge:

| Field | Meaning |
| --- | --- |
| `from`, `to` | Node keys. |
| `when` | `always`, `pass` or `fail`: gone whatever the node's end, or on its passed or failed verdict. |
| `max` | The most times a `fail` edge is taken before the failed verdict goes to the supervisor as a question. |

Several edges that are not `fail` leaving one node fork the job into branches, which meet at a `join`.

### What is checked as a definition is saved

A refusal names the node or the edge (`from -> to`) and why.

- One start node: exactly one node no edge leads into, and it is a `work` node.
- Every edge names nodes the definition has; a `fail` edge has a `max`, and a node has one `fail` edge at most.
- No loop without a most: an `always` or `pass` edge that leads back to a node of its own path is refused, since only
  a `fail` edge has a `max`.
- Every node is reached from the start and every path ends at a node no edge leaves.
- Each kind has what it needs: a `tool` node its tool, a `work` or `check` node its role, an `instruction` node a
  seat to run on, a node its words.
- A `review` is led into by one edge, reviews the node right before it and has a `fail` edge back to it; one that
  stands aside may follow a `check` node as well, and leaves by one `pass` edge at most.
- A `join` is led into by two branches or more, and each fork's branches meet at one `join` that no other edge
  leads into.
- A node with `commits` runs in no branch beside another, and neither does a node with `repeat`.
- A node's `agent` names a role the deployment holds and its `seat` an agent it holds.

### The routes

Each route judges its caller as the pipeline's other routes do.

| Route | Does | Refused |
| --- | --- | --- |
| `GET /pipelines` | The pipelines that stand, each with its latest version, and the default one's name. | |
| `POST /pipelines` | `{name, node, edge}`: version 1, answered 201 with the record. | 400 `pipeline-invalid`; 409 `pipeline-exists` where the name stands. |
| `GET /pipelines/{name}` | The latest version, or `?version=` one, with every version written (`version`, `writtenBy`, `writtenAt`). | 404 `no-pipeline`. |
| `PUT /pipelines/{name}` | `{node, edge}`: the next version. | 400 `pipeline-invalid`; 404 `no-pipeline`. |
| `DELETE /pipelines/{name}` | The pipeline stops standing, its versions staying; answered 204. | 404 `no-pipeline`; 409 `default-pipeline`; 409 `pipeline-in-use` where a job that has not ended runs on it. |
| `PUT /pipeline-default` | `{name}`: the pipeline a job runs where its item names none. | 404 `no-pipeline`. |

A version number is past every one written under the name, a removed pipeline's too, so a name made again never
repeats one. A saved definition registers the agents its nodes declare, and a removal withdraws them.

### Versions and the jobs

- **The item's label `pipeline=<name>`** picks the pipeline a job is launched on; with no such label the default
  pipeline is. A name that is not defined, or was removed, refuses the launch 409 `no-pipeline`, and no other
  pipeline takes its place.
- **A job keeps the version it began on:** its `review_nodes` hold the pipeline's name and version, and each stage
  reads that version's nodes, words and edges. Saving or removing the pipeline changes no job under way; a job
  launched again after a restart goes on on the version it kept.
- **The default pipeline's name** is the setting `job-pipeline-default`, which `PUT /pipeline-default` writes; with
  no such row it is the policy's `pipeline.name`.

### The installed pipeline

The policy's pipeline, `AHAS Dev` (`policy/job-review.toml` in agency), is installed as take-up begins, before the
store's pipelines are stood:

- Where nobody has written a pipeline of that name, it is written as version 1 with `writtenBy` `install`.
- Where every version written is the installation's and the policy's definition is not the latest of them, it is
  written as the next version.
- Where a caller has written a version, or the pipeline was removed, it is left as it is.

It is the graph the job runs today: the investigation (the scout), the implementation (the coder, once for each
part) and the verification (the verifier), each followed by an aside review whose `fail` edge goes back to its
stage with `max` 10, and the verification's `fail` edge to the implementation with `max` 9. Without the aside
reviews it is the three-node line a job always ran, so the stage numbers, the nodes a job keeps and the verdicts are
the same.
