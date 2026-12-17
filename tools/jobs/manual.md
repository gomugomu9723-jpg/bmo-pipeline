# agency/file_item, agency/rewrite_item, agency/stop_job, agency/move_job, agency/review_job

Each call acts for the supervisor this session is held by; no argument names another agent. A filing and a further
instruction carry the room and the messages your run answers, read off the run record agency wrote for it, so the
item says where and in what words it was asked.

## agency/file_item

Files an item in the job service. It is raised as the account owner's own word and opens at once as filed.

- `title` (required): the item's name in the queue, a short line in the asker's language.
- `goal` (required): what the work is to reach, in the language the person who asked wrote in, with no file name and
  no repository. Every job runs the same three stages — an investigation, an implementation and a verification,
  run by the scout, the coder and the verifier — and the goal is what all three are handed, so every condition of
  the work stands in it, never in `background` alone. An item the owner asked for in his own words
  carries them as his words read, not as you would have written them. A person the goal or the background names is
  named by their part in the work, such as the person who asked or the supervisor, never by a name only the room
  knows, and words quoted from them stand under that part: the job that reads them knows no one by name.
- `background`: what stands around the work — the situation, the constraint, the passage of the room's talk that a
  reader needs and the goal cannot hold. Leave it out where there is nothing to add.
- `found`: what you found of the work before filing it, as far as you looked — a fault's cause, the place it stands
  (file and line where you saw it), what you checked it against, a choice you already made. The investigation
  starts from it instead of finding it again, so write what you saw, not guesses. Leave it out where you looked
  into nothing.
- `conversation`: the words the item was asked in, left out in almost every filing: agency writes the messages your
  run answers, each with who said it and when, as they were said. Name pieces only for words that stand in no
  message of those, such as a document's own terms or a word handed to you outside the room.
- `queueName` (required): the queue it is filed in. In a room whose owning service answers a queue of its own, the
  item goes to that queue and scope, whatever `queueName` names.
- `repository`: the repository the work is in, exactly as `bmo repository list` names it, so only that
  repository's worker takes it. Leave it out for host work. One change that reaches two or more repositories is
  one item: `repository` the one it runs in (the umbrella repository where it has no home of its own), and the
  label `repositories` naming every repository it reaches, comma-separated.
- `labels`: strings. Name the first stage's agent or model with `agent=<name>` or `model=<model>`; name a later
  stage's seat with `agent-<stage>=<name>` or `model-<stage>=<model>`, its stage key under
  `policy/job-review.toml` (`investigation`, `implementation`, `verification`). The plan's stages run as the scout,
  the coder and the verifier; a stage's own label stands over its role, and the `role` label is checked but no
  longer chooses a stage's role.
- `priority`, `assigneeName` (the worker, the repository's name where `repository` names one), `requesterName`.

```
bmo use agency/file_item --json '{"queueName": "<queue>", "title": "<title>", "goal": "<what the work is to reach>", "background": "<what stands around it>", "repository": "<repository>", "labels": {"model": "<model>"}}'
```

Answer: `{"id", "state", "scope", "labels", "conversation", "raisedFrom", "wordsRefused"}`. `conversation` is the
pieces the item now holds, as they were written; `raisedFrom` is null where it holds any, and the one piece the item
was raised from — your own filing — where it holds none; `wordsRefused` is null, or the sentence saying why the
messages your run answers could not be read (file again naming the pieces yourself where the words matter).

## agency/rewrite_item

Puts a further instruction on an item filed already: one save rewrites the item's own words, adds the words this
instruction was said in to its conversation. Use it when a
condition is added to work already filed — that is what moves the goal, not a note.

- `itemId` (required): the item.
- `goal`: what the work is now to reach. Left out, the goal stands; it is never cleared. Rewrite it so it reads as
  though it had always said this, in the language the person asked in, naming each person by their part in the work
  as a filing does, and say nothing of the words it replaces — those stand in the item's history, which is never
  handed to the work.
- `background`: what stands around the work now; left out, it stands.
- `found`: what was found of the work, as it now stands; left out, it stands.
- `conversation`: the pieces this instruction adds, standing behind the conversation that stood. Leave it out and
  agency adds the messages your run answers, as they were said.
- Name at least one of `goal`, `background` and `conversation`.

```
bmo use agency/rewrite_item --json '{"itemId": <id>, "goal": "<what the work is now to reach>"}'
```

Answer: `{"item", "title", "goal", "background", "conversation", "runningWork", "wordsRefused", "owes"}`.
`runningWork` is `run-to-end` where the item's work runs, which is the
save saying it stopped nothing; `owes` is the judgement it leaves you, read it before you move anything: the stage
under way stands and is carried to its end unless the instruction makes *that step* wrong (only then `stop_job`), work
beyond that step is written behind the work or filed as its own item, and where the goal as it now stands cannot hold
what was asked without becoming a different work, that work is a **new item** rather than a longer goal.

## agency/stop_job

Stops a starting, running or reviewing job. The job's send is asked to end first; the call answers once it has.

- `reason` (required): one short line, which becomes the job's report.
- `jobId` or `itemId`: exactly one. `itemId` stops that item's newest starting, running or reviewing job.

```
bmo use agency/stop_job --json '{"jobId": <id>, "reason": "<why, one line>"}'
```

Answer: the job, with its `id`, `itemId`, `state`, `outcome`, `report` and the rest of its record.

## agency/move_job

Changes the seat one stage of a starting, running or reviewing job runs on. Call it on your own judgement where the
work needs another seat, without waiting for the owner's word. A move changes the job and the item's labels that
name the stage's seat; it does nothing else.

- `jobId` or `itemId`: exactly one. `itemId` names that item's newest starting, running or reviewing job.
- `stage`: the plan's stage key, `investigation`, `implementation` or `verification`; left out, the stage under way.
  A stage the job has passed is refused (`stage-passed`); the `implementation` key stands for the implementation of
  every part of a plan that has parts, so it is taken while any part's is still to run.
- `agent` or `model`: exactly one. The agent must be of the role the stage runs as, and is judged as a launch judges
  it (`unknown-agent`, `seat-refused`, `agent-ambiguous`, `wrong-role`, `agent-elsewhere`); a model must have a
  candidate of that role that stands on the node the job's checkout stands on (`no-candidate`).

```
bmo use agency/move_job --json '{"jobId": <id>, "stage": "implementation", "agent": "<agent>"}'
```

Answer: `{"jobId", "itemId", "stage", "role", "agent", "model", "previousAgent", "previousModel", "underWay",
"runningWork"}`. `underWay` says the stage is the one under way. Where it is, and a send carries it, that send is
cut at once, with what it did dropped, and `runningWork` is `graceful-resume`: the same stage goes on at the new
seat right away in a new session opened on the words the cut send went out with, which carry the last saved
handoff, in the same checkout and on the same branch, with no new investigation. The call answers as the send is
cut and does not wait for it. A stage not yet under way is asked on the new seat when it comes.

## agency/review_job

Answers the check due on a job's report under review, the job a job-review instruction names. A report is
examined by one check, `promises`, which requires both that everything the work committed to was carried out and
that every matter the report leaves to the owner is truly the owner's to decide; one verdict settles the report.

- `jobId` (required): the job under review.
- `action` (required): `ask`, `correct`, `reject`, `pass` or `escalate`.
  - `ask`: `text` is your question; it goes to the worker in the job's own session, and its answer comes back to
    you on the same check.
  - `correct`: `text` is the exact sentences of the product you would have put right, each with the file and key it
    stands in or the sentence it replaces. The job puts them in word for word, mends what quotes them and commits.
    It is a correction, not a sending back: the count of times the work was sent back does not move.
  - `reject`: `text` is why the work fell short; the stage under way goes back to the worker whole.
  - `pass`: `text` (optional) is what the check found. `report` (optional) is the worker's report written again in
    the language the goal names, where its wording needed mending: it stands beside the worker's own words, which
    are never overwritten, and is what a person is shown.
  - `escalate`: `text` is what the owner is asked and why, written for someone who knows nothing of the work.
- `text`: required for every action but `pass`.
- `report`: for `pass` only.

```
bmo use agency/review_job --json '{"jobId": <id>, "action": "reject", "text": "<why the work fell short>"}'
```

Answer: `{"id", "itemId", "state", "review": {"stage", "stages", "round", "check", "rejections", "question"}}`.

## Refusals

An answer with `isError: true` is a refusal. Its text is `{"status", "code", "error"}`; the `error` sentence says
why.

| Refusal | What to do |
|---|---|
| `this session is held by no supervisor` | Call from a supervisor's session; nothing was filed, stopped or reviewed. |
| `bad-request` | Fix the argument the sentence names and call again. |
| `unknown-repository` | Run `bmo repository list` and name the repository exactly as listed. |
| `foreign-repository` | The repository belongs to another account or unit, and your work may not run in it; tell the asker so. |
| `too-many-checkouts` | Name fewer repositories in `repositories`, or split the work into items tied by a `series=<name>` label. |
| `agent-unnamed` | Add `agent=<name>`, or `model=<model>` with `role=<role>`, from the agents the sentence lists. |
| `unknown-agent` | Name an agent the sentence or `agent-unnamed` lists. |
| `no-candidate` | Name another model, or an agent by name, from the agents the sentence lists. |
| `the job service refused the item: ...` | Change the item as the sentence says (a label it does not hold, a queue it does not know) and file again. |
| `upstream-failed` | The job service, or the room's owning service, did not answer; call again once it does, or tell the owner. |
| status 422 to a filing | The room's owning service refused it; the `error` sentence says why. |
| `no-job` | No such job, or no starting or running job of that item; read the item or the job again. |
| status 409, `job <id> is <state>` | The job already ended or stopped; nothing to stop. |
| `not-reviewing` | The job is not under review, or a send the review asked for is still out; wait for the next job-review instruction. |
| `awaits-owner` | The work waits on the owner's question; wait for his answer. |
| `escalation-early` | Reject with what is to be done instead; escalate only once the work was sent back as often as the sentence names. |
| `no-item` | No such item is filed; read the queue and name the item again. |
