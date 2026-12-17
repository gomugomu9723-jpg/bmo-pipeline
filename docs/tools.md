# Tools

## The job tools on a node

- **`tools/jobs`** declares `agency/file_item`, `agency/rewrite_item`, `agency/stop_job`, `agency/move_job` and
  `agency/review_job` to a session holding `jobs.file`, which agency writes into the record of a supervisor whose
  program stands on a node alone (agency's `docs/person-nodes.md`, 「A supervisor's tools on a node」). Each is the
  tool of the same name agency's own server serves a supervisor at home, with the same description and arguments,
  under the namespace that server stands under, so the program calls it by the same name.
- **The agent is the record's holder,** the supervisor agency issued the record for, read afresh at every call: a
  filing, a stop, a move and a review are asked for it as its own server asks them for the agent it was started
  for, and no argument names another. A record held by nobody is refused before agency is asked.
- **The program is the record's place,** the folder its `place` label names: a filing and a further instruction
  read the room and the message numbers their send answers off that place's run record, the variables agency wrote
  there, and carry them in the ask, so what the item says of where and in what words it was asked is agency's
  record and none of it the model's to write (agency's `docs/api.md`, 「assignments and jobs」).
- **It reaches agency's server** as every tool of agency's does, at home, and asks `POST /item-filings`, `POST
  /item-rewrites`, `POST /job-stops`, `POST /job-moves` or `POST /job-reviews` (agency's `docs/api.md`, 「assignments
  and jobs」). So a filing from a node reaches the item with the same room and the same words as one filed at home,
  and a stop, a move and a review are made whoever or whatever the supervisor's send was answering. Its answer is
  the route's answer; a refusal is a failed call carrying the route's status, code and sentence.
- **The pipeline's deployment places it** and registers it for the service `agency`, whose namespace and capability
  it goes by.
