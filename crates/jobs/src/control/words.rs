//! Words said to a job or a repository's worker (docs/api.md, 「assignments and jobs」 and 「repositories,
//! prefix-checks and room-holdings」): a job's, by its id, kept until a send of it takes them; and the
//! repository's, which finds the job running in one of its checkouts or, where none runs there, carries the words
//! in a send of the worker's own (docs/agent-control.md, 「Words that arrive while a send is working」, 「Words for
//! a running job」 and 「Words said to a worker」).

use axum::http::{Method, StatusCode};
use axum::response::Response;

use crate::words;
use agency_server::control::{Call, Refused, Route, answer};

use bmo_agency_client::WordsSent;

/// Words said to a job by its id, answered with what became of them (docs/api.md, 「assignments and jobs」).
pub struct JobWords;

impl Route for JobWords {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/jobs/{jobId}/words";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let id = call
      .param("jobId")
      .unwrap_or_default()
      .parse::<i64>()
      .map_err(|_| Refused::new(StatusCode::BAD_REQUEST, "jobId is a number").with_field("jobId"))?;
    let ask = words::asked(call.body().await?)?;
    let sent: WordsSent = words::to_job_named(call.shared_ground(), id, ask).await?;

    Ok(answer(StatusCode::CREATED, serde_json::json!(sent)))
  }
}

agency_server::moved!(JobWords);

/// Words said to a repository's worker, answered with what became of them.
pub struct RepositoryWords;

impl Route for RepositoryWords {
  const METHOD: Method = Method::POST;
  const PATH: &'static str = "/repositories/{repositoryName}/words";

  async fn answer(&self, mut call: Call) -> Result<Response, Refused> {
    let repository = call.param("repositoryName").unwrap_or_default().to_owned();
    let ask = words::asked(call.body().await?)?;
    let sent: WordsSent = words::to_repository(call.shared_ground(), &repository, ask).await?;

    Ok(answer(StatusCode::CREATED, serde_json::json!(sent)))
  }
}

agency_server::moved!(RepositoryWords);
