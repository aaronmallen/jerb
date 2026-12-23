/// Where a job stands when a backend reads it. Each state has a list on [`Client`](crate::Client), and the
/// jobs in that list have that state.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JobState {
  /// The job ran out of retries and sits in the dead set.
  Dead,
  /// The job finished.
  Finished,
  /// The job is pending and its time has come.
  Queued,
  /// The job waits to run again after a failed run.
  Retrying,
  /// A worker holds the job.
  Running,
  /// The job was pushed for a later time that has not come.
  Scheduled,
}

impl JobState {
  pub(crate) const fn waiting(attempt: u32) -> Self {
    if attempt > 0 { Self::Retrying } else { Self::Scheduled }
  }
}
