use std::time::Duration;

use tokio::sync::watch;

/// Tells the tasks of one `start` to end, and waits for them.
pub(crate) struct Stop(watch::Sender<bool>);

impl Stop {
  pub(crate) fn new() -> Self {
    Self(watch::Sender::new(false))
  }

  /// Tells every task that holds a [`Stopped`] to end, and returns whether they all did within `limit`.
  pub(crate) async fn stop(&self, limit: Duration) -> bool {
    self.0.send_replace(true);
    tokio::time::timeout(limit, self.0.closed()).await.is_ok()
  }

  pub(crate) fn watch(&self) -> Stopped {
    Stopped(self.0.subscribe())
  }
}

/// One task's view of a [`Stop`]. The task counts as ended once this drops.
pub(crate) struct Stopped(watch::Receiver<bool>);

impl Stopped {
  pub(crate) fn is_stopped(&self) -> bool {
    *self.0.borrow()
  }

  /// Waits for `time` or the stop, whichever comes first, and returns whether the stop came.
  pub(crate) async fn sleep(&mut self, time: Duration) -> bool {
    let stopped = async {
      if self.0.wait_for(|stopped| *stopped).await.is_err() {
        std::future::pending::<()>().await;
      }
    };
    tokio::time::timeout(time, stopped).await.is_ok()
  }
}
