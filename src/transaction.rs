use std::{
  error::Error,
  time::{Duration, SystemTime},
};

use async_trait::async_trait;
use sea_orm::DatabaseTransaction;
use serde_json::Value;

use crate::{Enqueue, Settings, backend::Backend};

/// Enqueues jobs inside a transaction the app holds, made with [`Client::in_transaction`](crate::Client::in_transaction).
///
/// No worker sees a job before the transaction commits, and a rollback leaves no job.
pub struct Transaction<'a> {
  backend: &'a dyn Backend,
  settings: &'a Settings,
  txn: &'a DatabaseTransaction,
}

impl<'a> Transaction<'a> {
  pub(crate) const fn new(backend: &'a dyn Backend, settings: &'a Settings, txn: &'a DatabaseTransaction) -> Self {
    Self {
      backend,
      settings,
      txn,
    }
  }

  /// Does what [`Client::enqueue_at`](crate::Client::enqueue_at) does, inside the transaction.
  pub async fn enqueue_at(&self, at: SystemTime, name: &str, args: Value) -> Result<i64, Box<dyn Error + Send + Sync>> {
    Ok(
      self
        .backend
        .push_in(self.txn, self.settings.job(name).queue(), name, args, Some(at), false)
        .await?,
    )
  }

  /// Does what [`Client::enqueue_in`](crate::Client::enqueue_in) does, inside the transaction. The delay counts from
  /// this call, not from the commit.
  pub async fn enqueue_in(
    &self,
    delay: Duration,
    name: &str,
    args: Value,
  ) -> Result<i64, Box<dyn Error + Send + Sync>> {
    self.enqueue_at(SystemTime::now() + delay, name, args).await
  }
}

#[async_trait]
impl Enqueue for Transaction<'_> {
  async fn enqueue(&self, name: &str, args: Value) -> Result<i64, Box<dyn Error + Send + Sync>> {
    let job = self.settings.job(name);
    Ok(
      self
        .backend
        .push_in(self.txn, job.queue(), name, args, None, job.unique())
        .await?,
    )
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend, TransactionTrait};
  use serde_json::json;

  use super::*;
  use crate::{
    Client,
    backend::{Sql, databases},
  };

  async fn open(url: &str) -> (Client, Arc<Sql>, DatabaseConnection) {
    let mut options = ConnectOptions::new(url);
    options.max_connections(4);
    let db = Database::connect(options).await.unwrap();
    let backend = Arc::new(Sql::on(db.clone()).await.unwrap());
    let settings =
      toml::from_str("backend = \"sqlite\"\nurl = \"\"\n[jobs.send_email]\nqueue = \"mailers\"\nunique = true")
        .unwrap();
    (Client::new(backend.clone(), settings), backend, db)
  }

  mod transaction {
    use super::*;

    mod enqueue {
      use pretty_assertions::assert_eq;

      use super::*;

      databases::on_each_database!(
        it_leaves_one_job_when_two_transactions_enqueue_the_same_unique_job,
        it_leaves_no_job_after_a_rollback,
        it_holds_a_pending_unique_job_until_the_commit,
        it_shows_workers_the_job_after_the_commit,
      );

      async fn it_holds_a_pending_unique_job_until_the_commit(url: String) {
        let (client, backend, db) = open(&url).await;
        if db.get_database_backend() == DbBackend::Sqlite {
          return;
        }
        let first = client.enqueue("send_email", json!("ada")).await.unwrap();
        let txn = db.begin().await.unwrap();

        let second = client
          .in_transaction(&txn)
          .enqueue("send_email", json!("ada"))
          .await
          .unwrap();

        assert_eq!(second, first);
        assert_eq!(backend.claim(&["mailers"]).await.unwrap(), None);
        txn.commit().await.unwrap();
        assert_eq!(
          backend.claim(&["mailers"]).await.unwrap().map(|job| job.id()),
          Some(first)
        );
      }

      async fn it_leaves_no_job_after_a_rollback(url: String) {
        let (client, backend, db) = open(&url).await;
        let txn = db.begin().await.unwrap();
        let id = client
          .in_transaction(&txn)
          .enqueue("send_email", json!("ada"))
          .await
          .unwrap();

        txn.rollback().await.unwrap();

        assert_eq!(backend.find(id).await.unwrap(), None);
        assert_eq!(backend.claim(&["mailers"]).await.unwrap(), None);
      }

      async fn it_leaves_one_job_when_two_transactions_enqueue_the_same_unique_job(url: String) {
        let (client, backend, db) = open(&url).await;
        let first = db.begin().await.unwrap();
        let second = db.begin().await.unwrap();
        if db.get_database_backend() != DbBackend::Sqlite {
          second
            .execute_unprepared("SELECT COUNT(*) FROM jerb_jobs")
            .await
            .unwrap();
        }
        let id = client
          .in_transaction(&first)
          .enqueue("send_email", json!("ada"))
          .await
          .unwrap();
        let other = tokio::spawn({
          let client = client.clone();
          async move {
            let id = client
              .in_transaction(&second)
              .enqueue("send_email", json!("ada"))
              .await
              .unwrap();
            second.commit().await.unwrap();
            id
          }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!other.is_finished());

        first.commit().await.unwrap();

        assert_eq!(other.await.unwrap(), id);
        let queued: Vec<_> = backend.queued().await.unwrap().iter().map(|job| job.id()).collect();
        assert_eq!(queued, vec![id]);
      }

      async fn it_shows_workers_the_job_after_the_commit(url: String) {
        let (client, backend, db) = open(&url).await;
        let txn = db.begin().await.unwrap();
        let id = client
          .in_transaction(&txn)
          .enqueue("send_email", json!("ada"))
          .await
          .unwrap();
        assert_eq!(backend.queued().await.unwrap(), Vec::new());
        if db.get_database_backend() != DbBackend::Sqlite {
          assert_eq!(backend.claim(&["mailers"]).await.unwrap(), None);
        }

        txn.commit().await.unwrap();

        let job = backend.claim(&["mailers"]).await.unwrap().unwrap();
        assert_eq!((job.id(), job.args()), (id, &json!("ada")));
        assert_eq!(backend.claim(&["mailers"]).await.unwrap(), None);
      }

      #[cfg(feature = "redis")]
      #[tokio::test]
      async fn it_errors_on_redis() {
        let Ok(url) = std::env::var("JERB_TEST_REDIS_URL") else {
          return;
        };
        let (_, _, db) = open(&databases::sqlite()).await;
        let backend = Arc::new(crate::backend::Redis::connect(&url).await.unwrap());
        let client = Client::new(backend, toml::from_str("backend = \"redis\"\nurl = \"\"").unwrap());
        let txn = db.begin().await.unwrap();

        let error = client
          .in_transaction(&txn)
          .enqueue("send_email", json!("ada"))
          .await
          .unwrap_err();

        assert_eq!(
          error.to_string(),
          "the backend does not support enqueuing in a transaction"
        );
      }
    }

    mod enqueue_in {
      use pretty_assertions::assert_eq;

      use super::*;

      databases::on_each_database!(it_holds_the_job_until_the_delay_passes);

      async fn it_holds_the_job_until_the_delay_passes(url: String) {
        let (client, backend, db) = open(&url).await;
        let txn = db.begin().await.unwrap();
        let id = client
          .in_transaction(&txn)
          .enqueue_in(Duration::from_secs(60), "send_email", json!("ada"))
          .await
          .unwrap();

        txn.commit().await.unwrap();

        assert_eq!(backend.claim(&["mailers"]).await.unwrap(), None);
        let scheduled: Vec<_> = backend.scheduled().await.unwrap().iter().map(|job| job.id()).collect();
        assert_eq!(scheduled, vec![id]);
      }
    }
  }
}
