use std::{
  sync::atomic::{AtomicU64, Ordering},
  time::{SystemTime, UNIX_EPOCH},
};

use sea_orm::{ConnectionTrait, Database};

static DATABASES: AtomicU64 = AtomicU64::new(0);

/// Runs each named `async fn(url: String)` of the calling module on a new, empty MySQL, Postgres and SQLite database.
/// Skips a server whose `JERB_TEST_*_URL` is not set. The calling module has to name this one `databases`.
#[allow(unused_macros)]
macro_rules! on_each_database {
  ($($test:ident),+ $(,)?) => {
    mod mysql {
      $(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
          if let Some(url) = super::databases::mysql().await {
            super::$test(url).await;
          }
        }
      )+
    }

    mod postgres {
      $(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
          if let Some(url) = super::databases::postgres().await {
            super::$test(url).await;
          }
        }
      )+
    }

    mod sqlite {
      $(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $test() {
          super::$test(super::databases::sqlite()).await;
        }
      )+
    }
  };
}

#[allow(unused_imports)]
pub(crate) use on_each_database;

pub(crate) async fn mysql() -> Option<String> {
  let server = std::env::var("JERB_TEST_MYSQL_URL").ok()?;
  let name = create(&server).await;
  Some(format!("{server}/{name}"))
}

pub(crate) async fn postgres() -> Option<String> {
  let url = std::env::var("JERB_TEST_POSTGRES_URL").ok()?;
  let name = create(&url).await;
  let (server, _) = url.rsplit_once('/').unwrap();
  Some(format!("{server}/{name}"))
}

pub(crate) fn sqlite() -> String {
  format!(
    "sqlite://{}?mode=rwc",
    std::env::temp_dir().join(format!("{}.db", name())).display()
  )
}

async fn create(server: &str) -> String {
  let name = name();
  Database::connect(server)
    .await
    .unwrap()
    .execute_unprepared(&format!("CREATE DATABASE {name}"))
    .await
    .unwrap();
  name
}

fn name() -> String {
  format!(
    "jerb_test_{}_{}_{}",
    std::process::id(),
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos(),
    DATABASES.fetch_add(1, Ordering::Relaxed)
  )
}
