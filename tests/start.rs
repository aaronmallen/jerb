use std::{
  error::Error,
  sync::{Arc, Mutex},
  time::Duration,
};

use jerb::{Json, Router, Settings, State};

#[path = "../src/backend/sql/databases.rs"]
mod databases;

type Seen = Arc<Mutex<Vec<String>>>;

#[jerb::job]
async fn greet(State(seen): State<Seen>, Json(name): Json<String>) -> Result<(), Box<dyn Error + Send + Sync>> {
  seen.lock().unwrap().push(name);
  Ok(())
}

#[jerb::job]
async fn explode() -> Result<(), Box<dyn Error + Send + Sync>> {
  panic!("boom")
}

#[jerb::job]
async fn slow(State(seen): State<Seen>) -> Result<(), Box<dyn Error + Send + Sync>> {
  seen.lock().unwrap().push("start".into());
  tokio::time::sleep(Duration::from_millis(200)).await;
  seen.lock().unwrap().push("end".into());
  Ok(())
}

fn settings(extra: &str) -> Settings {
  toml::from_str(&format!("backend = \"sqlite\"\nurl = \"sqlite::memory:\"\n{extra}")).unwrap()
}

mod stop {
  use pretty_assertions::assert_eq;

  use super::*;

  const EVERY_SECOND: &str = "[schedules.tick]\ncron = \"* * * * * *\"\njob = \"greet\"\nargs = \"tick\"";

  async fn client(url: &str, extra: &str) -> (jerb::Client, Seen) {
    let seen = Seen::default();
    let settings = toml::from_str(&format!("backend = \"sqlite\"\nurl = \"{url}\"\n{extra}")).unwrap();
    let client = jerb::start(settings, Router::new().with_state(seen.clone()))
      .await
      .unwrap();
    (client, seen)
  }

  async fn until(done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
      while !done() {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();
  }

  #[tokio::test]
  async fn it_answers_false_at_the_limit_while_a_job_runs() {
    let (client, seen) = client(&databases::sqlite(), "").await;
    slow::enqueue(&client, ()).await.unwrap();
    until(|| !seen.lock().unwrap().is_empty()).await;

    assert!(!client.stop(Duration::from_millis(20)).await);

    assert_eq!(*seen.lock().unwrap(), vec!["start"]);
    assert!(client.stop(Duration::from_secs(10)).await);
  }

  #[test]
  fn it_leaves_no_queue_paused_when_the_process_dies_during_the_wait() {
    let url = databases::sqlite();
    let runtime = || {
      tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
    };
    let killed = runtime();
    killed.block_on(async {
      let (client, seen) = client(&url, "").await;
      slow::enqueue(&client, ()).await.unwrap();
      until(|| !seen.lock().unwrap().is_empty()).await;
      assert!(!client.stop(Duration::from_millis(20)).await);
      greet::enqueue(&client, "ada".into()).await.unwrap();
    });
    killed.shutdown_background();

    runtime().block_on(async {
      let (client, seen) = client(&url, "").await;
      until(|| *seen.lock().unwrap() == ["ada"]).await;
      assert_eq!(client.paused().await.unwrap(), Vec::<String>::new());
    });
  }

  #[tokio::test]
  async fn it_saves_a_running_job_as_finished_before_it_answers() {
    let (client, seen) = client(&databases::sqlite(), "").await;
    let id = slow::enqueue(&client, ()).await.unwrap();
    until(|| !seen.lock().unwrap().is_empty()).await;

    assert!(client.stop(Duration::from_secs(10)).await);

    let finished: Vec<_> = client.completed(10).await.unwrap().iter().map(|job| job.id()).collect();
    assert_eq!(finished, vec![id]);
  }

  #[tokio::test]
  async fn it_stops_the_jobs_and_schedules_of_this_process_only() {
    let url = databases::sqlite();
    let (stopped, before) = client(&url, EVERY_SECOND).await;
    until(|| !before.lock().unwrap().is_empty()).await;

    assert!(stopped.stop(Duration::from_secs(10)).await);
    let ran = before.lock().unwrap().len();
    let stored = stopped.completed(100).await.unwrap().len();
    greet::enqueue(&stopped, "ada".into()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;

    assert_eq!(before.lock().unwrap().len(), ran);
    assert_eq!(stopped.completed(100).await.unwrap().len(), stored);
    assert_eq!(stopped.queued().await.unwrap().len(), 1);
    let (_other, after) = client(&url, EVERY_SECOND).await;
    until(|| {
      let after = after.lock().unwrap();
      after.iter().any(|name| name == "ada") && after.iter().any(|name| name == "tick")
    })
    .await;
  }
}

mod start_on {
  use pretty_assertions::assert_eq;
  use sea_orm::Database;

  use super::*;

  databases::on_each_database!(it_runs_jobs_on_the_connection_alone);

  async fn it_runs_jobs_on_the_connection_alone(url: String) {
    let seen = Seen::default();
    let db = Database::connect(&url).await.unwrap();
    let settings = toml::from_str("backend = \"sqlite\"\nurl = \"sqlite:///no/such/dir/jerb.db\"").unwrap();
    let client = jerb::start_on(db.clone(), settings, Router::new().with_state(seen.clone()))
      .await
      .unwrap();

    let id = greet::enqueue(&client, "ada".into()).await.unwrap();

    tokio::time::timeout(Duration::from_secs(20), async {
      while client.completed(1).await.unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
    })
    .await
    .unwrap();
    assert_eq!(client.completed(1).await.unwrap()[0].id(), id);
    assert_eq!(*seen.lock().unwrap(), vec!["ada".to_string()]);
    db.close().await.unwrap();
    assert!(client.completed(1).await.is_err());
  }
}

mod keep_finished {
  use pretty_assertions::assert_eq;

  use super::*;

  databases::on_each_database!(it_deletes_finished_jobs_past_the_limit_only_when_set);

  async fn it_deletes_finished_jobs_past_the_limit_only_when_set(url: String) {
    let backend = url.split_once(':').unwrap().0.to_owned();
    let start = async |extra: &str| {
      let settings = toml::from_str(&format!("backend = \"{backend}\"\nurl = \"{url}\"\n{extra}")).unwrap();
      jerb::start(settings, Router::new().with_state(Seen::default()))
        .await
        .unwrap()
    };
    let completed = async |client: &jerb::Client| client.completed(10).await.unwrap().len();
    let keeping = start("").await;
    greet::enqueue(&keeping, "ada".into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
      while completed(&keeping).await == 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
    })
    .await
    .unwrap();

    let hour = start("keep_finished = 3600").await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(completed(&hour).await, 1);

    let second = start("keep_finished = 1").await;
    tokio::time::timeout(Duration::from_secs(20), async {
      while completed(&second).await > 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
    })
    .await
    .unwrap();
  }
}

mod start {
  use pretty_assertions::assert_eq;

  use super::*;

  #[tokio::test]
  async fn it_errors_when_a_job_takes_another_state_type() {
    let error = jerb::start(settings(""), Router::new().with_state(7_u8))
      .await
      .err()
      .unwrap();

    assert!(matches!(error, jerb::Error::State("greet")));
  }

  #[tokio::test]
  async fn it_errors_when_a_schedule_names_a_job_no_fn_defines() {
    let settings = settings("[schedules.nightly]\ncron = \"0 0 * * *\"\njob = \"missing\"");

    let error = jerb::start(settings, Router::new().with_state(Seen::default()))
      .await
      .err()
      .unwrap();

    assert!(matches!(error, jerb::Error::UnknownJob(name) if name == "missing"));
  }

  #[cfg(not(feature = "redis"))]
  #[tokio::test]
  async fn it_errors_when_the_backend_is_not_built_in() {
    let settings: Settings = toml::from_str("backend = \"redis\"\nurl = \"redis://localhost\"").unwrap();

    let error = jerb::start(settings, Router::new().with_state(Seen::default()))
      .await
      .err()
      .unwrap();

    assert!(matches!(error, jerb::Error::Unsupported(jerb::BackendType::Redis)));
  }

  #[tokio::test]
  async fn it_errors_when_the_settings_name_a_job_no_fn_defines() {
    let error = jerb::start(settings("[jobs.missing]"), Router::new().with_state(Seen::default()))
      .await
      .err()
      .unwrap();

    assert!(matches!(error, jerb::Error::UnknownJob(name) if name == "missing"));
  }

  #[tokio::test]
  async fn it_runs_an_enqueued_job_with_its_state_and_args() {
    let seen = Seen::default();
    let client = jerb::start(settings(""), Router::new().with_state(seen.clone()))
      .await
      .unwrap();

    greet::enqueue(&client, "ada".into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
      while seen.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();

    assert_eq!(*seen.lock().unwrap(), vec!["ada".to_string()]);
  }

  #[tokio::test]
  async fn it_keeps_a_worker_running_after_its_job_panics() {
    let seen = Seen::default();
    let client = jerb::start(
      settings("concurrency = 1\n[jobs.explode]\nretries = 0"),
      Router::new().with_state(seen.clone()),
    )
    .await
    .unwrap();

    explode::enqueue(&client, ()).await.unwrap();
    greet::enqueue(&client, "ada".into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
      while seen.lock().unwrap().is_empty() || *client.workers()[0].busy() > 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();

    let dead = client.dead().await.unwrap();
    assert_eq!(
      dead.iter().map(|job| job.error().as_deref()).collect::<Vec<_>>(),
      vec![Some("boom")]
    );
  }

  #[tokio::test]
  async fn it_never_runs_more_jobs_on_a_queue_than_its_workers() {
    let seen = Seen::default();
    let settings = settings("[jobs.slow]\nqueue = \"slow\"\n[workers]\nslow = 2");
    let client = jerb::start(settings, Router::new().with_state(seen.clone()))
      .await
      .unwrap();

    for _ in 0..6 {
      slow::enqueue(&client, ()).await.unwrap();
    }
    let slow = || {
      client
        .workers()
        .into_iter()
        .find(|queue| queue.queue() == "slow")
        .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
      while seen.lock().unwrap().iter().filter(|event| *event == "end").count() < 6 || *slow().busy() > 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();

    let (mut running, mut most) = (0, 0);
    for event in seen.lock().unwrap().iter() {
      running += if event == "start" { 1 } else { -1 };
      most = most.max(running);
    }
    assert_eq!((most, *slow().configured()), (2, 2));
  }

  #[cfg(feature = "redis")]
  #[tokio::test]
  async fn it_runs_an_enqueued_job_on_redis() {
    let Ok(url) = std::env::var("JERB_TEST_REDIS_URL") else {
      return;
    };
    let seen = Seen::default();
    let settings = toml::from_str(&format!("backend = \"redis\"\nurl = \"{url}\"")).unwrap();
    let client = jerb::start(settings, Router::new().with_state(seen.clone()))
      .await
      .unwrap();
    let name = format!("{:?}", std::time::SystemTime::now());

    greet::enqueue(&client, name.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
      while !seen.lock().unwrap().contains(&name) {
        tokio::time::sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .unwrap();
  }
}
