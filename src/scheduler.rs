use std::{str::FromStr, sync::Arc, time::Duration};

use chrono::Utc;
use croner::Cron;

use crate::{
  Error, Schedule, Settings,
  backend::Backend,
  stop::{Stop, Stopped},
};

/// The cron `schedule` fires on: the one set in the store, or the one in the settings when the store holds none that
/// parses.
pub(crate) async fn cron(backend: &dyn Backend, name: &str, schedule: &Schedule) -> Result<(String, Cron), Error> {
  if let Some(set) = backend.schedule_cron(name).await?
    && let Ok(cron) = Cron::from_str(&set)
  {
    return Ok((set, cron));
  }
  let cron = parse(name, schedule.cron())?;
  Ok((schedule.cron().clone(), cron))
}

pub(crate) fn parse(name: &str, cron: &str) -> Result<Cron, Error> {
  Cron::from_str(cron).map_err(|source| Error::Cron(name.to_owned(), source))
}

/// Spawns a task for each schedule in `settings`. Each reads its cron from the store again when `stop` wakes it, and at
/// least every 30 seconds.
pub(crate) fn start(backend: Arc<dyn Backend>, settings: &Settings, stop: &Stop) -> Result<(), Error> {
  let mut crons = Vec::new();
  for (name, schedule) in settings.schedules() {
    crons.push((name.clone(), schedule.clone(), parse(name, schedule.cron())?));
  }
  for (name, schedule, cron) in crons {
    let queue = settings.job(schedule.job()).queue().clone();
    tokio::spawn(fire(backend.clone(), name, schedule, cron, queue, stop.watch()));
  }
  Ok(())
}

async fn fire(
  backend: Arc<dyn Backend>,
  name: String,
  schedule: Schedule,
  mut planned: Cron,
  queue: String,
  mut stopped: Stopped,
) {
  let mut since = Utc::now();
  while !stopped.is_stopped() {
    stopped.see();
    if let Ok((_, cron)) = cron(&*backend, &name, &schedule).await
      && cron != planned
    {
      planned = cron;
      since = Utc::now();
    }
    let next = planned.find_next_occurrence(&since, false).ok();
    let longest = Duration::from_secs(30);
    let wait = next.map_or(longest, |next| (next - Utc::now()).to_std().unwrap_or_default());
    if stopped.sleep_or_wake(wait.min(longest)).await
      && wait <= longest
      && let Some(next) = next
    {
      let _ = backend
        .fire(&name, next.timestamp(), &queue, schedule.job(), schedule.args().clone())
        .await;
      since = Utc::now().max(next);
    }
  }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
  use serde_json::{Value, json};

  use super::*;
  use crate::{
    Client,
    backend::{Sql, databases},
  };

  async fn backend() -> Arc<Sql> {
    Arc::new(Sql::connect("sqlite::memory:").await.unwrap())
  }

  async fn claimed(backend: &Sql, queue: &str) -> Vec<(String, Value)> {
    let mut jobs = Vec::new();
    while let Some(job) = backend.claim(&[queue]).await.unwrap() {
      jobs.push((job.name().clone(), job.args().clone()));
    }
    jobs
  }

  fn settings(cron: &str) -> Settings {
    toml::from_str(&format!(
      r#"
        backend = "sqlite"
        url = "sqlite::memory:"

        [jobs.send_email]
        queue = "mailers"

        [schedules.digest]
        cron = "{cron}"
        job = "send_email"
        args = {{ to = "team" }}
      "#
    ))
    .unwrap()
  }

  mod start {
    use pretty_assertions::assert_eq;

    use super::*;

    #[tokio::test]
    async fn it_enqueues_the_job_with_its_args_on_each_fire() {
      let backend = backend().await;
      start(backend.clone(), &settings("* * * * * *"), &Stop::new()).unwrap();

      tokio::time::sleep(Duration::from_millis(2500)).await;

      let jobs = claimed(&backend, "mailers").await;
      assert!((2..=3).contains(&jobs.len()), "{jobs:?}");
      assert_eq!(jobs[0], ("send_email".to_string(), json!({ "to": "team" })));
    }

    #[tokio::test]
    async fn it_enqueues_each_fire_once_with_several_processes_running() {
      let backend = backend().await;
      for _ in 0..3 {
        start(backend.clone(), &settings("* * * * * *"), &Stop::new()).unwrap();
      }

      tokio::time::sleep(Duration::from_millis(2500)).await;

      let jobs = claimed(&backend, "mailers").await;
      assert!((2..=3).contains(&jobs.len()), "{jobs:?}");
    }

    #[tokio::test]
    async fn it_errors_when_a_cron_expression_does_not_parse() {
      let error = start(backend().await, &settings("not a cron"), &Stop::new()).unwrap_err();

      assert!(matches!(error, Error::Cron(name, _) if name == "digest"));
    }

    #[tokio::test]
    async fn it_enqueues_nothing_while_the_schedule_is_off_and_resumes_when_on() {
      let backend = backend().await;
      backend.set_schedule_enabled("digest", false).await.unwrap();
      start(backend.clone(), &settings("* * * * * *"), &Stop::new()).unwrap();

      tokio::time::sleep(Duration::from_millis(1500)).await;
      assert_eq!(claimed(&backend, "mailers").await, Vec::new());

      backend.set_schedule_enabled("digest", true).await.unwrap();
      tokio::time::sleep(Duration::from_millis(1500)).await;
      let jobs = claimed(&backend, "mailers").await;
      assert!((1..=2).contains(&jobs.len()), "{jobs:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn it_fires_on_a_cron_another_process_set_within_a_minute() {
      let url = databases::sqlite();
      let yearly = settings("0 0 1 1 *");
      let backend = Arc::new(Sql::connect(&url).await.unwrap());
      let client = Client::new(backend.clone(), yearly.clone());
      let other = Stop::new();
      start(Arc::new(Sql::connect(&url).await.unwrap()), &yearly, &other).unwrap();
      tokio::time::sleep(Duration::from_millis(200)).await;

      client.set_schedule_cron("digest", "* * * * * *").await.unwrap();
      tokio::time::sleep(Duration::from_secs(60)).await;
      assert!(!claimed(&backend, "mailers").await.is_empty());

      start(backend.clone(), &yearly, client.stopping()).unwrap();
      tokio::time::sleep(Duration::from_millis(1500)).await;
      claimed(&backend, "mailers").await;
      tokio::time::sleep(Duration::from_millis(3000)).await;
      let jobs = claimed(&backend, "mailers").await;
      assert!((2..=4).contains(&jobs.len()), "{jobs:?}");
    }

    #[tokio::test]
    async fn it_skips_fires_missed_while_no_process_ran() {
      let backend = backend().await;
      let hour_ago = Utc::now().timestamp() - 3600;
      backend
        .fire("digest", hour_ago, "old", "send_email", Value::Null)
        .await
        .unwrap();
      start(backend.clone(), &settings("* * * * * *"), &Stop::new()).unwrap();

      tokio::time::sleep(Duration::from_millis(1500)).await;

      let jobs = claimed(&backend, "mailers").await;
      assert!((1..=2).contains(&jobs.len()), "{jobs:?}");
    }
  }
}
