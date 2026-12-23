use std::{
  any::{Any, TypeId},
  backtrace::Backtrace,
  collections::HashMap,
  error::Error as StdError,
  future::poll_fn,
  panic::{AssertUnwindSafe, catch_unwind},
  pin::pin,
  sync::Arc,
  task::Poll,
  time::{Duration, SystemTime},
};

#[cfg(feature = "redis")]
use crate::backend::Redis;
#[cfg(any(feature = "mysql", feature = "postgres", feature = "sqlite"))]
use crate::backend::Sql;
use crate::{
  BackendType, Client, Error, JobSettings, Next, Router, Run, Schedule, Settings,
  backend::{self, Backend, Job},
  busy::Busy,
  queues::Queues,
  scheduler,
  stop::Stopped,
};

/// Checks `router` against `settings`, connects to the store the settings pick and spawns onto the running tokio
/// runtime a scheduler for each of the settings' schedules, as many shared workers as their concurrency and as many
/// workers as each queue in their `workers` names. Returns a [`Client`] that enqueues onto the same
/// store.
///
/// Fails when a job takes a `State` type other than the router's, when the settings name a job no fn defines, when
/// the settings pick a store whose Cargo feature is off, when the store cannot be reached, or when a schedule's cron
/// expression does not parse.
pub async fn start<S: Any + Send + Sync>(settings: Settings, router: Router<S>) -> Result<Client, Error> {
  check(&settings, &router)?;
  let backend = connect(&settings).await?;
  spawn(backend, settings, router)
}

/// Does what [`start`] does on `db`, a SeaORM connection the app holds, and opens no other. The app sets the size of
/// the pool, its waits and, on SQLite, its options, such as the busy timeout. Jerb ignores the `backend` and `url` in
/// the settings, and creates or updates its tables in the database `db` points at.
///
/// Fails when [`start`] would.
#[cfg(any(feature = "mysql", feature = "postgres", feature = "sqlite"))]
pub async fn start_on<S: Any + Send + Sync>(
  db: sea_orm::DatabaseConnection,
  settings: Settings,
  router: Router<S>,
) -> Result<Client, Error> {
  check(&settings, &router)?;
  spawn(Arc::new(Sql::on(db).await?), settings, router)
}

fn spawn<S: Any + Send + Sync>(
  backend: Arc<dyn Backend>,
  settings: Settings,
  router: Router<S>,
) -> Result<Client, Error> {
  let client = Client::new(backend.clone(), settings.clone());
  scheduler::start(backend.clone(), &settings, client.stopping())?;
  if let Some(keep) = settings.keep_finished() {
    tokio::spawn(prune(backend.clone(), keep, client.stopping().watch()));
  }
  let router = Arc::new(router);
  let shared = Arc::new(settings.clone());
  let spawn = |weights: HashMap<String, u32>, count: usize| {
    if weights.is_empty() {
      return;
    }
    for _ in 0..count {
      tokio::spawn(work(
        backend.clone(),
        router.clone(),
        shared.clone(),
        client.busy(),
        weights.clone(),
        client.stopping().watch(),
      ));
    }
  };
  spawn(
    settings
      .queues()
      .iter()
      .filter(|(name, _)| !settings.workers().contains_key(*name))
      .map(|(name, &weight)| (name.clone(), weight))
      .collect(),
    settings.concurrency(),
  );
  for (name, &count) in settings.workers() {
    spawn(HashMap::from([(name.clone(), 1)]), count);
  }
  Ok(client)
}

fn check<S: Any>(settings: &Settings, router: &Router<S>) -> Result<(), Error> {
  let state = TypeId::of::<S>();
  if let Some(route) = router
    .routes()
    .values()
    .find(|route| route.state().is_some_and(|taken| taken != state))
  {
    return Err(Error::State(route.name()));
  }
  let mut named = settings
    .jobs()
    .keys()
    .chain(settings.schedules().values().map(Schedule::job));
  match named.find(|name| !router.routes().contains_key(name.as_str())) {
    Some(name) => Err(Error::UnknownJob(name.clone())),
    None => Ok(()),
  }
}

async fn catch(
  job: impl Future<Output = Result<(), Box<dyn StdError + Send + Sync>>>,
) -> Result<(), Box<dyn StdError + Send + Sync>> {
  let mut job = pin!(job);
  poll_fn(|context| {
    catch_unwind(AssertUnwindSafe(|| job.as_mut().poll(context))).unwrap_or_else(|panic| {
      let message = panic
        .downcast_ref::<&str>()
        .map(ToString::to_string)
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "the job panicked".into());
      Poll::Ready(Err(message.into()))
    })
  })
  .await
}

async fn connect(settings: &Settings) -> Result<Arc<dyn Backend>, Error> {
  match settings.backend() {
    #[cfg(feature = "mysql")]
    BackendType::Mysql => Ok(Arc::new(Sql::connect(settings.url()).await?)),
    #[cfg(feature = "postgres")]
    BackendType::Postgres => Ok(Arc::new(Sql::connect(settings.url()).await?)),
    #[cfg(feature = "redis")]
    BackendType::Redis => Ok(Arc::new(Redis::connect(settings.url()).await?)),
    #[cfg(feature = "sqlite")]
    BackendType::Sqlite => Ok(Arc::new(Sql::connect(settings.url()).await?)),
    #[cfg(not(all(feature = "mysql", feature = "postgres", feature = "redis", feature = "sqlite")))]
    other => Err(Error::Unsupported(other)),
  }
}

async fn prune(backend: Arc<dyn Backend>, keep: Duration, mut stopped: Stopped) {
  let limit = 1000;
  while !stopped.is_stopped() {
    let before = SystemTime::now().checked_sub(keep).unwrap_or(SystemTime::UNIX_EPOCH);
    match backend.prune(before, limit).await {
      Ok(deleted) if deleted == limit => continue,
      Ok(_) => {}
      Err(error) => tracing::error!(%error, "could not delete old finished jobs"),
    }
    stopped.sleep(Duration::from_secs(60)).await;
  }
}

async fn run<S: Any + Send + Sync>(backend: &dyn Backend, router: &Router<S>, options: &JobSettings, job: Job) {
  let result = match router.routes().get(job.name().as_str()) {
    Some(route) => {
      let run = Run::new()
        .with_args(job.args().clone())
        .with_attempt(job.attempt())
        .with_id(job.id().to_string());
      let timeout = options.timeout();
      catch(async {
        let call = route.call(run.clone(), router.state());
        let job = Box::pin(async move {
          tokio::time::timeout(timeout, catch(call))
            .await
            .unwrap_or_else(|elapsed| Err(elapsed.into()))
        });
        Next::new(router.middleware(), route.name(), &run, job).run().await
      })
      .await
    }
    None => Err(format!("no fn defines job {}", job.name()).into()),
  };
  let id = job.id();
  let saved = match result {
    Ok(()) => save(|| backend.finish(id)).await,
    Err(error) => {
      let (error, backtrace) = (error.to_string(), Backtrace::force_capture().to_string());
      if job.attempt() < options.retries() {
        let at = SystemTime::now() + Duration::from_secs(u64::from(job.attempt()).pow(4) + 15);
        save(|| backend.retry(id, &error, &backtrace, at)).await
      } else {
        save(|| backend.fail(id, &error, &backtrace)).await
      }
    }
  };
  if let Err(error) = saved {
    tracing::error!(id, job = %job.name(), %error, "could not save the result of a job");
  }
}

async fn save<F: Future<Output = Result<(), backend::Error>>>(write: impl Fn() -> F) -> Result<(), backend::Error> {
  let mut wait = Duration::from_millis(100);
  loop {
    match write().await {
      Err(error) if !matches!(error, backend::Error::NotRunning(_)) && wait < Duration::from_secs(5) => {
        tokio::time::sleep(wait).await;
        wait *= 2;
      }
      saved => return saved,
    }
  }
}

async fn work<S: Any + Send + Sync>(
  backend: Arc<dyn Backend>,
  router: Arc<Router<S>>,
  settings: Arc<Settings>,
  busy: Arc<Busy>,
  weights: HashMap<String, u32>,
  mut stopped: Stopped,
) {
  let (shortest, longest) = (Duration::from_secs(1), Duration::from_secs(5));
  let mut idle = shortest;
  let mut queues = Queues::new(&weights);
  while !stopped.is_stopped() {
    let _ = backend.reclaim(&|name| settings.job(name).timeout()).await;
    match queues.claim(&*backend, &stopped).await {
      Ok(Some(job)) => {
        let _busy = busy.enter(job.queue());
        run(&*backend, &router, &settings.job(job.name()), job).await;
        idle = shortest;
      }
      _ => {
        stopped.sleep(idle).await;
        idle = longest.min(idle * 2);
      }
    }
  }
}

#[cfg(test)]
mod tests {
  use std::{
    error::Error,
    io::Read,
    sync::{
      Mutex,
      atomic::{AtomicU32, Ordering},
    },
  };

  use async_trait::async_trait;
  use serde_json::{Value, json};

  use super::*;
  use crate::{Attempt, Json, backend::JobState};

  struct Note(Arc<Mutex<Vec<String>>>);

  #[async_trait]
  impl crate::Middleware for Note {
    async fn call(&self, name: &str, run: &Run, next: Next<'_>) -> Result<(), Box<dyn Error + Send + Sync>> {
      self.0.lock().unwrap().push(format!("before {name} {}", run.id()));
      let result = next.run().await;
      self.0.lock().unwrap().push(format!("after {result:?}"));
      result
    }
  }

  struct Panic;

  #[async_trait]
  impl crate::Middleware for Panic {
    async fn call(&self, _name: &str, _run: &Run, _next: Next<'_>) -> Result<(), Box<dyn Error + Send + Sync>> {
      panic!("no middleware")
    }
  }

  /// The number of the claim that gets a job, and when each claim came.
  #[derive(Default)]
  struct Claims {
    at: Vec<tokio::time::Instant>,
    hit: usize,
  }

  #[derive(Default)]
  struct Spy(Mutex<Vec<String>>, AtomicU32, Mutex<Claims>);

  impl Spy {
    fn failing(times: u32) -> Self {
      Self(Mutex::default(), AtomicU32::new(times), Mutex::default())
    }
  }

  #[async_trait]
  impl Backend for Spy {
    async fn claim(&self, queues: &[&str]) -> Result<Option<Job>, backend::Error> {
      let mut claims = self.2.lock().unwrap();
      claims.at.push(tokio::time::Instant::now());
      let job = || {
        Job::new(
          7,
          queues[0].into(),
          "check_name".into(),
          json!("ada"),
          JobState::Running,
        )
      };
      Ok((claims.at.len() == claims.hit).then(job))
    }

    async fn completed(&self, _limit: u64) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn dead(&self) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn delete(&self, _id: i64) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn fail(&self, id: i64, error: &str, _backtrace: &str) -> Result<(), backend::Error> {
      self.0.lock().unwrap().push(format!("fail {id}: {error}"));
      Ok(())
    }

    async fn finish(&self, id: i64) -> Result<(), backend::Error> {
      let left = self.1.load(Ordering::Relaxed);
      if left > 0 {
        self.1.store(left - 1, Ordering::Relaxed);
        self.0.lock().unwrap().push(format!("cannot finish {id}"));
        return Err(backend::Error::Unsupported("finish"));
      }
      self.0.lock().unwrap().push(format!("finish {id}"));
      Ok(())
    }

    async fn fire(
      &self,
      _schedule: &str,
      _at: i64,
      _queue: &str,
      _name: &str,
      _args: Value,
    ) -> Result<Option<i64>, backend::Error> {
      Ok(None)
    }

    async fn fire_now(&self, _schedule: &str, _queue: &str, _name: &str, _args: Value) -> Result<i64, backend::Error> {
      Ok(0)
    }

    async fn last_run(
      &self,
      _schedule: &str,
    ) -> Result<Option<(std::time::SystemTime, backend::Outcome)>, backend::Error> {
      Ok(None)
    }

    async fn pause(&self, _queue: &str) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn paused(&self) -> Result<Vec<String>, backend::Error> {
      Ok(Vec::new())
    }

    async fn prune(&self, _before: SystemTime, _limit: u64) -> Result<u64, backend::Error> {
      Ok(0)
    }

    async fn push(&self, _queue: &str, _name: &str, _args: Value) -> Result<i64, backend::Error> {
      Ok(0)
    }

    async fn push_at(&self, _queue: &str, _name: &str, _args: Value, _at: SystemTime) -> Result<i64, backend::Error> {
      Ok(0)
    }

    async fn push_in(
      &self,
      _txn: &sea_orm::DatabaseTransaction,
      _queue: &str,
      _name: &str,
      _args: Value,
      _at: Option<SystemTime>,
      _unique: bool,
    ) -> Result<i64, backend::Error> {
      Ok(0)
    }

    async fn push_unique(&self, _queue: &str, _name: &str, _args: Value) -> Result<i64, backend::Error> {
      Ok(0)
    }

    async fn resume(&self, _queue: &str) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn retries(&self) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn find(&self, _id: i64) -> Result<Option<Job>, backend::Error> {
      Ok(None)
    }

    async fn queued(&self) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn running(&self) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn retry(&self, id: i64, error: &str, _backtrace: &str, at: SystemTime) -> Result<(), backend::Error> {
      let wait = at
        .duration_since(SystemTime::now())
        .unwrap_or_default()
        .as_secs_f64()
        .round();
      self.0.lock().unwrap().push(format!("retry {id} in {wait}s: {error}"));
      Ok(())
    }

    async fn reclaim(&self, _timeout: &(dyn for<'a> Fn(&'a str) -> Duration + Sync)) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn run_now(&self, _id: i64) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn schedule_cron(&self, _schedule: &str) -> Result<Option<String>, backend::Error> {
      Ok(None)
    }

    async fn schedule_enabled(&self, _schedule: &str) -> Result<bool, backend::Error> {
      Ok(true)
    }

    async fn scheduled(&self) -> Result<Vec<Job>, backend::Error> {
      Ok(Vec::new())
    }

    async fn set_schedule_cron(&self, _schedule: &str, _cron: Option<&str>) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn set_schedule_enabled(&self, _schedule: &str, _enabled: bool) -> Result<(), backend::Error> {
      Ok(())
    }

    async fn size(&self, _queue: &str) -> Result<u64, backend::Error> {
      Ok(0)
    }

    async fn stats(&self, _now: SystemTime) -> Result<backend::Stats, backend::Error> {
      Err(backend::Error::Unsupported("stats"))
    }
  }

  #[crate::job]
  async fn check_name(Json(name): Json<String>) -> Result<(), Box<dyn Error + Send + Sync>> {
    if name.is_empty() { Err("no name".into()) } else { Ok(()) }
  }

  #[crate::job]
  async fn hang() -> Result<(), Box<dyn Error + Send + Sync>> {
    tokio::time::sleep(Duration::from_secs(60)).await;
    Ok(())
  }

  #[crate::job]
  async fn panic_with(Json(message): Json<String>) -> Result<(), Box<dyn Error + Send + Sync>> {
    panic!("{message}")
  }

  #[crate::job]
  async fn pass_on_retry(Attempt(attempt): Attempt) -> Result<(), Box<dyn Error + Send + Sync>> {
    if attempt == 0 { Err("first try".into()) } else { Ok(()) }
  }

  mod run {
    use pretty_assertions::assert_eq;

    use super::*;

    async fn ran(name: &str, args: Value) -> Vec<String> {
      ran_with(
        Job::new(7, "default".into(), name.into(), args, JobState::Running),
        JobSettings::default(),
      )
      .await
    }

    async fn ran_with(job: Job, options: JobSettings) -> Vec<String> {
      let backend = Spy::default();

      run(&backend, &Router::new(), &options, job).await;

      backend.0.into_inner().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn it_reports_a_result_it_cannot_save() {
      let (mut events, writer) = std::io::pipe().unwrap();
      let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Mutex::new(writer))
        .finish();
      let guard = tracing::subscriber::set_default(subscriber);
      let job = Job::new(
        7,
        "default".into(),
        "check_name".into(),
        json!("ada"),
        JobState::Running,
      );

      run(&Spy::failing(u32::MAX), &Router::new(), &JobSettings::default(), job).await;
      drop(guard);

      let mut reported = String::new();
      events.read_to_string(&mut reported).unwrap();
      assert!(
        reported.contains(
          "ERROR jerb::start: could not save the result of a job id=7 job=check_name error=the backend does not support finish"
        ),
        "{reported}"
      );
    }

    #[tokio::test(start_paused = true)]
    async fn it_saves_a_result_again_when_the_store_fails_once() {
      let backend = Spy::failing(1);
      let job = Job::new(
        7,
        "default".into(),
        "check_name".into(),
        json!("ada"),
        JobState::Running,
      );

      run(&backend, &Router::new(), &JobSettings::default(), job).await;

      assert_eq!(*backend.0.lock().unwrap(), vec!["cannot finish 7", "finish 7"]);
    }

    #[tokio::test]
    async fn it_finishes_a_job_that_passes_on_a_retry() {
      let job = Job::new(
        7,
        "default".into(),
        "pass_on_retry".into(),
        json!(null),
        JobState::Running,
      )
      .with_attempt(1);

      assert_eq!(ran_with(job, JobSettings::default()).await, vec!["finish 7"]);
    }

    #[tokio::test]
    async fn it_finishes_a_job_that_succeeds() {
      assert_eq!(ran("check_name", json!("ada")).await, vec!["finish 7"]);
    }

    #[tokio::test]
    async fn it_keeps_the_backtrace_of_a_dead_job_whose_handler_returns_an_error() {
      let backend = backend::Sql::connect("sqlite::memory:").await.unwrap();
      backend.push("default", "check_name", json!("")).await.unwrap();
      let job = backend.claim(&["default"]).await.unwrap().unwrap();
      let options = toml::from_str("retries = 0").unwrap();

      run(&backend, &Router::new(), &options, job).await;

      let dead = backend.dead().await.unwrap().remove(0);
      assert!(dead.backtrace().as_deref().is_some_and(|trace| !trace.is_empty()));
      assert_eq!(dead.error().as_deref(), Some("no name"));
    }

    #[tokio::test]
    async fn it_keeps_the_backtrace_of_a_retried_job_whose_handler_returns_an_error() {
      let backend = backend::Sql::connect("sqlite::memory:").await.unwrap();
      backend.push("default", "check_name", json!("")).await.unwrap();
      let job = backend.claim(&["default"]).await.unwrap().unwrap();

      run(&backend, &Router::new(), &JobSettings::default(), job).await;

      let retry = backend.retries().await.unwrap().remove(0);
      assert!(retry.backtrace().as_deref().is_some_and(|trace| !trace.is_empty()));
      assert_eq!(retry.error().as_deref(), Some("no name"));
    }

    #[tokio::test]
    async fn it_moves_a_job_out_of_retries_to_the_dead_set() {
      let job = Job::new(7, "default".into(), "check_name".into(), json!(""), JobState::Running).with_attempt(2);
      let options = toml::from_str("retries = 2").unwrap();

      assert_eq!(ran_with(job, options).await, vec!["fail 7: no name"]);
    }

    #[tokio::test]
    async fn it_moves_a_job_that_panics_out_of_retries_to_the_dead_set() {
      let job = Job::new(
        7,
        "default".into(),
        "panic_with".into(),
        json!("boom"),
        JobState::Running,
      )
      .with_attempt(2);
      let options = toml::from_str("retries = 2").unwrap();

      assert_eq!(ran_with(job, options).await, vec!["fail 7: boom"]);
    }

    #[tokio::test]
    async fn it_retries_a_job_no_fn_defines() {
      assert_eq!(
        ran("missing", json!(null)).await,
        vec!["retry 7 in 15s: no fn defines job missing"]
      );
    }

    #[tokio::test]
    async fn it_retries_a_job_that_panics() {
      assert_eq!(ran("panic_with", json!("boom")).await, vec!["retry 7 in 15s: boom"]);
    }

    #[tokio::test]
    async fn it_retries_a_job_that_returns_an_error() {
      assert_eq!(ran("check_name", json!("")).await, vec!["retry 7 in 15s: no name"]);
    }

    #[tokio::test]
    async fn it_retries_a_job_that_runs_past_its_timeout() {
      let job = Job::new(7, "default".into(), "hang".into(), json!(null), JobState::Running);
      let options = toml::from_str("timeout = 0").unwrap();

      assert_eq!(
        ran_with(job, options).await,
        vec!["retry 7 in 15s: deadline has elapsed"]
      );
    }

    #[tokio::test]
    async fn it_retries_a_job_whose_middleware_panics() {
      let backend = Spy::default();
      let router = Router::new().with_middleware(Panic);
      let job = Job::new(
        7,
        "default".into(),
        "check_name".into(),
        json!("ada"),
        JobState::Running,
      );

      run(&backend, &router, &JobSettings::default(), job).await;

      assert_eq!(*backend.0.lock().unwrap(), vec!["retry 7 in 15s: no middleware"]);
    }

    #[tokio::test]
    async fn it_shows_the_middleware_a_panic_as_the_job_error() {
      let notes = Arc::default();
      let router = Router::new().with_middleware(Note(Arc::clone(&notes)));
      let job = Job::new(
        7,
        "default".into(),
        "panic_with".into(),
        json!("boom"),
        JobState::Running,
      );

      run(&Spy::default(), &router, &JobSettings::default(), job).await;

      assert_eq!(
        *notes.lock().unwrap(),
        vec!["before panic_with 7", "after Err(\"boom\")"]
      );
    }

    #[tokio::test]
    async fn it_runs_the_middleware_around_the_job() {
      let notes = Arc::default();
      let router = Router::new().with_middleware(Note(Arc::clone(&notes)));
      let job = Job::new(7, "default".into(), "check_name".into(), json!(""), JobState::Running);

      run(&Spy::default(), &router, &JobSettings::default(), job).await;

      assert_eq!(
        *notes.lock().unwrap(),
        vec!["before check_name 7", "after Err(\"no name\")"]
      );
    }

    #[tokio::test]
    async fn it_waits_longer_after_each_attempt() {
      let job = Job::new(7, "default".into(), "check_name".into(), json!(""), JobState::Running).with_attempt(2);

      assert_eq!(
        ran_with(job, JobSettings::default()).await,
        vec!["retry 7 in 31s: no name"]
      );
    }
  }

  mod work {
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::stop::Stop;

    #[tokio::test(start_paused = true)]
    async fn it_doubles_its_sleep_to_the_cap_and_resets_it_after_a_job() {
      let settings: Settings = toml::from_str("backend = \"sqlite\"\nurl = \"\"").unwrap();
      let backend = Arc::new(Spy::default());
      backend.2.lock().unwrap().hit = 6;
      let stop = Stop::new();
      let worker = work(
        backend.clone(),
        Arc::new(Router::new()),
        Arc::new(settings.clone()),
        Arc::new(Busy::new(&settings)),
        settings.queues().clone(),
        stop.watch(),
      );

      let _ = tokio::time::timeout(Duration::from_secs(25), worker).await;

      let at = &backend.2.lock().unwrap().at;
      let sleeps: Vec<_> = at.windows(2).map(|pair| (pair[1] - pair[0]).as_secs()).collect();
      assert_eq!(sleeps, vec![1, 2, 4, 5, 5, 0, 1, 2, 4]);
    }
  }

  mod start_on {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database};

    use super::*;
    use crate::{Enqueue, backend::databases};

    fn settings() -> Settings {
      toml::from_str("backend = \"sqlite\"\nurl = \"sqlite:///no/such/dir/jerb.db\"").unwrap()
    }

    #[tokio::test]
    async fn it_waits_for_the_sqlite_lock_as_long_as_the_connection_says() {
      let url = databases::sqlite();
      let mut options = ConnectOptions::new(&url);
      options.map_sqlx_sqlite_opts(|options| options.busy_timeout(Duration::from_millis(300)));
      let db = Database::connect(options).await.unwrap();
      let client = Client::new(Arc::new(Sql::on(db).await.unwrap()), settings());
      let mut single = ConnectOptions::new(&url);
      single.max_connections(1);
      let other = Database::connect(single).await.unwrap();
      other.execute_unprepared("BEGIN IMMEDIATE").await.unwrap();
      let before = std::time::Instant::now();

      let error = client.enqueue("check_name", json!("ada")).await.unwrap_err();

      let waited = before.elapsed();
      assert!(error.to_string().contains("database is locked"), "{error}");
      assert!(
        (Duration::from_millis(300)..Duration::from_secs(3)).contains(&waited),
        "{waited:?}"
      );
    }
  }
}
