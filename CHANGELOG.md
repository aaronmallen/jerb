# Changelog

This file records each notable change to Jerb. It follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.2.0] - 2026-12-22

### Added

- `Client::set_schedule_cron` changes the cron a schedule fires on while the app runs, for every process on the store.
  `Client::reset_schedule_cron` goes back to the one in the settings. `ScheduleStatus::cron` gives the cron in use and
  `ScheduleStatus::default_cron` the one in the settings. Redis refuses both calls.
- `Client::in_transaction` enqueues a job inside a SeaORM transaction the app holds, now, at a time or after a delay.
  The job and the app's data are saved together or not at all. Redis has no such call.
- The `keep_finished` setting deletes finished jobs older than a number of seconds. Without it, Jerb keeps them all.
  A migration adds two indexes to `jerb_jobs`.
- `Job::state` tells whether a job is queued, scheduled, running, retrying, finished or dead, on every read.
- `Client::find` works on Redis. It returns `None` for a finished job, which Redis does not keep.
- `Client::stop` stops the workers and schedules of this process and waits up to a time limit for the jobs that run.
  It returns whether they all ended in time, and writes nothing about the stop to the store.
- `jerb::start_on` starts Jerb on a SeaORM connection the app holds, so the app sets the pool size, the waits and the
  SQLite options. `jerb::start` still connects from the URL in the settings.

### Changed

- An idle worker waits longer between claims: 1 second at first, then twice as long after each empty round, up to 5
  seconds. A claimed job sets the wait back to 1 second. A job may now wait up to 5 seconds for an idle worker.

### Fixed

- A worker that cannot save the result of a job tries again for about 6 seconds, then reports it as a `tracing` event.
  Before, it dropped the error, and the job ran again after its timeout.
- A job or middleware that panics no longer ends its worker. The panic counts as a failed run, with its message as the
  error, so the job retries or goes to the dead set.

## [0.1.0] - 2026-11-05

The first release, of `jerb` and `jerb-macros`.

### Added

- `#[jerb::job]` turns an async fn into a job and adds a typed `enqueue` fn for it. Jobs register at link time, so
  `Router::new` finds them with no list to keep.
- `Router` with `with_state` for shared state and `with_middleware` to wrap every run. The `Json`, `State`, `JobId`
  and `Attempt` extractors read a job's args, state, id and attempt count.
- `jerb::start` checks the router against the settings, connects to the store and spawns the workers and schedulers.
  It returns a `Client`.
- `Settings`, a shape to deserialize from the app's own config file. It sets the store, concurrency, weighted queues,
  a worker count for any queue, per-job retries, timeout and unique enqueues, and cron schedules.
- Backends for SQLite (the default feature), Postgres, MySQL and Redis, each behind a Cargo feature of its name.
- `Client` enqueues now, at a time or after a delay. It also lists queued, running, scheduled, retrying, dead and
  completed jobs, finds, deletes and re-runs a job, pauses and resumes a queue, reads the stats and turns a schedule
  on or off or fires it now.
- The `dashboard` feature adds `Client::dashboard`, an axum router that serves a page of the queues, schedules and
  jobs.

[0.1.0]: https://aaronmallen.dev/aaron/jerb/releases/tag/0.1.0
[0.2.0]: https://aaronmallen.dev/aaron/jerb/releases/tag/0.2.0
[Unreleased]: https://aaronmallen.dev/aaron/jerb/compare/0.2.0...main
