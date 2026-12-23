use std::time::SystemTime;

use chrono::Utc;
use croner::Cron;
use getset::{CopyGetters, Getters};

use crate::{Schedule, backend::Outcome};

/// A schedule from the settings with what the store knows of its fires.
#[derive(Clone, CopyGetters, Debug, Getters, PartialEq)]
pub struct ScheduleStatus {
  /// The cron expression the schedule fires on: the one set at run time, or else the one in the settings.
  #[get = "pub"]
  cron: String,
  /// The cron expression in the settings.
  #[get = "pub"]
  default_cron: String,
  /// Whether the schedule enqueues on its fires.
  #[get_copy = "pub"]
  enabled: bool,
  /// The name of the job each fire enqueues.
  #[get = "pub"]
  job: String,
  /// When the schedule last enqueued its job, by a cron fire or by `fire_now`, `None` when it never has.
  #[get_copy = "pub"]
  last_fire: Option<SystemTime>,
  /// How the job of the last fire ended, `None` when the schedule never fired.
  #[get_copy = "pub"]
  last_outcome: Option<Outcome>,
  /// The schedule name.
  #[get = "pub"]
  name: String,
  /// The next time the cron expression matches.
  #[get_copy = "pub"]
  next_fire: Option<SystemTime>,
}

impl ScheduleStatus {
  pub(crate) fn new(
    name: &str,
    schedule: &Schedule,
    (expression, cron): (String, Cron),
    enabled: bool,
    last: Option<(SystemTime, Outcome)>,
  ) -> Self {
    Self {
      cron: expression,
      default_cron: schedule.cron().clone(),
      enabled,
      job: schedule.job().clone(),
      last_fire: last.map(|(at, _)| at),
      last_outcome: last.map(|(_, outcome)| outcome),
      name: name.to_owned(),
      next_fire: cron.find_next_occurrence(&Utc::now(), false).ok().map(SystemTime::from),
    }
  }
}
