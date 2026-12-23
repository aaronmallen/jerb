use sea_orm_migration::{prelude::*, schema::*};

pub struct AddScheduleCron;

#[async_trait::async_trait]
impl MigrationTrait for AddScheduleCron {
  async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
    manager
      .alter_table(Table::alter().table("jerb_schedules").drop_column("cron").to_owned())
      .await
  }

  async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
    manager
      .alter_table(
        Table::alter()
          .table("jerb_schedules")
          .add_column(string_null("cron"))
          .to_owned(),
      )
      .await
  }
}

impl MigrationName for AddScheduleCron {
  fn name(&self) -> &str {
    "m20261222_000002_add_schedule_cron"
  }
}
