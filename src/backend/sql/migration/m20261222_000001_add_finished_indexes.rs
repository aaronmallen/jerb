use sea_orm_migration::prelude::*;

pub struct AddFinishedIndexes;

#[async_trait::async_trait]
impl MigrationTrait for AddFinishedIndexes {
  async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
    for name in ["jerb_jobs_schedule", "jerb_jobs_finished"] {
      manager
        .drop_index(Index::drop().name(name).table("jerb_jobs").to_owned())
        .await?;
    }
    Ok(())
  }

  async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
    for (name, first, second) in [
      ("jerb_jobs_finished", "status", "finished_at"),
      ("jerb_jobs_schedule", "schedule", "id"),
    ] {
      manager
        .create_index(
          Index::create()
            .name(name)
            .table("jerb_jobs")
            .col(first)
            .col(second)
            .to_owned(),
        )
        .await?;
    }
    Ok(())
  }
}

impl MigrationName for AddFinishedIndexes {
  fn name(&self) -> &str {
    "m20261222_000001_add_finished_indexes"
  }
}
