//! Database connection pool management

use sqlx::postgres::{PgPool, PgPoolOptions};
use std::time::Duration;

use super::DbError;

pub type DbPool = PgPool;

pub async fn create_pool(database_url: &str) -> Result<DbPool, DbError> {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .min_connections(5)
        .acquire_timeout(Duration::from_secs(30))
        .max_lifetime(Duration::from_secs(1800))
        .idle_timeout(Duration::from_secs(600))
        .test_before_acquire(true)
        .connect(database_url)
        .await?;

    log::info!("✅ Database pool created (max: 20, min: 5)");
    Ok(pool)
}
