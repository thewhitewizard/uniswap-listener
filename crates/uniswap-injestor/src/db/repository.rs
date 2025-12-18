//! Event repository for database operations

use nats_messages::UniswapEventMessage;

use super::{DbError, DbPool};

/// Result of an insert operation
#[derive(Debug)]
pub enum InsertResult {
    /// Event was inserted successfully
    Inserted,
    /// Event already exists (duplicate checksum)
    Duplicate,
}

/// Repository for event database operations
#[derive(Clone)]
pub struct EventRepository {
    pool: DbPool,
}

impl EventRepository {
    pub fn new(pool: DbPool) -> Self {
        Self { pool }
    }

    /// Inserts an event using checksum as primary key
    /// Returns whether the event was inserted or was a duplicate
    pub async fn insert(&self, event: &UniswapEventMessage) -> Result<InsertResult, DbError> {
        let result = sqlx::query(
            r#"
            INSERT INTO uniswap_events (checksum, chain_id, block_number, event_type, pool_address, transaction_hash, log_index, data)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (checksum) DO NOTHING
            "#,
        )
        .bind(&event.checksum)
        .bind(event.chain_id as i64)
        .bind(event.block_number as i64)
        .bind(&event.event_type)
        .bind(&event.pool_address)
        .bind(&event.transaction_hash)
        .bind(event.log_index as i32)
        .bind(&event.data)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() > 0 {
            Ok(InsertResult::Inserted)
        } else {
            Ok(InsertResult::Duplicate)
        }
    }
}
