//! Database module for event persistence

mod error;
mod pool;
mod repository;

pub use error::DbError;
pub use pool::{DbPool, create_pool};
pub use repository::{EventRepository, InsertResult};
