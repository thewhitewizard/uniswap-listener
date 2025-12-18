//! NATS message definitions for event streaming
//!
//! Defines the message format between listener and injestor services.

use alloy::primitives::keccak256;
use serde::{Deserialize, Serialize};

/// Uniswap event message published to NATS
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniswapEventMessage {
    /// Unique checksum for deduplication
    pub checksum: String,
    /// Chain ID where the event occurred
    pub chain_id: u64,
    /// Block number
    pub block_number: u64,
    /// Event type: pool_created, swap, mint, burn
    pub event_type: String,
    /// Pool address (if applicable)
    pub pool_address: Option<String>,
    /// Transaction hash
    pub transaction_hash: String,
    /// Log index within the transaction
    pub log_index: u32,
    /// Full event data as JSON
    pub data: serde_json::Value,
    /// Timestamp when the message was created (unix millis)
    pub timestamp: u64,
}

impl UniswapEventMessage {
    /// Creates a new message and computes its checksum
    pub fn new(
        chain_id: u64,
        block_number: u64,
        event_type: &str,
        pool_address: Option<String>,
        transaction_hash: String,
        log_index: u32,
        data: serde_json::Value,
    ) -> Self {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let checksum = Self::compute_checksum(chain_id, &transaction_hash, log_index);

        Self {
            checksum,
            chain_id,
            block_number,
            event_type: event_type.to_string(),
            pool_address,
            transaction_hash,
            log_index,
            data,
            timestamp,
        }
    }

    /// Computes a unique checksum for deduplication
    /// Based on chain_id + tx_hash + log_index (uniquely identifies an event)
    pub fn compute_checksum(chain_id: u64, transaction_hash: &str, log_index: u32) -> String {
        let input = format!("{}:{}:{}", chain_id, transaction_hash, log_index);
        keccak256(input.as_bytes()).to_string()
    }

    /// Serializes the message to JSON bytes for NATS
    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }

    /// Deserializes from JSON bytes
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    /// Returns the NATS subject for this event
    pub fn subject(&self) -> String {
        format!("uniswap.events.{}.{}", self.chain_id, self.event_type)
    }
}
