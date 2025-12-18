//! Event model for Uniswap V3 events

use serde::{Deserialize, Serialize};

/// Uniswap V3 event types
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum UniswapEvent {
    PoolCreated(PoolCreatedEvent),
    Swap(SwapEvent),
    Mint(MintEvent),
    Burn(BurnEvent),
}

/// PoolCreated event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolCreatedEvent {
    pub chain_id: u64,
    pub block_number: u64,
    pub token0: String,
    pub token1: String,
    pub fee: u32,
    pub tick_spacing: i32,
    pub pool: String,
    pub transaction_hash: Option<String>,
    pub log_index: Option<u32>,
}

/// Swap event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwapEvent {
    pub chain_id: u64,
    pub block_number: u64,
    pub pool: String,
    pub sender: String,
    pub recipient: String,
    pub amount0: String,
    pub amount1: String,
    pub sqrt_price_x96: String,
    pub liquidity: String,
    pub tick: i32,
    pub transaction_hash: Option<String>,
    pub log_index: Option<u32>,
}

/// Mint event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MintEvent {
    pub chain_id: u64,
    pub block_number: u64,
    pub pool: String,
    pub owner: String,
    pub tick_lower: i32,
    pub tick_upper: i32,
    pub amount: String,
    pub amount0: String,
    pub amount1: String,
    pub transaction_hash: Option<String>,
    pub log_index: Option<u32>,
}

/// Burn event
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BurnEvent {
    pub chain_id: u64,
    pub block_number: u64,
    pub pool: String,
    pub owner: String,
    pub tick_lower: i32,
    pub tick_upper: i32,
    pub amount: String,
    pub amount0: String,
    pub amount1: String,
    pub transaction_hash: Option<String>,
    pub log_index: Option<u32>,
}

impl UniswapEvent {
    /// Get the event type as a string
    pub fn event_type(&self) -> &'static str {
        match self {
            UniswapEvent::PoolCreated(_) => "pool_created",
            UniswapEvent::Swap(_) => "swap",
            UniswapEvent::Mint(_) => "mint",
            UniswapEvent::Burn(_) => "burn",
        }
    }

    /// Get chain_id
    pub fn chain_id(&self) -> u64 {
        match self {
            UniswapEvent::PoolCreated(e) => e.chain_id,
            UniswapEvent::Swap(e) => e.chain_id,
            UniswapEvent::Mint(e) => e.chain_id,
            UniswapEvent::Burn(e) => e.chain_id,
        }
    }

    /// Get block_number
    pub fn block_number(&self) -> u64 {
        match self {
            UniswapEvent::PoolCreated(e) => e.block_number,
            UniswapEvent::Swap(e) => e.block_number,
            UniswapEvent::Mint(e) => e.block_number,
            UniswapEvent::Burn(e) => e.block_number,
        }
    }

    /// Get transaction_hash
    pub fn transaction_hash(&self) -> Option<&str> {
        match self {
            UniswapEvent::PoolCreated(e) => e.transaction_hash.as_deref(),
            UniswapEvent::Swap(e) => e.transaction_hash.as_deref(),
            UniswapEvent::Mint(e) => e.transaction_hash.as_deref(),
            UniswapEvent::Burn(e) => e.transaction_hash.as_deref(),
        }
    }

    /// Get log_index
    pub fn log_index(&self) -> Option<u32> {
        match self {
            UniswapEvent::PoolCreated(e) => e.log_index,
            UniswapEvent::Swap(e) => e.log_index,
            UniswapEvent::Mint(e) => e.log_index,
            UniswapEvent::Burn(e) => e.log_index,
        }
    }

    /// Get pool address (for pool-specific events)
    pub fn pool(&self) -> Option<&str> {
        match self {
            UniswapEvent::PoolCreated(e) => Some(&e.pool),
            UniswapEvent::Swap(e) => Some(&e.pool),
            UniswapEvent::Mint(e) => Some(&e.pool),
            UniswapEvent::Burn(e) => Some(&e.pool),
        }
    }

    /// Log the event
    pub fn log(&self) {
        match self {
            UniswapEvent::PoolCreated(e) => {
                log::info!(
                    "🏊 [chain:{}] PoolCreated: {} / {} fee={} | 📦 #{}",
                    e.chain_id,
                    &e.token0[..10],
                    &e.token1[..10],
                    e.fee,
                    e.block_number
                );
            }
            UniswapEvent::Swap(e) => {
                log::info!(
                    "💱 [chain:{}] Swap: pool={} amt0={} amt1={} | 📦 #{}",
                    e.chain_id,
                    &e.pool[..10],
                    &e.amount0,
                    &e.amount1,
                    e.block_number
                );
            }
            UniswapEvent::Mint(e) => {
                log::info!(
                    "🟢 [chain:{}] Mint: pool={} owner={} | 📦 #{}",
                    e.chain_id,
                    &e.pool[..10],
                    &e.owner[..10],
                    e.block_number
                );
            }
            UniswapEvent::Burn(e) => {
                log::info!(
                    "🔴 [chain:{}] Burn: pool={} owner={} | 📦 #{}",
                    e.chain_id,
                    &e.pool[..10],
                    &e.owner[..10],
                    e.block_number
                );
            }
        }
    }
}
