//! Event subscriber for Uniswap V3 contract events
//!
//! Subscribes to blockchain events and publishes them to NATS JetStream.

use alloy::primitives::{Address, B256, I256, U256, keccak256};
use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::rpc::types::{Filter, Log};
use async_nats::jetstream::Context as JetStreamContext;
use common::Config;
use eyre::Result;
use futures_util::StreamExt;
use log::{debug, error, info, warn};
use nats_messages::UniswapEventMessage;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

use crate::event::{BurnEvent, MintEvent, PoolCreatedEvent, SwapEvent, UniswapEvent};

// Event signatures
lazy_static::lazy_static! {
    static ref POOL_CREATED_SIG: B256 = keccak256("PoolCreated(address,address,uint24,int24,address)");
    static ref SWAP_SIG: B256 = keccak256("Swap(address,address,int256,int256,uint160,uint128,int24)");
    static ref MINT_SIG: B256 = keccak256("Mint(address,address,int24,int24,uint128,uint256,uint256)");
    static ref BURN_SIG: B256 = keccak256("Burn(address,int24,int24,uint128,uint256,uint256)");
}

pub struct EventSubscriber {
    config: Config,
    jetstream: Arc<JetStreamContext>,
}

impl EventSubscriber {
    pub fn new(config: Config, jetstream: Arc<JetStreamContext>) -> Self {
        Self { config, jetstream }
    }

    async fn create_provider(&self) -> Result<impl Provider + use<>> {
        let ws = WsConnect::new(&self.config.ws_endpoint);
        let provider = ProviderBuilder::new().connect_ws(ws).await?;
        Ok(provider)
    }

    fn handle_pool_created(&self, log: &Log) -> Option<UniswapEvent> {
        let topics = log.topics();
        if topics.len() < 4 {
            return None;
        }

        let data = &log.data().data;
        if data.len() < 64 {
            return None;
        }

        let token0 = Address::from_slice(&topics[1].as_slice()[12..]);
        let token1 = Address::from_slice(&topics[2].as_slice()[12..]);
        let fee = u32::from_be_bytes(topics[3].as_slice()[28..32].try_into().unwrap_or([0; 4]));
        let tick_spacing = i32::from_be_bytes(data[28..32].try_into().unwrap_or([0; 4]));
        let pool = Address::from_slice(&data[44..64]);

        Some(UniswapEvent::PoolCreated(PoolCreatedEvent {
            chain_id: self.config.chain_id,
            block_number: log.block_number.unwrap_or(0),
            token0: token0.to_string(),
            token1: token1.to_string(),
            fee,
            tick_spacing,
            pool: pool.to_string(),
            transaction_hash: log.transaction_hash.map(|h| h.to_string()),
            log_index: log.log_index.map(|i| i as u32),
        }))
    }

    fn handle_swap(&self, log: &Log) -> Option<UniswapEvent> {
        let topics = log.topics();
        if topics.len() < 3 {
            return None;
        }

        let data = &log.data().data;
        if data.len() < 160 {
            return None;
        }

        let sender = Address::from_slice(&topics[1].as_slice()[12..]);
        let recipient = Address::from_slice(&topics[2].as_slice()[12..]);
        let amount0 = I256::try_from_be_slice(&data[0..32]).unwrap_or_default();
        let amount1 = I256::try_from_be_slice(&data[32..64]).unwrap_or_default();
        let sqrt_price_x96 = U256::from_be_slice(&data[64..96]);
        let liquidity = U256::from_be_slice(&data[96..128]);
        let tick = i32::from_be_bytes(data[124..128].try_into().unwrap_or([0; 4]));

        Some(UniswapEvent::Swap(SwapEvent {
            chain_id: self.config.chain_id,
            block_number: log.block_number.unwrap_or(0),
            pool: log.address().to_string(),
            sender: sender.to_string(),
            recipient: recipient.to_string(),
            amount0: amount0.to_string(),
            amount1: amount1.to_string(),
            sqrt_price_x96: sqrt_price_x96.to_string(),
            liquidity: liquidity.to_string(),
            tick,
            transaction_hash: log.transaction_hash.map(|h| h.to_string()),
            log_index: log.log_index.map(|i| i as u32),
        }))
    }

    fn handle_mint(&self, log: &Log) -> Option<UniswapEvent> {
        let topics = log.topics();
        if topics.len() < 4 {
            return None;
        }

        let data = &log.data().data;
        if data.len() < 128 {
            return None;
        }

        let owner = Address::from_slice(&topics[1].as_slice()[12..]);
        let tick_lower =
            i32::from_be_bytes(topics[2].as_slice()[28..32].try_into().unwrap_or([0; 4]));
        let tick_upper =
            i32::from_be_bytes(topics[3].as_slice()[28..32].try_into().unwrap_or([0; 4]));
        let amount = U256::from_be_slice(&data[32..64]);
        let amount0 = U256::from_be_slice(&data[64..96]);
        let amount1 = U256::from_be_slice(&data[96..128]);

        Some(UniswapEvent::Mint(MintEvent {
            chain_id: self.config.chain_id,
            block_number: log.block_number.unwrap_or(0),
            pool: log.address().to_string(),
            owner: owner.to_string(),
            tick_lower,
            tick_upper,
            amount: amount.to_string(),
            amount0: amount0.to_string(),
            amount1: amount1.to_string(),
            transaction_hash: log.transaction_hash.map(|h| h.to_string()),
            log_index: log.log_index.map(|i| i as u32),
        }))
    }

    fn handle_burn(&self, log: &Log) -> Option<UniswapEvent> {
        let topics = log.topics();
        if topics.len() < 4 {
            return None;
        }

        let data = &log.data().data;
        if data.len() < 96 {
            return None;
        }

        let owner = Address::from_slice(&topics[1].as_slice()[12..]);
        let tick_lower =
            i32::from_be_bytes(topics[2].as_slice()[28..32].try_into().unwrap_or([0; 4]));
        let tick_upper =
            i32::from_be_bytes(topics[3].as_slice()[28..32].try_into().unwrap_or([0; 4]));
        let amount = U256::from_be_slice(&data[0..32]);
        let amount0 = U256::from_be_slice(&data[32..64]);
        let amount1 = U256::from_be_slice(&data[64..96]);

        Some(UniswapEvent::Burn(BurnEvent {
            chain_id: self.config.chain_id,
            block_number: log.block_number.unwrap_or(0),
            pool: log.address().to_string(),
            owner: owner.to_string(),
            tick_lower,
            tick_upper,
            amount: amount.to_string(),
            amount0: amount0.to_string(),
            amount1: amount1.to_string(),
            transaction_hash: log.transaction_hash.map(|h| h.to_string()),
            log_index: log.log_index.map(|i| i as u32),
        }))
    }

    fn process_log(&self, log: &Log) -> Option<UniswapEvent> {
        let topics = log.topics();
        if topics.is_empty() {
            return None;
        }

        let topic0 = topics[0];

        if topic0 == *POOL_CREATED_SIG {
            self.handle_pool_created(log)
        } else if topic0 == *SWAP_SIG {
            self.handle_swap(log)
        } else if topic0 == *MINT_SIG {
            self.handle_mint(log)
        } else if topic0 == *BURN_SIG {
            self.handle_burn(log)
        } else {
            None
        }
    }

    async fn publish_event(&mut self, event: &UniswapEvent) -> Result<()> {
        let tx_hash = event
            .transaction_hash()
            .ok_or_else(|| eyre::eyre!("No tx hash"))?;
        let log_index = event
            .log_index()
            .ok_or_else(|| eyre::eyre!("No log index"))?;

        let message = UniswapEventMessage::new(
            event.chain_id(),
            event.block_number(),
            event.event_type(),
            event.pool().map(|s| s.to_string()),
            tx_hash.to_string(),
            log_index,
            serde_json::to_value(event)?,
        );

        let subject = message.subject();
        let payload = message.to_bytes()?;

        // Publish to JetStream (persisted)
        let ack = self
            .jetstream
            .publish(subject.clone(), payload.into())
            .await?
            .await?;

        debug!(
            "📤 Published to {}: {} (seq: {})",
            subject, message.checksum, ack.sequence
        );
        Ok(())
    }

    pub async fn start_subscription(&mut self) -> Result<()> {
        let mut retry_count = 0;
        const MAX_RETRIES: u32 = 15;
        const BASE_DELAY_MS: u64 = 1000;

        info!(
            "📋 Listening for Uniswap V3 events on chain {}:",
            self.config.chain_id
        );
        info!("   PoolCreated: {}", *POOL_CREATED_SIG);
        info!("   Swap:        {}", *SWAP_SIG);
        info!("   Mint:        {}", *MINT_SIG);
        info!("   Burn:        {}", *BURN_SIG);
        info!(
            "📤 Publishing to JetStream: {} -> {}",
            self.config.nats.stream_name, self.config.nats.subject
        );

        loop {
            let endpoint = self.config.ws_endpoint.clone();
            info!("🔄 Connecting to {}", endpoint);

            match self.create_provider().await {
                Ok(provider) => {
                    info!("✅ Connected to {}", endpoint);
                    retry_count = 0;

                    let contract_addr = match Address::from_str(&self.config.contract_address) {
                        Ok(addr) => addr,
                        Err(e) => {
                            error!("❌ Invalid contract address: {}", e);
                            return Err(eyre::eyre!("Invalid contract address"));
                        }
                    };

                    info!("🎯 Filtering events from contract: {}", contract_addr);

                    let filter = Filter::new().address(contract_addr).event_signature(vec![
                        *POOL_CREATED_SIG,
                        *SWAP_SIG,
                        *MINT_SIG,
                        *BURN_SIG,
                    ]);

                    match provider.subscribe_logs(&filter).await {
                        Ok(subscription) => {
                            let mut stream = subscription.into_stream();
                            info!("📡 Subscribed to events, waiting for data...");

                            while let Some(log) = stream.next().await {
                                if let Some(event) = self.process_log(&log) {
                                    event.log();
                                    if let Err(e) = self.publish_event(&event).await {
                                        error!("❌ Failed to publish: {}", e);
                                    }
                                }
                            }

                            warn!("⚠️ Event stream ended");
                        }
                        Err(e) => {
                            error!("❌ Failed to subscribe: {}", e);
                        }
                    }
                }
                Err(e) => {
                    error!("❌ Failed to connect: {}", e);
                }
            }

            if retry_count >= MAX_RETRIES {
                error!("🚨 Max retries reached. Exiting.");
                return Err(eyre::eyre!("Max reconnection attempts reached"));
            }

            let delay_ms = BASE_DELAY_MS * (2_u64.pow(retry_count.min(5)));
            warn!(
                "⏳ Reconnecting in {}ms ({}/{})",
                delay_ms,
                retry_count + 1,
                MAX_RETRIES
            );
            sleep(Duration::from_millis(delay_ms)).await;
            retry_count += 1;
        }
    }
}
