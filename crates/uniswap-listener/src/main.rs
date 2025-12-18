//! Uniswap V3 Event Listener Service
//!
//! Listens for Uniswap V3 events and publishes them to NATS JetStream.

use async_nats::jetstream;
use common::Config;
use eyre::Result;
use log::{error, info};
use std::sync::Arc;

mod event;
mod event_subscriber;

use event_subscriber::EventSubscriber;

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();

    info!("🦄 Starting Uniswap V3 Event Listener...");

    let config = Config::for_listener();
    info!("⛓️  Chain ID: {}", config.chain_id);
    info!("📜 Contract: {}", config.contract_address);

    // Connect to NATS
    info!("🔌 Connecting to NATS at {}...", config.nats.url);
    let nats_client = async_nats::connect(&config.nats.url).await?;
    info!("✅ Connected to NATS");

    // Get JetStream context
    let jetstream = jetstream::new(nats_client);

    // Create or get the stream
    info!(
        "📦 Setting up JetStream stream: {}",
        config.nats.stream_name
    );

    let stream_config = jetstream::stream::Config {
        name: config.nats.stream_name.clone(),
        subjects: config.nats.stream_subjects(),
        retention: jetstream::stream::RetentionPolicy::Limits,
        max_age: std::time::Duration::from_secs(config.nats.retention_seconds),
        storage: jetstream::stream::StorageType::File,
        num_replicas: 1,
        ..Default::default()
    };

    let _stream = jetstream.get_or_create_stream(stream_config).await?;

    info!(
        "✅ Stream {} ready (retention: {}s)",
        config.nats.stream_name, config.nats.retention_seconds
    );

    let jetstream = Arc::new(jetstream);
    let mut subscriber = EventSubscriber::new(config, jetstream);

    if let Err(e) = subscriber.start_subscription().await {
        error!("❌ Event listener error: {}", e);
        return Err(e);
    }

    Ok(())
}
