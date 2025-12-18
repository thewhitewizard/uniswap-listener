//! Uniswap Event Injestor Service
//!
//! Subscribes to NATS JetStream for events and persists them to PostgreSQL.
//! Uses durable consumers for at-least-once delivery guarantees.

use async_nats::jetstream;
use async_nats::jetstream::consumer::PullConsumer;
use common::Config;
use eyre::Result;
use futures_util::StreamExt;
use log::{error, info, warn};
use std::time::Duration;

mod db;

use db::{EventRepository, InsertResult, create_pool};

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();

    info!("🚀 Starting Uniswap Event Injestor...");

    let config = Config::for_injestor();

    // Connect to database
    let database_url = config
        .database_url
        .as_ref()
        .expect("DATABASE_URL is required for injestor");

    info!("🔌 Connecting to database...");
    let pool = create_pool(database_url).await?;

    info!("🔄 Running database migrations...");
    sqlx::migrate!("./migrations").run(&pool).await?;
    info!("✅ Database migrations completed");

    let repository = EventRepository::new(pool);

    // Connect to NATS
    info!("🔌 Connecting to NATS at {}...", config.nats.url);
    let nats_client = async_nats::connect(&config.nats.url).await?;
    info!("✅ Connected to NATS");

    // Get JetStream context
    let js = jetstream::new(nats_client);

    // Get or create the stream
    info!("📦 Getting JetStream stream: {}", config.nats.stream_name);

    let stream = js
        .get_or_create_stream(jetstream::stream::Config {
            name: config.nats.stream_name.clone(),
            subjects: config.nats.stream_subjects(),
            retention: jetstream::stream::RetentionPolicy::Limits,
            max_age: Duration::from_secs(config.nats.retention_seconds),
            storage: jetstream::stream::StorageType::File,
            num_replicas: 1,
            ..Default::default()
        })
        .await?;

    info!("✅ Stream {} ready", config.nats.stream_name);

    // Create or get durable consumer
    info!(
        "📥 Setting up durable consumer: {}",
        config.nats.consumer_name
    );

    let consumer: PullConsumer = stream
        .get_or_create_consumer(
            &config.nats.consumer_name,
            jetstream::consumer::pull::Config {
                durable_name: Some(config.nats.consumer_name.clone()),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(30),
                max_deliver: 5, // Retry up to 5 times
                filter_subject: format!("{}.>", config.nats.subject),
                ..Default::default()
            },
        )
        .await?;

    info!("✅ Consumer {} ready", config.nats.consumer_name);
    info!("📥 Waiting for events...");

    // Pull messages
    let mut messages = consumer.messages().await?;

    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(message) => {
                match nats_messages::UniswapEventMessage::from_bytes(&message.payload) {
                    Ok(event) => {
                        // Try to insert - DB handles duplicates via ON CONFLICT
                        match repository.insert(&event).await {
                            Ok(InsertResult::Inserted) => {
                                info!(
                                    "💾 Event: {} block={} pool={} tx={}",
                                    event.event_type,
                                    event.block_number,
                                    event.pool_address.as_deref().unwrap_or("N/A"),
                                    &event.transaction_hash[..10]
                                );
                                // Acknowledge successful insert
                                if let Err(e) = message.ack().await {
                                    warn!("⚠️ Failed to ack message: {}", e);
                                }
                            }
                            Ok(InsertResult::Duplicate) => {
                                info!("⏭️ Duplicate: {}", event.checksum);
                                // Ack duplicates too - already processed
                                if let Err(e) = message.ack().await {
                                    warn!("⚠️ Failed to ack duplicate: {}", e);
                                }
                            }
                            Err(e) => {
                                error!("❌ DB error for {}: {}", event.checksum, e);
                                // Don't ack - message will be redelivered
                            }
                        }
                    }
                    Err(e) => {
                        warn!("⚠️ Failed to parse message: {}", e);
                        // Ack bad messages to prevent infinite redelivery
                        if let Err(e) = message.ack().await {
                            warn!("⚠️ Failed to ack bad message: {}", e);
                        }
                    }
                }
            }
            Err(e) => {
                error!("❌ Error receiving message: {}", e);
            }
        }
    }

    warn!("⚠️ JetStream consumer ended");
    Ok(())
}
