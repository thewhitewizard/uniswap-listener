//! Shared configuration for all services

use std::env;

/// NATS JetStream configuration
#[derive(Debug, Clone)]
pub struct NatsConfig {
    /// NATS server URL
    pub url: String,
    /// JetStream stream name
    pub stream_name: String,
    /// Subject/topic for publishing events
    pub subject: String,
    /// Durable consumer name (for injestor)
    pub consumer_name: String,
    /// Message retention in seconds (default: 7 days)
    pub retention_seconds: u64,
}

impl NatsConfig {
    pub fn from_env() -> Self {
        Self {
            url: env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_string()),
            stream_name: env::var("NATS_STREAM").unwrap_or_else(|_| "UNISWAP_EVENTS".to_string()),
            subject: env::var("NATS_SUBJECT").unwrap_or_else(|_| "uniswap.events".to_string()),
            consumer_name: env::var("NATS_CONSUMER")
                .unwrap_or_else(|_| "uniswap-injestor".to_string()),
            retention_seconds: env::var("NATS_RETENTION_SECONDS")
                .unwrap_or_else(|_| "604800".to_string()) // 7 days
                .parse()
                .unwrap_or(604800),
        }
    }

    /// Returns the subject pattern for the stream (wildcard)
    pub fn stream_subjects(&self) -> Vec<String> {
        vec![format!("{}.>", self.subject)]
    }
}

/// Common application configuration
#[derive(Debug, Clone)]
pub struct Config {
    /// WebSocket endpoint for blockchain connection
    pub ws_endpoint: String,
    /// Contract address to monitor
    pub contract_address: String,
    /// Chain ID
    pub chain_id: u64,
    /// NATS configuration
    pub nats: NatsConfig,
    /// Database URL (optional, only for injestor)
    pub database_url: Option<String>,
}

impl Config {
    /// Creates config for listener (no database needed)
    pub fn for_listener() -> Self {
        Self {
            ws_endpoint: env::var("WS_ENDPOINT")
                .unwrap_or_else(|_| "wss://arbitrum-rpc.publicnode.com".to_string()),
            contract_address: env::var("CONTRACT_ADDRESS")
                .unwrap_or_else(|_| "0xC6962004f452bE9203591991D15f6b388e09E8D0".to_string()),
            chain_id: env::var("CHAIN_ID")
                .unwrap_or_else(|_| "42161".to_string())
                .parse()
                .unwrap_or(42161),
            nats: NatsConfig::from_env(),
            database_url: None,
        }
    }

    /// Creates config for injestor (database required)
    pub fn for_injestor() -> Self {
        Self {
            ws_endpoint: String::new(),
            contract_address: String::new(),
            chain_id: env::var("CHAIN_ID")
                .unwrap_or_else(|_| "42161".to_string())
                .parse()
                .unwrap_or(42161),
            nats: NatsConfig::from_env(),
            database_url: Some(env::var("DATABASE_URL").unwrap_or_else(|_| {
                "postgres://postgres:postgres@localhost:5432/uniswap_events".to_string()
            })),
        }
    }
}
