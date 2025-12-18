-- Create uniswap_events table with checksum as primary key
-- Optimized for high-throughput event ingestion

CREATE TABLE IF NOT EXISTS uniswap_events (
    -- Checksum as primary key for deduplication
    checksum VARCHAR(66) PRIMARY KEY,

    -- Chain identifier
    chain_id BIGINT NOT NULL,

    -- Block information
    block_number BIGINT NOT NULL,

    -- Event classification
    event_type VARCHAR(32) NOT NULL,

    -- Pool address
    pool_address VARCHAR(42),

    -- Transaction context
    transaction_hash VARCHAR(66) NOT NULL,
    log_index INTEGER NOT NULL,

    -- Event data as JSONB
    data JSONB NOT NULL,

    -- Metadata
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index for chain-specific queries
CREATE INDEX IF NOT EXISTS idx_uniswap_events_chain_id ON uniswap_events(chain_id);

-- Index for event type filtering
CREATE INDEX IF NOT EXISTS idx_uniswap_events_event_type ON uniswap_events(event_type);

-- Composite index for chain + block range queries
CREATE INDEX IF NOT EXISTS idx_uniswap_events_chain_block ON uniswap_events(chain_id, block_number DESC);

-- Index for pool-specific queries
CREATE INDEX IF NOT EXISTS idx_uniswap_events_pool ON uniswap_events(pool_address) WHERE pool_address IS NOT NULL;

-- Index for transaction lookups
CREATE INDEX IF NOT EXISTS idx_uniswap_events_tx ON uniswap_events(transaction_hash);

-- GIN index for JSONB queries
CREATE INDEX IF NOT EXISTS idx_uniswap_events_data ON uniswap_events USING GIN (data);

-- Comments
COMMENT ON TABLE uniswap_events IS 'Stores Uniswap V3 events with checksum-based deduplication';
COMMENT ON COLUMN uniswap_events.checksum IS 'Keccak256 hash of chain_id:tx_hash:log_index for deduplication';

