-- ============================================================================
-- PostgreSQL Target Schema Initialization
-- ============================================================================

-- Create extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";

-- ============================================================================
-- CDC Metadata Schema
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS cdc_meta;

-- CDC event tracking table
CREATE TABLE IF NOT EXISTS cdc_meta.cdc_events_log (
    id BIGSERIAL PRIMARY KEY,
    source_table VARCHAR(255) NOT NULL,
    operation VARCHAR(10) NOT NULL,  -- INSERT, UPDATE, DELETE
    event_timestamp TIMESTAMPTZ NOT NULL,
    received_timestamp TIMESTAMPTZ DEFAULT NOW(),
    transaction_id VARCHAR(100),
    event_key JSONB,
    processed BOOLEAN DEFAULT FALSE,
    error_message TEXT
);

CREATE INDEX idx_cdc_events_source ON cdc_meta.cdc_events_log(source_table);
CREATE INDEX idx_cdc_events_timestamp ON cdc_meta.cdc_events_log(event_timestamp);
CREATE INDEX idx_cdc_events_processed ON cdc_meta.cdc_events_log(processed) WHERE NOT processed;

-- CDC checkpoint tracking
CREATE TABLE IF NOT EXISTS cdc_meta.cdc_checkpoints (
    id SERIAL PRIMARY KEY,
    connector_name VARCHAR(255) NOT NULL UNIQUE,
    last_offset JSONB,
    last_updated TIMESTAMPTZ DEFAULT NOW()
);

-- CDC statistics
CREATE TABLE IF NOT EXISTS cdc_meta.cdc_statistics (
    id SERIAL PRIMARY KEY,
    connector_name VARCHAR(255) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    events_received BIGINT DEFAULT 0,
    events_processed BIGINT DEFAULT 0,
    events_failed BIGINT DEFAULT 0,
    avg_latency_ms NUMERIC(10,2),
    UNIQUE(connector_name, window_start)
);

-- ============================================================================
-- Target Data Schema (Example - matching Oracle test table)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS target;

-- Mirror of Oracle cdc_test.events table
CREATE TABLE IF NOT EXISTS target.events (
    id BIGINT PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    payload JSONB,
    status VARCHAR(20) DEFAULT 'PENDING',
    created_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ,
    -- CDC metadata
    cdc_operation VARCHAR(10),
    cdc_timestamp TIMESTAMPTZ,
    cdc_received_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_events_status ON target.events(status);
CREATE INDEX idx_events_created ON target.events(created_at);
CREATE INDEX idx_events_cdc_timestamp ON target.events(cdc_timestamp);

-- ============================================================================
-- Utility Functions
-- ============================================================================

-- Function to upsert CDC events
CREATE OR REPLACE FUNCTION target.upsert_event(
    p_id BIGINT,
    p_event_type VARCHAR(50),
    p_payload JSONB,
    p_status VARCHAR(20),
    p_created_at TIMESTAMPTZ,
    p_updated_at TIMESTAMPTZ,
    p_cdc_operation VARCHAR(10),
    p_cdc_timestamp TIMESTAMPTZ
) RETURNS VOID AS $$
BEGIN
    INSERT INTO target.events (id, event_type, payload, status, created_at, updated_at, cdc_operation, cdc_timestamp)
    VALUES (p_id, p_event_type, p_payload, p_status, p_created_at, p_updated_at, p_cdc_operation, p_cdc_timestamp)
    ON CONFLICT (id) DO UPDATE SET
        event_type = EXCLUDED.event_type,
        payload = EXCLUDED.payload,
        status = EXCLUDED.status,
        updated_at = EXCLUDED.updated_at,
        cdc_operation = EXCLUDED.cdc_operation,
        cdc_timestamp = EXCLUDED.cdc_timestamp,
        cdc_received_at = NOW();
END;
$$ LANGUAGE plpgsql;

-- Function to handle soft deletes
CREATE OR REPLACE FUNCTION target.soft_delete_event(
    p_id BIGINT,
    p_cdc_timestamp TIMESTAMPTZ
) RETURNS VOID AS $$
BEGIN
    UPDATE target.events
    SET status = 'DELETED',
        cdc_operation = 'DELETE',
        cdc_timestamp = p_cdc_timestamp,
        cdc_received_at = NOW()
    WHERE id = p_id;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- Monitoring Views
-- ============================================================================

-- Real-time CDC lag monitoring
CREATE OR REPLACE VIEW cdc_meta.v_cdc_lag AS
SELECT
    source_table,
    MAX(event_timestamp) as latest_event,
    MAX(received_timestamp) as latest_received,
    EXTRACT(EPOCH FROM (MAX(received_timestamp) - MAX(event_timestamp))) as lag_seconds,
    COUNT(*) FILTER (WHERE NOT processed) as pending_events
FROM cdc_meta.cdc_events_log
WHERE event_timestamp > NOW() - INTERVAL '1 hour'
GROUP BY source_table;

-- Throughput monitoring
CREATE OR REPLACE VIEW cdc_meta.v_throughput AS
SELECT
    date_trunc('minute', received_timestamp) as minute,
    source_table,
    COUNT(*) as events_per_minute,
    COUNT(*) FILTER (WHERE operation = 'INSERT') as inserts,
    COUNT(*) FILTER (WHERE operation = 'UPDATE') as updates,
    COUNT(*) FILTER (WHERE operation = 'DELETE') as deletes
FROM cdc_meta.cdc_events_log
WHERE received_timestamp > NOW() - INTERVAL '1 hour'
GROUP BY 1, 2
ORDER BY 1 DESC;

-- ============================================================================
-- Grants
-- ============================================================================

GRANT USAGE ON SCHEMA target TO cdc_user;
GRANT USAGE ON SCHEMA cdc_meta TO cdc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA target TO cdc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA cdc_meta TO cdc_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA target TO cdc_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA cdc_meta TO cdc_user;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA target TO cdc_user;

-- ============================================================================
-- Initial Data Verification
-- ============================================================================

DO $$
BEGIN
    RAISE NOTICE 'PostgreSQL CDC Target initialized successfully';
    RAISE NOTICE 'Schemas created: target, cdc_meta';
    RAISE NOTICE 'Tables created: target.events, cdc_meta.cdc_events_log, cdc_meta.cdc_checkpoints, cdc_meta.cdc_statistics';
END $$;
