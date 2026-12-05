CREATE TABLE IF NOT EXISTS events_raw (
    id UUID PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    service TEXT NOT NULL,
    metric TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    payload JSONB
);

CREATE INDEX IF NOT EXISTS idx_events_raw_timestamp ON events_raw (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_events_raw_service_metric ON events_raw (service, metric);
