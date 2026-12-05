CREATE TABLE IF NOT EXISTS aggregates (
    window_start TIMESTAMPTZ NOT NULL,
    service TEXT NOT NULL,
    metric TEXT NOT NULL,
    count BIGINT NOT NULL,
    sum DOUBLE PRECISION NOT NULL,
    min DOUBLE PRECISION NOT NULL,
    max DOUBLE PRECISION NOT NULL,
    p99 DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (window_start, service, metric)
);
