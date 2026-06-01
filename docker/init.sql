CREATE TABLE IF NOT EXISTS fraud_alerts (
    window_start TIMESTAMP,
    window_end   TIMESTAMP,
    cc_num       BIGINT,
    total_amt    DOUBLE PRECISION,
    is_suspicious BOOLEAN,
    created_at   TIMESTAMP DEFAULT NOW()
);
