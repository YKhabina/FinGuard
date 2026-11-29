CREATE DATABASE IF NOT EXISTS risk;
CREATE TABLE IF NOT EXISTS risk.suspicious_events
(
    event_id        String,
    client_id       String,
    transaction_id  String,
    rule_name       LowCardinality(String),
    severity        LowCardinality(String),
    details         String,
    event_datetime  DateTime,
    detected_at     DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_datetime)
ORDER BY (client_id, event_datetime, rule_name);
"