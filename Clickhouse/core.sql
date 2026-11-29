CREATE DATABASE IF NOT EXISTS core;

CREATE TABLE IF NOT EXISTS core.clients
(
    client_id  String,
    kyc_status LowCardinality(String),
    risk_level LowCardinality(String),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY client_id;

CREATE TABLE IF NOT EXISTS core.cards
(
    card_id    String,
    client_id  String,
    issued_at  Date,
    expires_at Date,
    status     LowCardinality(String),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY card_id;

CREATE TABLE IF NOT EXISTS core.merchants
(
    merchant_id String,
    name        String,
    mcc         FixedString(4),
    country     FixedString(2),
    risk_level  LowCardinality(String),
    updated_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY merchant_id;

CREATE TABLE IF NOT EXISTS core.devices
(
    device_id  String,
    client_id  String,
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY device_id;

CREATE TABLE IF NOT EXISTS core.currencies
(
    code FixedString(3)
)
ENGINE = TinyLog;

INSERT INTO core.currencies VALUES
    ('RUB'), ('USD'), ('EUR'), ('KZT'), ('BYN');