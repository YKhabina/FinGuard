-- ============================================================
-- Карантин: quarantine
-- ============================================================
CREATE TABLE IF NOT EXISTS raw.quarantine
(
    transaction_id    String,
    raw_payload       String,              -- исходный JSON целиком
    quarantine_reason Array(String),       -- несколько причин в одной строке
    quarantined_at    DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(quarantined_at)
ORDER BY (quarantined_at, transaction_id);

-- «Развёрнутые» причины — для аналитики «сколько упало по каждой причине»
CREATE TABLE IF NOT EXISTS raw.quarantine_reasons
(
    transaction_id String,
    reason         LowCardinality(String),
    quarantined_at DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(quarantined_at)
ORDER BY (reason, quarantined_at);

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.mv_quarantine_reasons
TO raw.quarantine_reasons
AS
SELECT
    transaction_id,
    arrayJoin(quarantine_reason) AS reason,
    quarantined_at
FROM raw.quarantine;