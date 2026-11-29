"""
DQ-пайплайн: RAW → clean + quarantine (ClickHouse).
Запуск:
    python dq_pipeline.py run
    python dq_pipeline.py run --dry-run
    python dq_pipeline.py summary
"""
import argparse
import sys

import clickhouse_connect

from config import CLICKHOUSE as CH


# ============================================================
# Один плоский CTE: parsed + LEFT JOIN + флаги в одном SELECT
# ============================================================
DQ_CTE = """
WITH
parsed AS (
    SELECT
        transaction_id, client_id, card_id, merchant_id, device_id,
        currency, status, transaction_type, country, city,
        toDecimal128OrNull(
            replaceAll(replaceAll(replaceAll(amount, ' ', ''), ',', '.'), char(160), ''),
            2
        ) AS amount_num,
        parseDateTimeBestEffortOrNull(event_datetime) AS event_dt,
        raw_payload, kafka_topic, kafka_partition, kafka_offset, ingestion_datetime
    FROM raw.raw_transactions
),
dups AS (
    SELECT transaction_id FROM raw.raw_transactions
    GROUP BY transaction_id HAVING count() > 1
),
flagged AS (
    SELECT
        p.transaction_id              AS transaction_id_src,
        p.client_id                   AS client_id_src,
        p.card_id                     AS card_id_src,
        p.merchant_id                 AS merchant_id_src,
        p.device_id                   AS device_id_src,
        p.currency                    AS currency_src,
        p.status                      AS status_src,
        p.transaction_type            AS transaction_type_src,
        p.country                     AS country_src,
        p.city                        AS city_src,
        p.amount_num                  AS amount_num_src,
        p.event_dt                    AS event_dt_src,
        p.raw_payload                 AS raw_payload_src,
        p.kafka_topic                 AS kafka_topic_src,
        p.kafka_partition             AS kafka_partition_src,
        p.kafka_offset                AS kafka_offset_src,
        p.ingestion_datetime          AS ingestion_datetime_src,

        c.client_id   AS known_client,
        cd.client_id  AS card_owner,
        cd.issued_at  AS card_issued,
        cd.expires_at AS card_expires,
        m.merchant_id AS known_merchant,
        d.device_id   AS known_device,
        cur.code      AS known_currency,

        (p.transaction_id IN (SELECT transaction_id FROM dups))         AS r_duplicate,
        (c.client_id IS NULL)                                            AS r_unknown_client,
        (p.card_id <> '' AND cd.card_id IS NULL)                         AS r_unknown_card,
        (cd.client_id IS NOT NULL AND cd.client_id <> p.client_id)       AS r_card_other_client,
        (p.amount_num IS NOT NULL AND p.amount_num < 0)                  AS r_negative_amount,
        (p.amount_num IS NOT NULL AND p.amount_num = 0)                  AS r_zero_amount,
        (cur.code IS NULL)                                               AS r_unknown_currency,
        (p.event_dt IS NULL)                                             AS r_bad_timestamp,
        (p.event_dt IS NOT NULL AND cd.issued_at IS NOT NULL
            AND toDate(p.event_dt) < cd.issued_at)                        AS r_before_card_issue,
        (p.event_dt IS NOT NULL AND cd.expires_at IS NOT NULL
            AND toDate(p.event_dt) > cd.expires_at)                       AS r_after_card_expiry,
        (m.merchant_id IS NULL)                                          AS r_unknown_merchant,
        (p.device_id = '' OR p.device_id IS NULL)                        AS r_missing_device
    FROM parsed p
    LEFT JOIN core.clients    c   ON c.client_id   = p.client_id
    LEFT JOIN core.cards      cd  ON cd.card_id    = p.card_id
    LEFT JOIN core.merchants  m   ON m.merchant_id = p.merchant_id
    LEFT JOIN core.devices    d   ON d.device_id   = p.device_id
    LEFT JOIN core.currencies cur ON cur.code      = upper(p.currency)
)
"""

ANY_BAD = """
(
    r_duplicate OR r_unknown_client OR r_unknown_card OR r_card_other_client
 OR r_negative_amount OR r_zero_amount OR r_unknown_currency OR r_bad_timestamp
 OR r_before_card_issue OR r_after_card_expiry OR r_unknown_merchant OR r_missing_device
)
"""

REASONS_ARRAY = """
arrayFilter(x -> x != '', [
    if(r_duplicate,          'duplicate_transaction_id', ''),
    if(r_unknown_client,     'unknown_client',           ''),
    if(r_unknown_card,       'unknown_card',             ''),
    if(r_card_other_client,  'card_belongs_to_other_client', ''),
    if(r_negative_amount,    'negative_amount',          ''),
    if(r_zero_amount,        'zero_amount',              ''),
    if(r_unknown_currency,   'unknown_currency',         ''),
    if(r_bad_timestamp,      'invalid_timestamp',        ''),
    if(r_before_card_issue,  'before_card_issue',        ''),
    if(r_after_card_expiry,  'after_card_expiry',        ''),
    if(r_unknown_merchant,   'unknown_merchant',         ''),
    if(r_missing_device,     'missing_device_id',        '')
])
"""
INSERT_QUARANTINE = DQ_CTE + f"""
INSERT INTO raw.quarantine
    (transaction_id, raw_payload, quarantine_reason, quarantined_at)
SELECT
    transaction_id_src,
    raw_payload_src,
    {REASONS_ARRAY} AS quarantine_reason,
    now() AS quarantined_at
FROM flagged
WHERE {ANY_BAD}
"""

INSERT_CLEAN = DQ_CTE + f"""
INSERT INTO clean.transactions
    (transaction_id, client_id, account_id, card_id, merchant_id, device_id,
     amount, currency, transaction_type, country, city,
     event_datetime, status,
     ingestion_datetime, kafka_topic, kafka_partition, kafka_offset)
SELECT
    transaction_id_src, client_id_src, '' AS account_id,
    card_id_src, merchant_id_src, device_id_src,
    amount_num_src, upper(currency_src), transaction_type_src, country_src, city_src,
    event_dt_src, status_src,
    ingestion_datetime_src, kafka_topic_src, kafka_partition_src, kafka_offset_src
FROM flagged
WHERE NOT {ANY_BAD}
"""

SUMMARY = DQ_CTE + f"""
SELECT {REASONS_ARRAY} AS reasons, count() AS cnt
FROM flagged
WHERE {ANY_BAD}
GROUP BY reasons
ORDER BY cnt DESC
"""

# ============================================================
# CLI
# ============================================================
def get_client():
    return clickhouse_connect.get_client(
        host=CH["host"], port=CH["port"],
        username=CH["user"], password=CH["password"],
        database=CH["database"],
    )


def cmd_summary():
    client = get_client()
    res = client.query(SUMMARY)
    print(f"{'reasons':<70} count")
    print("-" * 80)
    for reasons, cnt in res.result_rows:
        print(f"{','.join(reasons):<70} {cnt}")
    client.close()


def cmd_run(dry_run):
    client = get_client()
    if dry_run:
        bad  = client.query(DQ_CTE + f"SELECT count() FROM flagged WHERE {ANY_BAD}").result_rows[0][0]
        good = client.query(DQ_CTE + f"SELECT count() FROM flagged WHERE NOT {ANY_BAD}").result_rows[0][0]
        print(f"[dry-run] valid={good}, quarantined={bad}")
        client.close()
        return

    client.command(INSERT_QUARANTINE)
    client.command(INSERT_CLEAN)
    client.command("OPTIMIZE TABLE clean.transactions FINAL")

    print("DQ run complete.")
    q = client.query("SELECT count() FROM raw.quarantine").result_rows[0][0]
    c = client.query("SELECT count() FROM clean.transactions").result_rows[0][0]
    print(f"  quarantine: {q}")
    print(f"  clean.transactions: {c}")
    client.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["run", "summary"])
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    if args.command == "run":
        cmd_run(args.dry_run)
    else:
        cmd_summary()


if __name__ == "__main__":
    main()