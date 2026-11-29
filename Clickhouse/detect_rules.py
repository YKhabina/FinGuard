"""
Обнаружение подозрительных последовательностей (правила 1–6).
Запуск:
    python detect_rules.py run
    python detect_rules.py run --rule high_velocity
    python detect_rules.py summary
"""
import argparse
import sys

import clickhouse_connect

from config import CLICKHOUSE as CH


# ============================================================
# SQL-запросы для правил
# ============================================================

# Правило 1: Velocity (более 10 операций за 5 минут)
RULE_HIGH_VELOCITY = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH per_client AS (
    SELECT
        client_id,
        transaction_id,
        event_datetime,
        count() OVER (
            PARTITION BY client_id
            ORDER BY toUnixTimestamp(event_datetime)
            RANGE BETWEEN 300 PRECEDING AND CURRENT ROW
        ) AS tx_in_5min
    FROM clean.transactions
    WHERE event_datetime >= now() - INTERVAL 7 DAY
)
SELECT
    generateUUIDv4(),
    client_id,
    transaction_id,
    'high_velocity',
    'high',
    concat('{"tx_in_5min":', toString(tx_in_5min), '}'),
    event_datetime
FROM per_client
WHERE tx_in_5min > 10
"""

# Правило 2: Резкий рост суммы (в 10 раз больше средней за 30 дней)
RULE_LARGE_AMOUNT = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH stats AS (
    SELECT
        client_id,
        avg(amount) AS avg_30d
    FROM clean.transactions
    WHERE event_datetime >= now() - INTERVAL 30 DAY
    GROUP BY client_id
)
SELECT
    generateUUIDv4(),
    t.client_id,
    t.transaction_id,
    'large_amount',
    'high',
    concat('{"amount":', toString(t.amount),
           ',"avg_30d":', toString(round(s.avg_30d, 2)),
           ',"ratio":', toString(round(t.amount / nullIf(s.avg_30d, 0), 2)), '}'),
    t.event_datetime
FROM clean.transactions t
JOIN stats s USING (client_id)
WHERE s.avg_30d > 0
  AND t.amount > 10 * s.avg_30d
  AND t.event_datetime >= now() - INTERVAL 7 DAY
"""

# Правило 3: Impossible Travel (скорость > 900 км/ч)
RULE_IMPOSSIBLE_TRAVEL = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH
city_coords AS (
    SELECT 'Москва'         AS city, 55.7558 AS lat,  37.6173 AS lon
    UNION ALL SELECT 'Санкт-Петербург', 59.9343,  30.3351
    UNION ALL SELECT 'Казань',          55.7963,  49.1088
    UNION ALL SELECT 'Новосибирск',     55.0084,  82.9357
    UNION ALL SELECT 'Екатеринбург',    56.8389,  60.6057
    UNION ALL SELECT 'Istanbul',        41.0082,  28.9784
    UNION ALL SELECT 'Ankara',          39.9334,  32.8597
    UNION ALL SELECT 'Izmir',           38.4237,  27.1428
    UNION ALL SELECT 'Dubai',           25.2048,  55.2708
    UNION ALL SELECT 'Abu Dhabi',       24.4539,  54.3773
    UNION ALL SELECT 'Almaty',          43.2220,  76.8512
    UNION ALL SELECT 'Astana',          51.1694,  71.4491
    UNION ALL SELECT 'Minsk',           53.9006,  27.5590
    UNION ALL SELECT 'Beijing',         39.9042, 116.4074
    UNION ALL SELECT 'Shanghai',        31.2304, 121.4737
    UNION ALL SELECT 'Berlin',          52.5200,  13.4050
    UNION ALL SELECT 'Munich',          48.1351,  11.5820
    UNION ALL SELECT 'New York',        40.7128, -74.0060
    UNION ALL SELECT 'San Francisco',   37.7749,-122.4194
    UNION ALL SELECT 'Chicago',         41.8781, -87.6298
),
tx AS (
    SELECT
        client_id,
        transaction_id,
        event_datetime,
        city,
        lagInFrame(city)           OVER w AS prev_city,
        lagInFrame(event_datetime) OVER w AS prev_dt
    FROM clean.transactions
    WHERE event_datetime >= now() - INTERVAL 30 DAY
    WINDOW w AS (PARTITION BY client_id ORDER BY event_datetime)
)
SELECT
    generateUUIDv4(),
    tx.client_id,
    tx.transaction_id,
    'impossible_travel',
    'critical',
    concat('{"from":"', tx.prev_city, '","to":"', tx.city,
           '","minutes":', toString(dateDiff('minute', tx.prev_dt, tx.event_datetime)), '}'),
    tx.event_datetime
FROM tx
LEFT JOIN city_coords a ON a.city = tx.prev_city
LEFT JOIN city_coords b ON b.city = tx.city
WHERE tx.prev_dt IS NOT NULL
  AND tx.city <> tx.prev_city
  AND a.lat IS NOT NULL AND b.lat IS NOT NULL
  AND 2 * 6371 * asin(sqrt(
        pow(sin(radians(b.lat - a.lat) / 2), 2) +
        cos(radians(a.lat)) * cos(radians(b.lat)) *
        pow(sin(radians(b.lon - a.lon) / 2), 2)
      )) / nullIf(dateDiff('second', tx.prev_dt, tx.event_datetime) / 3600.0, 0) > 900
"""
# Правило 4: Новое устройство + крупная операция (> 50 000)
RULE_NEW_DEVICE = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH known_devices AS (
    SELECT client_id, device_id
    FROM clean.transactions
    WHERE event_datetime < now() - INTERVAL 1 DAY
      AND device_id <> ''
    GROUP BY client_id, device_id
)
SELECT
    generateUUIDv4(),
    t.client_id,
    t.transaction_id,
    'new_device_large_amount',
    'high',
    concat('{"device_id":"', t.device_id,
           '","amount":', toString(t.amount), '}'),
    t.event_datetime
FROM clean.transactions t
LEFT JOIN known_devices k
       ON k.client_id = t.client_id AND k.device_id = t.device_id
WHERE k.device_id = ''
  AND t.amount > 50000
  AND t.device_id <> ''
  AND t.event_datetime >= now() - INTERVAL 1 DAY
"""

# Правило 5: Card Testing (3+ declined → approved)
RULE_CARD_TESTING = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH tx_with_flags AS (
    SELECT
        client_id,
        transaction_id,
        event_datetime,
        amount,
        status,
        countIf(status = 'declined') OVER (
            PARTITION BY client_id
            ORDER BY toUnixTimestamp(event_datetime)
            RANGE BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS declines_10min,
        countIf(status = 'approved') OVER (
            PARTITION BY client_id
            ORDER BY toUnixTimestamp(event_datetime)
            RANGE BETWEEN 600 PRECEDING AND CURRENT ROW
        ) AS approves_10min
    FROM clean.transactions
    WHERE event_datetime >= now() - INTERVAL 7 DAY
)
SELECT
    generateUUIDv4(),
    client_id,
    transaction_id,
    'card_testing',
    'critical',
    concat('{"declines_10min":', toString(declines_10min),
           ',"approves_10min":', toString(approves_10min),
           ',"amount":', toString(amount), '}'),
    event_datetime
FROM tx_with_flags
WHERE declines_10min >= 3
  AND approves_10min > 0
  AND status = 'approved'
  AND amount > 10000
"""

# Правило 6: Cash-out (крупное поступление → вывод 80%+)
RULE_CASHOUT = """
INSERT INTO risk.suspicious_events
    (event_id, client_id, transaction_id, rule_name, severity, details, event_datetime)
WITH inflow AS (
    SELECT client_id, sum(amount) AS total_in
    FROM clean.transactions
    WHERE transaction_type IN ('topup', 'transfer')
      AND status = 'approved'
      AND event_datetime >= now() - INTERVAL 24 HOUR
    GROUP BY client_id
    HAVING total_in > 100000
),
outflow AS (
    SELECT client_id, sum(amount) AS total_out, max(event_datetime) AS last_out
    FROM clean.transactions
    WHERE transaction_type = 'withdrawal'
      AND status = 'approved'
      AND event_datetime >= now() - INTERVAL 24 HOUR
    GROUP BY client_id
)
SELECT
    generateUUIDv4(),
    o.client_id,
    '',
    'cashout_pattern',
    'high',
    concat('{"in":', toString(round(i.total_in, 2)),
           ',"out":', toString(round(o.total_out, 2)),
           ',"ratio":', toString(round(o.total_out / nullIf(i.total_in, 0), 2)), '}'),
    o.last_out
FROM outflow o
JOIN inflow i USING (client_id)
WHERE i.total_in > 0
  AND o.total_out / i.total_in >= 0.8
"""

RULES = {
    "high_velocity":          RULE_HIGH_VELOCITY,
    "large_amount":           RULE_LARGE_AMOUNT,
    "impossible_travel":      RULE_IMPOSSIBLE_TRAVEL,
    "new_device_large_amount": RULE_NEW_DEVICE,
    "card_testing":           RULE_CARD_TESTING,
    "cashout_pattern":        RULE_CASHOUT,
}

SUMMARY_SQL = """
SELECT
    rule_name,
    count()                 AS alerts,
    uniq(client_id)         AS clients,
    min(event_datetime)     AS first_seen,
    max(event_datetime)     AS last_seen
FROM risk.suspicious_events
GROUP BY rule_name
ORDER BY alerts DESC
"""


# ============================================================
# Клиент и CLI
# ============================================================
def get_client():
    return clickhouse_connect.get_client(
        host=CH["host"], port=CH["port"],
        username=CH["user"], password=CH["password"],
        database=CH["database"],
    )


def cmd_run(rule=None):
    client = get_client()
    targets = [rule] if rule else list(RULES.keys())
    for name in targets:
        if name not in RULES:
            print(f"unknown rule: {name}", file=sys.stderr)
            continue
        print(f"[run] {name} ...")
        client.command(RULES[name])
        print(f"  done")
    client.close()


def cmd_summary():
    client = get_client()
    res = client.query(SUMMARY_SQL)
    print(f"{'rule':<28} {'alerts':>8} {'clients':>8} {'first_seen':<20} {'last_seen':<20}")
    print("-" * 90)
    for rule, alerts, clients, first, last in res.result_rows:
        print(f"{rule:<28} {alerts:>8} {clients:>8} {str(first):<20} {str(last):<20}")
    client.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["run", "summary"])
    ap.add_argument("--rule", choices=list(RULES.keys()), default=None)
    args = ap.parse_args()

    if args.command == "run":
        cmd_run(args.rule)
    else:
        cmd_summary()


if __name__ == "__main__":
    main()