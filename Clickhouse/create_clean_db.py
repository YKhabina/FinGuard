
"""
Создание базы clean и таблицы clean.transactions в ClickHouse.

Запуск:
    python create_clean_db.py
    python create_clean_db.py --drop   # пересоздать с нуля

Конфигурация — из config.py / .env.
"""
import argparse
import sys

import clickhouse_connect

from config import CLICKHOUSE as CH


# Явно задаём целевую базу для clean-слоя
CLEAN_DB = "clean"


DDL_CLEAN_DB = f"CREATE DATABASE IF NOT EXISTS {CLEAN_DB}"

DDL_TRANSACTIONS = f"""
CREATE TABLE IF NOT EXISTS {CLEAN_DB}.transactions
(
    transaction_id     String,
    client_id          String,
    account_id         String,
    card_id            String,
    merchant_id        String,
    device_id          String,              -- '' если отсутствовал

    amount             Decimal(18,2),       -- нормализовано из "48 990,00"
    currency           FixedString(3),
    transaction_type   LowCardinality(String),
    country            FixedString(2),
    city               String,

    event_datetime     DateTime,            -- нормализовано из ISO-строки
    status             LowCardinality(String),

    -- метаданные источника
    ingestion_datetime DateTime,
    kafka_topic        String,
    kafka_partition    UInt64,
    kafka_offset       UInt64
)
ENGINE = ReplacingMergeTree(ingestion_datetime)
PARTITION BY toYYYYMM(event_datetime)
ORDER BY (event_datetime, transaction_id)
"""


def get_client(with_db: bool = True):
    return clickhouse_connect.get_client(
        host=CH["host"],
        port=CH["port"],
        username=CH["user"],
        password=CH["password"],
        database=CLEAN_DB if with_db else "default",
    )


def main():
    ap = argparse.ArgumentParser(description="Создание БД clean и таблицы clean.transactions")
    ap.add_argument("--drop", action="store_true",
                    help="удалить существующую таблицу перед созданием")
    args = ap.parse_args()

    # 1) CREATE DATABASE (клиент без БД)
    client = get_client(with_db=False)
    client.command(DDL_CLEAN_DB)
    print(f"database: {CLEAN_DB} — OK")
    client.close()

    # 2) CREATE TABLE (клиент с БД)
    client = get_client(with_db=True)
    if args.drop:
        client.command(f"DROP TABLE IF EXISTS {CLEAN_DB}.transactions")
        print(f"table: {CLEAN_DB}.transactions — dropped")

    client.command(DDL_TRANSACTIONS)
    print(f"table: {CLEAN_DB}.transactions — OK")

    # 3) Проверка
    res = client.query(f"EXISTS TABLE {CLEAN_DB}.transactions")
    exists = res.result_rows[0][0]
    if not exists:
        print("ERROR: таблица не создана", file=sys.stderr)
        sys.exit(1)

    count = client.query(f"SELECT count() FROM {CLEAN_DB}.transactions").result_rows[0][0]
    print(f"rows: {count}")
    client.close()


if __name__ == "__main__":
    main()