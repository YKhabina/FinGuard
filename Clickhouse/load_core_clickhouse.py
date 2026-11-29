"""
Загрузка справочников из generated/*.jsonl в ClickHouse core.*.
Запуск: python load_core_clickhouse.py
"""
import json
from datetime import date, datetime
from pathlib import Path

import clickhouse_connect

from config import CLICKHOUSE as CH, DATA_DIR


def _to_date(v):
    """'2025-07-21' -> datetime.date; '' -> None."""
    if v in (None, ""):
        return None
    if isinstance(v, date) and not isinstance(v, datetime):
        return v
    return datetime.strptime(str(v)[:10], "%Y-%m-%d").date()


def _to_datetime(v):
    """'2025-07-21T12:34:56Z' -> datetime (naive UTC)."""
    if v in (None, ""):
        return None
    if isinstance(v, datetime):
        return v
    s = str(v).replace("Z", "")
    return datetime.fromisoformat(s)


def get_client():
    return clickhouse_connect.get_client(
        host=CH["host"], port=CH["port"],
        username=CH["user"], password=CH["password"],
        database="default",
    )


def load_jsonl(client, table, columns, path, converters=None):
    converters = converters or {}
    rows = []
    with path.open(encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rec = json.loads(line)
                row = []
                for c in columns:
                    v = rec.get(c, "")
                    if c in converters:
                        v = converters[c](v)
                    row.append(v)
                rows.append(tuple(row))
    if rows:
        client.insert(f"core.{table}", rows, column_names=columns)
    print(f"  {table}: {len(rows)} rows")


def main():
    client = get_client()
    data_dir = Path(DATA_DIR)

    load_jsonl(
        client, "clients",
        ["client_id", "kyc_status", "risk_level"],
        data_dir / "clients.jsonl",
    )
    load_jsonl(
        client, "cards",
        ["card_id", "client_id", "issued_at", "expires_at", "status"],
        data_dir / "cards.jsonl",
        converters={"issued_at": _to_date, "expires_at": _to_date},
    )
    load_jsonl(
        client, "merchants",
        ["merchant_id", "name", "mcc", "country", "risk_level"],
        data_dir / "merchants.jsonl",
    )
    load_jsonl(
        client, "devices",
        ["device_id", "client_id"],
        data_dir / "devices.jsonl",
    )

    client.close()
    print("done")


if __name__ == "__main__":
    main()