# FinGuard
Final project in Data Engineering course 2026 with NovaData

## Финтех-платформа «FinGuard»: мониторинг транзакций и выявление подозрительного поведения
Прототип  аналитической платформы, которая в режиме, близком к реальному времени, собирает финансовые транзакции и позволяет обнаруживать аномальное поведение клиентов (ФРОД).

## Рекомендованные минимальные требования к системе

   - CPU: 8 ядер. 

   - RAM: 16 ГБ. 

   - Диск: 50 ГБ SSD.



## Стек технологий

* **Источники:** PostgresSQL, Kafka
* **Хранилище и обработка:** ClickHouse, PySpark
* **Оркестрация:** Airflow
* **Визуализация:** Grafana
* **Объектное хранилище:** MinIO 
* **Инфраструктура:** Docker 

## Команда
- Юлия Хабина — Data Engineer

## Разделы проекта

- **Часть I.** Генератор данных с построением поведенческих профилей.
- **Часть II.** Создание справочников в PostgresSQL.
- **Часть III.** Публикация в Кафку.
- **Часть IV.** Запись в Clickhouse RAW.
- **Часть V.** Построение витрины в Clickhouse MART и Quarantine.
- **Часть VI.** Расчет признаков и клиентского риск-профиля.

## Архитектура
```mermaid
graph LR
    subgraph ORCH["Airflow DAG: antifraud_daily"]
        direction TB
        D1[check_sources] --> D2[load_clients]
        D1 --> D3[validate_transactions]
        D2 --> D4[build_behavior_profile]
        D3 --> D4
        D4 --> D5[calculate_risk]
        D5 --> D6[export_s3]
        D5 --> D7[refresh_dashboard]
        D5 --> D8[alert_high_risk]
    end

    GEN[Generator] -->|JSONL| PG[(PostgreSQL<br/>справочники)]
    GEN -->|JSONL| RAW[(ClickHouse RAW)]
    GEN -->|Kafka| KAF[Kafka]
    KAF -->|Kafka Engine| RAW
    PG -.->|sync| CORE[(ClickHouse core.*)]

    RAW -->|DQ| CLEAN[(ClickHouse CLEAN)]
    RAW -->|DQ| QUAR[(ClickHouse QUARANTINE)]
    CLEAN -->|rules| RISK[(ClickHouse RISK events)]

    CLEAN --> SPARK[PySpark]
    RISK --> SPARK
    CORE -.-> SPARK
    SPARK --> PROFILE[(ClickHouse<br/>client_behavior_profile)]
    SPARK --> MINIO[(MinIO<br/>parquet)]
    PROFILE --> GRAF[Grafana]
    CLEAN --> GRAF
    RISK --> GRAF

    %% DAG-оркестрация (пунктир)
    D1 -.->|check| RAW
    D2 -.->|load| PG
    D3 -.->|validate| CLEAN
    D4 -.->|spark-submit| SPARK
    D5 -.->|recalc| PROFILE
    D6 -.->|check| MINIO
    D7 -.->|annotate| GRAF
    D8 -.->|risk>=80| PROFILE
    style ORCH fill:#fff3cd,stroke:#ffc107,stroke-width:2px
```

## Запуск
1. Подготовка - контейнеров. В корне проекта выполните:
```bash
docker compose up -d --build
```
 ![](screenshots/run_cont.png)
Проверяем, что таблицы появились:
```bash
 docker compose exec postgres psql -U airflow -d airflow -c "\dt core.*"
```
![](screenshots/check_tables.png)
2. Генерация данных
```bash
pip install -r requirements.txt
python generate.py
python load_to_postgres.py --truncate --verify
```
