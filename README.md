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
python generate.py generate
python load_to_postgres.py --truncate --verify
```
![](screenshots/generate.png)

![](screenshots/load_postgres.png)

Проверка загрузки:
```bash
docker compose exec postgres psql -U airflow -d airflow -c "SELECT count(*) FROM core.clients;"
```
Ожидаем ~10 000 строк.

3. Запустите создание базы и таблиц в Clickhouse:
   
    ```bash
    python clickhouse_raw.py ddl
```
![](screenshots/click_ddl.png)

Должны быть таблицы raw_transactions, raw_authorizations, raw_device_events.

4. Заливаем транзакции, авторизации и события устройств из JSONL
```bash
python clickhouse_raw.py load --truncate
```


5. Выполните SQL-скрипты для создания нормализованных таблиц и таблиц карантина и подозрительных событий.

```bash
python create_clean_db.py
```
![](screenshots/create_clean_db.png)

```bash
Get-Content quarantine.sql | docker compose exec -T clickhouse clickhouse-client --multiquery
```
Проверяем:
```bash
docker compose exec clickhouse clickhouse-client --query "SHOW TABLES FROM raw"
```
![](screenshots/quarantine.png)

```bash
Get-Content risk_suspicious.sql | docker compose exec -T clickhouse clickhouse-client --multiquery
```
Проверка:

```bash
docker compose exec clickhouse clickhouse-client --query "SHOW TABLES FROM risk"
```
Ожидаемо: suspicious_events.

```bash
python dq_pipeline.py run
```
![](screenshots/clean_&quar.png)

Запускаем правила определения подозрительных событий:
```bash
python detect_rules.py run
```
![](screenshots/detect.png)

6. На этом шаге строим risk.client_behavior_profile и выгружает parquet в MinIO. PySpark запускается внутри контейнера Spark:
```bash
  docker compose exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.jars.ivy=/tmp/.ivy `
  --packages com.clickhouse:clickhouse-jdbc:0.6.3,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 `
  /opt/spark/jobs/build_client_profile.py
```
7. Теперь, когда структура и данные на месте, можно запустить оркестратор. Откройте Airflow UI: http://localhost:8080 (admin/admin).
Найдите DAG antifraud_daily_pipeline.
Включите его (переключатель слева должен стать активным).
Нажмите кнопку Trigger DAG (Play).
Альтернатива через консоль:
```bash
docker compose exec airflow-scheduler airflow dags trigger antifraud_daily_pipeline
```
7. Проверка результата: 
После того как DAG отработает (все задачи станут зелёными), проверьте финальные данные:
 - В ClickHouse (профиль):
```bash
curl -s "http://localhost:8123/?query=SELECT%20count()%20FROM%20risk.client_behavior_profile%20FINAL%20WHERE%20profile_date%20=%20today()"
```
- В MinIO (файлы):
```bash
docker compose exec minio mc ls local/risk-analytics/
```
Там должны появиться client_risk_YYYY_MM_DD.parquet.

- В Grafana:
Откройте http://localhost:3000 (admin/admin)
и перейдите в дашборд Antifraud Overview — панели должны заполниться данными.
