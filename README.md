# FinGuard
Final project in Data Engineering course 2026 with NovaData

## Финтех-платформа «FinGuard»: мониторинг транзакций и выявление подозрительного поведения
Прототип  аналитической платформы, которая в режиме, близком к реальному времени, собирает финансовые транзакции и позволяет обнаруживать аномальное поведение клиентов (ФРОД).

## Рекомендованные минимальные требования к системе

   - CPU: 8 ядер. 

   - RAM: 16 ГБ. 

   - Диск: 10 ГБ SSD.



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
- **Часть VII.** Построение дэшборда в Графане.

## Архитектура
```mermaid
graph LR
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
![](screenshots/clean_&_quar.png)

Запускаем правила определения подозрительных событий:
```bash
python detect_rules.py run
```
![](screenshots/detect.png)

![](screenshots/detect_summary.png)

![](screenshots/top_reasons.png)

6. На этом шаге строим risk.client_behavior_profile и выгружает parquet в MinIO. PySpark запускается внутри контейнера Spark:
```bash
  docker compose exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages com.clickhouse:clickhouse-jdbc:0.6.3,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 `
  /opt/spark/jobs/build_profile.py
```
![](screenshots/after_spark.png)
7. Запись в MinIO:

![](screenshots/minio_bucket.png)

![](screenshots/minio_console.png)

8. В Grafana:
Откройте http://localhost:3000 (admin/admin)
и перейдите в дашборд.

![](screenshots/antifraud_executive.png)

9. Airflow запустился не полностью:
    
![](screenshots/dag_antifraud.png)

![](screenshots/some_part_dag.png)


