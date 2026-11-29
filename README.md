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
graph TD
    A[Python Generator] -->|JSON| B[(Postgres)]
    A -->|Stream| C[Kafka]
    B -->|Loader| D[(ClickHouse RAW)]
    C -->|Kafka Engine| D
    D -->|DQ | E[(ClickHouse MART)]
    E -->|JDBC| F[PySpark]
    F -->|Calculate Profile&Risk| G[(Risk_score_mart)]
    G -->|Export| H[(MinIO)]
    G -->|Visualize| I[Grafana]

```

## Запуск
 на уточнении
