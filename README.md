# End-to-End Data Lakehouse Pipeline

Portofolio Data Engineering yang membangun arsitektur **Data Lakehouse** menggunakan stack open-source berbasis Docker.

## Arsitektur Sistem
```text
Raw Data (CSV / DB) -> PostgreSQL / Ingestion -> PySpark + Apache Iceberg (Bronze / Silver / Gold) -> Trino / ClickHouse -> Dashboard (Grafana / Superset)
