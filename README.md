# End-to-End Data Lakehouse Pipeline

Portofolio Data Engineering yang membangun arsitektur **Data Lakehouse** menggunakan stack open-source berbasis Docker (dijalankan secara bertahap dengan Docker Compose Profiles agar ramah RAM).

## Arsitektur Sistem

```mermaid
flowchart LR
    subgraph Source["1. Data Source & Ingestion"]
        CSV["Raw CSV Files\n(data/raw/)"]
        PY["Python Ingest\n(01_ingest_postgres.py)"]
        PG[("PostgreSQL 16\n(schema: raw)")]
    end

    subgraph Storage["2. Object Storage (S3)"]
        S3[("SeaweedFS S3\nBronze / Silver / Gold")]
    end

    subgraph Compute["3. Processing & Query"]
        SPARK["Apache Spark 3.5\n(PySpark Transform)"]
        TRINO["Trino\n(Distributed SQL)"]
    end

    subgraph Serving["4. Serving & BI"]
        CH[("ClickHouse\n(OLAP Mart)")]
        GRAF["Grafana\n(Dashboard)"]
    end

    CSV --> PY --> PG
    PG --> SPARK
    SPARK <--> S3
    S3 --> TRINO
    SPARK --> CH
    TRINO --> GRAF
    CH --> GRAF
```
