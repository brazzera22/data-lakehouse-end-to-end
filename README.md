# End-to-End Data Lakehouse Pipeline (Olist E-Commerce)

Proyek _end-to-end data lakehouse_ yang mengolah data e-commerce Olist dari database transaksional hingga menjadi dashboard analitik interaktif menggunakan **Medallion Architecture** (Bronze, Silver, Gold).

## 🏗️ Arsitektur Pipeline

```text
PostgreSQL (Source)
   └──► Apache Spark / PySpark (ELT: Bronze → Silver → Gold / Parquet)
           └──► ClickHouse (Serving Layer: gold.monthly_sales_by_state)
                   └──► Grafana (BI & Interactive Dashboard)

```

## 🛠️ Tech Stack

- **Source Database:** PostgreSQL (`lakehouse_db`)
- **Processing Engine:** Apache Spark (PySpark)
- **Object Storage / Lakehouse:** MinIO (Parquet format)
- **Serving Layer (OLAP):** ClickHouse (`gold` database)
- **Visualization:** Grafana
- **Containerization:** Docker & Docker Compose (WSL 2 Ubuntu)

## 📊 Preview Dashboard

![Grafana Olist Dashboard](https://github.com/user-attachments/assets/429e08c3-2dc4-485e-989a-8e62f30ffa48)
Panel yang ditampilkan dari tabel `gold.monthly_sales_by_state`:

1. **Monthly Revenue Trend (`Time series`):** Tren pertumbuhan _revenue_ per bulan.
2. **Monthly Revenue Breakdown (`Bar chart`):** Perbandingan nilai _revenue_ setiap bulan.
3. **Overall Sales KPI (`Stat`):** Ringkasan Total Revenue, Total Orders, dan Average Order Value.
4. **Top 10 States by Revenue (`Bar chart`):** 10 wilayah dengan kontribusi _revenue_ tertinggi.
5. **Top Monthly Sales Detail (`Table`):** Tabel detail metrik per bulan dan negara bagian.
6. **Revenue Share - Top 5 States (`Pie chart`):** Proporsi kontribusi _revenue_ dari 5 negara bagian teratas.

## 🚀 Cara Menjalankan Proyek

1. **Clone repositori**

```bash
git clone [https://github.com/brazzera22/data-lakehouse-end-to-end.git](https://github.com/brazzera22/data-lakehouse-end-to-end.git)
cd data-lakehouse-end-to-end

```

2. **Siapkan file `.env`**
   Buat file `.env` di root folder (file ini diabaikan oleh `.gitignore` demi keamanan):

```env
# Database Sumber (PostgreSQL)
POSTGRES_USER=admin
POSTGRES_PASSWORD=your_password
POSTGRES_DB=lakehouse_db
POSTGRES_PORT=5432

# Storage & Lakehouse (MinIO)
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=your_password

# Serving Layer (ClickHouse)
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=your_password

```

3. **Jalankan seluruh service Docker**

```bash
docker compose --profile serving --profile bi up -d

```

4. **Akses Grafana**

- Buka `http://localhost:3000`
- Tambahkan Data Source **ClickHouse** dengan konfigurasi:
- **Server Address:** `lakehouse_clickhouse`
- **Port:** `8123` (HTTP) atau `9000` (Native)
- **Username / Password:** sesuai isi `.env`
- **Default Database:** `gold`

```

---

### 2. Deskripsi Proyek untuk CV & LinkedIn

**Untuk CV (Bahasa Indonesia):**
> **End-to-End Data Lakehouse Pipeline (Olist E-Commerce)** — *Personal Project*
> * Membangun *pipeline* data *end-to-end* menggunakan Docker Compose di WSL 2 yang mengintegrasikan **PostgreSQL**, **PySpark**, **MinIO**, **ClickHouse**, dan **Grafana**.
> * Menerapkan pemrosesan data bertahap (Bronze, Silver, Gold) berbasis format Parquet untuk menghasilkan tabel agregasi `gold.monthly_sales_by_state`.
> * Mengonfigurasi autentikasi dan konektivitas antar-*container* ClickHouse sebagai *serving layer* OLAP dan merancang *dashboard* interaktif di Grafana (KPI *summary*, tren pendapatan bulanan, dan Top 10 *state*).

**Untuk LinkedIn (Singkat & Rapi):**
> Baru saja menyelesaikan proyek portofolio **End-to-End Data Lakehouse Pipeline** menggunakan dataset e-commerce Olist!
>
> Alur yang dibangun:
> `PostgreSQL` → `PySpark (Bronze-Silver-Gold / Parquet)` → `MinIO` → `ClickHouse` → `Grafana`
>
> Seluruh komponen dijalankan secara lokal menggunakan Docker & WSL 2, mulai dari *ingestion*, transformasi data, konfigurasi autentikasi *serving layer* ClickHouse, hingga visualisasi *dashboard* analitik di Grafana.
>
> #DataEngineering #DataAnalytics #PySpark #ClickHouse #Grafana #Docker #PostgreSQL

---

Kalau file `README.md` di repo kamu sudah ada isinya, kamu cukup mengganti atau menggabungkan bagian di atas, lalu jalankan `git add .`, `git commit -m "docs: update README and add Grafana dashboard"`, dan `git push origin main`.

```
