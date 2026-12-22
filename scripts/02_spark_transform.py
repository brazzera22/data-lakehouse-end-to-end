import os
from dotenv import load_dotenv
load_dotenv()
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Baca file .env secara manual tanpa perlu library python-dotenv
env_path = Path(".env")
if env_path.exists():
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())

DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")
DB_NAME = os.getenv("POSTGRES_DB", "lakehouse_db")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
JDBC_PROPS = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver",
}

LAKE_BASE = Path("data/lakehouse")


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("OlistLakehouseTransform")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.7.3",
        )
        .getOrCreate()
    )


def load_raw_table(spark: SparkSession, table_name: str):
    return spark.read.jdbc(
        url=JDBC_URL,
        table=f"raw.{table_name}",
        properties=JDBC_PROPS,
    )


def run_medallion_pipeline():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    tables = ["orders", "order_items", "order_payments", "customers"]

    # 1. BRONZE LAYER: Raw snapshot dari PostgreSQL ke Parquet
    raw_dfs = {}
    for tbl in tables:
        print(f"[BRONZE] Membaca raw.{tbl} ...")
        df = load_raw_table(spark, tbl)
        df.write.mode("overwrite").parquet(str(LAKE_BASE / "bronze" / tbl))
        raw_dfs[tbl] = df

    # 2. SILVER LAYER: Cleaning, deduplikasi, dan casting tipe data
    print("[SILVER] Membersihkan data orders & payments ...")
    orders_silver = (
        raw_dfs["orders"]
        .dropDuplicates(["order_id"])
        .filter(F.col("order_id").isNotNull())
        .withColumn("order_purchase_ts", F.to_timestamp("order_purchase_timestamp"))
        .withColumn("order_delivered_ts", F.to_timestamp("order_delivered_customer_date"))
        .withColumn("order_estimated_ts", F.to_timestamp("order_estimated_delivery_date"))
    )
    orders_silver.write.mode("overwrite").parquet(str(LAKE_BASE / "silver" / "orders"))

    items_silver = (
        raw_dfs["order_items"]
        .dropDuplicates(["order_id", "order_item_id"])
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("freight_value", F.col("freight_value").cast("double"))
    )
    items_silver.write.mode("overwrite").parquet(str(LAKE_BASE / "silver" / "order_items"))

    payments_silver = (
        raw_dfs["order_payments"]
        .withColumn("payment_value", F.col("payment_value").cast("double"))
        .groupBy("order_id")
        .agg(F.sum("payment_value").alias("total_payment"))
    )
    payments_silver.write.mode("overwrite").parquet(str(LAKE_BASE / "silver" / "order_payments"))

    customers_silver = raw_dfs["customers"].dropDuplicates(["customer_id"])
    customers_silver.write.mode("overwrite").parquet(str(LAKE_BASE / "silver" / "customers"))

    # 3. GOLD LAYER: Agregasi bisnis siap pakai untuk Trino / ClickHouse / Grafana
    print("[GOLD] Membuat data mart monthly_sales_by_state ...")
    gold_monthly_sales = (
        orders_silver.filter(F.col("order_status") == "delivered")
        .join(payments_silver, on="order_id", how="inner")
        .join(customers_silver.select("customer_id", "customer_state"), on="customer_id", how="left")
        .withColumn("order_month", F.date_format("order_purchase_ts", "yyyy-MM"))
        .groupBy("order_month", "customer_state")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.round(F.sum("total_payment"), 2).alias("total_revenue"),
            F.round(F.avg("total_payment"), 2).alias("avg_order_value"),
        )
        .orderBy("order_month", "customer_state")
    )
    gold_monthly_sales.write.mode("overwrite").parquet(
        str(LAKE_BASE / "gold" / "monthly_sales_by_state")
    )

    print("Selesai! Seluruh layer Bronze, Silver, dan Gold tersimpan di data/lakehouse/")
    spark.stop()


if __name__ == "__main__":
    run_medallion_pipeline()