import os
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")
DB_NAME = os.getenv("POSTGRES_DB", "lakehouse_db")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")

DATA_DIR = Path("data/raw")
SCHEMA_NAME = "raw"


def get_engine():
    url = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(url)


def ingest_csv_to_postgres():
    engine = get_engine()

    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME};"))

    csv_files = sorted(DATA_DIR.glob("*.csv"))
    if not csv_files:
        print(f"Tidak ada file CSV di folder '{DATA_DIR}'.")
        print("Taruh file CSV (misal dataset Olist) ke dalam data/raw/ lalu jalankan ulang.")
        return

    for file_path in csv_files:
        # Membersihkan nama tabel agar rapi di PostgreSQL
        table_name = (
            file_path.stem.replace("olist_", "")
            .replace("_dataset", "")
            .lower()
        )
        print(f"Memproses {file_path.name} -> {SCHEMA_NAME}.{table_name} ...")

        df = pd.read_csv(file_path, low_memory=False)
        df.to_sql(
            name=table_name,
            con=engine,
            schema=SCHEMA_NAME,
            if_exists="replace",
            index=False,
            chunksize=10000,
        )
        print(f"Selesai! {len(df):,} baris masuk ke {SCHEMA_NAME}.{table_name}")


if __name__ == "__main__":
    ingest_csv_to_postgres()
