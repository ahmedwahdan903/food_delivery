import csv
import logging
import os

import psycopg
from dotenv import load_dotenv

os.makedirs("log", exist_ok=True)
logging.basicConfig(
    filename="log/load_batch.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

load_dotenv()

config = {
    "host": os.getenv("POSTGRES_HOST"),
    "port": os.getenv("POSTGRES_PORT"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
    "dbname": os.getenv("POSTGRES_DB"),
    "client_encoding": "utf8",
}

CSV_DIR = os.path.dirname(os.path.abspath(__file__))  # the CSVs sit next to this script

TABLES = {
    "channels": """
        channel_id   BIGINT PRIMARY KEY,
        channel_name TEXT,
        channel_type TEXT
    """,
    "drivers": """
        driver_id    BIGINT PRIMARY KEY,
        driver_modal TEXT,
        driver_type  TEXT
    """,
    "hubs": """
        hub_id        BIGINT PRIMARY KEY,
        hub_name      TEXT,
        hub_city      TEXT,
        hub_state     TEXT,
        hub_latitude  NUMERIC,
        hub_longitude NUMERIC
    """,
    "stores": """
        store_id         BIGINT PRIMARY KEY,
        hub_id           BIGINT,
        store_name       TEXT,
        store_segment    TEXT,
        store_plan_price NUMERIC,
        store_latitude   NUMERIC,
        store_longitude  NUMERIC
    """,
}


def read_file(path):
    # some files in this dataset are not UTF-8
    try:
        with open(path, encoding="utf-8-sig", newline="") as f:
            return f.read()
    except UnicodeDecodeError:
        with open(path, encoding="latin-1", newline="") as f:
            return f.read()


try:
    # one transaction: all tables are loaded, or none of them
    with psycopg.connect(**config) as conn:
        logging.info("Connected to PostgreSQL")
        conn.execute("CREATE SCHEMA IF NOT EXISTS batch")

        for table, columns in TABLES.items():
            data = read_file(os.path.join(CSV_DIR, f"{table}.csv"))
            header = next(csv.reader(data.splitlines()))

            conn.execute(f"CREATE TABLE IF NOT EXISTS batch.{table} ({columns})")
            conn.execute(f"TRUNCATE TABLE batch.{table}")  # safe to run again

            copy_sql = (
                f"COPY batch.{table} ({', '.join(header)}) "
                "FROM STDIN WITH (FORMAT csv, HEADER true)"
            )
            with conn.cursor() as cur:
                with cur.copy(copy_sql) as copy:
                    copy.write(data)
                logging.info("batch.%s: %d rows loaded", table, cur.rowcount)
                print(f"batch.{table}: {cur.rowcount} rows")

    logging.info("Batch load finished")
    print("Done")
except Exception:
    logging.exception("Batch load failed")
    raise