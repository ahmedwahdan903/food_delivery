import logging
import os

import psycopg
from dotenv import load_dotenv

os.makedirs("log", exist_ok=True)
logging.basicConfig(
    filename="log/create_in_pg.log",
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
}
db_name = os.getenv("POSTGRES_DB")

TABLES_SQL = """
CREATE SCHEMA IF NOT EXISTS streaming;
CREATE SCHEMA IF NOT EXISTS batch;

CREATE TABLE IF NOT EXISTS streaming.orders (
    order_id                           BIGINT PRIMARY KEY,
    store_id                           BIGINT,
    channel_id                         BIGINT,
    payment_order_id                   BIGINT,
    delivery_order_id                  BIGINT,
    order_status                       TEXT,
    order_amount                       NUMERIC,
    order_delivery_fee                 NUMERIC,
    order_delivery_cost                NUMERIC,
    order_created_hour                 INT,
    order_created_minute               INT,
    order_created_day                  INT,
    order_created_month                INT,
    order_created_year                 INT,
    order_moment_created               TIMESTAMP,
    order_moment_accepted              TIMESTAMP,
    order_moment_ready                 TIMESTAMP,
    order_moment_collected             TIMESTAMP,
    order_moment_in_expedition         TIMESTAMP,
    order_moment_delivering            TIMESTAMP,
    order_moment_delivered             TIMESTAMP,
    order_moment_finished              TIMESTAMP,
    order_metric_collected_time        NUMERIC,
    order_metric_paused_time           NUMERIC,
    order_metric_production_time       NUMERIC,
    order_metric_walking_time          NUMERIC,
    order_metric_expediton_speed_time  NUMERIC,
    order_metric_transit_time          NUMERIC,
    order_metric_cycle_time            NUMERIC
);

CREATE TABLE IF NOT EXISTS streaming.deliveries (
    delivery_id               BIGINT PRIMARY KEY,
    delivery_order_id         BIGINT,
    driver_id                 BIGINT,
    delivery_distance_meters  NUMERIC,
    delivery_status           TEXT
);

CREATE TABLE IF NOT EXISTS streaming.payments (
    payment_id        BIGINT PRIMARY KEY,
    payment_order_id  BIGINT,
    payment_amount    NUMERIC,
    payment_fee       NUMERIC,
    payment_method    TEXT,
    payment_status    TEXT
);
"""

try:
    # create the database (needs autocommit)
    with psycopg.connect(**config, dbname="postgres", autocommit=True) as conn:
        logging.info("Connected to PostgreSQL")
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (db_name,)
        ).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{db_name}"')
            logging.info("Database %s created", db_name)

    # create the schemas and tables inside the new database
    with psycopg.connect(**config, dbname=db_name) as conn:
        conn.execute(TABLES_SQL)
    logging.info("Schemas and tables created")
    print("Done")
except Exception:
    logging.exception("Setup failed")
    raise