import csv
import json
import logging
import os
import time
from collections import defaultdict

import psycopg
from dotenv import load_dotenv

os.makedirs("log", exist_ok=True)
os.makedirs("state", exist_ok=True)
logging.basicConfig(
    filename="log/simulator.log",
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
}

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", 100))             # orders per cycle
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", 10))  # wait between cycles

CSV_DIR = "pure_data/will_be_streaming"
STATE_FILE = "state/simulator_last_row.json"


def read_csv(table):
    with open(f"{CSV_DIR}/{table}.csv", encoding="utf-8-sig", newline="") as f:
        # empty text becomes NULL
        return [{k: v if v != "" else None for k, v in row.items()} for row in csv.DictReader(f)]


def group_by(rows, column):
    groups = defaultdict(list)
    for row in rows:
        groups[row[column]].append(row)
    return groups


def new_order(order):
    """The order as it looks when it has just been placed."""
    row = dict(order)
    row["order_status"] = "CREATED"
    for column in row:
        is_later_moment = column.startswith("order_moment_") and column != "order_moment_created"
        if is_later_moment or column.startswith("order_metric_"):
            row[column] = None
    return row


def upsert(cur, table, key, rows):
    if not rows:
        return
    columns = list(rows[0])
    others = [c for c in columns if c != key]
    sql = (
        f"INSERT INTO streaming.{table} AS t ({', '.join(columns)}) "
        f"VALUES ({', '.join(['%s'] * len(columns))}) "
        f"ON CONFLICT ({key}) DO UPDATE SET "
        f"{', '.join(f'{c} = EXCLUDED.{c}' for c in others)} "
        # an identical row is ignored, so it does not create a CDC event
        f"WHERE ({', '.join(f't.{c}' for c in others)}) "
        f"IS DISTINCT FROM ({', '.join(f'EXCLUDED.{c}' for c in others)})"
    )
    cur.executemany(sql, [[row[c] for c in columns] for row in rows])


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {"open_from": 0, "next_row": 0}


def save_state(state):
    with open(STATE_FILE + ".tmp", "w") as f:
        json.dump(state, f)
    os.replace(STATE_FILE + ".tmp", STATE_FILE)  # never leaves a half-written file


def main():
    print("Reading CSV files...")
    orders = read_csv("orders")
    payments = group_by(read_csv("payments"), "payment_order_id")
    deliveries = group_by(read_csv("deliveries"), "delivery_order_id")
    state = load_state()

    with psycopg.connect(**config, autocommit=True) as conn:
        conn.execute("SET datestyle TO 'ISO, MDY'")  # CSV dates are month/day/year
        logging.info("Connected to PostgreSQL")

        while state["open_from"] < len(orders):
            start = state["next_row"]
            new = orders[start:start + CHUNK_SIZE]
            old = orders[state["open_from"]:start]  # last cycle's orders, now finished

            with conn.transaction(), conn.cursor() as cur:
                # 1) finish the previous orders (updates)
                upsert(cur, "orders", "order_id", old)
                upsert(cur, "deliveries", "delivery_id",
                       [d for o in old for d in deliveries.get(o["delivery_order_id"], [])])

                # 2) place new orders (inserts)
                upsert(cur, "orders", "order_id", [new_order(o) for o in new])
                upsert(cur, "payments", "payment_id",
                       [p for o in new for p in payments.get(o["payment_order_id"], [])])
                upsert(cur, "deliveries", "delivery_id",
                       [{**d, "delivery_status": "DELIVERING"}
                        for o in new for d in deliveries.get(o["delivery_order_id"], [])])

            # saved only after the transaction has committed
            state = {"open_from": start, "next_row": start + len(new)}
            save_state(state)

            message = f"new orders: {len(new)} | finished orders: {len(old)} | next row: {state['next_row']}"
            logging.info(message)
            print(message)
            time.sleep(INTERVAL_SECONDS)

    logging.info("All orders were sent")
    print("Done")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logging.info("Stopped by user")
        print("Stopped")
    except Exception:
        logging.exception("Simulator failed")
        raise