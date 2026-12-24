import io
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from confluent_kafka import Consumer, KafkaException
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]  # project folder
load_dotenv(ROOT / ".env")

LOG_DIR = ROOT / "log" / "extract_stream"
LOG_DIR.mkdir(parents=True, exist_ok=True)
(ROOT / "state").mkdir(exist_ok=True)
logging.basicConfig(
    filename=LOG_DIR / "extract_stream.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

CONFIG_FILE = ROOT / "config" / "table_streaming.yml"
STATE_FILE = ROOT / "state" / "stream_state.json"
VOLUME_PATH = os.getenv("DATABRICKS_STREAM_VOLUME", "/Volumes/food_delivery/bronze_layer/raw_data_stream")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096")
FLUSH_SECONDS = int(os.getenv("STREAM_FLUSH_SECONDS", 30))    # upload every N seconds
MAX_MESSAGES = int(os.getenv("STREAM_MAX_MESSAGES", 5000))    # or every N messages
RUN_SECONDS = int(os.getenv("STREAM_RUN_SECONDS", 0))        # 0 = run forever
TOPIC_PREFIX = "delivery.streaming."

# type in table_streaming.yml -> (Parquet type, converter for the Debezium value)
TYPES = {
    "BIGINT": (pa.int64(), int),
    "NUMERIC": (pa.float64(), float),
    "TEXT": (pa.string(), str),
    # Debezium sends TIMESTAMP as microseconds since 1970
    "TIMESTAMP": (pa.timestamp("us"), lambda v: datetime(1970, 1, 1) + timedelta(microseconds=v)),
}

# information about the change itself, added to every row
META = {"_op": pa.string(), "_lsn": pa.int64(), "_ts_ms": pa.int64(),
        "_kafka_partition": pa.int64(), "_kafka_offset": pa.int64(),
        "batch_id": pa.int64(), "batch_date": pa.string()}


def load_tables():
    tables = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))["streaming"]
    for name, meta in tables.items():
        unknown = sorted(set(meta["columns"].values()) - set(TYPES))
        if unknown:
            raise ValueError(f"{name}: unsupported types in table_streaming.yml: {unknown}")
    return tables


def load_batch_id():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())["last_batch_id"]
    return 0


def save_batch_id(batch_id):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps({"last_batch_id": batch_id}))
    tmp.replace(STATE_FILE)


def to_row(message, columns):
    """Turn a Debezium event into one flat row."""
    event = json.loads(message.value())
    data = event["before"] if event["op"] == "d" else event["after"]  # a delete has no "after"
    row = {}
    for name, type_name in columns.items():
        value = data.get(name)
        row[name] = None if value is None else TYPES[type_name][1](value)
    row.update(_op=event["op"], _lsn=event["source"].get("lsn"), _ts_ms=event.get("ts_ms"),
               _kafka_partition=message.partition(), _kafka_offset=message.offset())
    return row, set(data) - set(columns)


def to_parquet(rows, columns):
    fields = [(name, TYPES[type_name][0]) for name, type_name in columns.items()]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields + list(META.items()))), buffer)
    buffer.seek(0)
    return buffer


def flush(workspace, tables, pending):
    """Upload everything collected so far. Raises if any upload fails."""
    batch_id = load_batch_id() + 1
    batch_date = datetime.now(ZoneInfo("Africa/Cairo")).strftime("%Y-%m-%d %H:%M:%S")
    for table, rows in pending.items():
        for row in rows:
            row.update(batch_id=batch_id, batch_date=batch_date)
        # a new name for new data, so the file arrival trigger notices it
        file_name = f"{table}_p{rows[0]['_kafka_partition']}_{rows[0]['_kafka_offset']}-{rows[-1]['_kafka_offset']}.parquet"
        folder = f"{VOLUME_PATH}/{table}"
        workspace.files.create_directory(folder)
        workspace.files.upload(f"{folder}/{file_name}", to_parquet(rows, tables[table]["columns"]), overwrite=True)
        logging.info("%s: %d events uploaded -> %s", table, len(rows), file_name)
    save_batch_id(batch_id)


def commit(consumer):
    """Retry: during a broker failover the commit can fail for a few seconds."""
    for attempt in range(1, 11):
        try:
            consumer.commit(asynchronous=False)
            return
        except KafkaException as error:
            logging.warning("Commit failed (attempt %d): %s", attempt, error)
            if attempt == 10:
                raise
            time.sleep(3)


def main():
    missing = [name for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN") if not os.getenv(name)]
    if missing:
        raise KeyError(f"missing in .env: {missing}")
    workspace = WorkspaceClient()
    tables = load_tables()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "databricks_uploader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit only after a successful upload
    })
    consumer.subscribe([TOPIC_PREFIX + table for table in tables])
    logging.info("Consumer started")

    pending, count, seen_new = {}, 0, set()
    started = last_flush = time.monotonic()
    try:
        while True:
            message = consumer.poll(1.0)
            if message is not None and message.error():
                if message.error().fatal():
                    raise KafkaException(message.error())
                # temporary problems (broker down, topic not created yet): the client retries
                logging.warning("Kafka: %s", message.error())
            elif message is not None:
                count += 1  # tombstones are counted so their offset is committed too
                if message.value() is not None:
                    table = message.topic().removeprefix(TOPIC_PREFIX)
                    row, new = to_row(message, tables[table]["columns"])
                    pending.setdefault(table, []).append(row)
                    for column in new - seen_new:
                        logging.warning("%s: column not in table_streaming.yml: %s", table, column)
                    seen_new |= new

            due = time.monotonic() - last_flush >= FLUSH_SECONDS
            time_up = RUN_SECONDS and time.monotonic() - started >= RUN_SECONDS
            if count and (due or time_up or count >= MAX_MESSAGES):
                flush(workspace, tables, pending)
                commit(consumer)  # only after every upload succeeded
                pending, count = {}, 0
                last_flush = time.monotonic()
            elif due:
                last_flush = time.monotonic()
            if time_up:
                break  # everything collected is uploaded and committed
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logging.info("Stopped by user")
    except DatabricksError:
        logging.exception("Databricks upload failed, offsets were not committed")
        sys.exit(1)
    except KafkaException:
        logging.exception("Kafka error, check that the containers are running")
        sys.exit(1)
    except Exception:
        logging.exception("Consumer failed")
        sys.exit(1)