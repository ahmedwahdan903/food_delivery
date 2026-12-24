import io
import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from dotenv import load_dotenv
from psycopg import sql
from psycopg.types.numeric import FloatLoader

ROOT = Path(__file__).resolve().parents[2]  # project folder, works from any directory
load_dotenv(ROOT / ".env")

LOG_DIR = ROOT / "log" / "extract_batch"
LOG_DIR.mkdir(parents=True, exist_ok=True)
(ROOT / "state").mkdir(exist_ok=True)
logging.basicConfig(
    filename=LOG_DIR / "extract_batch.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

config = {
    "host": os.getenv("POSTGRES_HOST"),
    "port": os.getenv("POSTGRES_PORT"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
    "dbname": os.getenv("POSTGRES_DB"),
}

BATCH_SIZE = int(os.getenv("BATCH_SIZE", 1000))
VOLUME_PATH = os.getenv("DATABRICKS_BATCH_VOLUME", "/Volumes/food_delivery/bronze_layer/raw_data_batch")
STATE_FILE = ROOT / "state" / "batch_extract_state.json"  # updated only after a successful upload

CONFIG_FILE = ROOT / "config" / "table_batch.yml"  # the metadata

# type in table_batch.yml -> Parquet type
TYPES = {
    "BIGINT": pa.int64(),
    "NUMERIC": pa.float64(),
    "TEXT": pa.string(),
    "TIMESTAMP": pa.timestamp("us"),
}

def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {"last_batch_id": 0, "watermark": {}, "last_count": {}}


def save_state(path, state):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(path)


def load_tables():
    tables = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))["batch"]
    for name, meta in tables.items():
        if meta["primary_key"] not in meta["columns"]:
            raise ValueError(f"{name}: the primary key must be listed in columns")
        unknown = sorted(set(meta["columns"].values()) - set(TYPES))
        if unknown:
            raise ValueError(f"{name}: unsupported types in table_batch.yml: {unknown}")
    return tables


def check_new_columns(conn, table, columns):
    """Warn about source columns that are not in the metadata yet."""
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'batch' AND table_name = %s",
        (table,),
    ).fetchall()
    new = sorted({row[0] for row in rows} - set(columns))
    if new:
        message = f"{table}: columns in the source but not in table_batch.yml: {new}"
        logging.warning(message)


def extract(conn, table, meta, last_key):
    """Return the next BATCH_SIZE rows after last_key."""
    key = sql.Identifier(meta["primary_key"])
    where = sql.SQL("WHERE {} > %s").format(key) if last_key is not None else sql.SQL("")
    query = sql.SQL("SELECT {} FROM batch.{} {} ORDER BY {} LIMIT %s").format(
        sql.SQL(", ").join(map(sql.Identifier, meta["columns"])),
        sql.Identifier(table),
        where,
        key,
    )
    params = [last_key] if last_key is not None else []
    cur = conn.execute(query, params + [BATCH_SIZE])
    return cur.fetchall()


def to_parquet(columns, rows, batch_id, batch_date):
    """Build the Parquet file in memory, nothing is written to disk."""
    arrays, names = [], []
    for i, (name, type_name) in enumerate(columns.items()):
        values = [row[i] for row in rows]
        if type_name == "TEXT":
            values = [None if v is None else str(v) for v in values]
        # pyarrow would silently cut 1.5 to 1, so stop instead
        if type_name == "BIGINT" and any(isinstance(v, float) and not v.is_integer() for v in values):
            raise ValueError(f"{name}: has decimal values, use NUMERIC in table_batch.yml")
        arrays.append(pa.array(values, type=TYPES[type_name]))
        names.append(name)
    arrays.append(pa.array([batch_id] * len(rows), type=pa.int64()))
    arrays.append(pa.array([batch_date] * len(rows), type=pa.string()))
    names += ["batch_id", "batch_date"]

    buffer = io.BytesIO()
    pq.write_table(pa.table(arrays, names=names), buffer)
    buffer.seek(0)
    return buffer


def upload(workspace, table, file_name, buffer):
    folder = f"{VOLUME_PATH}/{table}"
    workspace.files.create_directory(folder)  # no error if it already exists
    workspace.files.upload(f"{folder}/{file_name}", buffer, overwrite=True)


current_table = None  # used in error messages


def fail(problem, error):
    """Log the full error and exit with code 1."""
    where = f" (table: {current_table})" if current_table else ""
    message = f"{problem}{where}: {error}"
    logging.error(message, exc_info=error)
    sys.exit(1)  # a non-zero code tells Airflow the task failed


def main():
    global current_table
    state = load_state()
    batch_id = state["last_batch_id"] + 1
    batch_date = datetime.now(ZoneInfo("Africa/Cairo")).strftime("%Y-%m-%d %H:%M:%S")
    total = 0

    missing = [name for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN") if not os.getenv(name)]
    if missing:
        raise KeyError(f"missing in .env: {missing}")
    workspace = WorkspaceClient()  # reads DATABRICKS_HOST and DATABRICKS_TOKEN

    with psycopg.connect(**config) as conn:
        conn.adapters.register_loader("numeric", FloatLoader)
        logging.info("Connected to PostgreSQL | batch_id=%d", batch_id)

        for table, meta in load_tables().items():
            current_table = table
            key = meta["primary_key"]
            check_new_columns(conn, table, meta["columns"])
            rows = extract(conn, table, meta, state["watermark"].get(table))

            if not rows:
                if state["last_count"].get(table) == BATCH_SIZE:
                    message = f"{table}: 0 rows after a full batch, check the source"
                    logging.warning(message)
                else:
                    logging.info("%s: no new rows", table)
                state["last_count"][table] = 0
                continue

            file_name = f"{table}_batch_{batch_id:06d}.parquet"
            upload(workspace, table, file_name, to_parquet(meta["columns"], rows, batch_id, batch_date))

            key_index = list(meta["columns"]).index(key)
            state["watermark"][table] = rows[-1][key_index]
            state["last_count"][table] = len(rows)
            total += len(rows)
            logging.info("%s: %d rows uploaded -> %s", table, len(rows), file_name)

    current_table = None
    # reached only if every upload succeeded, so the offsets can move forward
    if total:
        state["last_batch_id"] = batch_id  # a run with no data does not use a batch_id
    save_state(STATE_FILE, state)
    logging.info("Batch %d finished | %d rows", batch_id, total)


if __name__ == "__main__":
    try:
        main()
    except FileNotFoundError as error:
        fail("a file is missing", error)
    except yaml.YAMLError as error:
        fail("table_batch.yml is not valid YAML, check the spaces", error)
    except KeyError as error:
        fail("a key is missing in table_batch.yml, .env or the state file", error)
    except psycopg.OperationalError as error:
        fail("cannot connect to PostgreSQL, check the service and .env", error)
    except psycopg.errors.UndefinedTable as error:
        fail("the table is not in the source", error)
    except psycopg.errors.UndefinedColumn as error:
        fail("a column in table_batch.yml is not in the source", error)
    except (ValueError, TypeError, pa.ArrowException) as error:
        fail("bad value or wrong type", error)
    except DatabricksError as error:
        fail("Databricks upload failed, check the token, its scopes and the volume path", error)
    except OSError as error:
        fail("cannot read or write a file, check permissions and disk space", error)
    except Exception as error:
        fail("unexpected error", error)