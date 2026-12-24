import json
import logging
import os
import time
import urllib.error
import urllib.request

from dotenv import load_dotenv

os.makedirs("log", exist_ok=True)
logging.basicConfig(
    filename="log/register_connector.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

load_dotenv()

URL = "http://localhost:8083/connectors/delivery-connector"

config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    # PostgreSQL runs on your machine, Debezium runs inside Docker
    "database.hostname": "host.docker.internal",
    "database.port": os.getenv("POSTGRES_PORT"),
    "database.user": os.getenv("POSTGRES_USER"),
    "database.password": os.getenv("POSTGRES_PASSWORD"),
    "database.dbname": os.getenv("POSTGRES_DB"),
    "topic.prefix": "delivery",
    "plugin.name": "pgoutput",
    "slot.name": "delivery_slot",
    "publication.name": "delivery_publication",
    "publication.autocreate.mode": "filtered",
    "table.include.list": "streaming.orders,streaming.deliveries,streaming.payments",
    "decimal.handling.mode": "string",  # keep NUMERIC readable
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}


def call(url, body=None):
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"},
        method="PUT" if body else "GET",
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


try:
    call(f"{URL}/config", config)  # creates the connector, or updates it
    logging.info("Connector registered")
    time.sleep(5)
    status = call(f"{URL}/status")
    logging.info("Status: %s", status)
    print("connector:", status["connector"]["state"])
    for task in status["tasks"]:
        print("task:", task["state"])
        if task["state"] == "FAILED":
            print(task["trace"][:1500])
except urllib.error.HTTPError as error:
    message = error.read().decode()
    logging.error("HTTP %s: %s", error.code, message)
    print(message)
except Exception:
    logging.exception("Registration failed")
    raise