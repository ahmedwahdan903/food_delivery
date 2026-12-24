# Food Delivery Data Platform

End-to-end data engineering CV project: streaming and batch ingestion into a medallion architecture on Databricks, served to Power BI.

> Dataset, table design and warehouse model are not defined yet. Table names below are examples.

## Working Rules
- Reply in Egyptian Arabic, concise and practical.
- Give complete, ready-to-run code and explain terminal commands, flags and output.
- Suggest improvements and flag problems, but wait for approval before applying them.
- Databricks code is shared in chat and copied into Databricks manually.

## Environment
- Local machine: Docker installed, 16GB RAM or more.
- Databricks Free Edition (restricted outbound internet, so data is pushed from the local machine).

## Architecture
```mermaid
flowchart LR
    subgraph Local["Local (Docker)"]
        SIM[Simulator] -->|upsert| PG[(PostgreSQL)]
        PG --> DBZ[Debezium CDC] --> K[Kafka] --> C[Consumer]
        PG --> BE[Batch Extractor]
        C --> RAW[raw_data]
        BE --> RAW
        RAW --> UP[Uploader: databricks-sdk]
    end
    subgraph DBX["Databricks"]
        V[Volume] --> B[Bronze] --> S[Silver] --> G[Gold / DWH]
    end
    UP --> V
    G --> PBI[Power BI]
```

## Tech Stack
PostgreSQL, Debezium, Kafka, Databricks (Auto Loader, SQL, Delta Lake), dbt (tests only), Databricks Workflows, GitHub Actions, Power BI.

## Data Flow
1. Full dataset is split into batch tables and streaming tables (e.g. `orders` streaming; `customers`, `restaurants` batch).
2. Batch data is loaded into PostgreSQL. Streaming tables are created empty.
3. The simulator upserts streaming data gradually; chunk size and interval are configurable.
4. Debezium publishes changes to Kafka. The consumer writes files to `raw_data`, then commits offsets.
5. The batch extractor writes batch data to `raw_data`.
6. The uploader sends `raw_data` files to a Databricks Volume.

## Data Layers
| Layer | Responsibility | Load strategy |
|---|---|---|
| Bronze | Raw data with `batch_id`, `batch_date` | Incremental append |
| Silver | Cleaning, deduplication, upsert, quarantine | Incremental by `batch_id` |
| Gold | Facts and dimensions, left joins to dimensions | Full rebuild from all Silver data |

## Rules
- **Duplicates:** in most tables, compare the whole row. Same key with a change (e.g. order state) is upserted; an identical row is ignored.
- **Ordering:** an older `updated_at` never overwrites a newer row.
- **Late-arriving dimensions:** keep the order and its real `customer_id`; show missing attributes as `Unknown` until the dimension arrives.
- **Deletes:** a row deleted at the source is deleted in Silver and Gold. For streaming tables, Debezium delete events drive this; Bronze keeps the history.
- **Metadata-driven:** table config handles columns, keys, and added or removed columns.
- **Data quality:** dbt tests between layers; invalid rows go to quarantine.
- **State:** `state/` stores `simulator_last_row`, `last_batch_id`, `batch_extract_watermark`; updated only after success. Kafka stores consumer offsets.
- **Time:** `Africa/Cairo`, format `YYYY-MM-DD HH:MM:SS`.
- **Logging:** log files instead of `print`.
- **Secrets:** in `.env`, never committed or shared.

## Pending Approval
- New columns: Auto Loader `addNewColumns` in Bronze, then added to Silver through the table config.
- Deletes in batch tables: extract the full table each time and remove rows missing from the latest batch.

## Local Structure (ingestion only, on the local machine)
```
streaming & batch/
├── extract_data/          # batch, stream (consumer)
├── load_to_databricks/
├── log/
├── pure_data/             # all_data, will_be_batch, will_be_streaming
├── raw_data/              # batch, streaming
├── setup/                 # docker-compose.yml, create_tables.sql, load_batch.py
├── simulator/
├── state/
├── .env
└── .gitignore             # .env, pure_data/, raw_data/, log/
```

## Databricks Structure
Separate from the local one; to be defined later.
