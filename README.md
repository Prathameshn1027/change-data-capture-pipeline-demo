# Change Data Capture (CDC) Pipeline Demo

A simplified CDC pipeline built with Python and SQLite that detects and processes changes (inserts, updates, deletes) in a source database table and streams them into a target audit table.

## What This Demonstrates

- **Python**: ETL logic, database interaction with `sqlite3`, scheduling with a loop
- **SQL**: Table design with timestamps, trigger-based change tracking, queries to detect deltas
- **ETL Concepts**: Change detection, incremental processing, audit logging, idempotent pipeline runs

## Project Structure

```
cdc-pipeline-demo/
├── README.md
├── schema.sql          # Source and target table definitions + CDC trigger
├── seed_data.py        # Populates source table with sample data and simulates changes
├── cdc_pipeline.py     # Core CDC pipeline that detects and processes changes
└── run_demo.py         # End-to-end demo runner
```

## How It Works

1. A `customers` source table tracks row-level changes using an `updated_at` timestamp and a `is_deleted` soft-delete flag.
2. A SQLite trigger automatically updates `updated_at` on every row change.
3. The CDC pipeline queries for rows modified since the last run (`last_processed_at` watermark).
4. Detected changes are classified as INSERT, UPDATE, or DELETE and written to a `cdc_events` target table.

## Setup & Run

### Requirements

- Python 3.8+
- No third-party packages needed (uses only the standard library)

### Run the Demo

```bash
# Clone the repo
git clone https://github.com/yourusername/cdc-pipeline-demo.git
cd cdc-pipeline-demo

# Run the full end-to-end demo
python run_demo.py
```

This will:
1. Create the database and tables
2. Seed initial customer records
3. Run the CDC pipeline (captures initial inserts)
4. Simulate updates and deletes
5. Run the CDC pipeline again (captures changes)
6. Print a summary of all captured CDC events

### Run Pipeline Standalone

```bash
python cdc_pipeline.py
```

## Example Output

```
[DEMO] Setting up database...
[DEMO] Seeding initial data (5 customers)...
[PIPELINE] Running CDC pipeline at 2024-01-15 10:00:00
[PIPELINE] Detected 5 changes since 1970-01-01 00:00:00
[PIPELINE] Processed: 5 INSERT, 0 UPDATE, 0 DELETE
[DEMO] Simulating changes: updating 2 customers, deleting 1...
[PIPELINE] Running CDC pipeline at 2024-01-15 10:00:05
[PIPELINE] Detected 3 changes since 2024-01-15 10:00:00
[PIPELINE] Processed: 0 INSERT, 2 UPDATE, 1 DELETE
[DEMO] CDC Events captured:
  - customer_id=1 | event=INSERT | name=Alice Johnson
  - customer_id=2 | event=INSERT | name=Bob Smith
  ...
```

## Key Concepts

| Concept | Implementation |
|---|---|
| Watermark | `pipeline_state` table stores last processed timestamp |
| Soft Delete | `is_deleted` flag instead of physical row removal |
| Change Detection | Query `WHERE updated_at > last_watermark` |
| Audit Log | `cdc_events` table stores every change with event type and timestamp |

## Extending This Project

- Swap SQLite for PostgreSQL or MySQL
- Add a message queue (Kafka, RabbitMQ) between detection and processing
- Build a dashboard to visualize CDC events over time
- Add schema evolution handling