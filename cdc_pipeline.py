"""
cdc_pipeline.py - Core CDC pipeline logic.

Reads changes from the customers source table since the last watermark
and writes classified events (INSERT / UPDATE / DELETE) to cdc_events.
"""

import sqlite3
from datetime import datetime

DB_PATH = "cdc_demo.db"
PIPELINE_NAME = "cdc_customers"


def get_watermark(conn: sqlite3.Connection) -> str:
    """Retrieve the last processed timestamp (high-water mark)."""
    cursor = conn.cursor()
    cursor.execute(
        "SELECT last_processed_at FROM pipeline_state WHERE pipeline_name = ?",
        (PIPELINE_NAME,),
    )
    row = cursor.fetchone()
    return row[0] if row else "1970-01-01 00:00:00"


def set_watermark(conn: sqlite3.Connection, timestamp: str) -> None:
    """Update the high-water mark after a successful pipeline run."""
    conn.execute(
        """
        INSERT INTO pipeline_state (pipeline_name, last_processed_at)
        VALUES (?, ?)
        ON CONFLICT(pipeline_name) DO UPDATE SET last_processed_at = excluded.last_processed_at
        """,
        (PIPELINE_NAME, timestamp),
    )
    conn.commit()


def fetch_changed_rows(conn: sqlite3.Connection, since: str) -> list:
    """
    Query source table for rows modified after the watermark.
    Returns list of dicts representing changed rows.
    """
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT customer_id, name, email, city, created_at, updated_at, is_deleted
        FROM customers
        WHERE updated_at > ?
        ORDER BY updated_at ASC
        """,
        (since,),
    )
    columns = [desc[0] for desc in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def classify_event(row: dict) -> str:
    """
    Determine event type based on row state.
    - If is_deleted = 1  -> DELETE
    - If created_at == updated_at -> INSERT  (new row, never modified)
    - Otherwise -> UPDATE
    """
    if row["is_deleted"] == 1:
        return "DELETE"
    # Strip microseconds for SQLite datetime comparison
    created = row["created_at"][:19]
    updated = row["updated_at"][:19]
    if created == updated:
        return "INSERT"
    return "UPDATE"


def write_cdc_events(conn: sqlite3.Connection, changes: list) -> dict:
    """Write classified CDC events to the cdc_events table."""
    counts = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    cursor = conn.cursor()

    for row in changes:
        event_type = classify_event(row)
        cursor.execute(
            """
            INSERT INTO cdc_events
                (customer_id, event_type, name, email, city, is_deleted, source_updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["customer_id"],
                event_type,
                row["name"],
                row["email"],
                row["city"],
                row["is_deleted"],
                row["updated_at"],
            ),
        )
        counts[event_type] += 1

    conn.commit()
    return counts


def run_pipeline(conn: sqlite3.Connection) -> None:
    """Execute one full CDC pipeline run."""
    run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"\n[PIPELINE] Running CDC pipeline at {run_time}")

    watermark = get_watermark(conn)
    print(f"[PIPELINE] Fetching changes since: {watermark}")

    changes = fetch_changed_rows(conn, watermark)
    print(f"[PIPELINE] Detected {len(changes)} change(s).")

    if not changes:
        print("[PIPELINE] No new changes. Pipeline run complete.")
        return

    counts = write_cdc_events(conn, changes)
    print(f"[PIPELINE] Processed: {counts['INSERT']} INSERT, "
          f"{counts['UPDATE']} UPDATE, {counts['DELETE']} DELETE")

    # Advance watermark to the latest updated_at we just processed
    new_watermark = max(row["updated_at"] for row in changes)
    set_watermark(conn, new_watermark)
    print(f"[PIPELINE] Watermark advanced to: {new_watermark}")


def print_cdc_summary(conn: sqlite3.Connection) -> None:
    """Print all captured CDC events for review."""
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT event_id, customer_id, event_type, name, email, city, captured_at
        FROM cdc_events
        ORDER BY event_id
        """
    )
    rows = cursor.fetchall()
    print(f"\n[SUMMARY] Total CDC events captured: {len(rows)}")
    print(f"{'ID':<5} {'CustID':<8} {'Event':<8} {'Name':<20} {'City':<15} {'Captured At'}")
    print("-" * 75)
    for r in rows:
        event_id, cust_id, event_type, name, email, city, captured_at = r
        print(f"{event_id:<5} {cust_id:<8} {event_type:<8} {str(name):<20} {str(city):<15} {captured_at}")


if __name__ == "__main__":
    conn = sqlite3.connect(DB_PATH)
    run_pipeline(conn)
    print_cdc_summary(conn)
    conn.close()