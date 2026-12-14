"""
run_demo.py - End-to-end demo runner for the CDC Pipeline.

Steps:
  1. Initialize the database schema
  2. Seed initial customer records
  3. Run CDC pipeline (captures INSERTs)
  4. Simulate changes (updates + soft-deletes)
  5. Run CDC pipeline again (captures UPDATEs and DELETEs)
  6. Print final summary of all captured events
"""

import os
import sqlite3
import time

from seed_data import seed_initial_data, simulate_changes
from cdc_pipeline import run_pipeline, print_cdc_summary

DB_PATH = "cdc_demo.db"
SCHEMA_PATH = "schema.sql"


def initialize_database() -> sqlite3.Connection:
    """Create the database and apply the schema."""
    # Remove old DB so the demo always starts fresh
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
        print(f"[DEMO] Removed existing database '{DB_PATH}'.")

    conn = sqlite3.connect(DB_PATH)

    with open(SCHEMA_PATH, "r") as f:
        schema_sql = f.read()

    conn.executescript(schema_sql)
    conn.commit()
    print(f"[DEMO] Database '{DB_PATH}' initialized from '{SCHEMA_PATH}'.")
    return conn


def main():
    print("=" * 60)
    print("  Change Data Capture (CDC) Pipeline Demo")
    print("=" * 60)

    # Step 1: Initialize DB
    print("\n[DEMO] Step 1: Initializing database...")
    conn = initialize_database()

    # Step 2: Seed initial data
    print("\n[DEMO] Step 2: Seeding 5 initial customer records...")
    seed_initial_data(conn)

    # Step 3: First pipeline run - should capture INSERTs
    print("\n[DEMO] Step 3: First pipeline run (expect INSERTs)...")
    run_pipeline(conn)

    # Step 4: Simulate changes (wait to ensure updated_at advances)
    print("\n[DEMO] Step 4: Simulating real-world changes (waiting 2s for timestamp delta)...")
    time.sleep(2)
    simulate_changes(conn)

    # Step