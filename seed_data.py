"""
seed_data.py - Seed the customers table with initial data and simulate changes.
"""

import sqlite3
import time

DB_PATH = "cdc_demo.db"

INITIAL_CUSTOMERS = [
    ("Alice Johnson", "alice@example.com", "New York"),
    ("Bob Smith",     "bob@example.com",   "Chicago"),
    ("Carol White",   "carol@example.com", "Austin"),
    ("David Lee",     "david@example.com", "Seattle"),
    ("Eva Martinez",  "eva@example.com",   "Miami"),
]


def seed_initial_data(conn: sqlite3.Connection) -> None:
    """Insert initial customer records into the source table."""
    cursor = conn.cursor()
    cursor.executemany(
        """
        INSERT OR IGNORE INTO customers (name, email, city)
        VALUES (?, ?, ?)
        """,
        INITIAL_CUSTOMERS,
    )
    conn.commit()
    print(f"[SEED] Inserted {cursor.rowcount} new customer(s).")


def simulate_changes(conn: sqlite3.Connection) -> None:
    """
    Simulate real-world changes:
      - Update city for two customers
      - Soft-delete one customer
    """
    cursor = conn.cursor()

    # Update city for Alice and Bob
    cursor.execute(
        "UPDATE customers SET city = ? WHERE email = ?",
        ("Los Angeles", "alice@example.com"),
    )
    cursor.execute(
        "UPDATE customers SET city = ? WHERE email = ?",
        ("Denver", "bob@example.com"),
    )

    # Soft-delete Carol
    cursor.execute(
        "UPDATE customers SET is_deleted = 1 WHERE email = ?",
        ("carol@example.com",),
    )

    conn.commit()
    print("[SEED] Simulated changes: updated 2 customers, soft-deleted 1.")


if __name__ == "__main__":
    conn = sqlite3.connect(DB_PATH)
    seed_initial_data(conn)
    print("[SEED] Waiting 2 seconds before simulating changes...")
    time.sleep(2)
    simulate_changes(conn)
    conn.close()