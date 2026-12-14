-- ============================================================
-- CDC Pipeline Demo - Database Schema
-- ============================================================

-- Source table: customers
-- Tracks changes via updated_at timestamp and soft-delete flag
CREATE TABLE IF NOT EXISTS customers (
    customer_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL,
    email         TEXT    NOT NULL UNIQUE,
    city          TEXT,
    created_at    TEXT    NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT    NOT NULL DEFAULT (datetime('now')),
    is_deleted    INTEGER NOT NULL DEFAULT 0  -- 0=active, 1=soft-deleted
);

-- Trigger: automatically update updated_at on any row change
CREATE TRIGGER IF NOT EXISTS customers_update_timestamp
AFTER UPDATE ON customers
FOR EACH ROW
BEGIN
    UPDATE customers
    SET updated_at = datetime('now')
    WHERE customer_id = OLD.customer_id;
END;

-- Target table: cdc_events
-- Audit log of every change detected by the pipeline
CREATE TABLE IF NOT EXISTS cdc_events (
    event_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id    INTEGER NOT NULL,
    event_type     TEXT    NOT NULL,  -- INSERT, UPDATE, DELETE
    name           TEXT,
    email          TEXT,
    city           TEXT,
    is_deleted     INTEGER,
    source_updated_at  TEXT NOT NULL,
    captured_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Pipeline state: stores the high-water mark for incremental processing
CREATE TABLE IF NOT EXISTS pipeline_state (
    pipeline_name  TEXT PRIMARY KEY,
    last_processed_at  TEXT NOT NULL DEFAULT '1970-01-01 00:00:00'
);

-- Initialize pipeline state row
INSERT OR IGNORE INTO pipeline_state (pipeline_name, last_processed_at)
VALUES ('cdc_customers', '1970-01-01 00:00:00');