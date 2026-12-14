import sqlite3
from contextlib import contextmanager

DB_PATH = "job_broker.db"

def init_db(db_path: str = DB_PATH):
    with get_conn(db_path) as conn:
        conn.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;

        CREATE TABLE IF NOT EXISTS system_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        INSERT OR IGNORE INTO system_state (key, value) VALUES ('sim_time', '0.0');
        INSERT OR IGNORE INTO system_state (key, value) VALUES ('idle_timeout_sec', '300.0');

        CREATE TABLE IF NOT EXISTS nodes (
            node_id TEXT PRIMARY KEY,
            node_type TEXT NOT NULL,
            total_gpus INTEGER NOT NULL,
            hourly_rate REAL NOT NULL,
            interruptible INTEGER NOT NULL,
            state TEXT NOT NULL,
            assigned_team TEXT,
            launched_at REAL NOT NULL,
            ready_at REAL,
            terminated_at REAL,
            reclaim_at REAL,
            last_busy_at REAL,
            billed_seconds REAL DEFAULT 0.0,
            total_cost REAL DEFAULT 0.0
        );

        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            idempotency_key TEXT UNIQUE,
            team TEXT NOT NULL,
            gpus INTEGER NOT NULL,
            estimated_minutes REAL NOT NULL,
            actual_minutes REAL,
            final_status TEXT,
            priority TEXT NOT NULL,
            status TEXT NOT NULL,
            node_id TEXT,
            submitted_at REAL NOT NULL,
            started_at REAL,
            finished_at REAL,
            run_seconds REAL DEFAULT 0.0,
            preemptions INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS cost_ledger (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL NOT NULL,
            node_id TEXT NOT NULL,
            team TEXT NOT NULL,
            category TEXT NOT NULL,
            gpu_hours REAL NOT NULL,
            cost REAL NOT NULL
        );
        """)

@contextmanager
def get_conn(db_path: str = DB_PATH):
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()
