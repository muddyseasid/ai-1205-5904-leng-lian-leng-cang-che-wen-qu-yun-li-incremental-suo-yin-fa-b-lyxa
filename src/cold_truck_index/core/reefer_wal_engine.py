"""SQLite WAL persistence engine with BEGIN IMMEDIATE optimistic locking and atomic JSON export."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class OptimisticLockError(RuntimeError):
    """Raised when a generation pointer CAS switch sees a stale epoch or revision."""


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def default_project_root() -> Path:
    """Locate project root from package location."""
    return Path(__file__).resolve().parents[3]


def load_project_config(filename: str, config_dir: str | Path | None = None) -> dict[str, Any]:
    """Load JSON configuration from REEFER_CONFIG_DIR or repository configs/."""
    base = Path(config_dir) if config_dir is not None else Path(
        os.environ.get("REEFER_CONFIG_DIR", str(default_project_root() / "configs"))
    )
    target = base / filename
    if not target.is_file():
        raise FileNotFoundError(f"Configuration file not found: {target}")
    return json.loads(target.read_text(encoding="utf-8"))


def atomic_write_json(target_path: str | Path, payload: dict[str, Any], fsync: bool = True) -> Path:
    """Atomically write JSON via temp file in target directory + os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.stem}.", suffix=".tmp", dir=str(dest.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            if fsync:
                os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


class ReeferWalEngine:
    """SQLite WAL storage engine coordinating generation pointers, segments, and vouchers."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        raw = db_path if db_path is not None else os.environ.get("REEFER_DB_PATH")
        if not raw:
            raw = str(default_project_root() / "var" / "cold_truck.db")
        self.db_path = Path(raw)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL mode and explicit transactions."""
        conn = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    @contextmanager
    def immediate_tx(self) -> Iterator[sqlite3.Connection]:
        """Run a BEGIN IMMEDIATE transaction to serialize generation pointer mutations."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        """Create WAL schema tables and initialize the primary stream pointer row."""
        conn = self.connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS epoch_pointers (
                    stream_name TEXT PRIMARY KEY,
                    current_epoch INTEGER NOT NULL,
                    healthy_epoch INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS generation_snapshots (
                    epoch_id INTEGER PRIMARY KEY,
                    parent_epoch INTEGER,
                    config_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    healthy INTEGER NOT NULL,
                    segment_count INTEGER NOT NULL,
                    tombstone_count INTEGER NOT NULL,
                    total_available_kg REAL NOT NULL,
                    segments_json TEXT NOT NULL,
                    postings_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS segment_manifests (
                    segment_id TEXT PRIMARY KEY,
                    epoch_id INTEGER NOT NULL,
                    tier TEXT NOT NULL,
                    record_count INTEGER NOT NULL,
                    tombstone_count INTEGER NOT NULL,
                    min_seq_no INTEGER NOT NULL,
                    max_seq_no INTEGER NOT NULL,
                    checksum TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS reconcile_vouchers (
                    voucher_id TEXT PRIMARY KEY,
                    epoch_id INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    reconciled INTEGER NOT NULL,
                    voucher_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS fault_revoke_orders (
                    alarm_id TEXT PRIMARY KEY,
                    truck_id TEXT NOT NULL,
                    zone_type TEXT NOT NULL,
                    fault_code TEXT NOT NULL,
                    target_epoch INTEGER NOT NULL,
                    rollback_to_epoch INTEGER NOT NULL,
                    fencing_epoch INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    order_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
        finally:
            conn.close()

        with self.immediate_tx() as tx:
            now = utc_now_iso()
            tx.execute(
                """
                INSERT OR IGNORE INTO epoch_pointers (
                    stream_name, current_epoch, healthy_epoch, revision, config_hash, updated_at
                ) VALUES (?, 0, 0, 0, 'genesis', ?)
                """,
                ("intercity_reefer_capacity", now),
            )

    def fetch_pointer(self, stream_name: str = "intercity_reefer_capacity") -> dict[str, Any]:
        """Read current active generation pointer state."""
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT * FROM epoch_pointers WHERE stream_name = ?",
                (stream_name,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown stream pointer: {stream_name}")
            return dict(row)
        finally:
            conn.close()

    def fetch_journal_mode(self) -> str:
        """Query current SQLite journal_mode pragma for diagnostics."""
        conn = self.connect()
        try:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else "unknown"
        finally:
            conn.close()
