import sqlite3
import hashlib
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional

class DissipativeLedger:
    """
    An append-only SQLite WAL ledger enforcing immutability 
    via cryptographic SHA-256 parent hash chaining.
    """
    def __init__(self, db_path: str = "ash_ledger.db"):
        self.db_path = db_path
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._get_connection() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ledger_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    parent_hash TEXT NOT NULL,
                    entry_hash TEXT NOT NULL
                )
            """)
            conn.commit()

    def get_latest_hash(self) -> str:
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT entry_hash FROM ledger_entries ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return row["entry_hash"] if row else "0" * 64

    def append(self, payload: str) -> Dict[str, Any]:
        parent_hash = self.get_latest_hash()
        timestamp = datetime.now(timezone.utc).isoformat()
        
        raw_data = f"{timestamp}:{payload}:{parent_hash}"
        entry_hash = hashlib.sha256(raw_data.encode("utf-8")).hexdigest()

        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                INSERT INTO ledger_entries (timestamp, payload, parent_hash, entry_hash)
                VALUES (?, ?, ?, ?)
                """,
                (timestamp, payload, parent_hash, entry_hash)
            )
            conn.commit()
            entry_id = cursor.lastrowid

        return {
            "id": entry_id,
            "timestamp": timestamp,
            "payload": payload,
            "parent_hash": parent_hash,
            "entry_hash": entry_hash
        }

    def verify_chain(self) -> bool:
        with self._get_connection() as conn:
            rows = conn.execute("SELECT * FROM ledger_entries ORDER BY id ASC").fetchall()
            
        expected_parent = "0" * 64
        for row in rows:
            if row["parent_hash"] != expected_parent:
                return False
            
            raw_data = f"{row['timestamp']}:{row['payload']}:{row['parent_hash']}"
            calc_hash = hashlib.sha256(raw_data.encode("utf-8")).hexdigest()
            
            if calc_hash != row["entry_hash"]:
                return False
                
            expected_parent = row["entry_hash"]
        return True
