import sqlite3
import hashlib
from datetime import datetime, timezone
from typing import Dict, Any, Optional

GENESIS_HASH = "0" * 64


class DissipativeLedger:
    """
    Append-only SQLite WAL ledger with a linear SHA-256 parent-hash chain.

    Hardening (local, 2026-12-25):
    - BEFORE UPDATE / BEFORE DELETE triggers abort mutation (Lex I).
    - UNIQUE(parent_hash) prevents forked chains.
    - UNIQUE(entry_hash) prevents duplicate chain entries. content_hash is
      indexed for lookup only, NOT unique: the same payload at two times is
      two legitimate events (Lex I: never silently collapse real history).
    - UNIQUE(idempotency_key): dedupe happens on the key only. A scheduled
      rerun with the same key returns the existing entry instead of
      appending a duplicate. No key means no dedupe.
    - append() runs in a single BEGIN IMMEDIATE transaction so concurrent
      writers serialize instead of racing get_latest_hash() + INSERT.
    - verify_chain(expected_head_hash=...) anchors the head so tail
      truncation fails loudly. Without an anchored head, truncation of the
      last rows is undetectable by construction; anchor the head externally
      (for example a sidecar checkpoint file) if that matters.

    Ordering note: ledger order is insertion (id) order. Timestamps are
    ingestion time, not event time. Late or out-of-order payloads are
    accepted and chained in arrival order; event-time ordering inside
    payloads is the caller's responsibility and is not validated here.
    """

    def __init__(self, db_path: str = "ash_ledger.db"):
        self.db_path = db_path
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=FULL;")
        conn.execute("PRAGMA busy_timeout=10000;")
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ledger_entries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    parent_hash TEXT NOT NULL UNIQUE,
                    entry_hash TEXT NOT NULL UNIQUE,
                    content_hash TEXT,
                    idempotency_key TEXT UNIQUE
                )
                """
            )
            # Migrate pre-hardening databases: add missing columns, then
            # enforce uniqueness with indexes (existing duplicate rows, if
            # any, will make index creation fail loudly rather than silently).
            cols = {r[1] for r in conn.execute("PRAGMA table_info(ledger_entries)")}
            if "content_hash" not in cols:
                conn.execute("ALTER TABLE ledger_entries ADD COLUMN content_hash TEXT")
            if "idempotency_key" not in cols:
                conn.execute("ALTER TABLE ledger_entries ADD COLUMN idempotency_key TEXT")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_parent_hash "
                "ON ledger_entries(parent_hash)"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_entry_hash "
                "ON ledger_entries(entry_hash)"
            )
            # Older hardened DBs made content_hash unique; that collapses
            # legitimate repeat payloads, so replace it with a plain index.
            conn.execute("DROP INDEX IF EXISTS idx_ledger_content_hash")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ledger_content_hash "
                "ON ledger_entries(content_hash) WHERE content_hash IS NOT NULL"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_idempotency_key "
                "ON ledger_entries(idempotency_key) WHERE idempotency_key IS NOT NULL"
            )
            conn.execute(
                """
                CREATE TRIGGER IF NOT EXISTS ledger_no_update
                BEFORE UPDATE ON ledger_entries
                BEGIN
                    SELECT RAISE(ABORT, 'LEX_I_VIOLATION: ledger_entries is append-only');
                END
                """
            )
            conn.execute(
                """
                CREATE TRIGGER IF NOT EXISTS ledger_no_delete
                BEFORE DELETE ON ledger_entries
                BEGIN
                    SELECT RAISE(ABORT, 'LEX_I_VIOLATION: ledger_entries is append-only');
                END
                """
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def get_latest_hash(self) -> str:
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT entry_hash FROM ledger_entries ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return row["entry_hash"] if row else GENESIS_HASH
        finally:
            conn.close()

    def append(
        self, payload: str, idempotency_key: Optional[str] = None
    ) -> Dict[str, Any]:
        content_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        key = idempotency_key  # None = caller did not ask for dedupe
        conn = self._get_connection()
        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = None
            if key is not None:
                existing = conn.execute(
                    "SELECT * FROM ledger_entries WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
            if existing is not None:
                conn.execute("COMMIT")
                result = dict(existing)
                result["duplicate"] = True
                return result
            row = conn.execute(
                "SELECT entry_hash FROM ledger_entries ORDER BY id DESC LIMIT 1"
            ).fetchone()
            parent_hash = row["entry_hash"] if row else GENESIS_HASH
            timestamp = datetime.now(timezone.utc).isoformat()
            raw_data = f"{timestamp}:{payload}:{parent_hash}"
            entry_hash = hashlib.sha256(raw_data.encode("utf-8")).hexdigest()
            cursor = conn.execute(
                """
                INSERT INTO ledger_entries
                    (timestamp, payload, parent_hash, entry_hash, content_hash, idempotency_key)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (timestamp, payload, parent_hash, entry_hash, content_hash, key),
            )
            entry_id = cursor.lastrowid
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return {
            "id": entry_id,
            "timestamp": timestamp,
            "payload": payload,
            "parent_hash": parent_hash,
            "entry_hash": entry_hash,
            "content_hash": content_hash,
            "idempotency_key": key,
            "duplicate": False,
        }

    def verify_chain(self, expected_head_hash: Optional[str] = None) -> bool:
        conn = self._get_connection()
        try:
            rows = conn.execute(
                "SELECT * FROM ledger_entries ORDER BY id ASC"
            ).fetchall()
        finally:
            conn.close()
        expected_parent = GENESIS_HASH
        for row in rows:
            if row["parent_hash"] != expected_parent:
                return False
            raw_data = f"{row['timestamp']}:{row['payload']}:{row['parent_hash']}"
            calc_hash = hashlib.sha256(raw_data.encode("utf-8")).hexdigest()
            if calc_hash != row["entry_hash"]:
                return False
            expected_parent = row["entry_hash"]
        if expected_head_hash is not None and expected_parent != expected_head_hash:
            return False
        return True
