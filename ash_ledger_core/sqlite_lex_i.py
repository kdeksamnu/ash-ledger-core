"""Reusable SQLite WAL + Lex I immutability trigger primitives."""

from __future__ import annotations

import sqlite3

GENESIS_HASH: str = "0" * 64


def open_wal_connection(
    db_path: str,
    *,
    timeout: float = 10.0,
    busy_timeout_ms: int = 10000,
    foreign_keys: bool = False,
) -> sqlite3.Connection:
    """Open a SQLite connection configured for WAL mode and synchronous=FULL."""
    conn = sqlite3.connect(db_path, timeout=timeout, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=FULL;")
    conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)};")
    if foreign_keys:
        conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def install_lex_i_triggers(
    conn: sqlite3.Connection | sqlite3.Cursor,
    table_name: str,
    *,
    update_trigger_name: str | None = None,
    delete_trigger_name: str | None = None,
    update_message: str | None = None,
    delete_message: str | None = None,
    raise_action: str = "ABORT",
) -> None:
    """Install BEFORE UPDATE / BEFORE DELETE Lex I immutability triggers on a table."""
    action = raise_action.upper()
    if action not in {"ABORT", "FAIL", "ROLLBACK"}:
        raise ValueError(f"Unsupported SQLite RAISE action: {raise_action!r}")

    upd_trig = update_trigger_name or f"{table_name}_no_update"
    del_trig = delete_trigger_name or f"{table_name}_no_delete"
    upd_msg = (update_message or f"LEX_I_VIOLATION: {table_name} is append-only").replace("'", "''")
    del_msg = (delete_message or f"LEX_I_VIOLATION: {table_name} is append-only").replace("'", "''")

    conn.execute(
        f"""
        CREATE TRIGGER IF NOT EXISTS {upd_trig}
        BEFORE UPDATE ON {table_name}
        BEGIN
            SELECT RAISE({action}, '{upd_msg}');
        END;
        """
    )
    conn.execute(
        f"""
        CREATE TRIGGER IF NOT EXISTS {del_trig}
        BEFORE DELETE ON {table_name}
        BEGIN
            SELECT RAISE({action}, '{del_msg}');
        END;
        """
    )
