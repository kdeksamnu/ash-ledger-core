import sqlite3
import threading

import pytest

from ash_ledger_core import DissipativeLedger


@pytest.fixture
def temp_ledger(tmp_path):
    return DissipativeLedger(str(tmp_path / "test_ledger.db"))


def test_initial_state(temp_ledger):
    assert temp_ledger.get_latest_hash() == "0" * 64
    assert temp_ledger.verify_chain() is True
    assert temp_ledger.verify_chain(expected_head_hash="0" * 64) is True


def test_append_and_chaining(temp_ledger):
    entry1 = temp_ledger.append("First archival state")
    entry2 = temp_ledger.append("Second archival state")
    assert entry1["parent_hash"] == "0" * 64
    assert entry2["parent_hash"] == entry1["entry_hash"]
    assert entry1["duplicate"] is False
    assert temp_ledger.verify_chain() is True
    assert temp_ledger.verify_chain(expected_head_hash=entry2["entry_hash"]) is True


def test_mutation_blocked_by_triggers(temp_ledger):
    temp_ledger.append("immutable")
    conn = sqlite3.connect(temp_ledger.db_path)
    with pytest.raises(sqlite3.IntegrityError, match="LEX_I_VIOLATION"):
        conn.execute("UPDATE ledger_entries SET payload='tampered' WHERE id=1")
    with pytest.raises(sqlite3.IntegrityError, match="LEX_I_VIOLATION"):
        conn.execute("DELETE FROM ledger_entries WHERE id=1")
    conn.close()
    assert temp_ledger.verify_chain() is True


def test_rerun_duplicate_is_idempotent(temp_ledger):
    first = temp_ledger.append("scheduled job output", idempotency_key="job-2026-12-25")
    rerun = temp_ledger.append("scheduled job output", idempotency_key="job-2026-12-25")
    assert rerun["duplicate"] is True
    assert rerun["id"] == first["id"]
    assert temp_ledger.verify_chain(expected_head_hash=first["entry_hash"]) is True


def test_same_payload_without_key_is_two_events(temp_ledger):
    # Identical payload, no key: two legitimate events, both recorded.
    first = temp_ledger.append("heartbeat ok")
    second = temp_ledger.append("heartbeat ok")
    assert second["duplicate"] is False
    assert second["id"] != first["id"]
    assert second["parent_hash"] == first["entry_hash"]
    assert temp_ledger.verify_chain(expected_head_hash=second["entry_hash"]) is True


def test_same_payload_different_keys_is_two_events(temp_ledger):
    first = temp_ledger.append("daily check", idempotency_key="check-2026-12-26")
    second = temp_ledger.append("daily check", idempotency_key="check-2026-12-27")
    assert second["duplicate"] is False
    assert second["id"] != first["id"]
    assert temp_ledger.verify_chain() is True


def test_tail_truncation_detected_with_anchored_head(tmp_path):
    db = str(tmp_path / "trunc.db")
    ledger = DissipativeLedger(db)
    ledger.append("one")
    head = ledger.append("two")["entry_hash"]
    assert ledger.verify_chain(expected_head_hash=head) is True
    # Simulate truncation by an attacker with file access: drop trigger, delete tail.
    conn = sqlite3.connect(db)
    conn.execute("DROP TRIGGER ledger_no_delete")
    conn.execute("DELETE FROM ledger_entries WHERE id=2")
    conn.commit()
    conn.close()
    # Unanchored verify cannot see it; anchored verify fails loudly.
    assert ledger.verify_chain() is True
    assert ledger.verify_chain(expected_head_hash=head) is False


def test_concurrent_writers_serialize_no_fork(tmp_path):
    db = str(tmp_path / "concurrent.db")
    DissipativeLedger(db)
    errors = []

    def writer(n):
        try:
            ledger = DissipativeLedger(db)
            for i in range(10):
                ledger.append(f"writer-{n}-entry-{i}")
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    ledger = DissipativeLedger(db)
    conn = sqlite3.connect(db)
    count, distinct_parents = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT parent_hash) FROM ledger_entries"
    ).fetchone()
    conn.close()
    assert count == 40
    assert distinct_parents == 40  # no fork: every parent used exactly once
    assert ledger.verify_chain() is True


def test_late_out_of_order_payloads_chain_in_arrival_order(temp_ledger):
    # Event times inside payloads are not validated; ledger order is arrival.
    temp_ledger.append("event_time=2026-12-25T10:00 late-arriving second event")
    temp_ledger.append("event_time=2026-12-25T09:00 earlier event, arrived late")
    assert temp_ledger.verify_chain() is True


def test_restart_persistence(tmp_path):
    db = str(tmp_path / "restart.db")
    first = DissipativeLedger(db)
    head = first.append("before restart")["entry_hash"]
    reopened = DissipativeLedger(db)
    assert reopened.get_latest_hash() == head
    entry = reopened.append("after restart")
    assert entry["parent_hash"] == head
    assert reopened.verify_chain(expected_head_hash=entry["entry_hash"]) is True


def test_wal_helper_and_custom_table_triggers(tmp_path):
    from ash_ledger_core import install_lex_i_triggers, open_wal_connection

    conn = open_wal_connection(str(tmp_path / "custom.db"), foreign_keys=True)
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
    install_lex_i_triggers(conn, "events")
    conn.execute("INSERT INTO events (body) VALUES ('ok')")
    assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    with pytest.raises(sqlite3.IntegrityError, match="LEX_I_VIOLATION"):
        conn.execute("UPDATE events SET body = 'bad' WHERE id = 1")
    with pytest.raises(sqlite3.IntegrityError, match="LEX_I_VIOLATION"):
        conn.execute("DELETE FROM events WHERE id = 1")
    conn.close()
