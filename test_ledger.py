import os
import pytest
from ledger import DissipativeLedger

@pytest.fixture
def temp_ledger(tmp_path):
    db_file = tmp_path / "test_ledger.db"
    return DissipativeLedger(str(db_file))

def test_initial_state(temp_ledger):
    assert temp_ledger.get_latest_hash() == "0" * 64
    assert temp_ledger.verify_chain() is True

def test_append_and_chaining(temp_ledger):
    entry1 = temp_ledger.append("First archival state")
    entry2 = temp_ledger.append("Second archival state")

    assert entry1["parent_hash"] == "0" * 64
    assert entry2["parent_hash"] == entry1["entry_hash"]
    assert temp_ledger.verify_chain() is True
