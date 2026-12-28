"""Backwards-compatible re-export shim; canonical implementation lives in ash_ledger_core.ledger."""

from ash_ledger_core.ledger import GENESIS_HASH, DissipativeLedger

__all__ = ["DissipativeLedger", "GENESIS_HASH"]
