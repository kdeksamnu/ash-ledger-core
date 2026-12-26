# ash-ledger-core

Minimal immutable ledger micro-utility in Python.

## Features
- Append-only transaction log (SQLite WAL, synchronous=FULL)
- Linear SHA-256 parent-hash chain (not a Merkle tree)
- BEFORE UPDATE / BEFORE DELETE triggers abort mutation
- UNIQUE(parent_hash) prevents forked chains; UNIQUE(idempotency_key)
  makes scheduled reruns idempotent. Dedupe is on the idempotency key
  only: identical payloads are distinct events unless the caller reuses
  a key, and no key means no dedupe
- Atomic append via a single BEGIN IMMEDIATE transaction
- `verify_chain(expected_head_hash=...)` anchors the head so tail
  truncation is detected; without an anchored head, truncation of the
  last rows is undetectable, so anchor the head externally if that matters
- Ledger order is arrival order; event-time ordering inside payloads is
  the caller's responsibility

## Tests
10 pytest tests: initial state, append/chaining, mutation blocked,
idempotent rerun, same payload with no key and with different keys both
record two events, tail truncation with anchored head, concurrent writers
(4 threads x 10 appends, no fork), late/out-of-order payloads, restart
persistence.

## Quick Start
```bash
pip install -r requirements.txt
pytest
```
