# Idempotent Outbox Ingestion Bus

Distributed ingestion pipeline built with **FastAPI**, **PostgreSQL 16** (hash partitioning + `FOR UPDATE SKIP LOCKED`), and **AWS SQS / DynamoDB** (emulated in-process via Moto for offline execution or LocalStack for containerized dev).

## Core Architectural Invariants
- **Transactional Outbox & Idempotency:** Atomic persistence of aggregate state transitions, outbox events, and `Idempotency-Key` records within a single ACID transaction, serialized via `pg_advisory_xact_lock`.
- **Deterministic State Machine & Fencing Tokens:** Rejects out-of-order state transitions (`409 Conflict`) and blocks stalled/zombie workers (`StaleFencingTokenError`) using monotonically increasing fencing tokens.
- **Adaptive AIMD Backpressure:** Dynamically throttles downstream consumption using Additive Increase / Multiplicative Decrease based on external API latency and `429`/`5xx` signals.
- **Exactly-Once Side Effects & DLQ Replay:** Uses DynamoDB conditional writes (`attribute_not_exists(event_id)`) to guarantee idempotent execution and provides transactional `/dlq/{dlq_id}/replay` recovery.

## Running Offline (Zero-Docker / Zero-Network)
```bash
make install
make test-offline
make lint