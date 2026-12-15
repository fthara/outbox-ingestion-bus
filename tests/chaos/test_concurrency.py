import asyncio
import random
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from src.api.main import app
from src.domain.rate_limiter import AdaptiveAIMDRateLimiter
from src.domain.state_machine import (
    OrderState,
    StaleFencingTokenError,
    validate_transition,
)
from src.workers.consumer import DownstreamThrottledError, IdempotentStreamConsumer
from src.workers.outbox_relay import OutboxRelayWorker


@pytest.mark.asyncio
async def test_concurrent_burst_with_clock_skew_and_duplicates(db_pool):
    """
    Invariant 1: Under concurrent bursts with clock skew and duplicate payloads,
    each aggregate strictly follows the deterministic state machine and emits
    exactly 1 outbox event per valid transition (zero message loss, zero duplicates).
    """
    app.state.db_pool = db_pool
    transport = ASGITransport(app=app)

    aggregates = [f"order-{i}" for i in range(15)]
    base_time = datetime.now(UTC)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Phase 1: Concurrent burst of CREATED events with duplicates and +-5m clock skew
        tasks = []
        for agg_id in aggregates:
            idem_key = f"idem-create-{agg_id}"
            skewed_ts = base_time + timedelta(seconds=random.randint(-300, 300))
            payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.CREATED.value,
                "event_timestamp": skewed_ts.isoformat(),
                "payload": {"amount": 15000, "currency": "USD"},
            }
            # Fire 3 identical requests concurrently per aggregate
            for _ in range(3):
                tasks.append(
                    client.post(
                        "/events", json=payload, headers={"Idempotency-Key": idem_key}
                    )
                )

        responses = await asyncio.gather(*tasks)
        assert all(r.status_code == 201 for r in responses)

        # Phase 2: Race between invalid transition (SETTLED) and valid transition (AUTHORIZED)
        race_tasks = []
        for agg_id in aggregates:
            invalid_payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.SETTLED.value,  # Invalid: skips AUTHORIZED/CAPTURED
                "event_timestamp": (base_time + timedelta(seconds=10)).isoformat(),
                "payload": {},
            }
            valid_payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.AUTHORIZED.value,
                "event_timestamp": (
                    base_time - timedelta(seconds=120)
                ).isoformat(),  # Skewed past timestamp
                "payload": {"auth_code": "XYZ99"},
            }
            race_tasks.append(
                client.post(
                    "/events",
                    json=invalid_payload,
                    headers={"Idempotency-Key": f"inv-{agg_id}"},
                )
            )
            race_tasks.append(
                client.post(
                    "/events",
                    json=valid_payload,
                    headers={"Idempotency-Key": f"auth-{agg_id}"},
                )
            )

        race_responses = await asyncio.gather(*race_tasks)
        status_codes = [r.status_code for r in race_responses]
        assert status_codes.count(409) == len(aggregates)
        assert status_codes.count(201) == len(aggregates)

    # Verify PostgreSQL invariants: 15 aggregates at AUTHORIZED (token=2), 30 outbox events total
    async with db_pool.acquire() as conn:
        agg_count = await conn.fetchval(
            "SELECT COUNT(*) FROM aggregate_states WHERE current_state = 'AUTHORIZED' AND fencing_token = 2"
        )
        outbox_count = await conn.fetchval("SELECT COUNT(*) FROM outbox_events")

    assert agg_count == len(aggregates)
    assert outbox_count == len(aggregates) * 2


@pytest.mark.asyncio
async def test_zombie_worker_blocked_by_fencing_token():
    """
    Invariant 2: A stalled worker (GC pause / network partition / zombie writer)
    attempting to apply a transition with a stale fencing token is deterministically rejected.
    """
    with pytest.raises(StaleFencingTokenError):
        validate_transition(
            aggregate_id="order-zombie-1",
            current_state=OrderState.AUTHORIZED,
            target_state=OrderState.CAPTURED,
            current_token=5,
            incoming_token=4,
        )


@pytest.mark.asyncio
async def test_parallel_skip_locked_relay_and_dlq_replay_exactly_once(
    db_pool, aws_resources
):
    """
    Invariant 3: Multiple parallel relays using FOR UPDATE SKIP LOCKED drain the partitioned
    outbox without duplicating messages; the consumer applies AIMD backpressure under downstream
    throttling, routes exhausted events to the DLQ, and DLQ replay recovers them with
    exactly-once side effects.
    """
    app.state.db_pool = db_pool
    transport = ASGITransport(app=app)

    total_orders = 20
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        for i in range(total_orders):
            resp = await client.post(
                "/events",
                json={
                    "aggregate_id": f"chaos-ord-{i}",
                    "target_state": OrderState.CREATED.value,
                    "event_timestamp": datetime.now(UTC).isoformat(),
                    "payload": {"seq": i},
                },
                headers={"Idempotency-Key": f"chaos-key-{i}"},
            )
            assert resp.status_code == 201

    sqs = aws_resources["sqs"]
    ddb = aws_resources["ddb"]

    # 4 parallel Relay Workers competing across the 4 hash partitions via SKIP LOCKED
    relays = [
        OutboxRelayWorker(db_pool, sqs, aws_resources["queue_url"], batch_size=4)
        for _ in range(4)
    ]

    while True:
        counts = await asyncio.gather(*(r.process_batch() for r in relays))
        if sum(counts) == 0:
            break

    async with db_pool.acquire() as conn:
        pending = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'"
        )
        published = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'"
        )
    assert pending == 0
    assert published == total_orders

    # Simulate flaky legacy ERP downstream: persistently throttles 'chaos-ord-0'
    processed_effects: list[str] = []
    fail_target = "chaos-ord-0"
    should_fail = True

    async def flaky_erp_sink(event: dict[str, Any]) -> None:
        if event["aggregate_id"] == fail_target and should_fail:
            raise DownstreamThrottledError("HTTP 429 Too Many Requests from Legacy ERP")
        processed_effects.append(event["event_id"])

    limiter = AdaptiveAIMDRateLimiter(
        initial_rate=50.0, min_rate=5.0, multiplicative_factor=0.5
    )
    consumer = IdempotentStreamConsumer(
        pool=db_pool,
        sqs_client=sqs,
        dynamodb_client=ddb,
        queue_url=aws_resources["queue_url"],
        dedup_table_name=aws_resources["table_name"],
        rate_limiter=limiter,
        downstream_sink=flaky_erp_sink,
        max_retries=2,
    )

    # Drain queue until the 19 healthy events succeed and the failing event moves to DLQ
    min_observed_rate = limiter.rate
    for _ in range(15):
        await consumer.poll_once()
        min_observed_rate = min(min_observed_rate, limiter.rate)

    # AIMD backpressure must have multiplicatively halved the rate during 429 errors
    assert min_observed_rate < 50.0
    assert len(processed_effects) == total_orders - 1
    assert len(set(processed_effects)) == total_orders - 1

    async with db_pool.acquire() as conn:
        dlq_row = await conn.fetchrow(
            "SELECT dlq_id, aggregate_id FROM dead_letter_events"
        )
    assert dlq_row is not None
    assert dlq_row["aggregate_id"] == fail_target

    # Recover downstream ERP and trigger the DLQ replay endpoint
    should_fail = False
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        replay_resp = await client.post(f"/dlq/{dlq_row['dlq_id']}/replay")
        assert replay_resp.status_code == 202

    # Relay republishes and consumer processes the recovered event
    await relays[0].process_batch()
    await consumer.poll_once()

    # Final invariant: all 20 events applied exactly once (zero loss, zero duplicates)
    assert len(processed_effects) == total_orders
    assert len(set(processed_effects)) == total_orders
