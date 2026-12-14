import asyncio
from datetime import datetime, timedelta, timezone
import random
from typing import Any
from uuid import uuid4

import aioboto3
import pytest
from httpx import ASGITransport, AsyncClient

from src.api.main import app
from src.domain.rate_limiter import AdaptiveAIMDRateLimiter
from src.domain.state_machine import OrderState, StaleFencingTokenError, validate_transition
from src.workers.consumer import DownstreamThrottledError, IdempotentStreamConsumer
from src.workers.outbox_relay import OutboxRelayWorker


@pytest.mark.asyncio
async def test_concurrent_burst_with_clock_skew_and_duplicates(db_pool):
    """
    Invariante 1: Sob rajada concorrente com clock skew e payloads duplicados,
    cada agregado segue estritamente a máquina de estados determinística e gera
    exatamente 1 evento de outbox por transição válida (zero perda, zero duplicata).
    """
    app.state.db_pool = db_pool
    transport = ASGITransport(app=app)

    aggregates = [f"order-{i}" for i in range(15)]
    base_time = datetime.now(timezone.utc)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Fase 1: Rajada concorrente de CREATED (com duplicatas e clock skew de +-5 minutos)
        tasks = []
        for agg_id in aggregates:
            idem_key = f"idem-create-{agg_id}"
            skewed_ts = base_time + timedelta(seconds=random.randint(-300, 300))
            payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.CREATED.value,
                "event_timestamp": skewed_ts.isoformat(),
                "payload": {"amount": 15000, "currency": "BRL"},
            }
            # Dispara 3 requisições idênticas simultaneamente para cada agregado
            for _ in range(3):
                tasks.append(
                    client.post("/events", json=payload, headers={"Idempotency-Key": idem_key})
                )

        responses = await asyncio.gather(*tasks)
        assert all(r.status_code == 201 for r in responses)

        # Fase 2: Competição entre transição inválida (SETTLED) e válida (AUTHORIZED)
        race_tasks = []
        for agg_id in aggregates:
            invalid_payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.SETTLED.value,  # Inválido: pulou AUTHORIZED/CAPTURED
                "event_timestamp": (base_time + timedelta(seconds=10)).isoformat(),
                "payload": {},
            }
            valid_payload = {
                "aggregate_id": agg_id,
                "target_state": OrderState.AUTHORIZED.value,
                "event_timestamp": (base_time - timedelta(seconds=120)).isoformat(),  # Clock skew atrasado
                "payload": {"auth_code": "XYZ99"},
            }
            race_tasks.append(
                client.post("/events", json=invalid_payload, headers={"Idempotency-Key": f"inv-{agg_id}"})
            )
            race_tasks.append(
                client.post("/events", json=valid_payload, headers={"Idempotency-Key": f"auth-{agg_id}"})
            )

        race_responses = await asyncio.gather(*race_tasks)
        status_codes = [r.status_code for r in race_responses]
        assert status_codes.count(409) == len(aggregates)
        assert status_codes.count(201) == len(aggregates)

    # Verifica invariante no PostgreSQL: 15 agregados em AUTHORIZED com token=2, 30 eventos na Outbox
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
    Invariante 2: Um worker que sofreu GC pause / partição de rede (zombie writer)
    e tenta aplicar uma transição com token antigo é rejeitado determinísticamente.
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
async def test_parallel_skip_locked_relay_and_dlq_replay_exactly_once(db_pool, aws_resources):
    """
    Invariante 3: Múltiplos relays paralelos com SKIP LOCKED drenam a Outbox particionada
    sem duplicar mensagens; o consumer aplica backpressure AIMD diante de falhas externas,
    envia eventos exaustos para a DLQ e o replay reprocessa garantindo exactly-once no sink.
    """
    app.state.db_pool = db_pool
    transport = ASGITransport(app=app)

    total_orders = 20
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        for i in range(total_orders):
            await client.post(
                "/events",
                json={
                    "aggregate_id": f"chaos-ord-{i}",
                    "target_state": OrderState.CREATED.value,
                    "event_timestamp": datetime.now(timezone.utc).isoformat(),
                    "payload": {"seq": i},
                },
                headers={"Idempotency-Key": f"chaos-key-{i}"},
            )

    session = aioboto3.Session()
    async with (
        session.client("sqs", region_name="us-east-1") as sqs,
        session.client("dynamodb", region_name="us-east-1") as ddb,
    ):
        # 4 Relay Workers paralelos competindo pelas 4 partições da Outbox via SKIP LOCKED
        relays = [
            OutboxRelayWorker(db_pool, sqs, aws_resources["queue_url"], batch_size=4)
            for _ in range(4)
        ]

        while True:
            counts = await asyncio.gather(*(r.process_batch() for r in relays))
            if sum(counts) == 0:
                break

        async with db_pool.acquire() as conn:
            pending = await conn.fetchval("SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'")
            published = await conn.fetchval("SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'")
        assert pending == 0
        assert published == total_orders

        # Simula ERP externo instável: falha persistentemente para 'chaos-ord-0' e aplica latência
        processed_effects: list[str] = []
        fail_target = "chaos-ord-0"
        should_fail = True

        async def flaky_erp_sink(event: dict[str, Any]) -> None:
            if event["aggregate_id"] == fail_target and should_fail:
                raise DownstreamThrottledError("HTTP 429 Too Many Requests from Legacy ERP")
            processed_effects.append(event["event_id"])

        limiter = AdaptiveAIMDRateLimiter(initial_rate=50.0, min_rate=5.0, multiplicative_factor=0.5)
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

        # Drena a fila até processar os 19 saudáveis e mover o 1 falho para DLQ
        for _ in range(15):
            await consumer.poll_once()

        # Backpressure AIMD deve ter reduzido a taxa após os erros 429
        assert limiter.rate < 50.0
        assert len(processed_effects) == total_orders - 1
        assert len(set(processed_effects)) == total_orders - 1

        async with db_pool.acquire() as conn:
            dlq_row = await conn.fetchrow("SELECT dlq_id, aggregate_id FROM dead_letter_events")
        assert dlq_row is not None
        assert dlq_row["aggregate_id"] == fail_target

        # Recupera o ERP externo e aciona o endpoint de Replay da DLQ
        should_fail = False
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            replay_resp = await client.post(f"/dlq/{dlq_row['dlq_id']}/replay")
            assert replay_resp.status_code == 202

        # Relay republica e Consumer processa o evento recuperado
        await relays[0].process_batch()
        await consumer.poll_once()

        # Invariante final: todos os 20 eventos aplicados exatamente uma vez (zero perda, zero duplicata)
        assert len(processed_effects) == total_orders
        assert len(set(processed_effects)) == total_orders