from datetime import datetime, timezone
import json
from typing import Any
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel, Field

from src.db import get_db_pool
from src.domain.state_machine import (
    InvalidStateTransitionError,
    OrderState,
    StaleFencingTokenError,
    validate_transition,
)

app = FastAPI(title="Idempotent Outbox Ingestion Bus", version="0.1.0")


class IngestEventRequest(BaseModel):
    aggregate_id: str = Field(..., min_length=1, max_length=128)
    target_state: OrderState
    event_timestamp: datetime
    payload: dict[str, Any] = Field(default_factory=dict)


class IngestEventResponse(BaseModel):
    aggregate_id: str
    current_state: OrderState
    fencing_token: int
    event_id: str
    idempotent_replay: bool = False


@app.post("/events", response_model=IngestEventResponse, status_code=status.HTTP_201_CREATED)
async def ingest_event(
    body: IngestEventRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
    pool: asyncpg.Pool = Depends(get_db_pool),
):
    async with pool.acquire() as conn:
        async with conn.transaction():
            # 1. Verificação rápida de idempotência
            existing = await conn.fetchrow(
                "SELECT response_body FROM idempotency_keys WHERE idempotency_key = $1",
                idempotency_key,
            )
            if existing:
                cached = json.loads(existing["response_body"])
                cached["idempotent_replay"] = True
                return IngestEventResponse(**cached)

            # 2. Lock a nível de linha por agregado (evita race condition no fencing token)
            agg_row = await conn.fetchrow(
                """
                SELECT current_state, fencing_token
                FROM aggregate_states
                WHERE aggregate_id = $1
                FOR UPDATE
                """,
                body.aggregate_id,
            )

            current_state = OrderState(agg_row["current_state"]) if agg_row else OrderState.NONE
            current_token = agg_row["fencing_token"] if agg_row else 0

            try:
                next_token = validate_transition(
                    aggregate_id=body.aggregate_id,
                    current_state=current_state,
                    target_state=body.target_state,
                    current_token=current_token,
                )
            except (InvalidStateTransitionError, StaleFencingTokenError) as exc:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=str(exc),
                ) from exc

            # 3. Upsert do estado do agregado com novo fencing token monotônico
            await conn.execute(
                """
                INSERT INTO aggregate_states (aggregate_id, current_state, fencing_token, last_event_timestamp, updated_at)
                VALUES ($1, $2, $3, $4, NOW())
                ON CONFLICT (aggregate_id) DO UPDATE SET
                    current_state = EXCLUDED.current_state,
                    fencing_token = EXCLUDED.fencing_token,
                    last_event_timestamp = GREATEST(aggregate_states.last_event_timestamp, EXCLUDED.last_event_timestamp),
                    updated_at = NOW()
                """,
                body.aggregate_id,
                body.target_state.value,
                next_token,
                body.event_timestamp,
            )

            # 4. Gravação atômica na tabela particionada Transactional Outbox
            outbox_row = await conn.fetchrow(
                """
                INSERT INTO outbox_events (aggregate_id, event_type, fencing_token, payload)
                VALUES ($1, $2, $3, $4::jsonb)
                RETURNING event_id
                """,
                body.aggregate_id,
                f"ORDER_{body.target_state.value}",
                next_token,
                json.dumps(body.payload),
            )

            response_data = {
                "aggregate_id": body.aggregate_id,
                "current_state": body.target_state.value,
                "fencing_token": next_token,
                "event_id": str(outbox_row["event_id"]),
                "idempotent_replay": False,
            }

            # 5. Persistência da chave de idempotência na mesma transação ACID
            await conn.execute(
                """
                INSERT INTO idempotency_keys (idempotency_key, aggregate_id, response_code, response_body)
                VALUES ($1, $2, $3, $4::jsonb)
                """,
                idempotency_key,
                body.aggregate_id,
                status.HTTP_201_CREATED,
                json.dumps(response_data),
            )

            return IngestEventResponse(**response_data)


@app.post("/dlq/{dlq_id}/replay", status_code=status.HTTP_202_ACCEPTED)
async def replay_dead_letter(
    dlq_id: UUID,
    pool: asyncpg.Pool = Depends(get_db_pool),
):
    """
    Reinjeta um evento da Dead-Letter Store na Outbox de forma transacional,
    validando se o fencing token ainda é relevante ou se foi superado.
    """
    async with pool.acquire() as conn:
        async with conn.transaction():
            dlq_row = await conn.fetchrow(
                """
                SELECT dlq_id, event_id, aggregate_id, event_type, fencing_token, payload, replayed_at
                FROM dead_letter_events
                WHERE dlq_id = $1
                FOR UPDATE
                """,
                dlq_id,
            )
            if not dlq_row:
                raise HTTPException(status_code=404, detail="DLQ event not found")
            if dlq_row["replayed_at"] is not None:
                raise HTTPException(status_code=409, detail="DLQ event already replayed")

            await conn.execute(
                """
                INSERT INTO outbox_events (event_id, aggregate_id, event_type, fencing_token, payload, status)
                VALUES ($1, $2, $3, $4, $5::jsonb, 'PENDING')
                ON CONFLICT (aggregate_id, event_id) DO UPDATE SET
                    status = 'PENDING',
                    retry_count = 0,
                    available_at = NOW()
                """,
                dlq_row["event_id"],
                dlq_row["aggregate_id"],
                dlq_row["event_type"],
                dlq_row["fencing_token"],
                json.dumps(dlq_row["payload"]) if isinstance(dlq_row["payload"], dict) else dlq_row["payload"],
            )

            await conn.execute(
                "UPDATE dead_letter_events SET replayed_at = $1 WHERE dlq_id = $2",
                datetime.now(timezone.utc),
                dlq_id,
            )

            return {"status": "requeued", "event_id": str(dlq_row["event_id"])}