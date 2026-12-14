import json
from typing import Any

import asyncpg


class OutboxRelayWorker:
    """
    Lê eventos pendentes da Outbox particionada usando FOR UPDATE SKIP LOCKED
    e publica no SQS com garantia at-least-once.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        sqs_client: Any,
        queue_url: str,
        batch_size: int = 50,
    ):
        self.pool = pool
        self.sqs = sqs_client
        self.queue_url = queue_url
        self.batch_size = batch_size

    async def process_batch(self) -> int:
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    SELECT event_id, aggregate_id, event_type, fencing_token, payload
                    FROM outbox_events
                    WHERE status = 'PENDING' AND available_at <= NOW()
                    ORDER BY created_at ASC, fencing_token ASC
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    self.batch_size,
                )

                if not rows:
                    return 0

                published_ids: list[tuple[str, Any]] = []
                for row in rows:
                    message_body = json.dumps({
                        "event_id": str(row["event_id"]),
                        "aggregate_id": row["aggregate_id"],
                        "event_type": row["event_type"],
                        "fencing_token": row["fencing_token"],
                        "payload": json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"],
                    })

                    await self.sqs.send_message(
                        QueueUrl=self.queue_url,
                        MessageBody=message_body,
                    )
                    published_ids.append((row["aggregate_id"], row["event_id"]))

                for agg_id, ev_id in published_ids:
                    await conn.execute(
                        """
                        UPDATE outbox_events
                        SET status = 'PUBLISHED'
                        WHERE aggregate_id = $1 AND event_id = $2
                        """,
                        agg_id,
                        ev_id,
                    )

                return len(published_ids)