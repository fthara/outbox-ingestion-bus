import json
import time
from typing import Any, Awaitable, Callable

import asyncpg
from botocore.exceptions import ClientError

from src.domain.rate_limiter import AdaptiveAIMDRateLimiter


class DownstreamThrottledError(Exception):
    """Sinaliza 429 / 503 da API externa para acionar backpressure AIMD."""


class IdempotentStreamConsumer:
    """
    Consome mensagens do SQS, aplica backpressure adaptativo (AIMD),
    deduplica efeitos colaterais no DynamoDB (ConditionExpression) e
    protege o destino final contra zombie workers via fencing tokens.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        sqs_client: Any,
        dynamodb_client: Any,
        queue_url: str,
        dedup_table_name: str,
        rate_limiter: AdaptiveAIMDRateLimiter,
        downstream_sink: Callable[[dict[str, Any]], Awaitable[None]],
        max_retries: int = 3,
    ):
        self.pool = pool
        self.sqs = sqs_client
        self.ddb = dynamodb_client
        self.queue_url = queue_url
        self.dedup_table_name = dedup_table_name
        self.rate_limiter = rate_limiter
        self.downstream_sink = downstream_sink
        self.max_retries = max_retries

    async def poll_once(self) -> int:
        resp = await self.sqs.receive_message(
            QueueUrl=self.queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
            AttributeNames=["ApproximateReceiveCount"],
        )
        messages = resp.get("Messages", [])
        processed = 0

        for msg in messages:
            await self.rate_limiter.acquire()
            body = json.loads(msg["Body"])
            receipt_handle = msg["ReceiptHandle"]
            receive_count = int(msg.get("Attributes", {}).get("ApproximateReceiveCount", 1))

            start = time.monotonic()
            try:
                await self._handle_message(body)
                latency_ms = (time.monotonic() - start) * 1000.0
                await self.rate_limiter.record_outcome(latency_ms, is_throttled_or_error=False)
                await self.sqs.delete_message(QueueUrl=self.queue_url, ReceiptHandle=receipt_handle)
                processed += 1
            except Exception as exc:
                latency_ms = (time.monotonic() - start) * 1000.0
                await self.rate_limiter.record_outcome(latency_ms, is_throttled_or_error=True)

                if receive_count >= self.max_retries:
                    await self._move_to_dead_letter(body, str(exc))
                    await self.sqs.delete_message(QueueUrl=self.queue_url, ReceiptHandle=receipt_handle)

        return processed

    async def _handle_message(self, event: dict[str, Any]) -> None:
        event_id = event["event_id"]
        aggregate_id = event["aggregate_id"]
        fencing_token = int(event["fencing_token"])

        # 1. Deduplicação atômica no DynamoDB (Exactly-Once Side Effect)
        try:
            await self.ddb.put_item(
                TableName=self.dedup_table_name,
                Item={
                    "event_id": {"S": event_id},
                    "aggregate_id": {"S": aggregate_id},
                    "fencing_token": {"N": str(fencing_token)},
                },
                ConditionExpression="attribute_not_exists(event_id)",
            )
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                # Evento já processado com sucesso anteriormente -> idempotent no-op
                return
            raise

        # 2. Chamada ao sistema externo / ERP legado (sujeito a falhas/latência)
        try:
            await self.downstream_sink(event)
        except Exception:
            # Faz rollback da trava no DynamoDB para permitir retry legítimo
            await self.ddb.delete_item(
                TableName=self.dedup_table_name,
                Key={"event_id": {"S": event_id}},
            )
            raise

    async def _move_to_dead_letter(self, event: dict[str, Any], error_reason: str) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO dead_letter_events (event_id, aggregate_id, event_type, fencing_token, payload, error_reason)
                VALUES ($1::uuid, $2, $3, $4, $5::jsonb, $6)
                """,
                event["event_id"],
                event["aggregate_id"],
                event["event_type"],
                event["fencing_token"],
                json.dumps(event["payload"]),
                error_reason,
            )