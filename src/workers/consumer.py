import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg
from botocore.exceptions import ClientError

from src.domain.rate_limiter import AdaptiveAIMDRateLimiter


class DownstreamThrottledError(Exception):
    """Signals HTTP 429 / 503 responses from downstream APIs to trigger AIMD backpressure."""


class IdempotentStreamConsumer:
    """
    Consumes messages from SQS, enforces adaptive AIMD backpressure, deduplicates
    side effects in DynamoDB using conditional writes (attribute_not_exists),
    and routes exhausted failures to the Dead-Letter Store.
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
            receive_count = int(
                msg.get("Attributes", {}).get("ApproximateReceiveCount", 1)
            )

            start = time.monotonic()
            try:
                await self._handle_message(body)
                latency_ms = (time.monotonic() - start) * 1000.0
                await self.rate_limiter.record_outcome(
                    latency_ms, is_throttled_or_error=False
                )
                await self.sqs.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                processed += 1
            except (
                DownstreamThrottledError,
                ClientError,
                TimeoutError,
                ConnectionError,
            ) as exc:
                latency_ms = (time.monotonic() - start) * 1000.0
                await self.rate_limiter.record_outcome(
                    latency_ms, is_throttled_or_error=True
                )

                if receive_count >= self.max_retries:
                    await self._move_to_dead_letter(body, str(exc))
                    await self.sqs.delete_message(
                        QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                    )
                else:
                    # Reset visibility timeout immediately so retries do not stall for 30s
                    await self.sqs.change_message_visibility(
                        QueueUrl=self.queue_url,
                        ReceiptHandle=receipt_handle,
                        VisibilityTimeout=0,
                    )

        return processed

    async def _handle_message(self, event: dict[str, Any]) -> None:
        event_id = event["event_id"]
        aggregate_id = event["aggregate_id"]
        fencing_token = int(event["fencing_token"])

        # 1. Atomic deduplication in DynamoDB (Exactly-Once side effect guarantee)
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
                # Event already processed successfully -> idempotent no-op
                return
            raise

        # 2. Invoke external downstream system / legacy ERP (subject to latency & throttling)
        try:
            await self.downstream_sink(event)
        except Exception:
            # Roll back DynamoDB deduplication lock to allow legitimate retry
            await self.ddb.delete_item(
                TableName=self.dedup_table_name,
                Key={"event_id": {"S": event_id}},
            )
            raise

    async def _move_to_dead_letter(
        self, event: dict[str, Any], error_reason: str
    ) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO dead_letter_events (
                    event_id,
                    aggregate_id,
                    event_type,
                    fencing_token,
                    payload,
                    error_reason
                )
                VALUES ($1::uuid, $2, $3, $4, $5::jsonb, $6)
                """,
                event["event_id"],
                event["aggregate_id"],
                event["event_type"],
                event["fencing_token"],
                json.dumps(event["payload"]),
                error_reason,
            )
