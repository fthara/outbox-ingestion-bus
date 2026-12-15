import asyncio
import glob
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import asyncpg
import boto3
import pytest
import pytest_asyncio
from moto import mock_aws

MIGRATION_SQL = (
    Path(__file__).parent.parent / "migrations" / "001_init_schema.sql"
).read_text()


class AsyncBotoAdapter:
    """
    Wraps synchronous boto3 clients (which work natively with Moto's in-process
    @mock_aws interception) into an async interface via asyncio.to_thread.
    """

    def __init__(self, sync_client: Any):
        self._client = sync_client

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._client, name)
        if callable(attr):

            async def _async_call(*args: Any, **kwargs: Any) -> Any:
                return await asyncio.to_thread(attr, *args, **kwargs)

            return _async_call
        return attr


def _find_pg_bin(binary_name: str) -> str | None:
    """Finds PostgreSQL server binaries in PATH or standard Debian/Ubuntu directories."""
    found = shutil.which(binary_name)
    if found:
        return found
    candidates = sorted(
        glob.glob(f"/usr/lib/postgresql/*/bin/{binary_name}"), reverse=True
    )
    return candidates[0] if candidates else None


@pytest.fixture(scope="session")
def pg_instance():
    """
    Boots an isolated, real PostgreSQL instance in a temporary directory without
    requiring Docker or root privileges. Falls back to BUS_DATABASE_URL if set.
    """
    dsn = os.getenv("BUS_DATABASE_URL")
    if dsn:
        yield dsn
        return

    initdb_bin = _find_pg_bin("initdb")
    pg_ctl_bin = _find_pg_bin("pg_ctl")

    if not initdb_bin or not pg_ctl_bin:
        pytest.skip(
            "PostgreSQL binaries (initdb/pg_ctl) not found and BUS_DATABASE_URL not set."
        )

    tmp_dir = tempfile.mkdtemp(prefix="pg_outbox_test_")
    data_dir = Path(tmp_dir) / "data"
    socket_dir = Path(tmp_dir) / "socket"
    data_dir.mkdir()
    socket_dir.mkdir()

    port = 55432
    subprocess.run(
        [
            initdb_bin,
            "-D",
            str(data_dir),
            "-U",
            "postgres",
            "--auth=trust",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            pg_ctl_bin,
            "-D",
            str(data_dir),
            "-o",
            f"-p {port} -k {socket_dir} -c listen_addresses=127.0.0.1",
            "-l",
            str(Path(tmp_dir) / "pg.log"),
            "start",
        ],
        check=True,
        capture_output=True,
    )

    local_dsn = f"postgresql://postgres@127.0.0.1:{port}/postgres"
    try:
        yield local_dsn
    finally:
        subprocess.run(
            [pg_ctl_bin, "-D", str(data_dir), "stop", "-m", "immediate"],
            check=False,
            capture_output=True,
        )
        shutil.rmtree(tmp_dir, ignore_errors=True)


@pytest_asyncio.fixture
async def db_pool(pg_instance: str):
    """Provides a clean database schema and connection pool for each test."""
    pool = await asyncpg.create_pool(dsn=pg_instance, min_size=2, max_size=10)
    async with pool.acquire() as conn:
        await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await conn.execute(MIGRATION_SQL)
    try:
        yield pool
    finally:
        await pool.close()


@pytest.fixture
def aws_mock():
    """Emulates AWS SQS and DynamoDB completely in-memory and offline via Moto."""
    with mock_aws():
        yield


@pytest_asyncio.fixture
async def aws_resources(aws_mock):
    """Provisions SQS primary queue, DLQ redrive policy, and DynamoDB deduplication table."""
    sqs = AsyncBotoAdapter(boto3.client("sqs", region_name="us-east-1"))
    ddb = AsyncBotoAdapter(boto3.client("dynamodb", region_name="us-east-1"))

    dlq = await sqs.create_queue(QueueName="ingestion-events-dlq")
    dlq_attrs = await sqs.get_queue_attributes(
        QueueUrl=dlq["QueueUrl"],
        AttributeNames=["QueueArn"],
    )
    redrive_policy = f'{{"deadLetterTargetArn":"{dlq_attrs["Attributes"]["QueueArn"]}","maxReceiveCount":"3"}}'
    queue = await sqs.create_queue(
        QueueName="ingestion-events-queue",
        Attributes={"RedrivePolicy": redrive_policy},
    )

    await ddb.create_table(
        TableName="ingestion-consumer-dedup",
        KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )

    yield {
        "sqs": sqs,
        "ddb": ddb,
        "queue_url": queue["QueueUrl"],
        "dlq_url": dlq["QueueUrl"],
        "table_name": "ingestion-consumer-dedup",
    }
