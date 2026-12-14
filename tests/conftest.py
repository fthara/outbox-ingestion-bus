import asyncio
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import aioboto3
import asyncpg
import pytest
import pytest_asyncio
from moto import mock_aws

MIGRATION_SQL = (Path(__file__).parent.parent / "migrations" / "001_init_schema.sql").read_text()


@pytest.fixture(scope="session")
def pg_instance():
    """
    Sobe uma instância real do PostgreSQL em diretório temporário sem precisar de Docker ou root.
    Usa os binários locais (initdb / pg_ctl) do ambiente.
    """
    if not shutil.which("initdb") or not shutil.which("pg_ctl"):
        dsn = os.getenv("BUS_DATABASE_URL")
        if dsn:
            yield dsn
            return
        pytest.skip("PostgreSQL binaries (initdb/pg_ctl) not found and BUS_DATABASE_URL not set.")

    tmp_dir = tempfile.mkdtemp(prefix="pg_outbox_test_")
    data_dir = Path(tmp_dir) / "data"
    socket_dir = Path(tmp_dir) / "socket"
    data_dir.mkdir()
    socket_dir.mkdir()

    port = 55432
    subprocess.run(
        ["initdb", "-D", str(data_dir), "-U", "postgres", "--auth=trust", "--no-locale", "-E", "UTF8"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "pg_ctl",
            "-D", str(data_dir),
            "-o", f"-p {port} -k {socket_dir} -c listen_addresses=127.0.0.1",
            "-l", str(Path(tmp_dir) / "pg.log"),
            "start",
        ],
        check=True,
        capture_output=True,
    )

    dsn = f"postgresql://postgres@127.0.0.1:{port}/postgres"
    try:
        yield dsn
    finally:
        subprocess.run(["pg_ctl", "-D", str(data_dir), "stop", "-m", "immediate"], capture_output=True)
        shutil.rmtree(tmp_dir, ignore_errors=True)


@pytest_asyncio.fixture
async def db_pool(pg_instance: str):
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
    """Emula SQS e DynamoDB 100% em memória e offline via Moto."""
    with mock_aws():
        yield


@pytest_asyncio.fixture
async def aws_resources(aws_mock):
    session = aioboto3.Session()
    async with (
        session.client("sqs", region_name="us-east-1") as sqs,
        session.client("dynamodb", region_name="us-east-1") as ddb,
    ):
        dlq = await sqs.create_queue(QueueName="ingestion-events-dlq")
        dlq_attrs = await sqs.get_queue_attributes(
            QueueUrl=dlq["QueueUrl"], AttributeNames=["QueueArn"]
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
            "queue_url": queue["QueueUrl"],
            "dlq_url": dlq["QueueUrl"],
            "table_name": "ingestion-consumer-dedup",
        }