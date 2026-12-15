from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql://app:app@localhost:5432/ingestion_bus"
    aws_region: str = "us-east-1"
    aws_endpoint_url: str | None = "http://localhost:4566"
    sqs_queue_name: str = "ingestion-events-queue"
    sqs_dlq_name: str = "ingestion-events-dlq"
    dynamodb_dedup_table: str = "ingestion-consumer-dedup"

    model_config = {"env_prefix": "BUS_"}


settings = Settings()
