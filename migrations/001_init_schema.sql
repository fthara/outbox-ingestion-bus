CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Registro de Idempotência (Garante que a mesma requisição HTTP/Evento não gere efeitos duplicados)
CREATE TABLE idempotency_keys (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    aggregate_id VARCHAR(128) NOT NULL,
    response_code INT NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Estado Atual do Agregado (Protegido por Fencing Token / Optimistic Locking)
CREATE TABLE aggregate_states (
    aggregate_id VARCHAR(128) PRIMARY KEY,
    current_state VARCHAR(64) NOT NULL,
    fencing_token BIGINT NOT NULL DEFAULT 1,
    last_event_timestamp TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Transactional Outbox Particionada (Evita bloat e permite paralelismo via SKIP LOCKED)
CREATE TABLE outbox_events (
    event_id UUID NOT NULL DEFAULT uuid_generate_v4(),
    aggregate_id VARCHAR(128) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    fencing_token BIGINT NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING', -- PENDING, PUBLISHED, FAILED
    retry_count INT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (aggregate_id, event_id)
) PARTITION BY HASH (aggregate_id);

-- Criando 4 partições para paralelismo de workers
CREATE TABLE outbox_events_p0 PARTITION OF outbox_events FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE outbox_events_p1 PARTITION OF outbox_events FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE outbox_events_p2 PARTITION OF outbox_events FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE outbox_events_p3 PARTITION OF outbox_events FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX idx_outbox_pending ON outbox_events (status, available_at) WHERE status = 'PENDING';

-- 4. Dead-Letter Store local para inspeção e replay controlado
CREATE TABLE dead_letter_events (
    dlq_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_id UUID NOT NULL,
    aggregate_id VARCHAR(128) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    fencing_token BIGINT NOT NULL,
    payload JSONB NOT NULL,
    error_reason TEXT NOT NULL,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    replayed_at TIMESTAMPTZ NULL
);