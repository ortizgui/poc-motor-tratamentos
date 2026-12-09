-- POC Motor de Tratamentos — schema base (F1 valida contra carga real)
-- Regras: decisão+outbox no mesmo commit; inbox+efeito+terminal na mesma transação.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------- catálogo versionado ----------
CREATE TABLE IF NOT EXISTS treatment_definition (
    code            text        NOT NULL,
    version         int         NOT NULL,
    handler         text        NOT NULL,
    priority        int         NOT NULL,
    allowed_lanes   text[]      NOT NULL,
    match_rules     jsonb       NOT NULL,
    params          jsonb       NOT NULL,
    active          boolean     NOT NULL DEFAULT true,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (code, version),
    CHECK (allowed_lanes <@ ARRAY['online','batch']::text[] AND cardinality(allowed_lanes) > 0)
);

CREATE TABLE IF NOT EXISTS config_version (
    id          int         PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    version     bigint      NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO config_version (id, version) VALUES (1, 1) ON CONFLICT DO NOTHING;

-- ---------- decisão + outbox (mesmo commit) ----------
CREATE TABLE IF NOT EXISTS decision (
    event_id            uuid        PRIMARY KEY,
    run_id              uuid        NOT NULL,
    lane                text        NOT NULL CHECK (lane IN ('online','batch')),
    treatment_code      text        NOT NULL,
    treatment_version   int         NOT NULL,
    handler             text        NOT NULL,
    config_version      bigint      NOT NULL,
    decided_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id           bigserial   PRIMARY KEY,
    event_id     uuid        NOT NULL REFERENCES decision(event_id),
    envelope_id  uuid        NOT NULL,
    queue_name   text        NOT NULL,
    lane         text        NOT NULL CHECK (lane IN ('online','batch')),
    payload      jsonb       NOT NULL,
    attempts     int         NOT NULL DEFAULT 0,
    last_error   text,
    published_at timestamptz
);

CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox (lane, id) WHERE published_at IS NULL;

-- ---------- inbox + resultado (mesma transação do efeito) ----------
CREATE TABLE IF NOT EXISTS inbox (
    event_id    uuid        PRIMARY KEY,
    run_id      uuid        NOT NULL,
    handler     text        NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS treatment_result (
    event_id          uuid        PRIMARY KEY REFERENCES inbox(event_id),
    run_id            uuid        NOT NULL,
    treatment_code    text        NOT NULL,
    treatment_version int         NOT NULL,
    lane              text        NOT NULL CHECK (lane IN ('online','batch')),
    status            text        NOT NULL CHECK (status IN ('committed','rejected')),
    error_code        text,
    process_ms        int,
    committed_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS treatment_result_agg_idx ON treatment_result (treatment_code, lane, status);

-- ---------- linha canônica ----------
CREATE TABLE IF NOT EXISTS record (
    record_uid        uuid        NOT NULL,
    run_id            uuid        NOT NULL,
    source_system     text        NOT NULL,
    source_id         text        NOT NULL,
    source_version    bigint      NOT NULL DEFAULT 1,
    business_date     date        NOT NULL,
    treatment_code    text        NOT NULL,
    treatment_version int         NOT NULL,
    lane              text        NOT NULL CHECK (lane IN ('online','batch')),
    amount            numeric(18,2),
    payload           jsonb,
    accepted_at       timestamptz,
    committed_at      timestamptz,
    ingest_ms         int,
    wait_ms           int,
    process_ms        int,
    PRIMARY KEY (record_uid, business_date),
    UNIQUE (source_system, source_id, business_date)
) PARTITION BY RANGE (business_date);

CREATE TABLE IF NOT EXISTS record_error (
    id             bigserial   PRIMARY KEY,
    run_id         uuid        NOT NULL,
    event_id       uuid,
    treatment_code text,
    stage          text        NOT NULL,
    error_code     text        NOT NULL,
    payload        jsonb,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- ---------- agregação: contribuição única por event_id ----------
CREATE TABLE IF NOT EXISTS aggregate_contribution (
    event_id     uuid        NOT NULL,
    agg_key      text        NOT NULL,
    window_start timestamptz NOT NULL,
    delta        numeric(18,2) NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, agg_key, window_start)
);

CREATE TABLE IF NOT EXISTS aggregate_result (
    agg_key      text        NOT NULL,
    window_start timestamptz NOT NULL,
    total        numeric(18,2) NOT NULL DEFAULT 0,
    events       bigint      NOT NULL DEFAULT 0,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agg_key, window_start)
);

-- ---------- execuções ----------
CREATE TABLE IF NOT EXISTS ingest_run (
    run_id        uuid        PRIMARY KEY,
    scenario      text        NOT NULL,
    lane          text,
    expected      bigint      NOT NULL,
    released_at   timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    notes         text
);

CREATE TABLE IF NOT EXISTS treatment_run (
    id            uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id        uuid        NOT NULL,
    treatment_code text       NOT NULL,
    handler       text        NOT NULL,
    lane          text        NOT NULL,
    records_in    bigint      NOT NULL DEFAULT 0,
    records_ok    bigint      NOT NULL DEFAULT 0,
    records_error bigint      NOT NULL DEFAULT 0,
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz
);

-- ---------- partições (7 dias a partir de hoje; 003_partitions recria) ----------
DO $$
DECLARE d date := current_date; i int;
BEGIN
  FOR i IN 0..6 LOOP
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS record_%s PARTITION OF record FOR VALUES FROM (%L) TO (%L)',
      to_char(d + i, 'YYYYMMDD'), d + i, d + i + 1);
  END LOOP;
END $$;
