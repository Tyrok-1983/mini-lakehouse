-- Схема операционного слоя пайплайна.
-- Схему public не трогаем: там метаданные JDBC-каталога Iceberg.

CREATE SCHEMA IF NOT EXISTS ops;

-- Аудит DQ-шлюза: по строке на каждое правило каждого прогона AggJob.
CREATE TABLE IF NOT EXISTS ops.dq_runs (
                                           id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                                           run_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    rule_name    TEXT          NOT NULL,
    actual_value NUMERIC(12,6) NOT NULL,
    threshold    NUMERIC(12,6) NOT NULL,
    passed       BOOLEAN       NOT NULL,
    message      TEXT
    );

-- Водяные знаки для инкрементальных джобов (задел под инкрементальный CleanJob).
CREATE TABLE IF NOT EXISTS ops.ingest_watermarks (
                                                     pipeline_name TEXT PRIMARY KEY,
                                                     watermark_ts  TIMESTAMPTZ,
                                                     updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    );
