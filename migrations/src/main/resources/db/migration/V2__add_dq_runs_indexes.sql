-- Индекс по времени прогона (запросы «аудит за период»)
-- и частичный индекс по провалам (алерты/аналитика DQ).
CREATE INDEX IF NOT EXISTS idx_dq_runs_run_at
    ON ops.dq_runs (run_at);

CREATE INDEX IF NOT EXISTS idx_dq_runs_failed
    ON ops.dq_runs (run_at) WHERE NOT passed;
