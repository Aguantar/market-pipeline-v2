-- Airflow 실행 기록 사본 (docs/12 §24). Airflow 의 기록은 Postgres 에 있어 화면(ClickHouse 만 읽음)에서 볼 수 없다.
-- ops_airflow_runs DAG 가 10분마다 최근 2일치를 다시 넣는다. 같은 실행은 나중에 넣은 행이 이긴다(조회할 때 FINAL).
CREATE TABLE IF NOT EXISTS mp2.ops_airflow_dag_runs
(
    dag_id       LowCardinality(String),
    run_id       String,
    run_type     LowCardinality(String),        -- scheduled | manual
    state        LowCardinality(String),        -- success | failed | running | queued
    logical_date DateTime('UTC'),
    start_date   DateTime('UTC'),
    end_date     Nullable(DateTime('UTC')),
    duration_sec Nullable(Float32),
    synced_at    DateTime('UTC')
)
ENGINE = ReplacingMergeTree(synced_at)
ORDER BY (dag_id, run_id)
TTL start_date + INTERVAL 400 DAY;

CREATE TABLE IF NOT EXISTS mp2.ops_airflow_task_runs
(
    dag_id       LowCardinality(String),
    run_id       String,
    task_id      LowCardinality(String),
    state        LowCardinality(String),
    start_date   DateTime('UTC'),
    end_date     Nullable(DateTime('UTC')),
    duration_sec Nullable(Float32),
    tries        UInt8,                          -- 시도 횟수(2 이상이면 재시도가 있었다)
    synced_at    DateTime('UTC')
)
ENGINE = ReplacingMergeTree(synced_at)
ORDER BY (dag_id, run_id, task_id)
TTL start_date + INTERVAL 400 DAY;
