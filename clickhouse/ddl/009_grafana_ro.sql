-- 화면용 계정 grafana_ro 의 권한과 한도 (docs/12 §25). 계정 자체(비밀번호)는 여기 없다: CREATE USER 는 .env 의 CLICKHOUSE_GRAFANA_PASSWORD 로 손으로 만든다.
-- Grafana 를 로그인 없이 보게 열면 보는 사람이 이 계정으로 임의의 조회 쿼리를 보낼 수 있다. 그래서 화면이 읽는 표만 허용하고, 한도는 쿼리에서 못 올리게 MIN/MAX 로 묶는다.
REVOKE ALL ON *.* FROM grafana_ro;
GRANT SELECT ON mp2.mart_market_cost_now TO grafana_ro;
GRANT SELECT ON mp2.mart_market_cost_profile TO grafana_ro;
GRANT SELECT ON mp2.stg_upbit_orderbook TO grafana_ro;
GRANT SELECT ON mp2.raw_upbit_orderbook TO grafana_ro;
GRANT SELECT ON mp2.int_upbit_ohlcv_1m TO grafana_ro;
GRANT SELECT ON mp2.int_upbit_orderbook_1m TO grafana_ro;
GRANT SELECT ON mp2.dq_upbit_reconcile_daily TO grafana_ro;
GRANT SELECT ON mp2.dq_binance_reconcile_daily TO grafana_ro;
GRANT SELECT ON mp2.dq_collector_gaps_daily TO grafana_ro;
GRANT SELECT ON mp2.dq_ingest_daily TO grafana_ro;
GRANT SELECT ON mp2.backfill_runs TO grafana_ro;
GRANT SELECT ON mp2.ops_metrics_5m TO grafana_ro;
GRANT SELECT ON mp2.compaction_runs TO grafana_ro;
GRANT SELECT ON mp2.ops_airflow_dag_runs TO grafana_ro;
GRANT SELECT ON mp2.ops_airflow_task_runs TO grafana_ro;
GRANT SELECT ON mp2.pipeline_incidents TO grafana_ro;
GRANT SELECT ON mp2.mart_exchange_cost_daily TO grafana_ro;
GRANT SELECT ON mp2.dq_duplicates_daily TO grafana_ro;

-- 0 은 "한도 없음" 이라 MIN 도 건다.
ALTER USER grafana_ro SETTINGS
    max_memory_usage = 150000000 MIN 1000000 MAX 150000000,
    max_memory_usage_for_user = 300000000 READONLY,
    max_execution_time = 15 MIN 1 MAX 15,
    max_threads = 2 MIN 1 MAX 2,
    max_rows_to_read = 30000000 MIN 1 MAX 30000000,
    max_result_rows = 100000 MIN 1 MAX 100000,
    max_concurrent_queries_for_user = 24 READONLY;

CREATE QUOTA IF NOT EXISTS grafana_ro_hourly FOR INTERVAL 1 hour MAX queries = 20000, execution_time = 1200 TO grafana_ro;
