"""00:30 UTC: 어제(ds) 파티션을 run_date 로 확정 재계산 + 테스트. 과거 날짜는 `airflow dags backfill` 또는 trigger with conf target_date."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

from mp2_common import DEFAULT_ARGS, dbt_cmd

with DAG("dbt_daily_finalize", default_args=DEFAULT_ARGS, schedule="30 0 * * *", start_date=datetime(2026, 11, 24), catchup=False,
         max_active_runs=1, tags=["dbt"], params={"target_date": ""}) as dag:
    day = "{{ params.target_date or ds }}"
    run_day = BashOperator(task_id="dbt_run_day", pool="dbt",
                 bash_command=dbt_cmd("run", select="int_upbit_orderbook_1m int_upbit_ohlcv_1m int_binance_ohlcv_1m dq_ingest_daily dq_collector_gaps_daily int_upbit_exec_cost_1m mart_market_cost_profile mart_market_cost_profile_history dq_exec_cost_daily int_binance_exec_cost_5m mart_exchange_cost_daily", vars_json=f'{{"run_date": "{day}"}}'))   # dq 2개는 11-27 부터 여기서(dbt_hourly 가 전체 build 를 그만둠, #10)
    # 12-31: 체결 비용(docs/12) 3개 모델을 위 select 에 더했다(하루치 약 72초). 성질 테스트는 그 뒤에.
    run_day >> BashOperator(task_id="dbt_test_exec_cost", pool="dbt", bash_command=dbt_cmd("test", select="assert_exec_cost_properties assert_binance_exec_cost_properties"))
    # 01-02: 거래소 간 비교(docs/12 §29) 2개 모델을 select 에 더했다(하루치 약 2초). Binance 쪽 성질 테스트도 같이.
