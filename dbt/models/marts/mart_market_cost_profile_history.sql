{{ config(materialized='incremental', incremental_strategy='append', engine='MergeTree()', order_by='(market, as_of_day)', partition_by='toYYYYMM(as_of_day)') }}
-- mart_market_cost_profile(종목별 평소 값, 매일 덮어씀)의 날짜별 스냅샷을 쌓는다 (docs/12 §15). 종목의 평소 값이 시간이 지나며 어떻게 바뀌는지 여기에만 남는다.
-- 같은 기준일(as_of_day)을 두 번 넣지 않는다. 지난 날짜를 다시 계산해도 이미 있는 날은 바뀌지 않는다.
SELECT *
FROM {{ ref('mart_market_cost_profile') }}
{% if is_incremental() %}
WHERE as_of_day NOT IN (SELECT DISTINCT as_of_day FROM {{ this }})
{% endif %}
