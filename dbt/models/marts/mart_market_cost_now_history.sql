{{ config(materialized='incremental', incremental_strategy='append', engine='MergeTree()', order_by='(market, snapshot_hour)', partition_by='toYYYYMM(snapshot_hour)') }}
-- mart_market_cost_now 의 매시간 스냅샷을 쌓는다 (docs/12 §15). mart_market_cost_now 는 매시간 덮어쓰므로 "언제 어떤 종목이 평소보다 비쌌나" 는 여기에만 남는다.
-- 같은 시(hour)를 두 번 넣지 않는다: 그 시의 행이 이미 있으면 건너뛴다(수동 재실행에 안전).
SELECT toStartOfHour(computed_at) AS snapshot_hour, *
FROM {{ ref('mart_market_cost_now') }}
{% if is_incremental() %}
WHERE toStartOfHour(computed_at) NOT IN (SELECT DISTINCT snapshot_hour FROM {{ this }})
{% endif %}
