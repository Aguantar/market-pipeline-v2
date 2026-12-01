{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by='day_utc', order_by='(stream, day_utc)') }}
-- 스트림별 일 단위 적재량·지연. 수신-이벤트 지연의 p50/p95 (v1 observation 의 체결 lag 지표를 SQL 로).
-- #11 (12-01): 전체 table 재계산이 7일치 스테이징(호가 1.2억 행)에서 메모리 한도(2.4GiB)를 넘어 11-27 부터 finalize 가 매일 실패 → run_date 하루치만 파티션 교체.
{% set day = var('run_date', (modules.datetime.date.today() - modules.datetime.timedelta(days=1)).isoformat()) %}
SELECT * FROM (
    SELECT 'upbit/trades' AS stream, day_utc, count() AS rows, uniqExact(market) AS cells_key,
           quantile(0.5)(lag_ms) AS lag_p50_ms, quantile(0.95)(lag_ms) AS lag_p95_ms, min(trade_ts) AS first_event, max(trade_ts) AS last_event
    FROM {{ ref('stg_upbit_trades') }} WHERE day_utc = toDate('{{ day }}') GROUP BY day_utc
    UNION ALL
    SELECT 'upbit/orderbook', day_utc, count(), uniqExact(market), quantile(0.5)(lag_ms), quantile(0.95)(lag_ms), min(ts), max(ts)
    FROM {{ ref('stg_upbit_orderbook') }} WHERE day_utc = toDate('{{ day }}') GROUP BY day_utc
    UNION ALL
    SELECT 'binance/trades', day_utc, count(), uniqExact(symbol), quantile(0.5)(lag_ms), quantile(0.95)(lag_ms), min(trade_ts), max(trade_ts)
    FROM {{ ref('stg_binance_trades') }} WHERE day_utc = toDate('{{ day }}') GROUP BY day_utc
    UNION ALL
    SELECT 'binance/depth', day_utc, count(), uniqExact(symbol), 0, 0, min(event_ts), max(event_ts)
    FROM {{ ref('stg_binance_depth') }} WHERE day_utc = toDate('{{ day }}') GROUP BY day_utc
)
