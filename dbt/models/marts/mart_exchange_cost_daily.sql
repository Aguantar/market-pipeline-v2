{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by='toYYYYMMDD(day_utc)',
          order_by='(market, side, day_utc)', engine='MergeTree()') }}
-- 날짜 × 종목 × 방향: 같은 원화 금액을 시장가로 낼 때 Binance 와 Upbit 의 체결 비용(반 스프레드 + 호가 비용, bp). docs/12 §29.
-- Binance 사진 한 장(int_binance_exec_cost_5m)과 같은 분의 Upbit 값(int_upbit_exec_cost_1m, 그 분의 평균)을 짝지어 그날의 중앙값을 낸다.
-- 금액 구간은 두 거래소가 모두 다 채운 짝만 센다(Upbit 은 그 분의 스냅샷이 전부 채운 분만). both_filled_* 가 그 수다.
-- *_with_fee = 각 거래소에 이미 돈이 있는 사람 기준으로 수수료를 더해 Binance 가 싼 짝의 비율. 수수료율은 12-31 에 확인한 값(docs/12 §19)이고 열로 남긴다. 옮기는 비용은 넣지 않는다(§19).
{% set sizes = ['3m', '10m', '30m', '100m'] %}
{% set upbit_fee_bp = 5.0 %}
{% set binance_fee_bp = 10.0 %}
SELECT
    toDate(b.window_start) AS day_utc,
    b.market AS market,
    any(b.symbol) AS symbol,
    b.side AS side,
    toUInt32(count()) AS pairs,
    quantileExact(0.5)(b.usdt_krw) AS usdt_krw_p50,
    quantileExact(0.5)(b.half_spread_bp) AS binance_half_spread_bp_p50,
    quantileExact(0.5)(u.half_spread_bp_avg) AS upbit_half_spread_bp_p50,
    {% for k in sizes %}
    {% set ok = "(b.not_filled_" ~ k ~ " = 0 AND u.not_filled_" ~ k ~ " = 0)" %}
    {% set bc = "(b.half_spread_bp + b.depth_cost_bp_" ~ k ~ ")" %}
    {% set uc = "(u.half_spread_bp_avg + u.depth_cost_bp_" ~ k ~ ")" %}
    toUInt32(countIf({{ ok }})) AS both_filled_{{ k }},
    quantileExactIf(0.5)({{ bc }}, {{ ok }}) AS binance_cost_bp_{{ k }}_p50,
    quantileExactIf(0.5)({{ uc }}, {{ ok }}) AS upbit_cost_bp_{{ k }}_p50,
    avgIf({{ bc }} < {{ uc }}, {{ ok }}) AS binance_cheaper_{{ k }},
    avgIf({{ bc }} + {{ binance_fee_bp }} < {{ uc }} + {{ upbit_fee_bp }}, {{ ok }}) AS binance_cheaper_with_fee_{{ k }},
    {% endfor %}
    {{ upbit_fee_bp }} AS upbit_fee_bp,
    {{ binance_fee_bp }} AS binance_fee_bp,
    now64(3) AS computed_at
FROM (SELECT * FROM {{ ref('int_binance_exec_cost_5m') }} WHERE {{ minute_window('window_start') }}) b
INNER JOIN (SELECT * FROM {{ ref('int_upbit_exec_cost_1m') }} WHERE {{ minute_window('window_start') }}
            AND market IN (SELECT DISTINCT market FROM {{ ref('int_binance_exec_cost_5m') }} WHERE {{ minute_window('window_start') }})) u
    ON b.market = u.market AND b.window_start = u.window_start AND b.side = u.side
GROUP BY day_utc, market, side
