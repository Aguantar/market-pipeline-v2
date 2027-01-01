{{ config(order_by='market') }}
-- 마켓별 "평소" 체결 비용 (docs/12 §5). 창 = 기준일까지 14일(기준일 포함)의 분 단위 값(int_upbit_exec_cost_1m)의 중앙값·p90.
-- 분위수는 모두 quantileExact 계열: median/quantile 은 표본 근사라 같은 자료로 돌려도 값이 달랐다(최대 3.3%, docs/12 §23). 메모리를 줄이려 스레드 1개로 돈다(맨 아래 SETTINGS).
-- 스프레드는 금액과 무관한 열, 금액 구간(300만/1,000만/3,000만/1억 원)은 호가 비용만. 실제 비용 = 반 스프레드 + 호가 비용.
{% set sizes = ['3m', '10m', '30m', '100m'] %}
WITH m AS (
    SELECT * FROM {{ ref('int_upbit_exec_cost_1m') }}
    WHERE window_start >= toStartOfDay({{ run_anchor() }}) - INTERVAL 13 DAY AND window_start < toStartOfDay({{ run_anchor() }}) + INTERVAL 1 DAY
), base AS (
    SELECT market, quantileExact(0.5)(half_spread_bp_avg) AS hs_p50 FROM m GROUP BY market
)
SELECT
    market,
    toDate({{ run_anchor() }}) AS as_of_day,                                   -- 이 평소 값의 기준일 (이력 표 mart_market_cost_profile_history 의 키)
    toDate(min(window_start)) AS from_day, toDate(max(window_start)) AS to_day,
    toUInt32(uniqExact(window_start)) AS minutes,
    quantileExact(0.5)(mid_avg) AS mid_p50,
    quantileExact(0.5)(tick_est) AS tick_p50,
    quantileExact(0.5)(tick_est / mid_avg * 10000) AS tick_bp_p50,                       -- 호가 한 칸이 가격의 몇 bp 인가 (docs/12 §4-5·§4-6)
    quantileExact(0.5)(half_spread_bp_avg) AS half_spread_bp_p50,
    quantileExact(0.9)(half_spread_bp_avg) AS half_spread_bp_p90,
    quantileExact(0.5)(spread_avg / tick_est) AS spread_ticks_p50,
    if(spread_ticks_p50 < 1.5, 'tick_bound', 'liquidity') AS spread_driver,  -- 평소 스프레드가 한 칸에 붙어 있으면 호가 단위가 비용을 정한다
    avg(half_spread_bp_avg > 1.5 * hs_p50) AS wide_share,          -- 자기 평소의 1.5배보다 넓었던 분의 비율
    {% for k in sizes %}
    quantileExactIf(0.5)(depth_cost_bp_{{ k }}, side = 'buy' AND NOT isNaN(depth_cost_bp_{{ k }})) AS buy_depth_bp_{{ k }}_p50,
    quantileExactIf(0.9)(depth_cost_bp_{{ k }}, side = 'buy' AND NOT isNaN(depth_cost_bp_{{ k }})) AS buy_depth_bp_{{ k }}_p90,
    quantileExactIf(0.5)(depth_cost_bp_{{ k }}, side = 'sell' AND NOT isNaN(depth_cost_bp_{{ k }})) AS sell_depth_bp_{{ k }}_p50,
    quantileExactIf(0.9)(depth_cost_bp_{{ k }}, side = 'sell' AND NOT isNaN(depth_cost_bp_{{ k }})) AS sell_depth_bp_{{ k }}_p90,
    sumIf(not_filled_{{ k }}, side = 'buy') / sumIf(snapshots, side = 'buy') AS buy_not_filled_{{ k }},
    sumIf(not_filled_{{ k }}, side = 'sell') / sumIf(snapshots, side = 'sell') AS sell_not_filled_{{ k }},
    {% endfor %}
    -- 15단계 호가로 답할 수 있는 최대 구간: 양쪽 모두 못 채운 스냅샷이 10% 미만인 가장 큰 금액(원). 없으면 0
    multiIf(greatest(buy_not_filled_100m, sell_not_filled_100m) < 0.1, 100000000, greatest(buy_not_filled_30m, sell_not_filled_30m) < 0.1, 30000000,
            greatest(buy_not_filled_10m, sell_not_filled_10m) < 0.1, 10000000, greatest(buy_not_filled_3m, sell_not_filled_3m) < 0.1, 3000000, 0) AS max_answerable_krw,
    now64(3) AS computed_at,
    -- 아래는 나중에 더한 열이다. 새 열은 항상 맨 뒤에 붙이고, mart_market_cost_profile_history 에 같은 순서로 ALTER TABLE ADD COLUMN 한다(이력 표는 열 순서대로 받는다).
    toFloat64({{ var('upbit_krw_fee_bp') }}) AS fee_bp,                             -- 거래 수수료(bp). 체결 비용 열에는 들어 있지 않다. 총비용 = 반 스프레드 + 호가 비용 + fee_bp
    toUInt16(uniqExact(toDate(window_start))) AS days                                -- 창 안에 자료가 있는 날 수. 새로 상장된 종목은 14 보다 작다 → 화면은 7 미만을 '자료 부족' 으로 표시(docs/12 §23)
FROM m INNER JOIN base USING (market)
GROUP BY market, hs_p50
SETTINGS max_threads = 1
