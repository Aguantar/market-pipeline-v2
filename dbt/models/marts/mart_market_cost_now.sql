{{ config(order_by='market') }}
-- 마켓별 "지금"(실행 시각 앞 60분)의 체결 비용과 평소(mart_market_cost_profile) 대비 배수. dbt_hourly 가 매시 05분에 통째로 다시 만든다 (docs/12 §13).
-- 1분 표를 거치지 않고 60분치 스냅샷만 직접 읽는다: 매시간 이틀치 int_upbit_exec_cost_1m 을 다시 만들면 1.3GB 를 쓰고 07시대 export 와 겹친다.
-- 한 시간에 한 번이라 1~10분짜리 벌어짐은 잡지 못한다(docs/12 §4-5). 그건 화면에서 종목 하나를 골라 원본을 직접 읽는다.
{% set sizes = {'3m': 3000000, '10m': 10000000, '30m': 30000000} %}
WITH now_ AS (
    SELECT market,
           min(ts) AS window_from, max(ts) AS window_to, toUInt32(count()) AS snapshots,
           argMax(mid, ts) AS mid_last,
           avg((best_ask - best_bid) / mid * 10000 / 2) AS half_spread_bp,
           {% for k, n in sizes.items() %}
           avgIf({{ exec_cost_bp('ask_prices', 'ask_sizes', 'mid', '1', n) }} - (best_ask - best_bid) / mid * 10000 / 2, {{ exec_filled('ask_prices', 'ask_sizes', n) }}) AS buy_depth_bp_{{ k }},
           countIf(NOT ({{ exec_filled('ask_prices', 'ask_sizes', n) }})) / count() AS buy_not_filled_{{ k }}{{ "," if not loop.last }}
           {% endfor %}
    FROM {{ ref('stg_upbit_orderbook') }}
    WHERE ts >= {{ run_anchor() }} - INTERVAL 60 MINUTE AND ts < {{ run_anchor() }}
    GROUP BY market
)
SELECT n.market AS market, n.window_from AS window_from, n.window_to AS window_to, n.snapshots AS snapshots, n.mid_last AS mid_last,
       n.half_spread_bp AS half_spread_bp, p.half_spread_bp_p50 AS usual_half_spread_bp,
       n.half_spread_bp / p.half_spread_bp_p50 AS spread_vs_usual,           -- 1 = 평소와 같다. 평소 값이 없는 종목(새 상장)은 inf/nan
       {% for k in sizes %}
       n.buy_depth_bp_{{ k }} AS buy_depth_bp_{{ k }}, p.buy_depth_bp_{{ k }}_p50 AS usual_buy_depth_bp_{{ k }}, n.buy_not_filled_{{ k }} AS buy_not_filled_{{ k }},
       {% endfor %}
       n.half_spread_bp + n.buy_depth_bp_10m AS buy_cost_bp_10m,              -- 1,000만 원 시장가 매수의 총 비용(반 스프레드 + 호가 비용)
       p.half_spread_bp_p50 + p.buy_depth_bp_10m_p50 AS usual_buy_cost_bp_10m,
       p.spread_driver AS spread_driver, p.tick_bp_p50 AS tick_bp_p50,
       now64(3) AS computed_at,
       -- 아래는 나중에 더한 열이다. 새 열은 항상 맨 뒤에 붙이고, mart_market_cost_now_history 에 같은 순서로 ALTER TABLE ADD COLUMN 한다(이력 표는 열 순서대로 받는다).
       toFloat64({{ var('upbit_krw_fee_bp') }}) AS fee_bp,                    -- 거래 수수료(bp). 값과 출처는 dbt_project.yml 의 vars
       buy_cost_bp_10m + fee_bp AS buy_total_bp_10m,                          -- 1,000만 원 매수 때 실제로 내는 것: 체결 비용 + 수수료
       usual_buy_cost_bp_10m + fee_bp AS usual_buy_total_bp_10m
FROM now_ n LEFT JOIN {{ ref('mart_market_cost_profile') }} p ON n.market = p.market
