{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by='toYYYYMMDD(window_start)',
          order_by='(market, side, window_start)', engine='MergeTree()') }}
-- 마켓 × 분 × 방향: 반 스프레드와 금액 구간별 호가 비용(체결 비용 - 반 스프레드, bp). docs/12 §4·§5.
-- 구간 = 300만 / 1,000만 / 3,000만 / 1억 원(근거 docs/12 §4-1~§4-3). 호가 비용은 15단계로 그 금액을 다 채운 스냅샷만 평균하고, 못 채운 스냅샷은 not_filled_* 로 센다.
-- 분 안에서는 평균(중앙값은 분위 상태가 메모리 한도 2.4GiB 에 부담). 종목의 "평소" 는 mart 에서 분들의 중앙값으로 낸다.
{% set sizes = {'3m': 3000000, '10m': 10000000, '30m': 30000000, '100m': 100000000} %}
SELECT
    market,
    toStartOfMinute(ts) AS window_start,
    s.1 AS side,
    toUInt32(count()) AS snapshots,
    avg(mid) AS mid_avg,
    avg((best_ask - best_bid) / mid * 10000 / 2) AS half_spread_bp_avg,
    avg(best_ask - best_bid) AS spread_avg,
    -- 호가 한 칸의 추정: 스프레드와 매도 최우선 5단계의 인접 가격 차 중 가장 작은 값. 15단계 전체로 재면 깊은 호가에 끌려가고(docs/12 §4-6),
    -- 매수 쪽까지 보면 가격이 호가 단위 경계 바로 위일 때 경계 아래의 작은 칸을 집는다(12-31 KRW-GLM 100원 근처에서 확인).
    min(least(best_ask - best_bid, arrayMin(arrayFilter(d -> d > 0, arrayDifference(arraySlice(ask_prices, 1, 5)))))) AS tick_est,
    {% for k, n in sizes.items() %}
    avgIf({{ exec_cost_bp('s.2', 's.3', 'mid', 's.4', n) }} - (best_ask - best_bid) / mid * 10000 / 2, {{ exec_filled('s.2', 's.3', n) }}) AS depth_cost_bp_{{ k }},
    toUInt32(countIf(NOT ({{ exec_filled('s.2', 's.3', n) }}))) AS not_filled_{{ k }},
    {% endfor %}
    now64(3) AS computed_at
FROM (
    SELECT market, ts, mid, best_ask, best_bid, ask_prices, bid_prices,
           arrayJoin([('buy', ask_prices, ask_sizes, 1), ('sell', bid_prices, bid_sizes, -1)]) AS s
    FROM {{ ref('stg_upbit_orderbook') }}
    WHERE {{ minute_window('ts') }}
)
GROUP BY market, window_start, side
