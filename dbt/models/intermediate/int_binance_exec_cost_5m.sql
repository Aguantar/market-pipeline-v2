{{ config(materialized='incremental', incremental_strategy='insert_overwrite', partition_by='toYYYYMMDD(window_start)',
          order_by='(market, side, snap_ts)', engine='MergeTree()') }}
-- Binance 호가 사진(5분마다 REST 로 받는 매수·매도 100단계) 한 장 × 방향: 반 스프레드와 금액 구간별 호가 비용(bp). docs/12 §17 · §29.
-- Upbit 쪽 int_upbit_exec_cost_1m 과 같은 식(macros/exec_cost.sql) · 같은 원화 금액 구간이다. 원화 금액은 그 분(없으면 직전 10분 안)의 Upbit KRW-USDT 종가로 나눠 USDT 로 바꾼다.
-- market = 같은 종목의 Upbit 원화 마켓 이름(비교용 키). Upbit 에 그 마켓이 없어도 행은 남긴다.
-- 원본(raw_binance_depth)은 35일 뒤 지워지므로 이 표가 남는 기록이다. 환율이 10분 넘게 없던 시점의 사진은 뺀다.
{% set sizes = {'3m': 3000000, '10m': 10000000, '30m': 30000000, '100m': 100000000} %}
SELECT
    symbol,
    concat('KRW-', replaceRegexpOne(symbol, 'USDT$', '')) AS market,
    event_ts AS snap_ts,
    minute AS window_start,
    s.1 AS side,
    toUInt16(length(s.2)) AS levels,
    usdt_krw,
    toUInt32(dateDiff('second', fx_minute, minute)) AS fx_age_sec,
    mid,
    (best_ask - best_bid) / mid * 10000 / 2 AS half_spread_bp,
    {% for k, n in sizes.items() %}
    if({{ exec_filled('s.2', 's.3', '(' ~ n ~ ' / usdt_krw)') }}, {{ exec_cost_bp('s.2', 's.3', 'mid', 's.4', '(' ~ n ~ ' / usdt_krw)') }} - (best_ask - best_bid) / mid * 10000 / 2, nan) AS depth_cost_bp_{{ k }},
    toUInt8(NOT ({{ exec_filled('s.2', 's.3', '(' ~ n ~ ' / usdt_krw)') }})) AS not_filled_{{ k }},
    {% endfor %}
    now64(3) AS computed_at
FROM (
    SELECT d.symbol AS symbol, d.event_ts AS event_ts, d.minute AS minute, d.best_ask AS best_ask, d.best_bid AS best_bid, (d.best_ask + d.best_bid) / 2 AS mid,
           fx.usdt_krw AS usdt_krw, fx.fx_minute AS fx_minute,
           arrayJoin([('buy', d.ask_prices, d.ask_sizes, 1), ('sell', d.bid_prices, d.bid_sizes, -1)]) AS s
    FROM (
        SELECT symbol, event_ts, toStartOfMinute(event_ts) AS minute, ask_prices, ask_sizes, bid_prices, bid_sizes, ask_prices[1] AS best_ask, bid_prices[1] AS best_bid, 1 AS k
        FROM {{ ref('stg_binance_depth') }}
        WHERE kind = 'snapshot' AND {{ minute_window('event_ts') }} AND endsWith(symbol, 'USDT') AND notEmpty(ask_prices) AND notEmpty(bid_prices)
    ) d
    ASOF INNER JOIN (
        SELECT window_start AS fx_minute, toFloat64(close) AS usdt_krw, 1 AS k
        FROM {{ ref('int_upbit_ohlcv_1m') }}
        WHERE market = 'KRW-USDT' AND {{ minute_window('window_start + INTERVAL 10 MINUTE') }}
    ) fx ON d.k = fx.k AND d.minute >= fx.fx_minute
    WHERE dateDiff('second', fx.fx_minute, d.minute) <= 600
)
