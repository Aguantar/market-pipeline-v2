{{ config(order_by='(symbol, hour_utc)') }}
-- Binance 는 1h 캔들의 체결 수(n) 가 진실값 (v1 docs/31 §3-2).
WITH ex AS (SELECT symbol, hour_utc, trade_count AS ex_n FROM {{ source('reference', 'binance_hourly_candles') }} FINAL),
bounds AS (SELECT min(hour_utc) AS h_min, max(hour_utc) + INTERVAL 1 HOUR AS h_max FROM ex),
ours AS (
    SELECT symbol, hour_utc, count() AS ours_n
    FROM {{ ref('stg_binance_trades') }}
    WHERE trade_ts >= (SELECT h_min FROM bounds) AND trade_ts < (SELECT h_max FROM bounds)
    GROUP BY symbol, hour_utc
)
SELECT e.symbol AS symbol, e.hour_utc AS hour_utc, e.ex_n AS ex_n, ifNull(o.ours_n, 0) AS ours_n,
       if(e.ex_n > 0, 100.0 * ifNull(o.ours_n, 0) / e.ex_n, NULL) AS ratio_pct,
       -- 셀 분류 (docs/11): ok / below(유실, 백필 대상) / unrecoverable(종목 마스터에서 TRADING 아님 - 상폐·BREAK)
       multiIf(e.ex_n <= 0, 'n/a', ratio_pct >= 99, 'ok', ifNull(m.listed, 0) = 0, 'unrecoverable', 'below') AS cell_status,
       now() AS reconciled_at
FROM ex e
LEFT JOIN ours o ON o.symbol = e.symbol AND o.hour_utc = e.hour_utc
LEFT JOIN (SELECT market, listed FROM {{ ref('int_market_status') }} WHERE source = 'binance') m ON m.market = e.symbol
