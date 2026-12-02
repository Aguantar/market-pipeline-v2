{{ config(order_by='(source, market)') }}
-- 종목 마스터 현재 상태 (docs/11): 일일 스냅샷(market_listing)에서 마켓별 처음·마지막 관측일과 마지막 상태.
-- listed = 가장 최근 스냅샷에 있고(Upbit) 상태가 TRADING(Binance). 목록에서 사라졌거나 BREAK 면 그 뒤 셀은 복구 불가(상폐·정지).
WITH latest AS (SELECT source, max(observed_date) AS d FROM {{ source('reference', 'market_listing') }} GROUP BY source)
SELECT l.source, l.market,
       min(l.observed_date) AS first_seen, max(l.observed_date) AS last_seen,
       argMax(l.status, l.observed_date) AS status, max(l.warning) AS warned,
       toUInt8(max(l.observed_date) = any(t.d) AND argMax(l.status, l.observed_date) = 'TRADING') AS listed
FROM {{ source('reference', 'market_listing') }} l
JOIN latest t ON t.source = l.source
GROUP BY l.source, l.market
