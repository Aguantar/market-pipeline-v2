{{ config(order_by='day_utc') }}
-- int_upbit_exec_cost_1m 의 일 단위 품질 (docs/12 §5): 분 커버리지, 금액 구간별 not_filled 비율, 수집 공백 초.
-- 스냅샷이 한 장도 없는 분은 행이 없다(값이 아니라 결측). 호가는 변할 때만 오므로 조용한 종목의 빈 분은 공백이 아닐 수 있다.
SELECT c.day_utc AS day_utc, markets, market_minutes, round(market_minutes / (markets * 1440), 4) AS minute_coverage, snapshots_total,
       not_filled_share_3m, not_filled_share_10m, not_filled_share_30m, not_filled_share_100m, coalesce(g.gap_sec_total, 0) AS orderbook_gap_sec
FROM (
    SELECT toDate(window_start) AS day_utc, toUInt32(uniqExact(market)) AS markets, toUInt32(count()) AS market_minutes, sum(snapshots) AS snapshots_total,
           round(sum(not_filled_3m) / sum(snapshots), 4) AS not_filled_share_3m, round(sum(not_filled_10m) / sum(snapshots), 4) AS not_filled_share_10m,
           round(sum(not_filled_30m) / sum(snapshots), 4) AS not_filled_share_30m, round(sum(not_filled_100m) / sum(snapshots), 4) AS not_filled_share_100m
    FROM {{ ref('int_upbit_exec_cost_1m') }} WHERE side = 'buy' GROUP BY day_utc
) c
LEFT JOIN (SELECT day_utc, sum(gap_sec_total) AS gap_sec_total FROM {{ ref('dq_collector_gaps_daily') }} WHERE source = 'upbit' AND stream = 'orderbook' GROUP BY day_utc) g ON c.day_utc = g.day_utc
