-- Binance 사진별 체결 비용의 성질 (docs/12 §29, Upbit 쪽 assert_exec_cost_properties 와 같은 뜻): 반 스프레드와 호가 비용은 0 이상, 금액이 커지면 호가 비용이 줄지 않는다,
-- 못 채운 구간은 값이 없어야 하고(NaN), 환율은 양수에 10분 안의 것. 어긴 행이 나오면 실패.
SELECT symbol, snap_ts, side, usdt_krw, fx_age_sec, half_spread_bp, depth_cost_bp_3m, depth_cost_bp_10m, depth_cost_bp_30m, depth_cost_bp_100m
FROM {{ ref('int_binance_exec_cost_5m') }}
WHERE half_spread_bp < 0 OR usdt_krw <= 0 OR fx_age_sec > 600 OR mid <= 0
   OR least(depth_cost_bp_3m, depth_cost_bp_10m, depth_cost_bp_30m, depth_cost_bp_100m) < -1e-6
   OR (not_filled_100m = 0 AND (depth_cost_bp_3m > depth_cost_bp_10m + 1e-6 OR depth_cost_bp_10m > depth_cost_bp_30m + 1e-6 OR depth_cost_bp_30m > depth_cost_bp_100m + 1e-6))
   OR isNaN(depth_cost_bp_3m) != (not_filled_3m = 1) OR isNaN(depth_cost_bp_10m) != (not_filled_10m = 1)
   OR isNaN(depth_cost_bp_30m) != (not_filled_30m = 1) OR isNaN(depth_cost_bp_100m) != (not_filled_100m = 1)
