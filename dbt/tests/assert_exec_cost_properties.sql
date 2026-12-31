-- 체결 비용의 성질 (docs/12 §6): 호가 비용은 0 이상이고, 금액이 커지면 줄지 않는다(같은 분에 두 구간을 모두 다 채운 스냅샷만 있을 때 비교).
-- 반 스프레드는 0 이상. 어긴 행이 나오면 실패.
SELECT market, window_start, side, half_spread_bp_avg, depth_cost_bp_3m, depth_cost_bp_10m, depth_cost_bp_30m, depth_cost_bp_100m
FROM {{ ref('int_upbit_exec_cost_1m') }}
WHERE half_spread_bp_avg < 0 OR tick_est <= 0
   OR least(depth_cost_bp_3m, depth_cost_bp_10m, depth_cost_bp_30m, depth_cost_bp_100m) < -1e-6
   OR (not_filled_100m = 0 AND (depth_cost_bp_3m > depth_cost_bp_10m + 1e-6 OR depth_cost_bp_10m > depth_cost_bp_30m + 1e-6 OR depth_cost_bp_30m > depth_cost_bp_100m + 1e-6))
