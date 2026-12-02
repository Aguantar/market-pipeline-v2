-- 유실 게이트 (v1 docs/13·17): 대상일(reconcile_date, 기본 어제 UTC)에 거래소 거래량 대비 99% 미만 셀이 없어야 한다. 반환 행 = 실패 셀.
-- 12-02(docs/11): 상폐 마켓의 셀(cell_status='unrecoverable')은 유실이 아니라 복구 불가로 분류해 제외한다. 그 수는 dq_upbit_reconcile_daily.cells_unrecoverable 에 남는다.
{% set day = var('reconcile_date', (modules.datetime.date.today() - modules.datetime.timedelta(days=1)).isoformat()) %}
SELECT market, hour_utc, ch_vol, candle_vol, round(ratio_pct, 2) AS ratio_pct, ch_n
FROM {{ ref('int_upbit_reconcile_hourly') }}
WHERE toDate(hour_utc) = toDate('{{ day }}') AND cell_status = 'below'
