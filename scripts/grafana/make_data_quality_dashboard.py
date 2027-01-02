"""수집 품질 화면(grafana/provisioning/dashboards/json/data-quality.json)을 만든다. 저장소 루트에서 실행.
보여 주는 것은 이미 매일 쌓이는 품질 표뿐이다: 거래소 공식 값과의 대조(dq_*_reconcile_daily), 끊긴 시간(dq_collector_gaps_daily),
다시 받아 메운 건수(backfill_runs), 수신 지연(dq_ingest_daily). 중복률은 날짜별로 쌓는 표가 없어 넣지 않았다."""
import json
DS = {"type": "grafana-clickhouse-datasource", "uid": "mp2-clickhouse"}
DAYS = 40
UP, BN, GAPS, ING, BF = "mp2.dq_upbit_reconcile_daily", "mp2.dq_binance_reconcile_daily", "mp2.dq_collector_gaps_daily", "mp2.dq_ingest_daily", "mp2.backfill_runs"
SINCE = f"day_utc >= today() - {DAYS}"
GREEN_100 = [{"color": "red", "value": None}, {"color": "orange", "value": 99}, {"color": "green", "value": 99.9}]
ZERO_GOOD = [{"color": "green", "value": None}, {"color": "orange", "value": 1}]
PLAIN = [{"color": "text", "value": None}]
BLUE = [{"color": "#5794F2", "value": None}]
def tgt(sql, ts=False): return [{"datasource": DS, "rawSql": sql, "format": 0 if ts else 1, "queryType": "timeseries" if ts else "table", "editorType": "sql", "refId": "A"}]
def stat(i, title, sql, x, w, steps, unit=None, decimals=None, desc="", mode="value"):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}}
    if unit: d["unit"] = unit
    if decimals is not None: d["decimals"] = decimals
    return {"id": i, "type": "stat", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 4, "w": w, "x": x, "y": 3},
            "options": {"colorMode": mode, "graphMode": "none", "justifyMode": "center", "reduceOptions": {"calcs": ["lastNotNull"]}}, "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql)}
def col(name, disp, unit=None, dec=None, width=None):
    p = [{"id": "displayName", "value": disp}] + ([{"id": "unit", "value": unit}] if unit else []) + ([{"id": "decimals", "value": dec}] if dec is not None else []) + ([{"id": "custom.width", "value": width}] if width else [])
    return {"matcher": {"id": "byName", "options": name}, "properties": p}
def series(i, title, sql, x, y, unit, desc="", dec=None, lo=None, bars=False, log=False, by=None):
    c = {"drawStyle": "bars", "fillOpacity": 70, "stacking": {"mode": "normal"}} if bars else {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0, "showPoints": "always", "pointSize": 4}
    d = {"custom": c, "unit": unit}
    if dec is not None: d["decimals"] = dec
    if lo is not None: d["min"] = lo
    if log: c["scaleDistribution"] = {"type": "log", "log": 10}
    if by: d["displayName"] = "${__field.labels." + by + "}"
    return {"id": i, "type": "timeseries", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 8, "w": 12, "x": x, "y": y},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}, "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql, ts=True)}
panels = [
 {"id": 1, "type": "text", "title": "", "gridPos": {"h": 3, "w": 24, "x": 0, "y": 0}, "options": {"mode": "markdown", "content":
  "**수집 품질** = 모은 체결이 거래소가 공식으로 발표하는 값과 얼마나 같은가, 얼마나 끊겼고 얼마나 다시 메웠는가  ·  하루에 한 번 갱신(전날 분)\n\n"
  "**일치율** = 우리가 모은 체결량 ÷ 거래소 1시간 봉의 체결량 (Upbit 은 거래량, Binance 는 체결 건수). (종목, 시간) 한 칸씩 비교한다.  ·  "
  "체결은 끊긴 구간을 거래소 API 로 다시 받아 메운다. **호가는 다시 받을 방법이 없어 끊긴 시간이 그대로 남는다.**"}},
 stat(2, "Upbit 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {UP}", 0, 4, GREEN_100, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 거래량 대비 우리 체결 거래량, 전 종목 가중 평균.", mode="background_solid"),
 stat(3, "Binance 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {BN}", 4, 4, GREEN_100, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 체결 건수 대비 우리 체결 건수, 전 종목 가중 평균.", mode="background_solid"),
 stat(4, "99% 미만 칸 · 7일", f"SELECT (SELECT sum(cells_below_99) FROM {UP} WHERE day_utc >= today() - 7) + (SELECT sum(cells_below_99) FROM {BN} WHERE day_utc >= today() - 7) AS v", 8, 4, ZERO_GOOD, "locale", 0,
      "다시 받은 뒤에도 일치율이 99% 에 못 미친 (종목, 시간) 칸 수. 두 거래소 합.", mode="background_solid"),
 stat(5, "되살릴 수 없는 칸", f"SELECT (SELECT sum(cells_unrecoverable) FROM {UP}) + (SELECT sum(cells_unrecoverable) FROM {BN}) AS v", 12, 4, PLAIN, "locale", 0,
      "거래소가 더는 과거 체결을 주지 않아(상장 폐지, 조회 기한 초과) 메울 수 없다고 판정한 칸. 2026-11-24 부터 누적."),
 stat(6, "다시 받아 메운 체결", f"SELECT sum(rows_new) / 1e4 AS v FROM {BF} WHERE status = 'ok'", 16, 4, BLUE, "suffix:만 건", 1, "끊긴 구간·부족한 칸을 거래소 API 로 다시 받아 새로 넣은 체결 건수. 이미 있던 건은 세지 않는다."),
 stat(7, "집계 후 경과", f"SELECT dateDiff('second', max(reconciled_at), now()) AS v FROM {UP}", 20, 4, [{"color": "green", "value": None}, {"color": "orange", "value": 93600}, {"color": "red", "value": 180000}], "s", 0,
      "Upbit 대조가 마지막으로 돈 뒤 지난 시간. 매일 06:35 UTC 에 돈다. 26시간까지 초록.", mode="background_solid"),
 series(8, "날짜별 체결 일치율", f"SELECT time, upbit, binance FROM (SELECT toDateTime(day_utc) AS time, weighted_pct AS upbit FROM {UP} WHERE {SINCE}) u "
        f"FULL JOIN (SELECT toDateTime(day_utc) AS time, weighted_pct AS binance FROM {BN} WHERE {SINCE}) b USING (time) ORDER BY time", 0, 7, "percent", "100 에 가까울수록 좋다. 세로축은 99% 부터.", 3, 99),
 series(9, "날짜별 99% 미만 칸 수", f"SELECT time, upbit, binance FROM (SELECT toDateTime(day_utc) AS time, cells_below_99 AS upbit FROM {UP} WHERE {SINCE}) u "
        f"FULL JOIN (SELECT toDateTime(day_utc) AS time, cells_below_99 AS binance FROM {BN} WHERE {SINCE}) b USING (time) ORDER BY time", 12, 7, "locale", "0 이 정상.", 0, 0, bars=True),
 series(10, "날짜별 끊긴 시간 (초)", f"SELECT toDateTime(day_utc) AS time, concat(source, '/', stream) AS s, sum(gap_sec_total) AS v FROM {GAPS} WHERE {SINCE} GROUP BY time, s ORDER BY time", 0, 15, "s",
        "수집기가 스스로 적은 끊김(재접속, 배포, 무응답)의 하루 합. 체결은 다시 받아 메우고 호가는 남는다. 세로축은 로그 눈금이다 - 12-22~23 은 장비를 옮기느라 약 14.6시간 꺼져 있었다.", 0, None, log=True, by="s"),
 series(11, "날짜별 수신 지연 (상위 5%)", f"SELECT toDateTime(day_utc) AS time, stream AS s, lag_p95_ms AS v FROM {ING} WHERE {SINCE} ORDER BY time", 12, 15, "ms",
        "거래소가 찍은 시각과 우리가 받은 시각의 차이. 하루 중 느린 쪽 5% 지점.", 0, 0, by="s"),
 {"id": 12, "type": "table", "title": f"날짜별 요약 (최근 {DAYS}일)", "datasource": DS, "gridPos": {"h": 11, "w": 24, "x": 0, "y": 23}, "options": {"showHeader": True},
  "fieldConfig": {"defaults": {}, "overrides": [col("day", "날짜 (UTC)", width=110), col("up_pct", "Upbit 일치율", "percent", 3), col("up_cells", "Upbit 비교 칸", "locale", 0), col("up_bad", "Upbit 99% 미만", "locale", 0),
                                                col("bn_pct", "Binance 일치율", "percent", 3), col("bn_cells", "Binance 비교 칸", "locale", 0), col("bn_bad", "Binance 99% 미만", "locale", 0),
                                                col("gaps", "끊긴 횟수", "locale", 0), col("tr_gap", "체결 끊긴 시간", "s", 1), col("ob_gap", "호가 끊긴 시간", "s", 1), col("filled", "메운 체결", "locale", 0)]},
  "targets": tgt(f"SELECT toString(u.day_utc) AS day, u.weighted_pct AS up_pct, u.cells AS up_cells, u.cells_below_99 AS up_bad, b.weighted_pct AS bn_pct, b.cells AS bn_cells, b.cells_below_99 AS bn_bad, "
                 f"g.gaps AS gaps, g.tr_gap AS tr_gap, g.ob_gap AS ob_gap, f.filled AS filled FROM {UP} u "
                 f"LEFT JOIN {BN} b ON u.day_utc = b.day_utc "
                 f"LEFT JOIN (SELECT day_utc AS gd, sum(gaps) AS gaps, sumIf(gap_sec_total, stream = 'trades') AS tr_gap, sumIf(gap_sec_total, stream IN ('orderbook', 'depth')) AS ob_gap FROM {GAPS} GROUP BY gd) g ON u.day_utc = g.gd "
                 f"LEFT JOIN (SELECT toDate(gap_from) AS fd, sum(rows_new) AS filled FROM {BF} WHERE status = 'ok' GROUP BY fd) f ON u.day_utc = f.fd "
                 f"WHERE u.day_utc >= today() - {DAYS} ORDER BY u.day_utc DESC")},
]
dash = {"annotations": {"list": []}, "editable": True, "id": None, "uid": "mp2-data-quality", "title": "수집 품질 · 유실과 대조", "tags": ["mp2", "data-quality"], "schemaVersion": 39, "version": 1,
        "timezone": "utc", "time": {"from": f"now-{DAYS}d", "to": "now"}, "refresh": "", "templating": {"list": []}, "panels": panels}
open("grafana/provisioning/dashboards/json/data-quality.json", "w").write(json.dumps(dash, ensure_ascii=False, indent=2) + "\n")
print(len(panels), "panels")
