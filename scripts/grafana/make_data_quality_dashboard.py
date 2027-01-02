"""수집 품질 화면(grafana/provisioning/dashboards/json/data-quality.json)을 만든다. 저장소 루트에서 실행.
보여 주는 것은 이미 쌓이는 품질 표뿐이다: 거래소 공식 값과의 대조(dq_*_reconcile_daily), 끊긴 시간(dq_collector_gaps_daily),
다시 받아 메운 건수(backfill_runs), 수신 지연·수집량(dq_ingest_daily, 5분 간격 ops_metrics_5m). 중복률은 날짜별로 쌓는 표가 없어 넣지 않았다.
위에서 아래로: 한 줄 설명 → 큰 숫자 6개 → 날짜별 일치 상태 띠 → 지금 들어오는 양 · 끊긴 시간 → 수신 지연 · 99% 미만 칸 → 날짜별 표."""
import json
DS = {"type": "grafana-clickhouse-datasource", "uid": "mp2-clickhouse"}
DAYS = 40
UP, BN, GAPS, ING, BF, OPS = ("mp2.dq_upbit_reconcile_daily", "mp2.dq_binance_reconcile_daily", "mp2.dq_collector_gaps_daily", "mp2.dq_ingest_daily", "mp2.backfill_runs", "mp2.ops_metrics_5m")
SINCE = f"day_utc >= today() - {DAYS}"
# 일치율 색: 99% 미만 빨강, 99.9% 미만 주황, 99.99% 미만 연두, 그 이상 초록
PCT = [{"color": "#E02F44", "value": None}, {"color": "#FF9830", "value": 99}, {"color": "#96D98D", "value": 99.9}, {"color": "#37A34A", "value": 99.99}]
BLUE = [{"color": "#5794F2", "value": None}]
PURPLE = [{"color": "#B877D9", "value": None}]
STREAM_COLORS = {"upbit/trades": "#FF9830", "upbit/orderbook": "#5794F2", "binance/trades": "#FADE2A", "binance/depth": "#73BF69"}
def tgt(sql, ts=False): return [{"datasource": DS, "rawSql": sql, "format": 0 if ts else 1, "queryType": "timeseries" if ts else "table", "editorType": "sql", "refId": "A"}]
def stat(i, title, sql, x, w, steps, unit=None, decimals=None, desc="", mode="value", spark=False):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}}
    if unit: d["unit"] = unit
    if decimals is not None: d["decimals"] = decimals
    p = {"id": i, "type": "stat", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 5, "w": w, "x": x, "y": 2},
         "options": {"colorMode": mode, "graphMode": "area" if spark else "none", "justifyMode": "center", "textMode": "value", "reduceOptions": {"calcs": ["lastNotNull"]}},
         "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql, ts=spark)}
    if spark: p["timeFrom"] = "6h"; p["hideTimeOverride"] = True   # 화면 기간(40일)과 무관하게 아래 선은 최근 6시간
    return p
def col(name, disp, unit=None, dec=None, width=None, extra=()):
    p = [{"id": "displayName", "value": disp}] + ([{"id": "unit", "value": unit}] if unit else []) + ([{"id": "decimals", "value": dec}] if dec is not None else []) + ([{"id": "custom.width", "value": width}] if width else []) + list(extra)
    return {"matcher": {"id": "byName", "options": name}, "properties": p}
def stream_overrides(): return [{"matcher": {"id": "byName", "options": k}, "properties": [{"id": "color", "value": {"fixedColor": v, "mode": "fixed"}}]} for k, v in STREAM_COLORS.items()]
def series(i, title, sql, x, y, unit, desc="", dec=None, lo=None, hi=None, bars=False, area=False, by=None, overrides=(), time_from=None, w=12):
    if bars: c = {"drawStyle": "bars", "fillOpacity": 80, "lineWidth": 0, "stacking": {"mode": "normal"}}
    elif area: c = {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 45, "stacking": {"mode": "normal"}, "showPoints": "never"}
    else: c = {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0, "showPoints": "never"}
    d = {"custom": c, "unit": unit}
    if dec is not None: d["decimals"] = dec
    if lo is not None: d["min"] = lo
    if hi is not None: d["max"] = hi
    if by: d["displayName"] = "${__field.labels." + by + "}"
    p = {"id": i, "type": "timeseries", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 8, "w": w, "x": x, "y": y},
         "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi", "sort": "desc"}}, "fieldConfig": {"defaults": d, "overrides": list(overrides)}, "targets": tgt(sql, ts=True)}
    if time_from: p["timeFrom"] = time_from; p["hideTimeOverride"] = True
    return p
BG = {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}}
PCT_T = {"id": "thresholds", "value": {"mode": "absolute", "steps": PCT}}
BAD_T = {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}, {"color": "#FF9830", "value": 1}]}}
panels = [
 {"id": 1, "type": "text", "title": "", "gridPos": {"h": 2, "w": 24, "x": 0, "y": 0}, "options": {"mode": "markdown", "content":
  "**수집 품질** · 모은 체결을 거래소가 공식 발표하는 1시간 봉과 (종목, 시간) 한 칸씩 대조한다. 끊긴 구간의 체결은 거래소 API 로 다시 받아 메우고, **호가는 다시 받을 방법이 없어 끊긴 시간이 그대로 남는다.** · 대조는 하루 한 번(전날 분), 수집량·지연은 5분마다 갱신"}},
 stat(2, "Upbit 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {UP}", 0, 4, PCT, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 거래량 대비 우리 체결 거래량, 전 종목 가중 평균.", mode="background_solid"),
 stat(3, "Binance 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {BN}", 4, 4, PCT, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 체결 건수 대비 우리 체결 건수, 전 종목 가중 평균.", mode="background_solid"),
 stat(4, "99% 미만 칸 없이 연속", f"SELECT dateDiff('day', max(d), (SELECT max(day_utc) FROM {UP})) AS v FROM (SELECT day_utc AS d FROM {UP} WHERE cells_below_99 > 0 UNION ALL SELECT day_utc AS d FROM {BN} WHERE cells_below_99 > 0)",
      8, 4, [{"color": "#FF9830", "value": None}, {"color": "#37A34A", "value": 7}], "suffix:일", 0, "다시 받은 뒤에도 일치율이 99% 에 못 미친 (종목, 시간) 칸이 두 거래소 어디에도 없었던 날이 며칠째인가.", mode="background_solid"),
 stat(5, "누적 수집", f"SELECT sum(rows) / 1e8 AS v FROM {ING}", 12, 4, BLUE, "suffix:억 건", 1, "2026-11-24 부터 네 흐름(Upbit 체결·호가, Binance 체결·호가)으로 받은 메시지 수."),
 stat(6, "지금 수집 속도", f"SELECT ts AS time, sum(rows_5m) / 300 AS v FROM {OPS} WHERE stream != 'host' AND ts >= now() - INTERVAL 6 HOUR GROUP BY ts ORDER BY ts", 16, 4, BLUE, "suffix:건/초", 0,
      "최근 5분 동안 네 흐름으로 받은 메시지 수를 초당으로. 아래 선은 최근 6시간.", spark=True),
 stat(7, "수신 지연 (Upbit 체결)", f"SELECT ts AS time, lag_p50_ms AS v FROM {OPS} WHERE stream = 'upbit/trades' AND ts >= now() - INTERVAL 6 HOUR ORDER BY ts", 20, 4, PURPLE, "ms", 0,
      "거래소가 찍은 시각과 우리가 받은 시각의 차이, 최근 5분의 중앙값. 아래 선은 최근 6시간.", spark=True),
 {"id": 8, "type": "status-history", "title": f"날짜별 체결 일치율 (최근 {DAYS}일, 한 칸 = 하루)", "datasource": DS, "gridPos": {"h": 5, "w": 24, "x": 0, "y": 7},
  "description": "초록 99.99% 이상 · 연두 99.9% 이상 · 주황 99% 이상 · 빨강 99% 미만. 칸에 마우스를 올리면 값이 보인다.",
  "options": {"showValue": "never", "rowHeight": 0.85, "colWidth": 0.92, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": False}, "tooltip": {"mode": "single"}},
  "fieldConfig": {"defaults": {"unit": "percent", "decimals": 3, "color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": PCT}, "custom": {"fillOpacity": 90, "lineWidth": 1}},
                  "overrides": [col("upbit", "Upbit"), col("binance", "Binance")]},
  "targets": tgt(f"SELECT time, upbit, binance FROM (SELECT toDateTime(day_utc) AS time, weighted_pct AS upbit FROM {UP} WHERE {SINCE}) u "
                 f"FULL JOIN (SELECT toDateTime(day_utc) AS time, weighted_pct AS binance FROM {BN} WHERE {SINCE}) b USING (time) ORDER BY time", ts=True)},
 series(9, "지금 들어오는 양 (최근 6시간, 초당 건수)", f"SELECT ts AS time, stream AS s, rows_5m / 300 AS v FROM {OPS} WHERE stream != 'host' AND ts >= now() - INTERVAL 6 HOUR ORDER BY ts", 0, 12, "suffix:건/초",
        "5분마다 잰 네 흐름의 수신량. 쌓아서 그린다.", 0, 0, area=True, by="s", overrides=stream_overrides(), time_from="6h"),
 series(10, "날짜별 끊긴 시간 (초)", f"SELECT toDateTime(day_utc) AS time, concat(source, '/', stream) AS s, sum(gap_sec_total) AS v FROM {GAPS} WHERE {SINCE} GROUP BY time, s ORDER BY time", 12, 12, "s",
        "수집기가 스스로 적은 끊김(재접속, 배포, 무응답)의 하루 합을 쌓은 것. 체결은 다시 받아 메우고 호가는 남는다. 세로축은 10분에서 자른다 - 12-22~23 은 장비를 옮기느라 약 14.6시간 꺼져 있어 막대가 위로 잘린다.",
        0, 0, 600, bars=True, by="s", overrides=stream_overrides()),
 series(11, "날짜별 수신 지연 (느린 쪽 5%)", f"SELECT toDateTime(day_utc) AS time, stream AS s, lag_p95_ms AS v FROM {ING} WHERE {SINCE} AND stream LIKE 'upbit/%' ORDER BY time", 0, 20, "ms",
        "거래소가 찍은 시각과 우리가 받은 시각의 차이, 하루 중 느린 쪽 5% 지점. Binance 는 거래소 시계와 우리 시계의 차이 때문에 값이 0 근처나 음수로 나와 뺐다.", 0, 0, by="s", overrides=stream_overrides()),
 series(12, "날짜별 99% 미만 칸 수", f"SELECT time, upbit, binance FROM (SELECT toDateTime(day_utc) AS time, cells_below_99 AS upbit FROM {UP} WHERE {SINCE}) u "
        f"FULL JOIN (SELECT toDateTime(day_utc) AS time, cells_below_99 AS binance FROM {BN} WHERE {SINCE}) b USING (time) ORDER BY time", 12, 20, "locale",
        "다시 받은 뒤에도 일치율이 99% 에 못 미친 (종목, 시간) 칸. 0 이 정상. 하루에 비교하는 칸은 Upbit 약 7천, Binance 약 1만 3천.", 0, 0, bars=True,
        overrides=[{"matcher": {"id": "byName", "options": "upbit"}, "properties": [{"id": "color", "value": {"fixedColor": "#5794F2", "mode": "fixed"}}, {"id": "displayName", "value": "Upbit"}]},
                   {"matcher": {"id": "byName", "options": "binance"}, "properties": [{"id": "color", "value": {"fixedColor": "#FADE2A", "mode": "fixed"}}, {"id": "displayName", "value": "Binance"}]}]),
 {"id": 13, "type": "table", "title": f"날짜별 요약 (최근 {DAYS}일)", "datasource": DS, "gridPos": {"h": 11, "w": 24, "x": 0, "y": 28}, "options": {"showHeader": True, "cellHeight": "sm"},
  "fieldConfig": {"defaults": {"custom": {"align": "right"}}, "overrides": [col("day", "날짜 (UTC)", width=115, extra=[{"id": "custom.align", "value": "left"}]),
      col("up_pct", "Upbit 일치율", "percent", 3, extra=[BG, PCT_T]), col("up_cells", "Upbit 비교 칸", "locale", 0), col("up_bad", "Upbit 99% 미만", "locale", 0, extra=[BG, BAD_T]),
      col("bn_pct", "Binance 일치율", "percent", 3, extra=[BG, PCT_T]), col("bn_cells", "Binance 비교 칸", "locale", 0), col("bn_bad", "Binance 99% 미만", "locale", 0, extra=[BG, BAD_T]),
      col("gaps", "끊긴 횟수", "locale", 0), col("tr_gap", "체결 끊긴 시간", "s", 1), col("ob_gap", "호가 끊긴 시간", "s", 1), col("filled", "메운 체결", "locale", 0)]},
  "targets": tgt(f"SELECT toString(u.day_utc) AS day, u.weighted_pct AS up_pct, u.cells AS up_cells, u.cells_below_99 AS up_bad, b.weighted_pct AS bn_pct, b.cells AS bn_cells, b.cells_below_99 AS bn_bad, "
                 f"g.gaps AS gaps, g.tr_gap AS tr_gap, g.ob_gap AS ob_gap, f.filled AS filled FROM {UP} u "
                 f"LEFT JOIN {BN} b ON u.day_utc = b.day_utc "
                 f"LEFT JOIN (SELECT day_utc AS gd, sum(gaps) AS gaps, sumIf(gap_sec_total, stream = 'trades') AS tr_gap, sumIf(gap_sec_total, stream IN ('orderbook', 'depth')) AS ob_gap FROM {GAPS} GROUP BY gd) g ON u.day_utc = g.gd "
                 f"LEFT JOIN (SELECT toDate(gap_from) AS fd, sum(rows_new) AS filled FROM {BF} WHERE status = 'ok' GROUP BY fd) f ON u.day_utc = f.fd "
                 f"WHERE u.day_utc >= today() - {DAYS} ORDER BY u.day_utc DESC")},
]
dash = {"annotations": {"list": []}, "editable": True, "id": None, "uid": "mp2-data-quality", "title": "수집 품질 · 유실과 대조", "tags": ["mp2", "data-quality"], "schemaVersion": 39, "version": 1,
        "timezone": "utc", "time": {"from": f"now-{DAYS}d", "to": "now"}, "refresh": "1m", "templating": {"list": []}, "panels": panels}
open("grafana/provisioning/dashboards/json/data-quality.json", "w").write(json.dumps(dash, ensure_ascii=False, indent=2) + "\n")
print(len(panels), "panels")
