"""수집 품질·성능 화면(grafana/provisioning/dashboards/json/data-quality.json)을 만든다. 저장소 루트에서 실행.
같이 일하는 데이터 엔지니어가 물을 순서로 다섯 구역: ① 지금 들어오고 있나(신선도·처리량·지연) ② 빠진 게 없나(거래소 값과 대조)
③ 얼마나 끊기나(가동률·끊긴 시간) ④ 자원은 버티나(메모리·디스크·변환 시간) ⑤ 날짜별 표. 01-02 에 ① 다음에 "작업은 제때 끝나나(Airflow)" 구역을 넣어 여섯 구역이 됐다.
읽는 표는 이미 쌓이는 것뿐이다: ops_metrics_5m(5분), dq_*_reconcile_daily, dq_collector_gaps_daily, dq_ingest_daily, backfill_runs, compaction_runs.
중복률은 날짜별로 쌓는 표가 없어 넣지 않았다. 색: 상태를 뜻하는 칸은 초록·주황·빨강, 흐름 넷은 고정색(주황·파랑·노랑·보라), 나머지 숫자는 칸마다 다른 색."""
import json
DS = {"type": "grafana-clickhouse-datasource", "uid": "mp2-clickhouse"}
DAYS = 40
DR, TR = "mp2.ops_airflow_dag_runs FINAL", "mp2.ops_airflow_task_runs FINAL"
UP, BN, GAPS, ING, BF, OPS, CMP = ("mp2.dq_upbit_reconcile_daily", "mp2.dq_binance_reconcile_daily", "mp2.dq_collector_gaps_daily", "mp2.dq_ingest_daily", "mp2.backfill_runs", "mp2.ops_metrics_5m", "mp2.compaction_runs")
SINCE = f"day_utc >= today() - {DAYS}"
LATEST = f"ts = (SELECT max(ts) FROM {OPS})"
GREEN, LIME, ORANGE, RED = "#37A34A", "#96D98D", "#FF9830", "#E02F44"
PCT = [{"color": RED, "value": None}, {"color": ORANGE, "value": 99}, {"color": LIME, "value": 99.9}, {"color": GREEN, "value": 99.99}]
NEUTRAL = "#D5D6DE"   # 정상일 때 조용한 숫자 색. 초록 칸은 "맞는 비율" 세 칸에만 쓴다
def fixed(c): return [{"color": c, "value": None}]
BLUE, PURPLE, TEAL, PINK, YELLOW, SKY = "#3D8BFF", "#B877D9", "#19C8B9", "#FF6EB4", "#F2CC0C", "#6ED0E0"
STREAMS = {"upbit/trades": ("Upbit 체결", "#FF780A"), "upbit/orderbook": ("Upbit 호가", "#3D8BFF"), "binance/trades": ("Binance 체결", "#F2CC0C"), "binance/depth": ("Binance 호가", "#B877D9")}
def tgt(sql, ts=False): return [{"datasource": DS, "rawSql": sql, "format": 0 if ts else 1, "queryType": "timeseries" if ts else "table", "editorType": "sql", "refId": "A"}]
def row(i, title, y): return {"id": i, "type": "row", "title": title, "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []}
def stat(i, title, sql, x, y, w, steps, unit=None, decimals=None, desc="", mode="value", spark=None, h=4):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}}
    if unit: d["unit"] = unit
    if decimals is not None: d["decimals"] = decimals
    p = {"id": i, "type": "stat", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": h, "w": w, "x": x, "y": y},
         "options": {"colorMode": mode, "graphMode": "area" if spark else "none", "justifyMode": "center", "textMode": "value", "reduceOptions": {"calcs": ["lastNotNull"]}},
         "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql, ts=bool(spark))}
    if spark: p["timeFrom"] = spark; p["hideTimeOverride"] = True   # 화면 기간과 무관하게 아래 선의 기간을 고정
    return p
def gauge(i, title, sql, x, y, w, steps, unit, lo, hi, desc="", decimals=None):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}, "unit": unit, "min": lo, "max": hi}
    if decimals is not None: d["decimals"] = decimals
    return {"id": i, "type": "gauge", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 6, "w": w, "x": x, "y": y},
            "options": {"showThresholdLabels": False, "showThresholdMarkers": True, "reduceOptions": {"calcs": ["lastNotNull"]}}, "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql)}
def col(name, disp, unit=None, dec=None, width=None, extra=()):
    p = [{"id": "displayName", "value": disp}] + ([{"id": "unit", "value": unit}] if unit else []) + ([{"id": "decimals", "value": dec}] if dec is not None else []) + ([{"id": "custom.width", "value": width}] if width else []) + list(extra)
    return {"matcher": {"id": "byName", "options": name}, "properties": p}
def paint(name, c, disp=None, extra=()):
    return {"matcher": {"id": "byName", "options": name}, "properties": [{"id": "color", "value": {"fixedColor": c, "mode": "fixed"}}] + ([{"id": "displayName", "value": disp}] if disp else []) + list(extra)}
TILE = {"upbit/trades": "#D9630A", "upbit/orderbook": "#2F6FD6", "binance/trades": "#B08D00", "binance/depth": "#8E5BB0"}   # 칸 바탕용: 흐름 색을 어둡게
def stream_overrides(): return [paint(k, c, n) for k, (n, c) in STREAMS.items()]
def series(i, title, sql, x, y, w, unit, desc="", dec=None, lo=None, hi=None, kind="line", by=None, overrides=(), time_from=None, h=8, steps=None, log=False):
    c = {"bars": {"drawStyle": "bars", "fillOpacity": 85, "lineWidth": 0, "stacking": {"mode": "normal"}},
         "area": {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 70, "gradientMode": "none", "stacking": {"mode": "normal"}, "showPoints": "never"},
         "line": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 12, "gradientMode": "opacity", "showPoints": "never"}}[kind]
    d = {"custom": c, "unit": unit}
    if dec is not None: d["decimals"] = dec
    if lo is not None: d["min"] = lo
    if hi is not None: d["max"] = hi
    if by: d["displayName"] = "${__field.labels." + by + "}"
    if log: c["scaleDistribution"] = {"type": "log", "log": 10}
    if steps: d["thresholds"] = {"mode": "absolute", "steps": steps}; c["thresholdsStyle"] = {"mode": "dashed"}
    p = {"id": i, "type": "timeseries", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": h, "w": w, "x": x, "y": y},
         "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi", "sort": "desc"}}, "fieldConfig": {"defaults": d, "overrides": list(overrides)}, "targets": tgt(sql, ts=True)}
    if time_from: p["timeFrom"] = time_from; p["hideTimeOverride"] = True
    return p
BG = {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}}
TXT = {"id": "custom.cellOptions", "value": {"type": "color-text"}}
PCT_T = {"id": "thresholds", "value": {"mode": "absolute", "steps": PCT}}
BAD_T = {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "transparent", "value": None}, {"color": ORANGE, "value": 1}]}}
# Airflow DAG: (이름, 화면에 보일 이름). 위에서부터 자주 도는 순서.
DAGS = [("health_check", "10분 점검"), ("ops_airflow_runs", "실행 기록 옮기기"), ("dbt_hourly", "매시 집계 (dbt)"), ("dbt_daily_finalize", "하루 마감 집계 (dbt)"), ("reconcile_binance", "Binance 대조 · 다시 받기"),
        ("backfill_upbit_gaps", "Upbit 공백 다시 받기"), ("reconcile_upbit", "Upbit 대조"), ("export_columnar", "Parquet 변환"), ("backup_daily", "바깥 백업"), ("backup_marts", "비용 표 백업"),
        ("recompress_raw", "원문 재압축"), ("market_listing", "종목 목록 갱신"), ("alert_canary", "알림 통로 점검")]
DAG_LABEL = "multiIf(" + ", ".join(f"dag_id = '{d}', '{n}'" for d, n in DAGS) + ", dag_id)"
W7 = "start_date >= now() - INTERVAL 7 DAY"
STATE_MAP = {"id": "mappings", "value": [{"type": "value", "options": {"success": {"text": "성공", "color": GREEN, "index": 0}, "failed": {"text": "실패", "color": RED, "index": 1},
                                                                   "running": {"text": "실행 중", "color": "#3D8BFF", "index": 2}, "queued": {"text": "대기", "color": ORANGE, "index": 3}}}]}
panels = [
 {"id": 1, "type": "text", "title": "", "gridPos": {"h": 2, "w": 24, "x": 0, "y": 0}, "options": {"mode": "markdown", "content":
  "**수집 품질 · 성능** · Upbit·Binance 의 체결과 호가 네 흐름을 받는 파이프라인이 **지금 들어오고 있는지, 작업이 제때 끝나는지, 빠진 게 없는지, 얼마나 끊기는지, 자원이 버티는지**를 위에서 아래로 보여 준다. "
  "① ⑤ 는 5분마다, ② 는 10분마다, ③ ④ 는 하루 한 번(전날 분) 갱신 · 시각은 UTC"}},

 row(100, "① 지금 들어오고 있나  ·  왼쪽 네 칸은 신선도(받은 데이터가 조회 가능해지기까지) · 처리량 · 지연", 2),
 *[stat(10 + k, n, f"SELECT freshness_ms AS v FROM {OPS} WHERE stream = '{s}' AND {LATEST}", 3 * k, 3, 3, [{"color": TILE[s], "value": None}, {"color": RED, "value": 5000}], "ms", 0,
        "신선도 = 5분마다 잰 시각에서, 표에 들어온 가장 최근 데이터의 수신 시각을 뺀 것. 거래소에서 온 데이터가 조회 가능해지기까지 걸리는 시간의 위쪽 한계다. 바탕은 흐름의 색(흰 글자가 읽히게 한 단계 어둡게), 5초를 넘으면 빨강.", mode="background_solid", h=5)
   for k, (s, (n, _)) in enumerate(STREAMS.items())],
 stat(15, "수집 속도", f"SELECT ts AS time, sum(rows_5m) / 300 AS v FROM {OPS} WHERE stream != 'host' AND ts >= now() - INTERVAL 24 HOUR GROUP BY ts ORDER BY ts", 12, 3, 4, fixed(BLUE), "suffix:건/초", 0,
      "최근 5분 동안 네 흐름으로 받은 메시지 수를 초당으로. 아래 선은 최근 24시간.", spark="24h", h=5),
 stat(16, "수신 지연 · Upbit 체결", f"SELECT ts AS time, lag_p50_ms AS v FROM {OPS} WHERE stream = 'upbit/trades' AND ts >= now() - INTERVAL 24 HOUR ORDER BY ts", 16, 3, 4, fixed(PURPLE), "ms", 0,
      "거래소가 찍은 체결 시각과 우리가 받은 시각의 차이, 최근 5분의 중앙값. 아래 선은 최근 24시간.", spark="24h", h=5),
 stat(17, "최근 1시간 재접속", f"SELECT sum(gaps_1h) AS v FROM {OPS} WHERE stream != 'host' AND {LATEST}", 20, 3, 4, [{"color": TEAL, "value": None}, {"color": ORANGE, "value": 8}, {"color": RED, "value": 20}], "suffix:회", 0,
      "네 수집기가 최근 1시간 동안 끊겼다 다시 붙은 횟수. 거래소가 주기적으로 끊는 것이 섞여 있어 0 이 아닌 것이 보통이다. 8회부터 주황, 20회부터 빨강.", h=5),
 series(18, "들어오는 양 (최근 24시간, 초당 건수)", f"SELECT ts AS time, stream AS s, rows_5m / 300 AS v FROM {OPS} WHERE stream != 'host' AND ts >= now() - INTERVAL 24 HOUR ORDER BY ts", 0, 8, 15, "suffix:건/초",
        "5분마다 잰 네 흐름의 수신량을 쌓아 그린 것.", 0, 0, kind="area", by="s", overrides=stream_overrides(), time_from="24h"),
 series(19, "수신 지연 (최근 24시간)", f"SELECT ts AS time, maxIf(lag_p50_ms, stream = 'upbit/trades') AS t50, maxIf(lag_p95_ms, stream = 'upbit/trades') AS t95, maxIf(lag_p95_ms, stream = 'upbit/orderbook') AS o95 "
        f"FROM {OPS} WHERE stream LIKE 'upbit/%' AND ts >= now() - INTERVAL 24 HOUR GROUP BY ts ORDER BY ts", 15, 8, 9, "ms",
        "거래소 시각과 수신 시각의 차이. 중앙값과 느린 쪽 5%. 세로축은 로그 눈금(순간적으로 몇 초까지 튀는 때가 있어서). Binance 는 거래소 시계와 우리 시계가 어긋나 값이 0 근처나 음수로 나와 뺐다.", 0, None,
        overrides=[paint("t50", "#FF780A", "Upbit 체결 · 중앙값"), paint("t95", PINK, "Upbit 체결 · 느린 5%"), paint("o95", "#3D8BFF", "Upbit 호가 · 느린 5%")], time_from="24h", log=True),

 row(105, "② 작업은 제때 끝나나  ·  Airflow DAG 13개의 실행 기록", 16),
 stat(60, "작업 성공률 · 7일", f"SELECT 100 * countIf(state = 'success') / countIf(state IN ('success', 'failed')) AS v FROM {DR} WHERE {W7}", 0, 17, 4,
      [{"color": RED, "value": None}, {"color": ORANGE, "value": 95}, {"color": GREEN, "value": 99}], "percent", 2, "최근 7일에 끝난 DAG 실행 중 성공한 비율. 예약 실행과 손으로 돌린 것을 모두 센다.", mode="background_solid"),
 stat(61, "실패한 실행 · 7일", f"SELECT countIf(state = 'failed') AS v FROM {DR} WHERE {W7}", 4, 17, 4, [{"color": NEUTRAL, "value": None}, {"color": RED, "value": 1}], "suffix:건", 0,
      "최근 7일에 실패로 끝난 DAG 실행 수. 1건부터 빨강."),
 stat(62, "재시도한 태스크 · 7일", f"SELECT countIf(tries > 1) AS v FROM {TR} WHERE {W7}", 8, 17, 4, [{"color": NEUTRAL, "value": None}, {"color": ORANGE, "value": 1}], "suffix:건", 0,
      "한 번에 끝나지 않고 다시 시도한 태스크 수. 재시도로 성공하면 실행은 성공으로 남으므로 따로 센다. 1건부터 주황."),
 stat(63, "실행 수 · 7일", f"SELECT count() AS v FROM {DR} WHERE {W7}", 12, 17, 4, fixed(BLUE), "suffix:회", 0, "최근 7일의 DAG 실행 수(10분 점검이 하루 144회로 대부분)."),
 stat(64, "매시 집계 소요", f"SELECT start_date AS time, duration_sec AS v FROM {DR} WHERE dag_id = 'dbt_hourly' AND state = 'success' AND start_date >= now() - INTERVAL 7 DAY ORDER BY start_date", 16, 17, 4, fixed(PURPLE), "s", 0,
      "매시 05분에 도는 dbt 집계(분 단위 표와 비용 표)의 가장 최근 소요 시간. 아래 선은 최근 7일.", spark="7d"),
 stat(65, "기록 옮긴 지", f"SELECT dateDiff('second', max(synced_at), now()) AS v FROM {DR}", 20, 17, 4, [{"color": SKY, "value": None}, {"color": ORANGE, "value": 1500}, {"color": RED, "value": 3600}], "s", 0,
      "Airflow 의 실행 기록을 이 화면이 읽는 ClickHouse 로 마지막으로 옮긴 뒤 지난 시간. 10분마다 옮긴다. 25분부터 주황, 1시간부터 빨강."),
 {"id": 66, "type": "status-history", "title": "최근 48시간 작업 실행 (한 칸 = 1시간)", "datasource": DS, "gridPos": {"h": 10, "w": 24, "x": 0, "y": 21}, "timeFrom": "48h", "hideTimeOverride": True,
  "description": "초록: 그 시간에 시작한 실행이 모두 성공 · 빨강: 실패가 하나라도 있음 · 파랑: 아직 실행 중 · 빈 칸: 그 시간에 시작한 실행 없음(하루 한 번 도는 작업).",
  "options": {"showValue": "never", "rowHeight": 0.82, "colWidth": 0.9, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}, "tooltip": {"mode": "single"}},
  "fieldConfig": {"defaults": {"custom": {"fillOpacity": 90, "lineWidth": 1}, "color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": [{"color": RED, "value": None}]},
                               "mappings": [{"type": "value", "options": {"2": {"text": "성공", "color": GREEN, "index": 0}, "0": {"text": "실패", "color": RED, "index": 1}, "1": {"text": "실행 중", "color": "#3D8BFF", "index": 2}}}]},
                  "overrides": [col(f"d{k}", n) for k, (_, n) in enumerate(DAGS)]},
  "targets": tgt("SELECT toStartOfHour(start_date) AS time, " + ", ".join(
                 f"if(countIf(dag_id = '{d}') = 0, NULL, minIf(multiIf(state = 'success', 2, state = 'failed', 0, 1), dag_id = '{d}')) AS d{k}" for k, (d, _) in enumerate(DAGS))
                 + f" FROM {DR} WHERE start_date >= now() - INTERVAL 48 HOUR GROUP BY time ORDER BY time", ts=True)},
 {"id": 67, "type": "table", "title": "작업별 상태 (최근 7일)", "datasource": DS, "gridPos": {"h": 15, "w": 15, "x": 0, "y": 31}, "options": {"showHeader": True, "cellHeight": "sm"},
  "fieldConfig": {"defaults": {"custom": {"align": "right"}}, "overrides": [col("job", "작업", width=165, extra=[{"id": "custom.align", "value": "left"}]), col("dag", "DAG", width=145, extra=[{"id": "custom.align", "value": "left"}]),
      col("last_start", "마지막 실행 (UTC)", width=142), col("last_state", "결과", width=64, extra=[TXT, STATE_MAP, {"id": "custom.align", "value": "center"}]), col("last_sec", "소요", "s", 0, width=72),
      col("runs", "실행", "locale", 0, width=62), col("ok_pct", "성공률", "percent", 1, width=76, extra=[TXT, {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": RED, "value": None}, {"color": ORANGE, "value": 95}, {"color": GREEN, "value": 99}]}}]),
      col("avg_sec", "평균 소요", "s", 0, width=92), col("max_sec", "최대 소요", "s", 0, width=92)]},
  "targets": tgt(f"SELECT {DAG_LABEL} AS job, dag_id AS dag, formatDateTime(max(start_date), '%m-%d %H:%i') AS last_start, argMax(state, start_date) AS last_state, argMax(duration_sec, start_date) AS last_sec, count() AS runs, "
                 f"100 * countIf(state = 'success') / greatest(countIf(state IN ('success', 'failed')), 1) AS ok_pct, avgIf(duration_sec, state = 'success') AS avg_sec, maxIf(duration_sec, state = 'success') AS max_sec "
                 f"FROM {DR} WHERE {W7} GROUP BY dag_id ORDER BY runs DESC")},
 series(68, "집계 작업 소요 시간 (최근 7일)", f"SELECT start_date AS time, {DAG_LABEL} AS s, duration_sec AS v FROM {DR} WHERE dag_id IN ('dbt_hourly', 'dbt_daily_finalize') AND state = 'success' AND start_date >= now() - INTERVAL 7 DAY ORDER BY start_date",
        15, 31, 9, "s", "dbt 집계 두 개가 한 번 도는 데 걸린 시간. 매시 집계는 하루가 찰수록 그날 분량이 늘어 조금씩 길어진다.", 0, 0, by="s",
        overrides=[paint("매시 집계 (dbt)", PURPLE), paint("하루 마감 집계 (dbt)", "#FF780A", extra=[{"id": "custom.drawStyle", "value": "points"}, {"id": "custom.pointSize", "value": 9}])], time_from="7d", h=15),

 row(101, "③ 빠진 게 없나  ·  거래소 공식 값과 대조", 16),
 stat(20, "Upbit 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {UP}", 0, 17, 4, PCT, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 거래량 대비 우리 체결 거래량, 전 종목 가중 평균.", mode="background_solid"),
 stat(21, "Binance 체결 일치율", f"SELECT argMax(weighted_pct, day_utc) AS v FROM {BN}", 4, 17, 4, PCT, "percent", 3, "가장 최근 집계일 하루. 거래소 1시간 봉 체결 건수 대비 우리 체결 건수, 전 종목 가중 평균.", mode="background_solid"),
 stat(22, "99% 미만 칸 없이 연속", f"SELECT dateDiff('day', max(d), (SELECT max(day_utc) FROM {UP})) AS v FROM (SELECT day_utc AS d FROM {UP} WHERE cells_below_99 > 0 UNION ALL SELECT day_utc AS d FROM {BN} WHERE cells_below_99 > 0)",
      8, 17, 4, [{"color": ORANGE, "value": None}, {"color": BLUE, "value": 7}], "suffix:일", 0, "다시 받은 뒤에도 일치율이 99% 에 못 미친 (종목, 시간) 칸이 두 거래소 어디에도 없었던 날이 며칠째인가."),
 stat(23, "다시 받아 메운 체결", f"SELECT sum(rows_new) / 1e4 AS v FROM {BF} WHERE status = 'ok'", 12, 17, 4, fixed(TEAL), "suffix:만 건", 1, "끊긴 구간·부족한 칸을 거래소 API 로 다시 받아 새로 넣은 체결 건수(2026-11-24 부터). 이미 있던 건은 세지 않는다."),
 stat(24, "되살릴 수 없는 칸", f"SELECT (SELECT sum(cells_unrecoverable) FROM {UP}) + (SELECT sum(cells_unrecoverable) FROM {BN}) AS v", 16, 17, 4, fixed(PINK), "suffix:칸", 0,
      "거래소가 더는 과거 체결을 주지 않아(상장 폐지, 조회 기한 초과) 메울 수 없다고 판정한 (종목, 시간) 칸. 2026-11-24 부터 누적. 하루에 비교하는 칸은 두 거래소 합쳐 약 2만."),
 stat(25, "누적 수집", f"SELECT sum(rows) / 1e8 AS v FROM {ING}", 20, 17, 4, fixed(SKY), "suffix:억 건", 1, "2026-11-24 부터 네 흐름으로 받은 메시지 수."),
 {"id": 26, "type": "status-history", "title": f"날짜별 체결 일치율 (최근 {DAYS}일, 한 칸 = 하루)", "datasource": DS, "gridPos": {"h": 4, "w": 24, "x": 0, "y": 21},
  "description": "초록 99.99% 이상 · 연두 99.9% 이상 · 주황 99% 이상 · 빨강 99% 미만. 칸에 마우스를 올리면 값이 보인다.",
  "options": {"showValue": "never", "rowHeight": 0.85, "colWidth": 0.92, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": False}, "tooltip": {"mode": "single"}},
  "fieldConfig": {"defaults": {"unit": "percent", "decimals": 3, "color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": PCT}, "custom": {"fillOpacity": 90, "lineWidth": 1}},
                  "overrides": [col("upbit", "Upbit"), col("binance", "Binance")]},
  "targets": tgt(f"SELECT time, upbit, binance FROM (SELECT toDateTime(day_utc) AS time, weighted_pct AS upbit FROM {UP} WHERE {SINCE}) u "
                 f"FULL JOIN (SELECT toDateTime(day_utc) AS time, weighted_pct AS binance FROM {BN} WHERE {SINCE}) b USING (time) ORDER BY time", ts=True)},

 row(102, "④ 얼마나 끊기나  ·  가동률과 끊긴 시간", 25),
 {"id": 30, "type": "bargauge", "title": "가동률 (최근 7일)", "datasource": DS, "gridPos": {"h": 8, "w": 8, "x": 0, "y": 26},
  "description": "1 − (수집기가 스스로 적은 끊긴 시간 ÷ 7일). 체결은 끊긴 구간을 다시 받아 메우므로 이 숫자보다 온전하고, 호가는 이 숫자 그대로다. 막대는 99.8% 에서 시작하고, 색은 흐름의 색이다. 장비를 옮긴 12-22~23(약 14.6시간)은 7일 밖이라 여기엔 없다 - 오른쪽 막대에서 보인다.",
  "options": {"displayMode": "basic", "orientation": "horizontal", "showUnfilled": True, "valueMode": "color", "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""}},
  "fieldConfig": {"defaults": {"unit": "percent", "decimals": 3, "min": 99.8, "max": 100, "color": {"mode": "thresholds"},
                               "thresholds": {"mode": "absolute", "steps": [{"color": RED, "value": None}, {"color": ORANGE, "value": 99.9}, {"color": GREEN, "value": 99.95}]}},
                  "overrides": [col(f, n, extra=[{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]) for f, (n, c) in zip(("ut", "uo", "bt", "bd"), STREAMS.values())]},
  "targets": tgt("SELECT 100 * (1 - sumIf(gap_sec_total, source = 'upbit' AND stream = 'trades') / 604800) AS ut, 100 * (1 - sumIf(gap_sec_total, source = 'upbit' AND stream = 'orderbook') / 604800) AS uo, "
                 "100 * (1 - sumIf(gap_sec_total, source = 'binance' AND stream = 'trades') / 604800) AS bt, 100 * (1 - sumIf(gap_sec_total, source = 'binance' AND stream = 'depth') / 604800) AS bd "
                 f"FROM {GAPS} WHERE day_utc >= today() - 7 AND day_utc < today()")},
 series(31, "날짜별 끊긴 시간", f"SELECT toDateTime(day_utc) AS time, concat(source, '/', stream) AS s, sum(gap_sec_total) AS v FROM {GAPS} WHERE {SINCE} GROUP BY time, s ORDER BY time", 8, 26, 16, "s",
        "수집기가 스스로 적은 끊김(재접속, 배포, 무응답)의 하루 합을 쌓은 것. 세로축은 10분에서 자른다 - 12-22~23 은 장비를 옮기느라 약 14.6시간 꺼져 있어 막대가 위로 잘린다.",
        0, 0, 600, kind="bars", by="s", overrides=stream_overrides()),

 row(103, "⑤ 자원은 버티나  ·  메모리 · 디스크 · 변환", 34),
 gauge(40, "ClickHouse 메모리", f"SELECT ch_mem_mb AS v FROM {OPS} WHERE stream = 'host' AND {LATEST}", 0, 35, 6, [{"color": GREEN, "value": None}, {"color": ORANGE, "value": 2000}, {"color": RED, "value": 2458}], "decmbytes", 0, 3072,
       "ClickHouse 컨테이너가 쓰는 메모리. 눈금 끝은 컨테이너 한도 3GiB, 빨강은 서버가 쿼리를 거부하기 시작하는 2.4GiB.", 2),
 gauge(41, "디스크 여유", f"SELECT disk_free_gb AS v FROM {OPS} WHERE stream = 'host' AND {LATEST}", 6, 35, 6, [{"color": RED, "value": None}, {"color": ORANGE, "value": 50}, {"color": GREEN, "value": 100}], "decgbytes", 0, 466,
       "미니PC 디스크(466GB)의 남은 공간. 2026-12-31 에 99% 까지 찼다가 원문 재압축으로 내려왔다.", 0),
 stat(42, "수집기 메모리 합", f"SELECT ts AS time, sum(container_mem_mb) AS v FROM {OPS} WHERE stream != 'host' AND ts >= now() - INTERVAL 24 HOUR GROUP BY ts ORDER BY ts", 12, 35, 4, fixed(TEAL), "decmbytes", 0,
      "수집기 컨테이너 네 개가 쓰는 메모리의 합. 아래 선은 최근 24시간.", spark="24h", h=6),
 stat(43, "저장된 원문", f"SELECT raw_dir_gb AS v FROM {OPS} WHERE stream = 'host' AND {LATEST}", 16, 35, 4, fixed(YELLOW), "decgbytes", 1, "거래소에서 받은 그대로 압축해 둔 파일(유일한 원본)의 크기.", h=6),
 stat(44, "어제분 Parquet 변환", f"SELECT sum(seconds) AS v FROM {CMP} WHERE day = (SELECT max(day) FROM {CMP})", 20, 35, 4, fixed(PURPLE), "s", 0,
      "하루치 원문을 열 형식(Parquet)으로 바꾸고 행 수를 원본 표와 맞춰 보는 데 걸린 시간, 네 흐름 합.", h=6),
 series(45, "ClickHouse 메모리 (최근 7일)", f"SELECT ts AS time, ch_mem_mb AS v FROM {OPS} WHERE stream = 'host' AND ts >= now() - INTERVAL 7 DAY ORDER BY ts", 0, 41, 12, "decmbytes",
        "점선: 주황 2.0GB, 빨강 2.4GiB(서버 한도). 매시 05분의 집계 작업 때 오른다.", 1, 0, 3072, overrides=[paint("v", SKY, "ClickHouse")], time_from="7d", h=7,
        steps=[{"color": "transparent", "value": None}, {"color": ORANGE, "value": 2000}, {"color": RED, "value": 2458}]),
 series(46, "하루 수집량", f"SELECT toDateTime(day_utc) AS time, stream AS s, rows AS v FROM {ING} WHERE {SINCE} ORDER BY time", 12, 41, 12, "short",
        "날짜별로 받은 메시지 수를 흐름별로 쌓은 것.", 1, 0, kind="bars", by="s", overrides=stream_overrides(), h=7),

 row(104, "⑥ 날짜별 기록", 48),
 {"id": 50, "type": "table", "title": f"날짜별 요약 (최근 {DAYS}일)", "datasource": DS, "gridPos": {"h": 11, "w": 24, "x": 0, "y": 49}, "options": {"showHeader": True, "cellHeight": "sm"},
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
AIRFLOW_IDS = {105} | set(range(60, 69))
for p in panels:   # Airflow 구역(y 16~45)을 끼워 넣었으므로 그 아래 구역을 30칸 내린다
    if p["gridPos"]["y"] >= 16 and p["id"] not in AIRFLOW_IDS: p["gridPos"]["y"] += 30
panels.sort(key=lambda p: (p["gridPos"]["y"], p["gridPos"]["x"]))
dash = {"annotations": {"list": []}, "editable": True, "id": None, "uid": "mp2-data-quality", "title": "수집 품질 · 성능", "tags": ["mp2", "data-quality"], "schemaVersion": 39, "version": 1,
        "timezone": "utc", "time": {"from": f"now-{DAYS}d", "to": "now"}, "refresh": "1m", "templating": {"list": []}, "panels": panels}
open("grafana/provisioning/dashboards/json/data-quality.json", "w").write(json.dumps(dash, ensure_ascii=False, indent=2) + "\n")
print(len(panels), "panels")
