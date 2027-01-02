"""작업 운영 화면(grafana/provisioning/dashboards/json/airflow-ops.json)을 만든다. 저장소 루트에서 실행.
Airflow DAG 13개가 제때 끝나는지(최근 7일), 지금까지 무엇이 실패했는지(2026-11-24 부터), 얼마나 걸리는지.
읽는 표: pipeline_incidents(10분 점검이 남긴 알림) · ops_airflow_dag_runs · ops_airflow_task_runs (DAG ops_airflow_runs 가 10분마다 Airflow 의 기록을 옮긴다, docs/12 §26).
Airflow 자체 화면은 실행 버튼과 접속 정보가 있어 열지 않고, 이 화면이 공개용 창구다."""
import json
DS = {"type": "grafana-clickhouse-datasource", "uid": "mp2-clickhouse"}
DR, TR = "mp2.ops_airflow_dag_runs FINAL", "mp2.ops_airflow_task_runs FINAL"
INC = "mp2.pipeline_incidents FINAL"
GREEN, ORANGE, RED, NEUTRAL = "#37A34A", "#FF9830", "#E02F44", "#D5D6DE"
BLUE, PURPLE, TEAL, PINK, YELLOW, SKY = "#3D8BFF", "#B877D9", "#19C8B9", "#FF6EB4", "#F2CC0C", "#6ED0E0"
# (DAG, 화면에 보일 이름, 색). 위에서부터 자주 도는 순서.
DAGS = [("health_check", "10분 점검", "#8AB8FF"), ("ops_airflow_runs", "실행 기록 옮기기", "#A0A4B8"), ("dbt_hourly", "매시 집계 (dbt)", PURPLE), ("dbt_daily_finalize", "하루 마감 집계 (dbt)", "#FF780A"),
        ("reconcile_binance", "Binance 대조 · 다시 받기", YELLOW), ("backfill_upbit_gaps", "Upbit 공백 다시 받기", TEAL), ("reconcile_upbit", "Upbit 대조", BLUE), ("export_columnar", "Parquet 변환", PINK),
        ("backup_daily", "바깥 백업", SKY), ("backup_marts", "비용 표 백업", "#73BF69"), ("recompress_raw", "원문 재압축", "#C4A2FF"), ("market_listing", "종목 목록 갱신", "#F2A65A"), ("alert_canary", "알림 통로 점검", "#E0B400")]
LABEL = "multiIf(" + ", ".join(f"dag_id = '{d}', '{n}'" for d, n, _ in DAGS) + ", dag_id)"
W7 = "start_date >= now() - INTERVAL 7 DAY"
def fixed(c): return [{"color": c, "value": None}]
def tgt(sql, ts=False): return [{"datasource": DS, "rawSql": sql, "format": 0 if ts else 1, "queryType": "timeseries" if ts else "table", "editorType": "sql", "refId": "A"}]
def row(i, title, y): return {"id": i, "type": "row", "title": title, "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []}
def stat(i, title, sql, x, y, steps, unit=None, decimals=None, desc="", mode="value", spark=None):
    d = {"color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": steps}}
    if unit: d["unit"] = unit
    if decimals is not None: d["decimals"] = decimals
    p = {"id": i, "type": "stat", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": 4, "w": 4, "x": x, "y": y},
         "options": {"colorMode": mode, "graphMode": "area" if spark else "none", "justifyMode": "center", "textMode": "value", "reduceOptions": {"calcs": ["lastNotNull"]}},
         "fieldConfig": {"defaults": d, "overrides": []}, "targets": tgt(sql, ts=bool(spark))}
    if spark: p["timeFrom"] = spark; p["hideTimeOverride"] = True
    return p
def col(name, disp, unit=None, dec=None, width=None, extra=()):
    p = [{"id": "displayName", "value": disp}] + ([{"id": "unit", "value": unit}] if unit else []) + ([{"id": "decimals", "value": dec}] if dec is not None else []) + ([{"id": "custom.width", "value": width}] if width else []) + list(extra)
    return {"matcher": {"id": "byName", "options": name}, "properties": p}
def paint(name, c, extra=()): return {"matcher": {"id": "byName", "options": name}, "properties": [{"id": "color", "value": {"fixedColor": c, "mode": "fixed"}}] + list(extra)}
def series(i, title, sql, x, y, w, h, unit, desc, custom, time_from=None, extra=()):
    p = {"id": i, "type": "timeseries", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": h, "w": w, "x": x, "y": y},
         "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi", "sort": "desc"}},
         "fieldConfig": {"defaults": {"custom": custom, "unit": unit, "decimals": 0, "min": 0, "displayName": "${__field.labels.s}"}, "overrides": [paint(n, c) for _, n, c in DAGS] + list(extra)}, "targets": tgt(sql, ts=True)}
    if time_from: p["timeFrom"] = time_from; p["hideTimeOverride"] = True
    return p
def strip(i, title, desc, sql, y, h, mappings, time_from=None):
    p = {"id": i, "type": "status-history", "title": title, "description": desc, "datasource": DS, "gridPos": {"h": h, "w": 24, "x": 0, "y": y},
         "options": {"showValue": "never", "rowHeight": 0.82, "colWidth": 0.9, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}, "tooltip": {"mode": "single"}},
         "fieldConfig": {"defaults": {"custom": {"fillOpacity": 85, "lineWidth": 1}, "color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": [{"color": RED, "value": None}]},
                                      "mappings": [{"type": "value", "options": mappings}]}, "overrides": [col(f"d{k}", n) for k, (_, n, _) in enumerate(DAGS)]}, "targets": tgt(sql, ts=True)}
    if time_from: p["timeFrom"] = time_from; p["hideTimeOverride"] = True
    return p
TXT = {"id": "custom.cellOptions", "value": {"type": "color-text"}}
LEFT = {"id": "custom.align", "value": "left"}
STATE_MAP = {"id": "mappings", "value": [{"type": "value", "options": {"success": {"text": "성공", "color": GREEN, "index": 0}, "failed": {"text": "실패", "color": RED, "index": 1},
                                                                   "running": {"text": "실행 중", "color": BLUE, "index": 2}, "queued": {"text": "대기", "color": ORANGE, "index": 3}}}]}
OK_T = {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": RED, "value": None}, {"color": ORANGE, "value": 95}, {"color": GREEN, "value": 99}]}}
CAUSES = """| 작업 | 건 | 원인 → 조치 |
|---|---:|---|
| 매시 집계 | 58 | 매시마다 전 모델·전 테스트 → 메모리 한도 초과 → **대상을 골라 돌리게** |
| 매시 집계 | 6 | 호가 1분 집계 메모리 초과 → 빈 구간 없음 확인, 재발 없음 |
| Binance 대조 | 8 | 테스트가 **실제 유실**(15 ~ 31칸)을 잡음 → **다시 받는 단계 추가** |
| Upbit 대조 | 6 | 같은 이유(84칸 등) → **공백 다시 받기 DAG 추가** |
| 10분 점검 | 7 | 알림 함수 키 이름 오류 → 당일 수정 |
| Parquet 변환 | 6 | 자정 경계 행을 검증이 거부 → 날짜 경계 처리 수정 |
| 하루 마감 집계 | 4 | 7일치 통째 재계산 → 메모리 초과 → **하루치만** |
| 바깥 백업 | 3 | 저장소 여유 부족을 사전 점검이 잡음 → 재압축 |
| 두 대조 | 2 | 장비를 옮긴 날(14.6시간 정지) 분량 |

**메모리 한도 약 70 · 검증이 실제 문제를 잡은 것 약 25 · 코드 실수 9.** 태스크 로그로 확인(2027-01-02), 손으로 쓴 표."""
dag_cols = lambda expr: ", ".join(f"if(countIf(dag_id = '{d}') = 0, NULL, {expr.format(d=d)}) AS d{k}" for k, (d, _, _) in enumerate(DAGS))
panels = [
 {"id": 1, "type": "text", "title": "", "gridPos": {"h": 2, "w": 24, "x": 0, "y": 0}, "options": {"mode": "markdown", "content":
  "**작업 운영** · 수집 뒤의 일(집계 · 거래소 값과 대조 · 빠진 구간 다시 받기 · Parquet 변환 · 바깥 백업)을 맡은 Airflow DAG 13개가 **제때 끝나는지, 지금까지 무엇이 왜 실패했는지, 얼마나 걸리는지**. Airflow 의 실행 기록을 10분마다 옮겨 와 그린다 · 시각은 UTC"}},
 row(100, "① 지금 잘 돌고 있나  ·  최근 7일의 상태와 소요 시간", 2),
 stat(10, "작업 성공률 · 7일", f"SELECT 100 * countIf(state = 'success') / countIf(state IN ('success', 'failed')) AS v FROM {DR} WHERE {W7}", 0, 3, [{"color": RED, "value": None}, {"color": ORANGE, "value": 95}, {"color": GREEN, "value": 99}], "percent", 2,
      "최근 7일에 끝난 DAG 실행 중 성공한 비율. 예약 실행과 손으로 돌린 것을 모두 센다.", mode="background_solid"),
 stat(11, "실패한 실행 · 7일", f"SELECT countIf(state = 'failed') AS v FROM {DR} WHERE {W7}", 4, 3, [{"color": NEUTRAL, "value": None}, {"color": RED, "value": 1}], "suffix:건", 0, "최근 7일에 실패로 끝난 DAG 실행 수. 1건부터 빨강."),
 stat(12, "재시도한 태스크 · 7일", f"SELECT countIf(tries > 1) AS v FROM {TR} WHERE {W7}", 8, 3, [{"color": NEUTRAL, "value": None}, {"color": ORANGE, "value": 1}], "suffix:건", 0,
      "한 번에 끝나지 않고 다시 시도한 태스크 수. 재시도로 성공하면 실행은 성공으로 남으므로 따로 센다."),
 stat(13, "실행 수 · 7일", f"SELECT count() AS v FROM {DR} WHERE {W7}", 12, 3, fixed(BLUE), "suffix:회", 0, "최근 7일의 DAG 실행 수(10분 점검과 실행 기록 옮기기가 하루 144회씩)."),
 stat(14, "마지막 실패 뒤", f"SELECT dateDiff('day', maxIf(start_date, state = 'failed'), now()) AS v FROM {DR}", 16, 3, [{"color": ORANGE, "value": None}, {"color": TEAL, "value": 3}], "suffix:일", 0, "실패로 끝난 실행이 마지막으로 있은 뒤 지난 날 수."),
 stat(15, "기록 옮긴 지", f"SELECT dateDiff('second', max(synced_at), now()) AS v FROM {DR}", 20, 3, [{"color": SKY, "value": None}, {"color": ORANGE, "value": 1500}, {"color": RED, "value": 3600}], "s", 0,
      "Airflow 의 실행 기록을 이 화면이 읽는 ClickHouse 로 마지막으로 옮긴 뒤 지난 시간. 10분마다 옮긴다. 25분부터 주황, 1시간부터 빨강."),
 {"id": 21, "type": "table", "title": "작업별 상태 (최근 7일, 시각은 UTC)", "datasource": DS, "gridPos": {"h": 15, "w": 13, "x": 0, "y": 7}, "options": {"showHeader": True, "cellHeight": "sm"},
  "fieldConfig": {"defaults": {"custom": {"align": "right"}}, "overrides": [col("job", "작업", extra=[LEFT]), col("dag", "DAG", extra=[LEFT]),
      col("last_start", "마지막 실행", width=104), col("last_state", "결과", width=54, extra=[TXT, STATE_MAP, {"id": "custom.align", "value": "center"}]), col("last_sec", "소요", "s", 0, width=66),
      col("runs", "실행", "locale", 0, width=56), col("ok_pct", "성공률", "percent", 1, width=70, extra=[TXT, OK_T]), col("avg_sec", "평균", "s", 0, width=80), col("max_sec", "최대", "s", 0, width=80)]},
  "targets": tgt(f"SELECT {LABEL} AS job, dag_id AS dag, formatDateTime(max(start_date), '%m-%d %H:%i') AS last_start, argMax(state, start_date) AS last_state, argMax(duration_sec, start_date) AS last_sec, count() AS runs, "
                 f"100 * countIf(state = 'success') / greatest(countIf(state IN ('success', 'failed')), 1) AS ok_pct, avgIf(duration_sec, state = 'success') AS avg_sec, maxIf(duration_sec, state = 'success') AS max_sec "
                 f"FROM {DR} WHERE {W7} GROUP BY dag_id ORDER BY runs DESC")},
 series(22, "집계 작업 소요 시간 (최근 7일)", f"SELECT start_date AS time, {LABEL} AS s, duration_sec AS v FROM {DR} WHERE dag_id IN ('dbt_hourly', 'dbt_daily_finalize') AND state = 'success' AND start_date >= now() - INTERVAL 7 DAY ORDER BY start_date",
        13, 7, 11, 7, "s", "dbt 집계 두 개가 한 번 도는 데 걸린 시간. 매시 집계는 자정 직후(전날 분량 마감)에 길어진다.", {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 12, "gradientMode": "opacity", "showPoints": "never"}, time_from="7d",
        extra=[{"matcher": {"id": "byName", "options": "하루 마감 집계 (dbt)"}, "properties": [{"id": "custom.drawStyle", "value": "points"}, {"id": "custom.pointSize", "value": 9}]}]),
 row(101, "② 가동부터 무엇이 언제 왜 실패했나  ·  2026-11-24 ~", 22),
 stat(30, "전체 실행", f"SELECT count() AS v FROM {DR}", 0, 23, fixed(BLUE), "suffix:회", 0, "2026-11-24 부터의 DAG 실행 수."),
 stat(31, "실패한 실행", f"SELECT countIf(state = 'failed') AS v FROM {DR}", 4, 23, fixed(PINK), "suffix:건", 0, "재시도까지 다 실패해 실패로 끝난 실행. 오른쪽 아래 표에 원인과 조치."),
 stat(32, "전체 성공률", f"SELECT 100 * countIf(state = 'success') / countIf(state IN ('success', 'failed')) AS v FROM {DR}", 8, 23, fixed(YELLOW), "percent", 2, "2026-11-24 부터 끝난 실행 중 성공한 비율."),
 stat(33, "실패가 있던 날", f"SELECT uniqExactIf(toDate(start_date), state = 'failed') AS v FROM {DR}", 12, 23, fixed("#FF780A"), "suffix:일", 0, "실패로 끝난 실행이 하나라도 있던 날 수."),
 stat(34, "가동 첫 9일의 실패", f"SELECT 100 * countIf(state = 'failed' AND start_date < '2026-12-03 00:00:00') / countIf(state = 'failed') AS v FROM {DR}", 16, 23, fixed(PURPLE), "percent", 0, "전체 실패 중 가동 첫 9일(11-24 ~ 12-02)에 난 비율."),
 stat(35, "재시도로 끝낸 태스크", f"SELECT countIf(tries > 1 AND state = 'success') AS v FROM {TR}", 20, 23, fixed(TEAL), "suffix:건", 0, "첫 시도는 실패했지만 재시도로 성공한 태스크(2026-11-24 부터)."),
 series(36, "날짜별 실패한 실행", f"SELECT toStartOfDay(start_date) AS time, {LABEL} AS s, count() AS v FROM {DR} WHERE state = 'failed' GROUP BY time, s ORDER BY time", 6, 36, 7, 12, "short",
        "실패로 끝난 실행 수를 작업별로 쌓았다. 11-25 ~ 27 의 높은 막대는 매시 집계가 매시간 실패한 것.", {"drawStyle": "bars", "fillOpacity": 90, "lineWidth": 0, "stacking": {"mode": "normal"}}),
 {"id": 37, "type": "text", "title": "왜 실패했고 무엇을 고쳤나 (100건)", "gridPos": {"h": 12, "w": 11, "x": 13, "y": 36}, "options": {"mode": "markdown", "content": CAUSES}},
 {"id": 39, "type": "bargauge", "title": "작업별 실패 (가동부터)", "datasource": DS, "gridPos": {"h": 12, "w": 6, "x": 0, "y": 36}, "description": "실패로 끝난 실행 100건이 어느 작업에서 났나. 0 은 한 번도 실패로 끝난 적이 없는 작업.",
  "options": {"displayMode": "basic", "orientation": "horizontal", "showUnfilled": True, "valueMode": "color", "namePlacement": "left", "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""}},
  "fieldConfig": {"defaults": {"unit": "short", "decimals": 0, "min": 0}, "overrides": [col(f"d{k}", n, extra=[{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]) for k, (_, n, c) in enumerate(DAGS)]},
  "targets": tgt("SELECT " + ", ".join(f"countIf(dag_id = '{d}') AS d{k}" for k, (d, _, _) in enumerate(DAGS)) + f" FROM {DR} WHERE state = 'failed'")},
 strip(38, "날짜별 작업 상태 (한 칸 = 하루)", "초록: 그날 시작한 실행이 모두 성공 · 주황: 실패 1 ~ 2건 · 빨강: 3건 이상 · 빈 칸: 그날 실행 없음(아직 없던 작업, 장비를 옮긴 날).",
       "SELECT toStartOfDay(start_date) AS time, " + dag_cols("least(countIf(state = 'failed' AND dag_id = '{d}'), 3)") + f" FROM {DR} GROUP BY time ORDER BY time", 27, 9,
       {"0": {"text": "모두 성공", "color": GREEN, "index": 0}, "1": {"text": "실패 1 ~ 2", "color": ORANGE, "index": 1}, "2": {"text": "실패 1 ~ 2", "color": ORANGE, "index": 2}, "3": {"text": "실패 3 이상", "color": RED, "index": 3}}),
 series(40, "하루 한 번 도는 작업의 소요 시간", f"SELECT start_date AS time, {LABEL} AS s, duration_sec AS v FROM {DR} WHERE dag_id IN ('export_columnar', 'reconcile_binance', 'reconcile_upbit', 'backfill_upbit_gaps', 'backup_daily', 'recompress_raw') AND state = 'success' AND run_type = 'scheduled' ORDER BY start_date",
        13, 14, 11, 8, "s", "예약 실행 중 성공한 것의 소요 시간. Parquet 변환이 가장 길고 그날 수집량을 따라간다.", {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0, "showPoints": "always", "pointSize": 5, "spanNulls": True}),

 row(102, "③ 무엇이 알림을 울렸나  ·  10분 점검이 남긴 기록 (같은 대상은 한 시간에 한 줄, 작업 알림은 실행 하나에 한 줄)", 48),
 stat(50, "위험 알림 · 7일", f"SELECT countIf(severity = 'critical') AS v FROM {INC} WHERE detected_at >= now() - INTERVAL 7 DAY", 0, 49, [{"color": NEUTRAL, "value": None}, {"color": RED, "value": 1}], "suffix:건", 0,
      "최근 7일의 위험(critical) 등급 알림. 이 등급만 Slack 으로 나간다."),
 stat(51, "주의 알림 · 7일", f"SELECT countIf(severity = 'warning') AS v FROM {INC} WHERE detected_at >= now() - INTERVAL 7 DAY", 4, 49, [{"color": NEUTRAL, "value": None}, {"color": ORANGE, "value": 1}], "suffix:건", 0,
      "최근 7일의 주의(warning) 등급 알림. 기록만 남긴다."),
 stat(52, "마지막 위험 알림 뒤", f"SELECT dateDiff('hour', maxIf(detected_at, severity = 'critical'), now()) / 24 AS v FROM {INC}", 8, 49, [{"color": RED, "value": None}, {"color": ORANGE, "value": 1}, {"color": TEAL, "value": 3}], "suffix:일", 1,
      "위험 등급 알림이 마지막으로 난 뒤 지난 날 수."),
 stat(53, "작업 소요·지연 알림", f"SELECT countIf(component LIKE 'airflow/%') AS v FROM {INC}", 12, 49, fixed(PURPLE), "suffix:건", 0,
      "작업이 평소보다 오래 돌거나 제때 시작하지 않아 난 알림(2027-01-02 부터 검사). 한도 = 그 작업의 지난 30일 최대 소요 × 1.5, 최소 10분."),
 stat(54, "알림이 있던 날", f"SELECT uniqExact(toDate(detected_at)) AS v FROM {INC} WHERE severity IN ('critical', 'warning')", 16, 49, fixed("#FF780A"), "suffix:일", 0, "주의 이상 알림이 하나라도 있던 날 수(2026-11-24 부터)."),
 stat(55, "전체 알림", f"SELECT count() AS v FROM {INC} WHERE severity IN ('critical', 'warning')", 20, 49, fixed(BLUE), "suffix:건", 0, "2026-11-24 부터의 주의 · 위험 알림."),
 {"id": 56, "type": "timeseries", "title": "날짜별 알림 (무엇 때문에)", "datasource": DS, "gridPos": {"h": 11, "w": 10, "x": 0, "y": 53},
  "description": "12-25 ~ 31 의 높은 막대는 디스크 여유가 50GB 아래로 내려간 기간(12-31 에 원문을 다시 압축해 해소).",
  "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi", "sort": "desc"}},
  "fieldConfig": {"defaults": {"custom": {"drawStyle": "bars", "fillOpacity": 90, "lineWidth": 0, "stacking": {"mode": "normal"}}, "unit": "short", "decimals": 0, "min": 0, "displayName": "${__field.labels.s}"},
                  "overrides": [paint("디스크 여유", YELLOW), paint("재접속 · 공백", BLUE), paint("적재 0건", RED), paint("작업 소요 · 지연", PURPLE), paint("그 밖", "#A0A4B8")]},
  "targets": tgt(f"SELECT toStartOfDay(detected_at) AS time, multiIf(component = 'disk', '디스크 여유', component LIKE 'airflow/%', '작업 소요 · 지연', detail LIKE '%적재 0건%', '적재 0건', detail LIKE '%재연결%', '재접속 · 공백', '그 밖') AS s, count() AS v "
                 f"FROM {INC} WHERE severity IN ('critical', 'warning') GROUP BY time, s ORDER BY time", ts=True)},
 {"id": 57, "type": "table", "title": "최근 알림 30건 (시각은 UTC)", "datasource": DS, "gridPos": {"h": 11, "w": 14, "x": 10, "y": 53}, "options": {"showHeader": True, "cellHeight": "sm"},
  "fieldConfig": {"defaults": {"custom": {"align": "left"}}, "overrides": [col("t", "시각", width=104), col("sev", "등급", width=58, extra=[TXT, {"id": "mappings", "value": [{"type": "value", "options": {
      "critical": {"text": "위험", "color": RED, "index": 0}, "warning": {"text": "주의", "color": ORANGE, "index": 1}, "info": {"text": "기록", "color": SKY, "index": 2}}}]}]), col("component", "대상", width=150), col("detail", "내용")]},
  "targets": tgt(f"SELECT formatDateTime(detected_at, '%m-%d %H:%i') AS t, severity AS sev, component, detail FROM {INC} ORDER BY detected_at DESC LIMIT 30")},
]
LINKS = [{"type": "link", "title": "수집 품질 · 성능", "url": "/d/mp2-data-quality", "icon": "dashboard"}, {"type": "link", "title": "체결 비용", "url": "/d/mp2-exec-cost", "icon": "dashboard"}]
dash = {"annotations": {"list": []}, "editable": True, "id": None, "uid": "mp2-airflow-ops", "title": "작업 운영 (Airflow)", "tags": ["mp2", "airflow"], "schemaVersion": 39, "version": 1, "links": LINKS,
        "timezone": "utc", "time": {"from": "2026-11-23T00:00:00Z", "to": "now"}, "refresh": "1m", "templating": {"list": []}, "panels": panels}
open("grafana/provisioning/dashboards/json/airflow-ops.json", "w").write(json.dumps(dash, ensure_ascii=False, indent=2) + "\n")
print(len(panels), "panels")
