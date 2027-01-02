"""10분마다: 적재 생존·공백·디스크, 그리고 다른 DAG 가 평소보다 오래 돌거나 제때 시작하지 않는지(01-02, docs/12 §28). 결과는 mp2.pipeline_incidents 에 남기고 critical 은 매번, warning 은 그 대상이 24시간 조용한 뒤 처음일 때만 Slack. v1 16항목 중 이 스택에 남는 것만 (docs/01-design §6)."""
from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from callbacks.slack_callbacks import send_health_alert
from mp2_common import DEFAULT_ARGS

STREAMS = {"upbit/trades": ("raw_upbit_trades", "trade_ts"), "upbit/orderbook": ("raw_upbit_orderbook", "ts"),
           "binance/trades": ("raw_binance_trades", "trade_ts"), "binance/depth": ("raw_binance_depth", "event_ts")}


# 작업 소요 시간 한도 = 지난 30일 예약 실행(성공)의 최댓값 × 1.5, 최소 10분. 그 2배를 넘기면 critical.
# 최댓값은 매번 Airflow 기록에서 다시 읽는다: 데이터가 늘어 작업이 서서히 길어지면 한도도 따라간다.
OVERRUN_FACTOR, OVERRUN_FLOOR_SEC, LATE_SEC = 1.5, 600, 900


def overrun_level(elapsed_sec: float, limit_sec: float) -> str | None:
    return "critical" if elapsed_sec > 2 * limit_sec else "warning" if elapsed_sec > limit_sec else None


def airflow_issues(session, now: datetime, factor: float = OVERRUN_FACTOR, floor: float = OVERRUN_FLOOR_SEC, late: float = LATE_SEC) -> list[dict]:
    """다른 DAG 의 실행 상태에서 이상을 찾는다. key 는 실행 하나에 한 번만 남기기 위한 것(pipeline_incidents 의 dedup_key)."""
    from airflow.models import DagModel, DagRun
    from sqlalchemy import func
    dur = func.extract("epoch", DagRun.end_date - DagRun.start_date)
    base = dict(session.query(DagRun.dag_id, func.max(dur)).filter(DagRun.state == "success", DagRun.run_type == "scheduled",
                                                                   DagRun.start_date >= now - timedelta(days=30)).group_by(DagRun.dag_id))
    limit = lambda d: max(floor, factor * float(base.get(d) or 0))  # noqa: E731
    mm = lambda sec: f"{sec / 60:.0f}분"  # noqa: E731
    out, running = [], set()
    for r in session.query(DagRun).filter(DagRun.state == "running"):
        running.add(r.dag_id)
        el, lim = (now - r.start_date).total_seconds(), limit(r.dag_id)
        lv = overrun_level(el, lim)
        if lv:
            out.append({"component": f"airflow/{r.dag_id}", "status": lv, "key": f"airflow/{r.dag_id}:{r.run_id}:running-{lv}",
                        "message": f"{mm(el)}째 실행 중 (한도 {mm(lim)} = 지난 30일 최대 {mm(float(base.get(r.dag_id) or 0))} × {factor}, 실행 {r.run_id})"})
    for r in session.query(DagRun).filter(DagRun.state == "success", DagRun.end_date >= now - timedelta(seconds=660)):
        el, lim = (r.end_date - r.start_date).total_seconds(), limit(r.dag_id)
        if el > lim:   # 10분 점검 사이에 한도를 넘기고 끝난 실행
            out.append({"component": f"airflow/{r.dag_id}", "status": "warning", "key": f"airflow/{r.dag_id}:{r.run_id}:slow",
                        "message": f"{mm(el)} 걸려 끝남 (한도 {mm(lim)}, 실행 {r.run_id})"})
    for r in session.query(DagRun).filter(DagRun.state == "queued", DagRun.queued_at < now - timedelta(seconds=late)):
        out.append({"component": f"airflow/{r.dag_id}", "status": "warning", "key": f"airflow/{r.dag_id}:{r.run_id}:queued",
                    "message": f"대기 상태로 {mm((now - r.queued_at).total_seconds())}째 시작하지 못함 (실행 {r.run_id})"})
    for d in session.query(DagModel).filter(DagModel.is_active, ~DagModel.is_paused, DagModel.next_dagrun_create_after < now - timedelta(seconds=late)):
        if d.dag_id not in running:   # 앞 실행이 아직 도는 중이면 위의 '실행 중' 항목이 말한다
            out.append({"component": f"airflow/{d.dag_id}", "status": "warning", "key": f"airflow/{d.dag_id}:{d.next_dagrun_create_after:%Y%m%dT%H%M}:late",
                        "message": f"예정 시각 {d.next_dagrun_create_after:%m-%d %H:%M} UTC 에서 {mm((now - d.next_dagrun_create_after).total_seconds())} 지났는데 실행이 만들어지지 않음"})
    return out


def first_warnings(h, issues: list[dict]) -> list[dict]:
    """주의(warning) 중 Slack 으로 한 번 보낼 것: 그 대상에 지난 24시간 동안 주의·위험 기록이 없던 것.
    주의는 기록만 남겼더니 12-25 ~ 28 의 디스크 주의가 나흘 동안 아무에게도 가지 않았다 (docs/12 §28). 표에 넣기 전에 불러야 한다."""
    warns = [i for i in issues if i["status"] == "warning"]
    if not warns:
        return []
    comps = ", ".join("'" + i["component"].replace("'", "") + "'" for i in warns)
    recent = {r["component"] for r in h.get_records("SELECT DISTINCT component FROM mp2.pipeline_incidents WHERE stage = 'health' AND severity IN ('warning', 'critical') "
                                                   f"AND detected_at >= now() - INTERVAL 24 HOUR AND component IN ({comps})")}
    return [i for i in warns if i["component"] not in recent]


def check(**context) -> dict:
    from hooks.clickhouse_hook import ClickHouseHook
    h = ClickHouseHook(); issues = []
    for stream, (table, tcol) in STREAMS.items():
        n = int(h.get_first(f"SELECT count() AS n FROM mp2.{table} WHERE recv_ts >= now64() - INTERVAL 10 MINUTE AND {tcol} >= now64() - INTERVAL 1 HOUR")["n"])
        if n == 0:
            issues.append({"component": stream, "status": "critical", "message": "최근 10분 적재 0건 (수집기 정지 또는 ClickHouse 적재 실패)"})
    gaps = h.get_records("SELECT source, stream, count() AS n, round(sum(toUnixTimestamp64Milli(to_ts)-toUnixTimestamp64Milli(from_ts))/1000) AS sec "
                         "FROM mp2.collector_gaps WHERE inserted_at >= now64() - INTERVAL 1 HOUR GROUP BY source, stream")
    for g in gaps:
        if int(g["n"]) >= 3 or float(g["sec"]) >= 300:
            issues.append({"component": f"{g['source']}/{g['stream']}", "status": "warning", "message": f"최근 1시간 재연결 {g['n']}회, 공백 {g['sec']}초"})
    free_gb = shutil.disk_usage(os.environ.get("MP2_DATA_ROOT", "/data/raw")).free / 2**30
    if free_gb < 50:
        issues.append({"component": "disk", "status": "critical" if free_gb < 20 else "warning", "message": f"원본 디스크 여유 {free_gb:.0f}GB"})
    from airflow.utils.session import create_session
    with create_session() as session:
        af = airflow_issues(session, datetime.now(timezone.utc))
    if af:   # 실행 하나에 한 번만: 이미 남긴 것은 다시 남기지도, 다시 알리지도 않는다
        keys = ", ".join("'" + i["key"].replace("'", "") + "'" for i in af)
        seen = {r["dedup_key"] for r in h.get_records(f"SELECT dedup_key FROM mp2.pipeline_incidents WHERE stage = 'health' AND dedup_key IN ({keys})")}
        issues += [i for i in af if i["key"] not in seen]
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    if issues:
        first = first_warnings(h, issues)
        rows = [{"detected_at": now, "stage": "health", "component": i["component"], "severity": i["status"], "title": "health_check",
                 "detail": i["message"], "source": "health_check", "dedup_key": i.get("key") or f"{i['component']}:{now[:13]}"} for i in issues]
        h.execute("INSERT INTO mp2.pipeline_incidents FORMAT JSONEachRow\n" + "\n".join(json.dumps(r, ensure_ascii=False) for r in rows))
        crit = [i for i in issues if i["status"] == "critical"]
        if crit:
            # 플러그인(v1) 계약은 {name, message}. 11-24 05:10~06:10 KeyError('name') 로 critical 7건이 발송되지 않았다 (worklog 11-25).
            send_health_alert([{"name": i["component"], "message": i["message"]} for i in crit])
        if first:
            send_health_alert([{"name": f"[주의] {i['component']}", "message": i["message"] + " (같은 대상의 주의는 24시간 조용한 뒤 처음일 때만 알림)"} for i in first])
    context["ti"].log.info("health: %d issue(s) %s free_gb=%.1f", len(issues), issues, free_gb)
    return {"issues": len(issues), "free_gb": round(free_gb, 1)}


with DAG("health_check", default_args={**DEFAULT_ARGS, "retries": 0}, schedule="*/10 * * * *", start_date=datetime(2026, 11, 24), catchup=False,
         max_active_runs=1, tags=["ops"]) as dag:
    PythonOperator(task_id="check", python_callable=check)
