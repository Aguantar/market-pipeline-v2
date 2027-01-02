"""10분마다: Airflow 의 DAG 실행·태스크 기록을 ClickHouse(mp2.ops_airflow_dag_runs · ops_airflow_task_runs)로 옮긴다.
화면(Grafana)은 ClickHouse 만 읽는다. Airflow 의 Postgres 에는 접속 정보도 들어 있어 화면에 직접 붙이지 않는다 (docs/12 §24).
최근 params.days 일(기본 2)을 매번 다시 넣고, 같은 실행은 나중 행이 이긴다(ReplacingMergeTree)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS


def _ts(d):
    return d.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if d else None


def _dur(a, b):
    return round((b - a).total_seconds(), 1) if a and b else None


def sync(**context) -> dict:
    from airflow.models import DagRun, TaskInstance
    from airflow.utils.session import create_session
    from hooks.clickhouse_hook import ClickHouseHook
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=int(context["params"]["days"]))
    synced = _ts(now)
    me = context["run_id"]   # 지금 도는 이 실행은 늘 "실행 중" 으로 찍히므로 뺀다. 다음 실행이 끝난 상태로 옮긴다.
    with create_session() as s:
        runs = [{"dag_id": r.dag_id, "run_id": r.run_id, "run_type": r.run_type, "state": r.state, "logical_date": _ts(r.execution_date),
                 "start_date": _ts(r.start_date), "end_date": _ts(r.end_date), "duration_sec": _dur(r.start_date, r.end_date), "synced_at": synced}
                for r in s.query(DagRun).filter(DagRun.start_date >= since) if r.run_id != me]
        tasks = [{"dag_id": t.dag_id, "run_id": t.run_id, "task_id": t.task_id, "state": t.state or "none", "start_date": _ts(t.start_date),
                  "end_date": _ts(t.end_date), "duration_sec": _dur(t.start_date, t.end_date), "tries": t._try_number or 0, "synced_at": synced}
                 for t in s.query(TaskInstance).filter(TaskInstance.start_date >= since) if t.run_id != me]
    h = ClickHouseHook()
    for table, rows in (("ops_airflow_dag_runs", runs), ("ops_airflow_task_runs", tasks)):
        if rows:
            h.execute(f"INSERT INTO mp2.{table} FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in rows))
    context["ti"].log.info("synced dag_runs %d task_runs %d since %s", len(runs), len(tasks), _ts(since))
    return {"dag_runs": len(runs), "task_runs": len(tasks)}


with DAG("ops_airflow_runs", default_args={**DEFAULT_ARGS, "retries": 0}, schedule="2-59/10 * * * *", start_date=datetime(2027, 1, 2), catchup=False,
         max_active_runs=1, params={"days": 2}, tags=["ops"]) as dag:
    PythonOperator(task_id="sync", python_callable=sync)
