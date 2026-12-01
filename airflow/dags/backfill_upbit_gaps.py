"""06:00 UTC 매일: 어제(ds) upbit/trades 의 collector_gaps 공백을 Upbit REST 로 메운다 (docs/09). 06:35 reconcile_upbit 가 그 결과를 대조한다.
파일 조각 + envelopes 경로를 그대로 지나므로 export·rebuild 도 백필 행을 본다. 기록은 mp2.backfill_runs."""
from datetime import date, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS


def backfill(**context) -> dict:
    import os
    from pathlib import Path
    from pipeline import backfill_upbit as bf, chsink
    day = date.fromisoformat(context["params"].get("target_date") or context["ds"])
    client = chsink.make_client(os.environ["CH_HOST"], 8123, "default", os.environ["CH_PASSWORD"], "mp2")
    before = client.query("SELECT countIf(ratio_pct < 99), count() FROM mp2.int_upbit_reconcile_hourly WHERE toDate(hour_utc) = %(d)s AND candle_vol > 0", parameters={"d": day}).result_rows[0]
    res = bf.run_day(client, day, Path(os.environ.get("MP2_DATA", "/data")))
    summary = {"day": day.isoformat(), "gaps": len(res), "requests": sum(r["requests"] for r in res), "rows_fetched": sum(r["rows_fetched"] for r in res),
               "rows_new": sum(r["rows_new"] for r in res), "seconds": round(sum(r["seconds"] for r in res), 1),
               "bad_cells_before": int(before[0]), "cells": int(before[1]), "statuses": sorted({r["status"] for r in res}), "skipped": sorted({m for r in res for m in r["skipped"]})}
    context["ti"].log.info("backfill summary: %s", summary)
    if any(r["status"] != "ok" for r in res):
        raise RuntimeError(f"backfill not clean: {summary}")
    return summary


with DAG("backfill_upbit_gaps", default_args=DEFAULT_ARGS, schedule="0 6 * * *", start_date=datetime(2026, 12, 1), catchup=False,
         max_active_runs=1, tags=["quality", "backfill"], params={"target_date": ""}) as dag:
    PythonOperator(task_id="backfill", python_callable=backfill, pool="upbit_rest")
