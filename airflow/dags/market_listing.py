"""00:10 UTC 매일: 거래소 종목 목록 스냅샷 → mp2.market_listing (종목 마스터, docs/11). reconcile_binance(00:40)·reconcile_upbit(06:35) 가
"목록에서 사라진 마켓(상폐)" 의 셀을 복구 불가로 분류하는 근거. Upbit 는 상태 필드가 없어 목록에 있음 = TRADING, Binance 는 status 그대로."""
from datetime import datetime

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS


def snapshot(**context) -> dict:
    import json
    from hooks.clickhouse_hook import ClickHouseHook
    day = context["params"].get("target_date") or context["ds"]
    rows = []
    up = requests.get("https://api.upbit.com/v1/market/all?isDetails=true", timeout=15); up.raise_for_status()
    for m in up.json():
        rows.append({"observed_date": day, "source": "upbit", "market": m["market"], "status": "TRADING", "warning": int(bool((m.get("market_event") or {}).get("warning")))})
    bn = requests.get("https://api.binance.com/api/v3/exchangeInfo", timeout=30); bn.raise_for_status()
    for s in bn.json()["symbols"]:
        if s["quoteAsset"] == "USDT":
            rows.append({"observed_date": day, "source": "binance", "market": s["symbol"], "status": s["status"], "warning": 0})
    ClickHouseHook().execute("INSERT INTO mp2.market_listing (observed_date, source, market, status, warning) FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in rows))
    out = {"day": day, "upbit": sum(r["source"] == "upbit" for r in rows), "binance": sum(r["source"] == "binance" for r in rows),
           "binance_trading": sum(r["source"] == "binance" and r["status"] == "TRADING" for r in rows)}
    context["ti"].log.info("market listing snapshot: %s", out)
    return out


with DAG("market_listing", default_args=DEFAULT_ARGS, schedule="10 0 * * *", start_date=datetime(2026, 12, 1), catchup=False,
         max_active_runs=1, tags=["reference"], params={"target_date": ""}) as dag:
    PythonOperator(task_id="snapshot", python_callable=snapshot)
