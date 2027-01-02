"""07:00 UTC(12-02 까지 00:20 - 백필 두 개(reconcile_binance 00:40 안, backfill_upbit_gaps 06:00) 뒤로 옮김, docs/09 §뒤따르는 일), 대상일 = ds(어제): 스트림별 봉투 JSONL.gz → ClickHouse 가 파싱 → 컬럼형 Parquet(zstd). 라이브 raw 와 셀 대조로 검증(= 매일 하루치 rebuild 증명). 원본은 지우지 않는다. 측정은 mp2.compaction_runs."""
from datetime import date, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS

STREAMS = [("upbit", "trades"), ("upbit", "orderbook"), ("binance", "trades"), ("binance", "depth")]


def export(source: str, stream: str, **context) -> dict:
    import os
    from pipeline import chsink, compact as cp
    day = date.fromisoformat(context["params"].get("target_date") or context["ds"])
    client = chsink.make_client(os.environ["CH_HOST"], 8123, "default", os.environ["CH_PASSWORD"], "mp2")
    res = cp.export_day(client, source, stream, day, os.environ.get("MP2_DATA", "/data"), os.environ.get("MP2_CH_FILE_PREFIX", "mp2"))
    context["ti"].log.info("%s", res)
    return res


def record_duplicates(**context) -> dict:
    """방금 만든 Parquet 의 행 수(중복 포함) - 고유 키 수(검증을 통과한 compaction_runs.out_rows) = 그날 중복으로 들어온 행 수. mp2.dq_duplicates_daily 에 남긴다 (docs/12 §30)."""
    import os
    from pipeline import chsink
    d = date.fromisoformat(context["params"].get("target_date") or context["ds"]).isoformat()
    client = chsink.make_client(os.environ["CH_HOST"], 8123, "default", os.environ["CH_PASSWORD"], "mp2")
    prefix, rows = os.environ.get("MP2_CH_FILE_PREFIX", "mp2"), []
    for s, t in STREAMS:
        file_rows = client.query(f"SELECT count() FROM file('{prefix}/parquet/raw_{s}_{t}/dt={d}/part-0000.parquet', Parquet)").result_rows[0][0]
        r = client.query(f"SELECT argMax(out_rows, run_at) FROM mp2.compaction_runs WHERE day = '{d}' AND source = '{s}' AND stream = '{t}' AND verified = 1 HAVING count() > 0").result_rows
        if not r:
            raise RuntimeError(f"{s}/{t} {d}: 검증을 통과한 compaction_runs 행이 없다")
        if file_rows < r[0][0]:
            raise RuntimeError(f"{s}/{t} {d}: Parquet 행 수 {file_rows} < 고유 키 수 {r[0][0]}")
        rows.append((d, s, t, file_rows, r[0][0], file_rows - r[0][0]))
    client.insert("dq_duplicates_daily", [(date.fromisoformat(x[0]), *x[1:]) for x in rows], column_names=["day_utc", "source", "stream", "file_rows", "unique_rows", "duplicate_rows"])
    context["ti"].log.info("%s", rows)
    return {f"{x[1]}/{x[2]}": x[5] for x in rows}


with DAG("export_columnar", default_args=DEFAULT_ARGS, schedule="0 7 * * *", start_date=datetime(2026, 11, 24), catchup=False,
         max_active_runs=1, tags=["storage"], params={"target_date": ""}) as dag:
    exports = [PythonOperator(task_id=f"export_{s}_{t}", python_callable=export, op_kwargs={"source": s, "stream": t}, pool="dbt") for s, t in STREAMS]
    exports >> PythonOperator(task_id="record_duplicates", python_callable=record_duplicates)   # 01-02: 날짜별 중복 수
