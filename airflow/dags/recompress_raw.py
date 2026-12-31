"""09:00 UTC 매일(export 07:00·backup 07:30·digest 08:00 뒤): 호가 원문 조각을 gzip → zstd 로 제자리 재압축(pipeline.recompress, 해시가 같을 때만 gz 삭제).
대상 = ds(어제)보다 앞선 날짜. 어제 것은 하루 더 gz 로 둔다(그날 export 재실행 여유). Upbit 호가만: 12-31 표본에서 다른 스트림은 gzip 대비 0.68~0.82 라 얻는 것이 적다."""
from datetime import date, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS


def recompress(**context) -> dict:
    import os
    from pipeline import recompress as rc
    os.nice(10)                                            # 수집기·dbt 에 CPU 를 양보
    out = rc.recompress_older("/data/raw", "upbit", "orderbook", before=date.fromisoformat(context["ds"]))
    context["ti"].log.info("recompress: %s", out)
    return out


with DAG("recompress_raw", default_args=DEFAULT_ARGS, schedule="0 9 * * *", start_date=datetime(2026, 12, 30), catchup=False,
         max_active_runs=1, tags=["storage"]) as dag:
    PythonOperator(task_id="recompress", python_callable=recompress)
