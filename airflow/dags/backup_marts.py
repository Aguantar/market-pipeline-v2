"""07:40 UTC(backup_daily 07:30 뒤), 대상일 = ds(어제): 체결 비용 표 6개의 하루치를 Parquet(zstd)로 뽑아 Oracle /mnt/backup/mp2/marts 로 보낸다 (docs/12 §21).
이력 표 2개는 다시 만들 수 없고, 1분 비용 표·품질 표는 호가 원본(ClickHouse 14일, Oracle Parquet 25일)이 사라지면 다시 만들 수 없다 → 바깥 사본은 지우지 않는다(보존 기한 없음).
raw Parquet 과 다른 뿌리(marts/)에 둔다 - backup_daily 의 보존 삭제가 parquet/*/dt=* 를 지우기 때문.
검증: 뽑은 파일을 되읽은 행 수 = 표의 그날 행 수, 그다음 rsync dry-run 차이 0."""
from datetime import date, datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from mp2_common import DEFAULT_ARGS

# backup_daily 와 같은 값. 거기서 import 하면 Airflow 가 backup_daily DAG 를 이 파일에서도 발견해 중복으로 무시한다
REMOTE = "ubuntu@10.88.0.1"
SSH = "ssh -i /opt/airflow/secrets/oci_key -o UserKnownHostsFile=/opt/airflow/secrets/known_hosts -o StrictHostKeyChecking=yes -o ConnectTimeout=15"
RROOT = "/mnt/backup/mp2/marts"
# 표 → 그날 행을 고르는 날짜 식
TABLES = {
    "mart_market_cost_now_history": "toDate(snapshot_hour, 'UTC')",
    "mart_market_cost_profile_history": "as_of_day",
    "int_upbit_exec_cost_1m": "toDate(window_start, 'UTC')",
    "dq_exec_cost_daily": "day_utc",
    "int_binance_exec_cost_5m": "toDate(window_start, 'UTC')",   # 01-02: 원본(raw_binance_depth)은 35일 뒤 지워진다 (docs/12 §29)
    "mart_exchange_cost_daily": "day_utc",
}


def export(**context) -> dict:
    import os
    from pathlib import Path
    from pipeline import chsink
    d = date.fromisoformat(context["params"].get("target_date") or context["ds"]).isoformat()
    client = chsink.make_client(os.environ["CH_HOST"], 8123, "default", os.environ["CH_PASSWORD"], "mp2")
    root, prefix = Path(os.environ.get("MP2_DATA", "/data")), os.environ.get("MP2_CH_FILE_PREFIX", "mp2")
    res = {}
    for t, day_expr in TABLES.items():
        where = f"{day_expr} = toDate('{d}')"
        n = client.query(f"SELECT count() FROM mp2.{t} WHERE {where}").result_rows[0][0]
        if n == 0:
            res[t] = "no rows"
            continue
        rel = f"marts/{t}/dt={d}"
        tmp_dir, out_dir = root / "marts" / ".tmp" / t / f"dt={d}", root / rel
        for p in (tmp_dir, out_dir):
            p.mkdir(parents=True, exist_ok=True)
            os.chmod(p, 0o777)
        tmp = tmp_dir / "part-0000.parquet"
        tmp.unlink(missing_ok=True)
        ch_tmp = f"{prefix}/marts/.tmp/{t}/dt={d}/part-0000.parquet"
        client.command(f"INSERT INTO FUNCTION file('{ch_tmp}', 'Parquet') SELECT * FROM mp2.{t} WHERE {where}",
                       settings={"output_format_parquet_compression_method": "zstd", "max_threads": 2, "max_memory_usage": 1_500_000_000})
        got = client.query(f"SELECT count() FROM file('{ch_tmp}', 'Parquet')").result_rows[0][0]
        if got != n:
            raise RuntimeError(f"{t} {d}: parquet rows {got} != table rows {n}")
        os.replace(tmp, out_dir / "part-0000.parquet")   # 검증을 통과한 뒤에만 제자리로
        res[t] = n
    context["ti"].log.info("%s %s", d, res)
    return res


with DAG("backup_marts", default_args=DEFAULT_ARGS, schedule="40 7 * * *", start_date=datetime(2026, 12, 31), catchup=False,
         max_active_runs=1, tags=["storage", "backup"], params={"target_date": ""}) as dag:
    day = "{{ params.target_date or ds }}"
    exp = PythonOperator(task_id="export_marts", python_callable=export, pool="dbt")
    sync = BashOperator(task_id="sync_to_oracle", bash_command=f'''set -euo pipefail
for d in /data/marts/*/dt={day}; do
  [ -d "$d" ] || continue
  rel=${{d#/data/marts/}}
  {SSH} {REMOTE} "mkdir -p {RROOT}/$rel"
  rsync -a --partial -e "{SSH}" "$d/" {REMOTE}:{RROOT}/$rel/
done''')
    verify = BashOperator(task_id="verify_remote_in_sync", bash_command=f'''set -euo pipefail
n=0; dirs=0
for d in /data/marts/*/dt={day}; do
  [ -d "$d" ] || continue
  rel=${{d#/data/marts/}}
  c=$(rsync -rltn --itemize-changes -e "{SSH}" "$d/" {REMOTE}:{RROOT}/$rel/ | grep -cE '^[<>ch*]' || true)
  n=$((n + c)); dirs=$((dirs + 1))
done
echo "dirs: $dirs, files differing: $n"; [ "$n" -eq 0 ]''')
    exp >> sync >> verify
