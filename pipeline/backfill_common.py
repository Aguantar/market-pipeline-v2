"""REST 백필 공통 (docs/09·10): 백필 행도 봉투 경로(파일 조각 + envelopes → MV → raw)를 그대로 지난다.
- write_chunk: 이벤트 시각의 dt=/hour= 디렉터리에 `part-<at_ms>-<seq>.jsonl.gz` (tmp + fsync + rename). seq 9000대 = 백필 표식(수집기 조각은 0~).
- insert_live: envelopes(Null) 에 넣어 MV 가 라이브 raw 로.
- count_existing: 자연키로 이미 라이브에 있는 행 수(= 중복으로 접힐 행)."""
from __future__ import annotations

import gzip
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from . import envelope


def chunk_dir(data_root: Path, source: str, stream: str, at_ms: int) -> Path:
    d = datetime.fromtimestamp(at_ms / 1000, tz=timezone.utc)
    return data_root / "raw" / source / stream / f"dt={d:%Y-%m-%d}" / f"hour={d:%H}"


def write_chunk(data_root: Path, source: str, stream: str, at_ms: int, seq: int, envs: list[dict], sort_key) -> Path:
    out_dir = chunk_dir(data_root, source, stream, at_ms)
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"part-{at_ms}-{seq:04d}.jsonl.gz"
    tmp = final.with_suffix(".gz.tmp")
    with gzip.open(tmp, "wb", compresslevel=6) as f:
        for e in sorted(envs, key=sort_key):
            f.write(envelope.dumps(e))
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, final)
    dfd = os.open(out_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    return final


def insert_live(client, envs: list[dict]) -> None:
    rows = [(e["source"], e["stream"], e["schema_version"], datetime.fromtimestamp(e["recv_ts"] / 1000, tz=timezone.utc),
             json.dumps(e["payload"], ensure_ascii=False, separators=(",", ":"))) for e in envs]
    for i in range(0, len(rows), 5000):
        client.insert("envelopes", rows[i:i + 5000], column_names=["source", "stream", "schema_version", "recv_ts", "payload"])


def count_existing(client, table: str, key_cols: tuple[str, ...], keys: list[tuple]) -> int:
    if not keys:
        return 0
    total = 0
    for i in range(0, len(keys), 5000):
        total += int(client.query(f"SELECT count() FROM mp2.{table} FINAL WHERE ({', '.join(key_cols)}) IN %(k)s",
                                  parameters={"k": keys[i:i + 5000]}).result_rows[0][0])
    return total
