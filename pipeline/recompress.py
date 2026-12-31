"""지난 날짜의 원문 조각을 gzip → zstd 로 제자리 재압축한다 (내용 동일, 삭제 아님). 호가 원문은 gzip 대비 약 16% 크기(12-31 실측).
풀어낸 내용의 SHA256 이 같을 때만 .jsonl.gz 를 지운다. 중간에 죽어도 다시 돌리면 이어서 한다. 읽는 쪽은 filesink.raw_chunks 가 두 확장자를 모두 본다.
zstandard 는 clickhouse-connect 가 끌고 오는 패키지다(따로 선언하지 않았다)."""
from __future__ import annotations

import gzip
import hashlib
import os
from datetime import date
from pathlib import Path

BLOCK = 1 << 20


def _sha(stream) -> str:
    h = hashlib.sha256()
    while block := stream.read(BLOCK):
        h.update(block)
    return h.hexdigest()


def recompress_file(src: Path, level: int = 10) -> tuple[int, int]:
    """src(.jsonl.gz) → 같은 자리의 .jsonl.zst. (gz 바이트, zst 바이트) 를 돌려준다. 내용이 다르면 gz 를 두고 RuntimeError."""
    import zstandard
    dst = src.with_name(src.name[: -len(".gz")] + ".zst")
    if not dst.exists():                                   # 있으면 지난 실행이 rename 뒤 gz 삭제 전에 죽은 것 - 아래에서 대조만 한다
        tmp = dst.with_name(dst.name + ".tmp")
        with gzip.open(src, "rb") as fin, open(tmp, "wb") as fout:
            zstandard.ZstdCompressor(level=level).copy_stream(fin, fout, read_size=BLOCK)
            fout.flush(); os.fsync(fout.fileno())
        os.replace(tmp, dst)
    with gzip.open(src, "rb") as a, open(dst, "rb") as fh, zstandard.ZstdDecompressor().stream_reader(fh) as b:
        if _sha(a) != _sha(b):
            raise RuntimeError(f"recompress mismatch, gz kept: {src}")
    sizes = (src.stat().st_size, dst.stat().st_size)
    src.unlink()
    return sizes


def recompress_older(root: str | Path, source: str, stream: str, before: date) -> dict:
    """dt < before 인 날짜의 닫힌 .jsonl.gz 조각을 모두 재압축한다."""
    files = sorted(p for p in (Path(root) / source / stream).glob("dt=*/hour=*/part-*.jsonl.gz")
                   if p.parent.parent.name[3:] < before.isoformat())
    gz = zst = 0
    for p in files:
        a, b = recompress_file(p)
        gz += a; zst += b
    return {"stream": f"{source}/{stream}", "before": before.isoformat(), "files": len(files), "gz_bytes": gz, "zst_bytes": zst}
