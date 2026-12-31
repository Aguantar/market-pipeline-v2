import gzip
from datetime import date

import pytest
import zstandard

from pipeline import filesink, recompress


def _gz(path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wb") as f:
        f.write(data)
    return path


def test_recompress_keeps_content_and_only_touches_older_days(tmp_path):
    body = b'{"recv_ts":1,"payload":"x"}\n' * 5000
    old = _gz(tmp_path / "upbit/orderbook/dt=2026-12-28/hour=03/part-1-0000.jsonl.gz", body)
    new = _gz(tmp_path / "upbit/orderbook/dt=2026-12-29/hour=03/part-2-0000.jsonl.gz", body)
    out = recompress.recompress_older(tmp_path, "upbit", "orderbook", before=date(2026, 12, 29))
    zst = old.with_name("part-1-0000.jsonl.zst")
    assert out["files"] == 1 and not old.exists() and new.exists()
    assert b"".join(filesink.iter_lines_zst(zst)) == body
    assert recompress.recompress_older(tmp_path, "upbit", "orderbook", before=date(2026, 12, 29))["files"] == 0   # 다시 돌려도 할 일 없음


def test_recompress_resumes_after_crash_and_refuses_mismatch(tmp_path):
    body = b"line\n" * 1000
    src = _gz(tmp_path / "part-1-0000.jsonl.gz", body)
    dst = tmp_path / "part-1-0000.jsonl.zst"
    dst.write_bytes(zstandard.ZstdCompressor().compress(body))          # rename 뒤 gz 삭제 전에 죽은 상태
    recompress.recompress_file(src)
    assert not src.exists() and dst.exists()
    src = _gz(tmp_path / "part-2-0000.jsonl.gz", body)
    (tmp_path / "part-2-0000.jsonl.zst").write_bytes(zstandard.ZstdCompressor().compress(b"other\n"))
    with pytest.raises(RuntimeError):
        recompress.recompress_file(src)
    assert src.exists()                                                  # 내용이 다르면 원본을 지우지 않는다
