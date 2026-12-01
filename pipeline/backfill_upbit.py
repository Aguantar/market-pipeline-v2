"""Upbit 체결 REST 백필 (docs/09). collector_gaps 의 공백 구간을 Upbit `GET /v1/trades/ticks` 로 메운다.

원칙: 백필 행도 **봉투 경로**를 그대로 지난다 — 파일 조각 + envelopes(Null) → MV → raw. 라이브에만 넣으면 export·rebuild 가 "파일에 없는 행" 을 DIFF 로 잡는다.
- 파일: 이벤트 시각 기준 dt/hour 디렉터리에 `part-<gap_from_ms>-9000.jsonl.gz` (list_chunks 는 디렉터리로 시각을 읽으므로 그날 rebuild·export 가 함께 읽는다). 같은 공백은 같은 이름 → 재실행 멱등.
- 봉투: recv_ts = 체결 시각(ttms). payload 는 REST 필드를 WS SIMPLE 키로 옮기고 `"src": "rest-backfill"` 을 붙인다(MV 는 모르는 키를 무시, 최우선 호가 4개는 없음 → NULL).
- v1 도구(scripts/observe/backfill_trades.py)의 결함 셋(docs/58 §4) 수정: 마켓 목록은 ClickHouse 7일 distinct, 404(상장폐지)는 건너뛰고 기록, 공백 단위로 backfill_runs 에 결과.
- Upbit 공개 REST 한도: 초당 10 / 분당 600 (응답 헤더 remaining-req). 7~8 req/s 로 돈다. daysAgo 는 0~7 만 가능 → 7일 지난 공백은 못 메운다(status=failed, note).

  CH_PASSWORD=... python -m pipeline.backfill_upbit --day 2026-11-26 [--dry-run] [--data-root /home/calme/market-pipeline-v2/data]
"""
from __future__ import annotations

import gzip
import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from . import envelope

log = logging.getLogger("backfill")
API = "https://api.upbit.com/v1/trades/ticks"
SLACK_MS = 2000            # 공백 양쪽 여유
REQ_INTERVAL = 0.13        # ≈7.7 req/s (한도 10/s)
MAX_DAYS_AGO = 7
SOURCE, STREAM = "upbit", "trades"


def _get(params: dict) -> tuple[int, list]:
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "mp2-backfill/1"}), timeout=15) as r:
                return 200, json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 404, []
            if e.code == 429:
                time.sleep(1.5 * (attempt + 1)); continue
            if 500 <= e.code < 600 and attempt < 5:
                time.sleep(1.0); continue
            raise
    raise RuntimeError(f"REST retry exhausted: {params}")


def fetch_ticks(market: str, lo_ms: int, hi_ms: int, today: date | None = None) -> tuple[int, list[dict], int]:
    """[lo_ms, hi_ms] 안의 체결을 모두 받는다 → (http_status, ticks, requests). 204 는 '지원 종료 마켓' 로 쓴다."""
    today = today or datetime.now(timezone.utc).date()
    hi = datetime.fromtimestamp(hi_ms / 1000, tz=timezone.utc)
    days_ago = (today - hi.date()).days
    if days_ago < 0 or days_ago > MAX_DAYS_AGO:
        raise ValueError(f"daysAgo={days_ago} out of range (0..{MAX_DAYS_AGO})")
    to_hms = (hi + timedelta(seconds=1)).strftime("%H:%M:%S")
    # to 가 다음 날로 넘어가면 daysAgo 를 하루 줄여야 한다
    if (hi + timedelta(seconds=1)).date() != hi.date():
        days_ago -= 1
    out, cursor, n = [], None, 0
    while True:
        q = {"market": market, "to": to_hms, "count": 500, "daysAgo": days_ago}
        if cursor:
            q["cursor"] = cursor
        n += 1
        status, ticks = _get(q)
        time.sleep(REQ_INTERVAL)
        if status == 404:
            return 404, [], n
        if not ticks:
            break
        for t in ticks:
            ts = int(t["timestamp"])
            if lo_ms <= ts <= hi_ms:
                out.append(t)
        if int(ticks[-1]["timestamp"]) < lo_ms or len(ticks) < 500:
            break
        cursor = ticks[-1]["sequential_id"]
    return 200, out, n


def to_envelope(t: dict) -> dict:
    ts = int(t["timestamp"])
    payload = {"ty": "trade", "cd": t["market"], "tms": ts, "td": t.get("trade_date_utc"), "ttm": t.get("trade_time_utc"), "ttms": ts,
               "tp": t["trade_price"], "tv": t["trade_volume"], "ab": t["ask_bid"], "pcp": t.get("prev_closing_price"), "cp": t.get("change_price"),
               "sid": int(t["sequential_id"]), "st": "REALTIME", "src": "rest-backfill"}
    return envelope.make(SOURCE, STREAM, payload, recv_ts=ts)


def write_chunk(data_root: Path, gap_from_ms: int, envs: list[dict]) -> Path:
    d = datetime.fromtimestamp(gap_from_ms / 1000, tz=timezone.utc)
    out_dir = data_root / "raw" / SOURCE / STREAM / f"dt={d:%Y-%m-%d}" / f"hour={d:%H}"
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"part-{gap_from_ms}-9000.jsonl.gz"
    tmp = final.with_suffix(".gz.tmp")
    with gzip.open(tmp, "wb", compresslevel=6) as f:
        for e in sorted(envs, key=lambda e: (e["recv_ts"], e["payload"]["sid"])):
            f.write(envelope.dumps(e))
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, final)
    dfd = os.open(out_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    return final


def markets(client) -> list[str]:
    return [r[0] for r in client.query("SELECT DISTINCT market FROM mp2.raw_upbit_trades WHERE trade_ts >= now() - INTERVAL 7 DAY ORDER BY market").result_rows]


def gaps_for_day(client, day: date) -> list[tuple[datetime, datetime, str]]:
    rows = client.query(
        "SELECT from_ts, to_ts, reason FROM mp2.collector_gaps WHERE source = %(s)s AND stream = %(t)s AND toDate(from_ts) = %(d)s ORDER BY from_ts",
        parameters={"s": SOURCE, "t": STREAM, "d": day}).result_rows
    return [(r[0].replace(tzinfo=timezone.utc), r[1].replace(tzinfo=timezone.utc), r[2]) for r in rows]


def count_existing(client, envs: list[dict]) -> int:
    if not envs:
        return 0
    keys = [(e["payload"]["cd"], e["payload"]["sid"]) for e in envs]
    total = 0
    for i in range(0, len(keys), 5000):
        part = keys[i:i + 5000]
        total += int(client.query("SELECT count() FROM mp2.raw_upbit_trades FINAL WHERE (market, sequential_id) IN %(k)s", parameters={"k": part}).result_rows[0][0])
    return total


def insert_live(client, envs: list[dict]) -> None:
    rows = [(e["source"], e["stream"], e["schema_version"], datetime.fromtimestamp(e["recv_ts"] / 1000, tz=timezone.utc),
             json.dumps(e["payload"], ensure_ascii=False, separators=(",", ":"))) for e in envs]
    for i in range(0, len(rows), 5000):
        client.insert("envelopes", rows[i:i + 5000], column_names=["source", "stream", "schema_version", "recv_ts", "payload"])


def backfill_gap(client, data_root: Path, gap_from: datetime, gap_to: datetime, mkts: list[str], dry_run: bool = False) -> dict:
    t0 = time.monotonic()
    lo = int(gap_from.timestamp() * 1000) - SLACK_MS
    hi = int(gap_to.timestamp() * 1000) + SLACK_MS
    envs, skipped, requests, status, note = [], [], 0, "ok", ""
    try:
        for m in mkts:
            st, ticks, n = fetch_ticks(m, lo, hi)
            requests += n
            if st == 404:
                skipped.append(m); continue
            envs.extend(to_envelope(t) for t in ticks)
    except ValueError as e:                 # daysAgo 범위 밖
        status, note = "failed", str(e)
    except Exception as e:  # noqa: BLE001
        status, note = "partial", f"{type(e).__name__}: {str(e)[:160]}"
    # 같은 체결이 두 페이지에 걸쳐 중복될 수 있다 → (cd, sid) 로 1개
    uniq = {}
    for e in envs:
        uniq[(e["payload"]["cd"], e["payload"]["sid"])] = e
    envs = list(uniq.values())
    existing = count_existing(client, envs) if envs else 0
    chunk = ""
    if envs and not dry_run and status != "failed":
        chunk = str(write_chunk(data_root, int(gap_from.timestamp() * 1000), envs))
        insert_live(client, envs)
    res = {"gap_from": gap_from.isoformat(), "gap_to": gap_to.isoformat(), "markets": len(mkts), "requests": requests, "rows_fetched": len(envs),
           "rows_new": len(envs) - existing, "skipped": skipped, "chunk": chunk, "seconds": round(time.monotonic() - t0, 1), "status": status, "note": note, "dry_run": dry_run}
    if not dry_run:
        client.insert("backfill_runs",
                      [(datetime.now(timezone.utc).replace(tzinfo=None), SOURCE, STREAM, gap_from.replace(tzinfo=None), gap_to.replace(tzinfo=None),
                        len(mkts), requests, len(envs), max(len(envs) - existing, 0), skipped, chunk, res["seconds"], status, note)],
                      column_names=["run_at", "source", "stream", "gap_from", "gap_to", "markets", "requests", "rows_fetched", "rows_new", "skipped", "chunk_path", "seconds", "status", "note"])
    return res


def run_day(client, day: date, data_root: Path, dry_run: bool = False) -> list[dict]:
    gaps = gaps_for_day(client, day)
    if not gaps:
        log.info("%s: no gaps", day); return []
    mkts = markets(client)
    out = []
    for gf, gt, reason in gaps:
        r = backfill_gap(client, data_root, gf, gt, mkts, dry_run=dry_run)
        r["reason"] = reason
        log.info("gap %s~%s (%s): %s", gf.strftime("%H:%M:%S"), gt.strftime("%H:%M:%S"), reason[:30], {k: r[k] for k in ("requests", "rows_fetched", "rows_new", "skipped", "seconds", "status")})
        out.append(r)
    return out


def main() -> int:
    import argparse
    from . import chsink
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", required=True)
    ap.add_argument("--data-root", default=os.getenv("MP2_DATA", "/data"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    client = chsink.make_client(os.getenv("CH_HOST", "127.0.0.1"), int(os.getenv("CH_PORT", "8123")), os.getenv("CH_USER", "default"), os.environ["CH_PASSWORD"], "mp2")
    res = run_day(client, date.fromisoformat(a.day), Path(a.data_root), dry_run=a.dry_run)
    print(json.dumps({"day": a.day, "gaps": len(res), "requests": sum(r["requests"] for r in res), "rows_fetched": sum(r["rows_fetched"] for r in res),
                      "rows_new": sum(r["rows_new"] for r in res), "seconds": round(sum(r["seconds"] for r in res), 1),
                      "status": sorted({r["status"] for r in res})}, ensure_ascii=False))
    return 0 if all(r["status"] == "ok" for r in res) else 1


if __name__ == "__main__":
    raise SystemExit(main())
