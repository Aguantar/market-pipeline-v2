"""Binance 체결 REST 백필 (docs/10). 단위는 공백 구간이 아니라 **대조에 실패한 셀**(symbol, hour) 이다.

왜 셀 단위인가: Binance 결손의 원인이 재접속 공백(8~10초)만이 아니다. 신규 상장 심볼은 다음 심볼 목록 갱신(1시간)까지 구독되지 않고
(11-30 TTWOBUSDT 12:00:00 상장 → 12:44 재구독까지 미구독, 그 시 846건 중 768건 결손), 배포·재시작 공백은 수집기가 기록하지 못한다. 원인이 무엇이든
`int_binance_reconcile_hourly` 의 ratio<99% 셀이 결손의 정의이므로 그 셀의 한 시간을 거래소에서 통째로 다시 받아 자연키(symbol, trade_id)로 접는다.

경로: aggTrades(startTime=시, endTime=시+1h, limit=1) → 첫 개별 체결 id f → historicalTrades(fromId=f, limit=1000) 를 시간이 시 끝을 넘을 때까지
(둘 다 공개, 키 불필요 - 12-02 확인). 개별 체결(id·price·qty·time·isBuyerMaker)이라 WS @trade 와 같은 행이 된다. 가중치 aggTrades 4·historicalTrades 25,
한도 6,000/분 - 응답 헤더 x-mbx-used-weight-1m 가 4,500 을 넘으면 다음 분까지 쉰다. 7일 실측 하루 191~6,574.

백필 행도 봉투 경로(backfill_common)로: 조각 `part-<hour_ms>-9NNN.jsonl.gz`(같은 시의 재실행은 seq 증가, 덮어쓰지 않음) + envelopes.
payload 는 WS 키(e,E,s,t,p,q,T,m,M) + "src":"rest-backfill", E 는 REST 에 없어 T 로 둔다. recv_ts = T.

  CH_PASSWORD=... python -m pipeline.backfill_binance --day 2026-11-30 [--dry-run] [--data-root /home/calme/market-pipeline-v2/data]
"""
from __future__ import annotations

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
from .backfill_common import chunk_dir, count_existing, insert_live, write_chunk

log = logging.getLogger("backfill.binance")
REST = "https://api.binance.com/api/v3"
SOURCE, STREAM = "binance", "trades"
WEIGHT_PAUSE_AT = 4500
_used_weight = 0


def _get(path: str, params: dict) -> list:
    global _used_weight
    url = f"{REST}/{path}?" + urllib.parse.urlencode(params)
    for attempt in range(6):
        if _used_weight >= WEIGHT_PAUSE_AT:
            time.sleep(61 - datetime.now(timezone.utc).second); _used_weight = 0
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "mp2-backfill/1"}), timeout=15) as r:
                _used_weight = int(r.headers.get("x-mbx-used-weight-1m", _used_weight))
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (429, 418):
                wait = int(e.headers.get("Retry-After", "60"))
                if e.code == 418 or wait > 120:
                    raise RuntimeError(f"binance rate ban {e.code}, retry-after {wait}s")
                time.sleep(wait + 1); _used_weight = 0; continue
            if e.code == 400 and b"Invalid symbol" in e.read():
                return []
            if 500 <= e.code < 600 and attempt < 5:
                time.sleep(1.0); continue
            raise
    raise RuntimeError(f"REST retry exhausted: {path} {params}")


def fetch_hour(symbol: str, hour_ms: int) -> tuple[list[dict], int]:
    """[hour_ms, hour_ms+1h) 의 개별 체결 전부 → (trades, requests)."""
    end_ms = hour_ms + 3_600_000
    agg = _get("aggTrades", {"symbol": symbol, "startTime": hour_ms, "endTime": end_ms - 1, "limit": 1})
    n = 1
    if not agg:
        return [], n
    out, from_id = [], int(agg[0]["f"])
    while True:
        page = _get("historicalTrades", {"symbol": symbol, "fromId": from_id, "limit": 1000})
        n += 1
        if not page:
            break
        for t in page:
            if hour_ms <= int(t["time"]) < end_ms:
                out.append(t)
        if int(page[-1]["time"]) >= end_ms or len(page) < 1000:
            break
        from_id = int(page[-1]["id"]) + 1
    return out, n


def to_envelope(symbol: str, t: dict) -> dict:
    ts = int(t["time"])
    payload = {"e": "trade", "E": ts, "s": symbol, "t": int(t["id"]), "p": t["price"], "q": t["qty"], "T": ts,
               "m": bool(t["isBuyerMaker"]), "M": bool(t.get("isBestMatch", True)), "src": "rest-backfill"}
    return envelope.make(SOURCE, STREAM, payload, recv_ts=ts)


def bad_cells(client, day: date) -> list[tuple[str, datetime, int, int]]:
    rows = client.query(
        "SELECT symbol, hour_utc, ex_n, ours_n FROM mp2.int_binance_reconcile_hourly WHERE toDate(hour_utc) = %(d)s AND cell_status = 'below' ORDER BY hour_utc, symbol",   # unrecoverable(상폐·BREAK)은 요청하지 않는다, docs/11
        parameters={"d": day}).result_rows
    return [(r[0], r[1].replace(tzinfo=timezone.utc), int(r[2]), int(r[3])) for r in rows]


def next_seq(data_root: Path, hour_ms: int) -> int:
    d = chunk_dir(data_root, SOURCE, STREAM, hour_ms)
    return 9000 + len(list(d.glob(f"part-{hour_ms}-9*.jsonl.gz"))) if d.exists() else 9000


def repair_hour(client, data_root: Path, hour: datetime, cells: list[tuple[str, int, int]], dry_run: bool = False) -> dict:
    """한 시간의 실패 셀들을 한 조각으로. cells = [(symbol, ex_n, ours_n)]."""
    t0 = time.monotonic()
    hour_ms = int(hour.timestamp() * 1000)
    envs, failed, requests, status, note = [], [], 0, "ok", ""
    for sym, _ex, _ours in cells:
        try:
            trades, n = fetch_hour(sym, hour_ms)
            requests += n
            envs.extend(to_envelope(sym, t) for t in trades)
        except Exception as e:  # noqa: BLE001
            failed.append(sym); status, note = "partial", f"{type(e).__name__}: {str(e)[:160]}"
            if "rate ban" in str(e):
                break
    uniq = {(e["payload"]["s"], e["payload"]["t"]): e for e in envs}
    envs = list(uniq.values())
    existing = count_existing(client, "raw_binance_trades", ("symbol", "trade_id"), list(uniq.keys()))
    chunk = ""
    if envs and not dry_run:
        chunk = str(write_chunk(data_root, SOURCE, STREAM, hour_ms, next_seq(data_root, hour_ms), envs, lambda e: (e["recv_ts"], e["payload"]["t"])))
        insert_live(client, envs)
    res = {"hour": hour.isoformat(), "cells": len(cells), "requests": requests, "rows_fetched": len(envs), "rows_new": len(envs) - existing,
           "failed": failed, "chunk": chunk, "seconds": round(time.monotonic() - t0, 1), "status": status, "note": note, "dry_run": dry_run}
    if not dry_run:
        client.insert("backfill_runs",
                      [(datetime.now(timezone.utc).replace(tzinfo=None), SOURCE, STREAM, hour.replace(tzinfo=None), (hour + timedelta(hours=1)).replace(tzinfo=None),
                        len(cells), requests, len(envs), max(len(envs) - existing, 0), failed, chunk, res["seconds"], status, note)],
                      column_names=["run_at", "source", "stream", "gap_from", "gap_to", "markets", "requests", "rows_fetched", "rows_new", "skipped", "chunk_path", "seconds", "status", "note"])
    return res


def repair_day(client, day: date, data_root: Path, dry_run: bool = False) -> list[dict]:
    cells = bad_cells(client, day)
    if not cells:
        log.info("%s: no failed cells", day); return []
    by_hour: dict[datetime, list] = {}
    for sym, hour, ex_n, ours_n in cells:
        by_hour.setdefault(hour, []).append((sym, ex_n, ours_n))
    out = []
    for hour in sorted(by_hour):
        r = repair_hour(client, data_root, hour, by_hour[hour], dry_run=dry_run)
        log.info("hour %s: %s", hour.strftime("%m-%d %H"), {k: r[k] for k in ("cells", "requests", "rows_fetched", "rows_new", "failed", "seconds", "status")})
        out.append(r)
    return out


def summary(day: str, res: list[dict]) -> dict:
    return {"day": day, "hours": len(res), "cells": sum(r["cells"] for r in res), "requests": sum(r["requests"] for r in res),
            "rows_fetched": sum(r["rows_fetched"] for r in res), "rows_new": sum(r["rows_new"] for r in res),
            "seconds": round(sum(r["seconds"] for r in res), 1), "status": sorted({r["status"] for r in res}), "failed": sorted({s for r in res for s in r["failed"]})}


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
    res = repair_day(client, date.fromisoformat(a.day), Path(a.data_root), dry_run=a.dry_run)
    print(json.dumps(summary(a.day, res), ensure_ascii=False))
    return 0 if all(r["status"] == "ok" for r in res) else 1


if __name__ == "__main__":
    raise SystemExit(main())
