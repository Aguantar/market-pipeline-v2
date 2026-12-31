"""REST 백필(docs/09·10): REST 응답 → WS 키 봉투 매핑, 조각 이름·멱등, 시간 페이지 경계. 네트워크·ClickHouse 없이."""
import gzip
from datetime import datetime, timezone
from pathlib import Path

from pipeline import backfill_binance as bb, backfill_upbit as bu, envelope
from pipeline.backfill_common import write_chunk


def test_upbit_tick_maps_to_ws_simple_keys():
    e = bu.to_envelope({"market": "KRW-BTC", "timestamp": 1796040194951, "trade_price": 1.5e8, "trade_volume": 0.01, "ask_bid": "BID",
                        "sequential_id": 17960401949510000, "trade_date_utc": "2026-11-30", "trade_time_utc": "12:03:14", "prev_closing_price": 1.4e8, "change_price": 1e7})
    p = e["payload"]
    assert (e["source"], e["stream"], e["recv_ts"]) == ("upbit", "trades", 1796040194951)
    assert (p["cd"], p["ttms"], p["tp"], p["tv"], p["ab"], p["sid"], p["src"]) == ("KRW-BTC", 1796040194951, 1.5e8, 0.01, "BID", 17960401949510000, "rest-backfill")


def test_binance_trade_maps_to_ws_trade_event():
    e = bb.to_envelope("TTWOBUSDT", {"id": 1840, "price": "237.50000000", "qty": "0.04500000", "time": 1796040194951, "isBuyerMaker": False, "isBestMatch": True})
    p = e["payload"]
    assert (p["e"], p["s"], p["t"], p["p"], p["q"], p["T"], p["E"], p["m"], p["src"]) == ("trade", "TTWOBUSDT", 1840, "237.50000000", "0.04500000", 1796040194951, 1796040194951, False, "rest-backfill")
    assert e["recv_ts"] == 1796040194951


def test_write_chunk_lands_in_event_hour_and_is_sorted(tmp_path: Path):
    envs = [envelope.make("binance", "trades", {"s": "X", "t": 2}, recv_ts=1796040194952), envelope.make("binance", "trades", {"s": "X", "t": 1}, recv_ts=1796040194951)]
    f = write_chunk(tmp_path, "binance", "trades", 1796040000000, 9000, envs, lambda e: (e["recv_ts"], e["payload"]["t"]))
    assert f == tmp_path / "raw/binance/trades/dt=2026-11-30/hour=12/part-1796040000000-9000.jsonl.gz"
    lines = gzip.open(f).read().splitlines()
    assert [envelope.loads(l)["payload"]["t"] for l in lines] == [1, 2]
    assert not list(f.parent.glob("*.tmp"))


def test_binance_next_seq_never_overwrites(tmp_path: Path):
    hour_ms = 1796040000000
    assert bb.next_seq(tmp_path, hour_ms) == 9000
    write_chunk(tmp_path, "binance", "trades", hour_ms, 9000, [], lambda e: 0)
    assert bb.next_seq(tmp_path, hour_ms) == 9001


def test_binance_fetch_hour_pages_until_hour_end(monkeypatch):
    hour = 1796040000000
    calls = []
    def fake_get(path, params):
        calls.append((path, dict(params)))
        if path == "aggTrades":
            return [{"f": 100}]
        fid = params["fromId"]
        if fid == 100:   # 1000건, 마지막이 아직 시간 안
            return [{"id": 100 + i, "time": hour + i, "price": "1", "qty": "1", "isBuyerMaker": False} for i in range(1000)]
        return [{"id": 1100, "time": hour + 1000, "price": "1", "qty": "1", "isBuyerMaker": False},
                {"id": 1101, "time": hour + 3_600_000, "price": "1", "qty": "1", "isBuyerMaker": False}]   # 다음 시 → 제외, 종료
    monkeypatch.setattr(bb, "_get", fake_get)
    trades, n = bb.fetch_hour("X", hour)
    assert n == 3 and len(trades) == 1001 and calls[2][1]["fromId"] == 1100
    assert all(hour <= t["time"] < hour + 3_600_000 for t in trades)


def test_binance_fetch_hour_empty_symbol_costs_one_request(monkeypatch):
    monkeypatch.setattr(bb, "_get", lambda path, params: [])
    assert bb.fetch_hour("X", 0) == ([], 1)


def _fake_upbit(monkeypatch, ticks_ms, today):
    """Upbit 처럼 답한다: 한 요청은 daysAgo 가 가리키는 하루 안에서만, to(그날 HH:MM:SS) 보다 앞선 체결을 최신순으로. to=00:00:00 은 빈 응답(12-31 실측)."""
    from datetime import timedelta
    def fake_get(q):
        day = today - timedelta(days=q["daysAgo"])
        d0 = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000)
        end = d0 + 86_400_000
        if "to" in q:
            h, m, s = map(int, q["to"].split(":"))
            end = d0 + (h * 3600 + m * 60 + s) * 1000
        rows = sorted((t for t in ticks_ms if d0 <= t < end and t < q.get("cursor", 1 << 62)), reverse=True)[:q["count"]]
        return 200, [{"timestamp": t, "sequential_id": t} for t in rows]
    monkeypatch.setattr(bu, "_get", fake_get)
    monkeypatch.setattr(bu, "REQ_INTERVAL", 0)


def test_upbit_fetch_ticks_covers_last_second_of_day(monkeypatch):
    # 12-22 버그: 구간 끝이 23:59:59.x 이면 to=00:00:00 + daysAgo-1 로 물어 빈 응답 → 마지막 1초 유실
    from datetime import date
    midnight = int(datetime(2026, 12, 23, tzinfo=timezone.utc).timestamp() * 1000)
    ticks = [midnight - 5000, midnight - 2500, midnight - 200]
    _fake_upbit(monkeypatch, ticks, date(2026, 12, 24))
    st, out, _ = bu.fetch_ticks("KRW-BTC", midnight - 6000, midnight - 100, today=date(2026, 12, 24))
    assert st == 200 and sorted(t["timestamp"] for t in out) == ticks


def test_upbit_fetch_ticks_spans_midnight(monkeypatch):
    # 자정을 넘는 구간: 끝 날짜만 묻던 탓에 전날분이 통째로 빠졌다
    from datetime import date
    midnight = int(datetime(2026, 12, 23, tzinfo=timezone.utc).timestamp() * 1000)
    inside = [midnight - 3_600_000, midnight - 200, midnight, midnight + 1500]
    _fake_upbit(monkeypatch, [midnight - 7_200_000] + inside + [midnight + 9000], date(2026, 12, 24))
    st, out, _ = bu.fetch_ticks("KRW-BTC", midnight - 3_600_000, midnight + 2000, today=date(2026, 12, 24))
    assert st == 200 and sorted(t["timestamp"] for t in out) == inside
