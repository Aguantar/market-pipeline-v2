"""수집기 공백 기록(collector_gaps). ClickHouse 없이 돈다."""


def test_record_gap_does_not_share_the_batch_client(monkeypatch, tmp_path):
    """공백 기록은 체결 묶음 INSERT 와 다른 연결로 나가야 한다.
    같은 clickhouse_connect 클라이언트를 쓰면 스레드의 묶음 INSERT 와 겹칠 때
    'concurrent queries within the same session' 으로 거부되고 공백 한 줄이 빠진다 (12-25 06:24, docs/12 §27)."""
    from pipeline.collectors import base

    class Fake:
        def __init__(self): self.inserts = []
        def insert(self, table, rows, column_names=None): self.inserts.append((table, rows))

    batch, gap = Fake(), Fake()
    monkeypatch.setattr(base, "DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(base, "ch_client", lambda: gap)
    s = base.Sink("upbit", "trades", batch)
    s.record_gap("c0", 1_000, 5_000, "stall>30s")
    assert [t for t, _ in gap.inserts] == ["collector_gaps"]
    assert batch.inserts == []
