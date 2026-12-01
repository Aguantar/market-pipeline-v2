-- Upbit REST 백필 실행 기록 (docs/09). 공백(collector_gaps) 하나 = 한 행. 재실행하면 같은 공백에 새 행이 쌓인다(이력).
CREATE TABLE IF NOT EXISTS mp2.backfill_runs
(
    run_at        DateTime('UTC'),
    source        LowCardinality(String),
    stream        LowCardinality(String),
    gap_from      DateTime64(3, 'UTC'),
    gap_to        DateTime64(3, 'UTC'),
    markets       UInt32,                   -- 조회한 마켓 수
    requests      UInt32,                   -- REST 요청 수
    rows_fetched  UInt32,                   -- 창 안 체결 수(REST)
    rows_new      UInt32,                   -- 라이브에 없던 행 수(삽입 전 대조)
    skipped       Array(String),            -- 404 등으로 건너뛴 마켓
    chunk_path    String,                   -- 쓴 파일 조각
    seconds       Float32,
    status        LowCardinality(String),   -- ok | partial | failed
    note          String
)
ENGINE = MergeTree
ORDER BY (source, stream, gap_from, run_at);
