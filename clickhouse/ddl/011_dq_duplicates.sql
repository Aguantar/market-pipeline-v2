-- 날짜 × 흐름: 중복으로 들어온 행 수 (docs/12 §30).
-- file_rows = 그날의 원문 파일을 파싱한 Parquet 의 행 수(거래소 재전송 · REST 다시 받기의 중복 포함), unique_rows = 그중 고유 키 수(= 라이브 표 FINAL 과 대조를 통과한 값, compaction_runs.out_rows).
-- 원본 표는 ReplacingMergeTree 라 합쳐진 뒤에는 중복이 몇 건이었는지 셀 수 없다. 그래서 export_columnar 가 Parquet 을 만든 직후에 세어 여기 남긴다.
CREATE TABLE IF NOT EXISTS mp2.dq_duplicates_daily
(
    day_utc Date,
    source LowCardinality(String),
    stream LowCardinality(String),
    file_rows UInt64,
    unique_rows UInt64,
    duplicate_rows UInt64,
    computed_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (day_utc, source, stream)
TTL day_utc + INTERVAL 400 DAY;
