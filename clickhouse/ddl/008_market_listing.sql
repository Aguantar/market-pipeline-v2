-- 종목 마스터 스냅샷 (docs/11). Airflow market_listing(00:10 UTC) 가 매일 거래소 목록을 적는다.
-- Upbit /v1/market/all?isDetails=true 는 상태 필드가 없어 "목록에 있음" 이 곧 거래 중(status='TRADING'), market_event.warning 만 warning 으로.
-- Binance /api/v3/exchangeInfo 는 status(TRADING·BREAK 등)를 그대로. 목록에서 사라진 마켓 = 상폐로 본다(마지막 observed_date 다음 날부터).
CREATE TABLE IF NOT EXISTS mp2.market_listing
(
    observed_date Date,
    source        LowCardinality(String),
    market        LowCardinality(String),
    status        LowCardinality(String),
    warning       UInt8 DEFAULT 0,
    fetched_at    DateTime('UTC') DEFAULT now()
)
ENGINE = ReplacingMergeTree(fetched_at)
ORDER BY (source, market, observed_date)
TTL observed_date + INTERVAL 400 DAY;
