# 02. v1 ↔ v2 전·후 비교

작성 2026-11-24. v1 열은 전부 채웠고(출처 표기), v2 열은 7일 관찰 판정일(**2026-12-02 10:25:33 UTC, 11-25 마지막 수정 커밋 + 7일**; 원래 12-01 02:29 였으나 §7 의 수정으로 재시작)에 채운다. v2 "첫날" 열은 11-24 03:02 UTC 한 스냅샷이며 참고값이다.

같은 단위로 재기 위해 v2 에도 5분 관측기를 뒀다: `scripts/observe/collect_metrics.sh`(호스트 cron 5분) → `mp2.ops_metrics_5m` + `~/pipeline-observation/mp2_metrics_5m.csv`. v1 은 `~/pipeline-observation/metrics_5m.csv`(21,663행, 2026-09-09 04:58 ~ 11-23 11:15 UTC, 75일). 관측기는 읽기만 하며 파이프라인 경로를 바꾸지 않는다(관찰 시계 유지).

## 0. 비교 전에 알아야 할 단위 차이

| 항목 | v1 측정 | v2 측정 | 비교 가능? |
|---|---|---|---|
| 체결 "지연" | `now() - trade_ts` 를 ClickHouse 에 **적재된 행** 기준으로 5분마다 (이벤트 → 조회 가능, Debezium·Kafka·Flink·JDBC 배치 포함) | `recv_ts - trade_ts`(이벤트 → 수집기 수신)와 `freshness`(스냅샷 시각 − 표의 max(recv_ts), 적재 신선도) 둘 | 직접 비교는 **v1 e2e ↔ v2 lag + freshness** 합으로. v2 는 수집기 → CH 사이에 Kafka/Flink 가 없어 배처(500행/1초) 만 끼어 있다 |
| 호가 e2e | 수집기 → Kafka → Flink → CH 적재 후 `now() - ts` | 같은 방식의 lag + freshness | 같음 |
| 음수 lag | 없음(적재 시각 기준) | 호가 −2ms·depth −12ms 가 나온다 = 거래소 서버 시각이 우리 수신 시각보다 늦음(시계 오차). 결함이 아니라 측정 한계. 체결은 거래소가 체결 시각을 찍고 전파하므로 +46ms | 비교할 때 "지연 ≈ 0" 으로 읽는다 |
| 5분 행수 | Upbit 체결·호가만(Binance 는 별도 열 없음) | 4 스트림 | Upbit 두 스트림만 비교 |
| 호가 행 정의 | 스냅샷 1행(15호가 배열 → best 4필드 + 배열) | 스냅샷 1행(15호가 배열 전체를 Decimal 배열로) | 행 수는 비교 가능. **v2 는 300마켓 전부 orderbook.15**, v1 은 09-09 이후 287~300마켓 → 같은 수준 |
| 메모리 | 컨테이너 RSS 합(docker stats), ClickHouse 는 `MemoryTracking` | docker stats RSS | 같음 |

## 1. 지연·처리량

| 지표 | v1 (75일 5분창 분포) | v1 (관찰 주간 docs/14) | v2 첫날 스냅샷 (11-24 03:02 UTC) | v2 7일 (11-25 10:25 ~ 12-02 10:25 UTC, 5분 샘플 2,016) | 합격선 (docs/01 §5) |
|---|---|---|---|---|---|
| Upbit 체결 e2e p50 | 중앙값 **1.11s**, p95 1.23s | - | lag p50 **46ms** + freshness 573ms | lag p50 중앙값 **62ms**, freshness 중앙값 636ms(p95 1,190ms) | - |
| Upbit 체결 e2e p95 | 중앙값 **2.20s**, p95 2.27s, max 532s(백필 창) | 평균 2.16s, max 3.78s | lag p95 **113ms** | lag p95 중앙값 **81ms**, p95 197ms. 3초 초과 샘플 3/2,016(접속 스냅샷 꼬리, lag_max 1.9h) | ≤ 3s **통과** |
| Upbit 호가 e2e p50 | 중앙값 **856ms**, p95 1,054ms | - | lag p50 −2ms, freshness 72ms | lag p50 중앙값 **17ms**, freshness 중앙값 567ms(p95 1,037ms) | - |
| Upbit 호가 e2e p95 | 중앙값 **1,925ms**, p95 1,983ms. 월별 중앙값 09월 1,936 / 10월 1,951 / 11월 1,942 (완전히 평평 = 배치 창이 결정) | 중앙값 1.95s, max 2.01s | lag p95 **11ms** | lag p95 중앙값 **28ms**, p95 45ms. 2초 초과 0 | ≤ 2s **통과** |
| Upbit 체결 5분 행수 | 중앙값 **5,590**(18.6/s), p95 16,329, max 212,254(백필) | 피크 KST 09시 59.4/s | **9,453**(31.5/s, 221마켓) | 중앙값 **5,671**(18.9/s), p95 15,514, max 46,571 | - |
| Upbit 호가 5분 행수 | 중앙값 **63,975**(213/s), p95 111,409, max 328,493 | 177~276/s | **92,434**(308/s, 300마켓) | 중앙값 **61,301**(204/s), p95 108,788, max 204,783 | - |
| Binance 체결 5분 행수 | (열 없음) 09-21 14시 KST 16,136/분 = 269/s | | **88,990**(297/s, 469심볼) | 중앙값 **55,969**(187/s), p95 131,644, max 366,111 | - |
| Binance depth 5분 행수 | (열 없음) 정상 ~49,000/82분 ≈ 50/s (docs/58) | | **24,951**(83/s, 10심볼) | 중앙값 **20,519**(68/s), p95 24,636, max 27,420 | - |
| 마켓 수 | 체결 중앙값 204 / 호가 294(max 302) | 287~299 | 체결 221 / 호가 300 / Binance 469 / depth 10 | 7일 distinct: 체결 303 / 호가 303 / Binance 535 / depth 19(상위 10 교체 누적) | - |

v1 의 "지연 2초" 는 자원 부족이 아니라 producer 2초 배치 + Flink JDBC 싱크 2~3초 배치 창의 합이었다(docs/14 §6, docs/23 §4). v2 는 그 두 단을 없앴으니 e2e 가 1초 아래로 내려오는 것은 **설계상 당연한 결과**이고, 비교의 의미는 "7일 동안 그 수준이 유지되는가·꼬리(p95·max)가 어디까지 튀는가" 에 있다.

## 2. 자원

| 지표 | v1 | v2 첫날 | v2 7일 | 합격선 |
|---|---|---|---|---|
| 컨테이너 수 | **26**(docs/23 §1) | **8**(clickhouse, 수집기 4, airflow 3) | 8, 재시작 0회(7개 전부 RestartCount 0) | - |
| 호스트 used(15GB 중) | ≈10GB(10-25 README), 종료 후 2.9GB(docs/59 §5) | **4.0GB**(관측 포함, 다른 서비스 공존) | 중앙값 **4.1GB**, max **5.8GB** | ≤ 5GB **꼬리 미달**(중앙값은 통과, 다른 서비스 포함 수치) |
| ClickHouse RSS | 75일 중앙값 **0.86GiB**, p95 1.05, max 2.56; 한도 1.75G(768M→1280M→1.75G 세 번 상향) | **1.08GB**(한도 3G) | 중앙값 **841MB**, p95 1,180MB, max 1,890MB | - |
| 수집기 RSS | producer·orderbook·binance·depth 각 256M 한도, 실측 미기록 | 27 / 48 / 107 / 34 MB | max 107 / 73 / 177 / 63 MB (한도 256·384·384·256) | - |
| Kafka+ZK+Connect+Flink | ≈ 649 + 190 + ~900 + 915(TM) MB (docs/60) | **0** | 0 | - |
| 이미지 | kafka·zk·connect·flink·mysql·clickhouse·airflow·grafana (수 GB) | mp2-collector 241MB, mp2-airflow 2.17GB, clickhouse 1.29GB, postgres 392MB | 변동 없음 | - |
| 메모리 한도 상향 사건 | ClickHouse 3회, Flink TM 1→2g | 0 | **0** | 0 **통과** |

## 3. 저장

| 지표 | v1 | v2 (11-24 실측) | v2 7일 | 비고 |
|---|---|---|---|---|
| 원본 보존 형태 | Kafka 로그(체결 7일·호가 24h·binance 3일) + ClickHouse(orderbook_raw 7일 TTL) - **원본은 보존 안 됨**, 재처리 = Kafka 재소비 | 봉투 JSONL.gz(불변 파일) + 컬럼형 Parquet 일 1회 → Oracle 14일 | 7일 모두 유지. Oracle 사본 11-24~12-01 8일 × 4파일 | v2 원칙 §1-1 |
| 원본 일 증가 | Kafka 브로커1 +0.4~0.7GB/일, 플래토 15GB (docs/14) | JSONL.gz **≈7.9GB/일**(호가 913MB/3h 가 86%) | 일 4.6~8.5GB, 평균 **6.1GB**(11-25~12-01, 거래량에 따라) | Oracle 32GB 여유 → 컬럼형 Parquet 로 오프사이트 |
| 압축률 (CH, 압축 전/후) | orderbook_raw **14.4:1**, crypto_trades 4.4:1, binance_trades 4.5:1 | raw_upbit_orderbook **14.45:1**, raw_upbit_trades 4.3:1, raw_binance_trades 5.06:1, raw_binance_depth 2.44:1 | 12-02 전체: 호가 **15.21:1**, Upbit 체결 4.06:1, Binance 체결 4.92:1, depth 2.46:1 (raw 4표 압축 14.7GiB) | 같은 열 구성이면 같은 압축률 - 엔진이 아니라 데이터가 정한다 |
| 봉투 Parquet vs gzip JSONL | - | 호가 2.41×, 체결 1.07~1.12×, depth 1.02× (payload 가 문자열이라) | - | §10 #4 결정 근거 |
| 컬럼형 Parquet 일 크기 | 호가 Parquet 일 1파일 ~700MB(backup_daily) | 11-25 00:20 첫 export 뒤 채움 | 일 1.5~2.6GB, 평균 **1.95GB**(원본의 0.32). export 평균 호가 583초·depth 88·Binance 체결 60·Upbit 체결 19 = **12.5분/일**, 피크 메모리 603MB | |
| 백업 검증 | rsync dry-run 0 + Backup Freshness(docs/51) | rsync dry-run 0 + SHA256 + export 때 라이브 셀 대조 | backup_daily 9/9 success. 11-26 백필 뒤 Parquet 재export → 사본 갱신 SHA 일치 | |
| 복원(하루치) | 네이티브 BACKUP 복원 3분27초(28.84GiB) / Parquet 21.1M행 63초 | **rebuild 하루치 23분 17초**(11-25 실측, 55.5M행·27,117셀 전부 일치; 호가 1,116초가 80%). 1시간 창 70초 | 23분 17초(재측정 없음) | 합격선 ≤45분 **통과** |

## 4. 정확성·내구성·복구

| 지표 | v1 | v2 첫날 | v2 7일 | 합격선 |
|---|---|---|---|---|
| 거래소 대조(시간 캔들 vs 적재) | 관찰 주간 6일 연속 100%(docs/14), 평시 Binance 99.97% | 11-25 00:40(Binance)·06:35(Upbit) 첫 자동 실행 | Upbit 일 비율 99.98~100%, 셀 <99% 는 7일 중 5일(92·70·18·13·48셀 / ~7,000) - 재접속·재배포 공백 시간대. 12-02 REST 백필(docs/09) 뒤 **1·1·1·0·0셀**, 남은 셀은 전부 상장폐지 KRW-BLUR → 종목 마스터(docs/11)로 `unrecoverable` 분류, 테스트는 유실(below)만 봄 → 11-25~12-01 **전부 PASS**. 11-24(관찰 창 밖)는 REST 창 만료로 83셀 영구 결손. **Binance 매일 4~156셀 미달**(재접속 공백 + 신규 상장 미구독) → 12-02 셀 단위 REST 백필(docs/10): 11-30 **156 → 0셀**, 새 행 3,935 = 결손 합. 이후 reconcile_binance 안에서 매일 자가 복구 | 일 100%, 셀 ≥ 99% **관찰 창은 미달, 12-02 부터 두 거래소 모두 복구 경로 있음** |
| 파일 ↔ 라이브 셀 대조 | 해당 없음(원본 파일 없음) | 1시간 창 2,248셀 일치(11-24 02:3x), 6분 창 991셀·898셀 일치 | 7일 × 4스트림 **28/28 verified**(11-26 자동 1회는 #9 전 실패 → 재실행 일치) | 전 셀 일치 **통과** |
| 재처리 결정성 | **비결정 잡 2개**(OrderBookReconstructor processing-time 타이머, Upbit 1분 창 watermark skew - docs/58 §5) | 파싱은 SQL 한 곳, 집계는 `insert_overwrite` 일 파티션 → 두 번 돌려도 같은 결과(dbt 1차에서 확인) | export 재실행 3회(11-26)·rebuild·Spark 가 같은 셀 해시 | - |
| 중복 처리 | ReplacingMergeTree + FINAL (sequential_id 충돌 유실 1회, docs/13) | ReplacingMergeTree(자연키) + FINAL 은 staging 에서만 | 재접속 재전송·백필 중복 전부 RMT 가 접음(#6 검증 의미 정정 뒤 거짓 DIFF 0) | - |
| 수집기 재연결 | 관찰 주간 2회/주(서버측 close) | `collector_gaps` 1시간 1건(호가, 03:02 시점) | 7일: Upbit 체결 16·호가 14(1011 ping timeout 9, 1001 going-away 8, stall 9, 무close 4, 최대 31초), Binance 체결 20·depth 26(planned-reconnect 12, resubscribe 32, 최대 11초). Upbit ≈2.3회/일 = v1 2회/주의 8배 | - |
| 정전 복구 | **복구 3시간 36분(사람 1시간 10분)**: CH 0B 파트 크래시 루프 → 임시 설정, Flink HA 없음 → 수동 재제출 4잡, Kafka 절단 21파티션, REST 백필 195,657행, SQL 재계산 23,574행 (docs/58) | 미실험 - compose restart + 불변 파일(fsync·rename) + MV 가 설계상 답. **전원 뽑기 리허설은 관찰 종료 뒤** | 미실험(관찰 뒤 리허설) | 자동, 사람 0분 |
| 조용한 정지 | 16일(docs/44), 백업 7일 침묵(docs/51) | health_check 10분 + Oracle 감시자 heartbeat 5분(세 스트림 모두 0 일 때 stale) | health_check **1,012/1,012 success**, critical 0, warning 1(12-02 09:20 재접속 3회/h), 카나리 7/7 | 7일 무사고 **통과** |

## 5. 운영 복잡도

| 지표 | v1 | v2 |
|---|---|---|
| 데이터 경로 단 수 (체결) | WS → producer → MySQL → Debezium → Kafka → Flink → CH (6단) | WS → 수집기 → 파일 + CH envelopes → MV (2단) |
| 상태를 가진 컴포넌트 | MySQL, Kafka, ZK, Flink 체크포인트, CH, Airflow PG | CH, Airflow PG (+ 파일) |
| 알아야 할 설정 면 | Kafka 보존·ISR·오프셋 커밋, Flink 체크포인트·watermark·idleness, Debezium 스냅샷 모드, JDBC 배치 | 봉투 형식, MV SELECT, 배처 500/1s, dbt 파티션 |
| DAG 수 | 11 | 9 (+alert_canary·backfill) |
| dbt 모델 | 다수(v1 README) | 15 + 테스트 6 |
| 문서 | docs 01~60 | 00~02 + worklog |

## 6. 12-02 에 채울 것 (절차)

1. `mp2.ops_metrics_5m` 에서 **11-25 2026-11-25 03:10:23 ~ 12-02 2026-11-25 03:10:23 UTC**(재시작 창) 구간으로 §1·§2 의 v2 열 계산(중앙값·p95·max). 쿼리는 아래.
2. `compaction_runs`·`backup_daily` 로그로 §3 컬럼형 Parquet 일 크기·export 소요 평균.
3. `dq_*_reconcile_daily` 7일분으로 §4 대조율.
4. `pipeline_incidents`·`collector_gaps` 7일 합계.
5. 미달 항목은 숫자 그대로 적고 원인은 별도 절. **합격선 맞추려고 측정 창을 바꾸지 않는다.**

```sql
SELECT stream,
       quantile(0.5)(lag_p95_ms) lag_p95_median, quantile(0.95)(lag_p95_ms) lag_p95_p95, max(lag_max_ms) lag_max,
       quantile(0.5)(freshness_ms) fresh_median, quantile(0.95)(freshness_ms) fresh_p95,
       quantile(0.5)(rows_5m) rows_median, quantile(0.95)(rows_5m) rows_p95,
       max(container_mem_mb) mem_max, sum(gaps_1h > 0) snapshots_with_gap
FROM mp2.ops_metrics_5m
WHERE ts BETWEEN '2026-11-25 10:25:33' AND '2026-12-02 10:25:33' AND stream != 'host'
GROUP BY stream ORDER BY stream;

SELECT quantile(0.5)(ch_mem_mb), quantile(0.95)(ch_mem_mb), max(ch_mem_mb), max(host_used_mb), min(disk_free_gb), max(raw_dir_gb), max(parquet_dir_gb)
FROM mp2.ops_metrics_5m WHERE stream = 'host' AND ts BETWEEN '2026-11-25 10:25:33' AND '2026-12-02 10:25:33';
```

## 7. 관찰 중 발견 (11-24 02:29 ~ 11-25 00:43 UTC, 첫 22시간)

"7일 무변경" 은 첫날에 깨졌고, 그게 관찰의 목적이었다. 발견 11건, 11건 수정(11-25 ~ 12-01). 시계는 11-25 10:25:33 UTC 그대로(#7·#9·#10·#11 은 수집기·CH·Airflow 재시작 없음). 원본 파일은 전부 무사했고, 하루 고유 키 2,259,064 = ClickHouse FINAL 2,259,064 로 **손실 0** 이 확인됐다.

| # | 발견 | 영향 | 잡은 수단 | 조치 |
|---|---|---|---|---|
| 1 | health_check → Slack 경로 `KeyError('name')` (v1 플러그인 계약 불일치) | 05:10~06:10 critical 7건 미발송, DAG 7회 실패 | 11-25 점검에서 DAG 실패 이력 | **수정**: 키 매핑, 테스트 발송 HTTP 200 |
| 2 | Upbit 체결 `"bbp":null` 1건 → `toDecimal128('null')` 예외 → 500행 배치 거부 → 큐 머리 차단 | CH 적재 **79분 정지**(05:05~06:24), 1,500행 드롭(파일엔 있음) → 00:55 파일 재투입으로 복구. "04시 273행 결손" 은 파일 중복(재접속 재전송)으로 판명, 손실 아님 | health_check critical(incidents), 수집기 STATS, 파일 vs CH 셀 대조 | **수정**: MV null 가드(0.34초 무중단 교체) + 배처 독 행 격리(이분 → 단건 격리) |
| 3 | Binance depth 심볼 목록을 순서까지 비교 → 순위만 바뀌어도 재접속 | 시간당 6~10초 공백 ×4회/일 | collector_gaps + 로그 `+[] -[]` | **수정**: 집합 비교 |
| 4 | export 검증이 Parquet 를 되읽을 때 배열을 `Array(Nullable)` 로 추론 → cityHash64 불일치 | depth 242/242·orderbook 7,219 셀 거짓 DIFF, 데이터는 행수·해시(CAST 후) 일치 | 첫 자동 export_columnar(11-25 00:20) | **수정**: `schema_inference_make_columns_nullable=0` |
| 5 | export INSERT 실패 뒤 부분 Parquet 가 남고 backup 이 그대로 복사 | 부분 파일 4개(2.3GB)가 백업 대상 디렉터리에 | #2·#4 조사 중 | **수정**: `.tmp/` 에 쓰고 검증 통과 뒤 rename, 실패 시 삭제. 4개는 격리 |
| 7 | Upbit 재접속 7~16회/일(v1 관찰 주간 2회/주). 서버측 close·ping timeout·30초 무프레임. 공백 11~32초의 체결은 파일에도 없음 | 11-24 reconcile_upbit 84/12,611셀 <99%(재접속 5개 시간대와 일치) → DAG 실패 | 거래소 캔들 대조(dbt 테스트) | **수정(12-01)**: Upbit REST 백필을 봉투 경로(파일 조각 + envelopes)로 - 11-26 공백 3개 906요청·1,763행·175초, 실패 셀 **70 → 1**(상장폐지 KRW-BLUR, 404), export 재검증 diff 0 (`docs/09`). 재접속 원인은 Upbit 쪽(Binance 0회) |
| 8 | reconcile 두 DAG 의 `summarize` 도 `component` 키로 알림 호출(#1 의 누락 2곳) | 06:46 critical 미발송 | DAG 실패 이력 | **수정**: name 키. 호출처 3곳 전부 확인 |
| 9 | export 가 `dt=그날` 파일만 읽어 **날짜 경계 행**(23:59 이벤트가 00:00 수신 - Upbit 1·호가 4행, 거래소 시계가 앞서 00:00:00.001 이벤트가 23:59:59.999 수신 - Binance 9행)을 빠뜨림 | 11-25 0/4·11-26 1/4 export 실패 → 오프사이트 Parquet 2일 결손 | export 셀 대조(검증이 맞게 잡음) | **수정(11-27)**: 전날 hour=23·다음날 hour=00 조각도 읽고 이벤트 시각으로 거름 |
| 10 | dbt_hourly 가 select 없는 `build` 로 거래소 대조 테스트까지 실행 | #7 공백이 있는 날마다 매시간 failed(11-25~27 57회) + Slack | DAG 실패 이력 | **수정(11-27)**: staging + 1분 집계만, 대조는 reconcile DAG, dq 는 finalize |
| 6 | 거래소가 재접속 뒤 같은 체결을 다시 보내 파일에 중복(하루 2,290행) → export Parquet 셀 행수 > 라이브 FINAL | 재접속 있는 날은 export 가 거짓 DIFF 로 실패 | 재투입 뒤 파일 vs CH 고유 키 대조 | **수정**: 출력은 파싱한 그대로 두고 **검증을 라이브와 같은 의미**로 - 키별 마지막 수신본(`argMax(hash, recv_ts)`)만 센다(호가는 같은 키로 내용이 다른 스냅샷도 와서 단순 중복 제거로는 부족했다). 출력에서 중복 제거(LIMIT BY·GROUP BY)는 호가 23M 행에서 메모리 한도를 세 번 넘어 포기 |
| 11 | `dq_ingest_daily` 가 매일 **7일치 스테이징 전체**(호가 1.2억 행)를 table 로 재계산 → 메모리 한도 2.4GiB 초과 | dbt_daily_finalize 11-27~30 **4일 연속 실패**(dq 만, 집계·마감은 성공) | 12-01 점검에서 DAG 실패 이력 | **수정(12-01)**: incremental insert_overwrite, `run_date` 하루치 파티션만. 11-24~30 7일 재생성 |

### 12-02 판정 (관찰 종료)
7개 컨테이너 재시작 0회로 7일 완주. 합격선 8개 중 **통과 6**(e2e 두 스트림, 한도 상향 0, rebuild, 셀 대조, 무사고), **미달 2**: 호스트 used 꼬리(max 5.8GB, 중앙값 4.1GB) 와 거래소 대조 셀 기준(Upbit 는 백필 적용일부터 0셀, Binance 는 판정 당일 셀 단위 백필을 넣어 11-30 156 → 0셀, docs/10). 정전 복구는 미실험. 관찰 중 코드 변경 4건(#7·#9·#10·#11)은 데이터 경로 컨테이너를 건드리지 않아 시계를 유지했다. 숫자는 §1~§4 의 "v2 7일" 열.

교훈: ① "파일 1순위" 는 손실을 막았지만 **CH 적재 경로의 독 행 한 건이 스트림 전체를 멈추는 것**은 설계가 아니라 측정이 알려 줬다. ② 알림 경로는 **실제로 한 번 울려 봐야** 믿을 수 있다(v1 코드 재사용이 계약 불일치를 숨겼다). ③ 검증 코드도 틀릴 수 있다 - 거짓 DIFF 를 "데이터 손실" 로 읽지 않으려면 행수와 해시를 따로 본다.

## 출처

- v1 5분 관측: `~/pipeline-observation/metrics_5m.csv`(v1 `scripts/observe/collect_metrics.sh`), 통계는 2026-11-24 계산. 체결 lag 열은 600초, 호가 e2e 는 60초 초과 값(백필·재시작 창)을 뺀 분포. `c_reconnects` 열은 누적 카운터가 리셋·오염되어 75일 합계는 쓰지 않았다(관찰 주간 docs/14 값 사용).
- v1 문서: `cdc-realtime-pipeline/docs/14`(관찰 주간), `23`(부하 실험), `58`(정전 복구), `59`(종료), `60`(스택 fact sheet).
- v2: `mp2.ops_metrics_5m`, `system.parts`, `docker stats`, `du`, `docs/worklog.md` 11-24 항목.
