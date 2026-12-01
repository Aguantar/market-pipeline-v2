# 09. Upbit 체결 REST 백필 - 재접속 공백을 봉투 경로로 메우기 (2026-12-01)

docs/02 §7 #7: Upbit 는 하루 1~7회 WebSocket 을 끊고(서버측 close·ping timeout·30초 무프레임), 끊긴 11~32초의 체결은 **파일에도 없다**. 그 시간대 셀은 거래소 캔들 대조(`int_upbit_reconcile_hourly`, 셀 = 마켓×시간)에서 99% 를 못 넘겨 reconcile_upbit 이 재접속 있는 날마다 실패했다. 복구 수단은 Upbit 공개 REST `GET /v1/trades/ticks` 뿐이다.

## 설계
- **백필 행도 봉투 경로를 그대로 지난다.** 파일 조각 + `envelopes`(Null) → MV → `raw_upbit_trades`. 라이브에만 넣으면 export·rebuild 가 "파일에 없는 행" 을 DIFF 로 잡는다(파일 1순위 원칙, docs/01 §3).
  - 파일: 공백 시작 시각의 `dt=/hour=` 디렉터리에 `part-<gap_from_ms>-9000.jsonl.gz`. 같은 공백 → 같은 이름이라 재실행이 멱등이다. seq 9000 은 수집기 조각(seq 0~)과 구분하는 표식.
  - 봉투: `recv_ts` = 체결 시각(`ttms`). payload 는 REST 필드를 WS SIMPLE 키(`cd·tp·tv·ab·sid·ttms…`)로 옮기고 `"src":"rest-backfill"` 을 붙인다. MV 는 모르는 키를 무시한다. REST 에는 최우선 호가(`bbp·bap·bbs·bas`)가 없어 NULL 로 들어간다 - #2 의 null 가드가 있어 가능했다.
- **공백 단위로 결과를 남긴다**: `mp2.backfill_runs`(gap_from, gap_to, markets, requests, rows_fetched, rows_new, skipped, chunk_path, seconds, status, note).
- **v1 도구(docs/58 §4) 결함 셋 수정**: ① 마켓 목록은 하드코딩이 아니라 ClickHouse 7일 distinct(302개) ② 상장폐지 404 는 건너뛰고 `skipped` 에 기록(KRW-BLUR) ③ 중단되면 `status=partial/failed` 와 사유를 남긴다.
- 한도: Upbit 초당 10·분당 600. 요청 간격 0.13초(≈7.7/s), 429 는 1.5초×n 대기. `upbit_rest` 풀(슬롯 1)로 직렬화. `daysAgo` 는 0~7 만 받으므로 **7일 지난 공백은 못 메운다**(status=failed).
- 코드: `pipeline/backfill_upbit.py`(CLI `--day --dry-run`), `airflow/dags/backfill_upbit_gaps.py`(06:00 UTC, 어제 `collector_gaps` 의 upbit/trades 공백), `clickhouse/ddl/007_backfill.sql`.

## 첫 측정 (ds=2026-11-26, 12-01 10:52~10:56 UTC 수동 CLI)

| 공백(UTC) | 길이 | 요청 | 받은 행 | 새 행 | 초 |
|---|---|---|---|---|---|
| 02:50:02.9 ~ 02:50:24.8 | 22초 | 302 | 513 | 349 | 57.2 |
| 09:37:14.0 ~ 09:37:44.4 | 30초 | 302 | 1,157 | 899 | 58.0 |
| 15:10:36.2 ~ 15:11:06.7 | 31초 | 302 | 696 | 515 | 59.9 |
| **합** | | **906** | **2,366** | **1,763** | **175** |

- "받은 행 − 새 행" = 공백 양쪽 2초 여유(SLACK_MS)에 이미 라이브에 있던 체결. (market, sequential_id) 가 같으면 RMT 가 한 행으로 접는다.
- 요청 수 = 마켓 수(302). 마켓당 1페이지(500건)로 끝났다. **공백 1개 ≈ 1분**, 비용은 공백 길이가 아니라 마켓 수에 비례한다.
- 조각 3개: `dt=2026-11-26/hour=02/part-1795661402935-9000.jsonl.gz`(14,387B), `hour=09/part-1795685834016-9000.jsonl.gz`(29,017B), `hour=15/part-1795705836199-9000.jsonl.gz`(19,022B).

### 효과
| | 전 | 후 |
|---|---|---|
| `int_upbit_reconcile_hourly` 11-26 실패 셀(ratio<99%) | **70** / 6,971 | **1** / 6,971 |
| 11-26 체결량 합 / 거래소 캔들 합 | 99.986% | 100.000% |
| export 재검증 upbit/trades 11-26 | 1,922,187행 (파일 288개) | **1,923,950행 (파일 291개), diff_cells 0, 18.1초** |

남은 1셀은 KRW-BLUR 15시(95.6%): 상장폐지로 REST 가 404 를 돌려 메울 수 없다. 거래소 캔들은 남아 있고 체결 API 만 닫힌 경우라 `assert_upbit_reconcile_no_loss` 는 이 셀 1개로 계속 FAIL 한다 - 상장폐지 마켓을 대조에서 빼는 규칙은 다음 결정.

### 뒤따르는 일
- 백필 뒤 그날의 **컬럼형 Parquet 와 오프사이트 사본이 구식**이 된다(export 00:20·backup 01:20 은 백필 06:00 보다 앞). 11-26 은 export 재실행 → backup_daily 수동(target_date) 으로 Oracle 사본을 갱신했다. 정규 순서를 바꾸는 안(백필을 00:05 로 당기고 export 가 뒤따르게) 은 결정 대기.
- 하루 공백 수(11-24~12-01): 7·6·3·1·0·1·3·3. 백필 전 실패 셀: 84·92·(70→1)·18·0·13·48.

## 교훈
1. **복구 경로도 적재 경로와 같아야 한다.** 라이브 테이블에 직접 넣는 쪽이 쉬웠지만, 그러면 "파일에서 전부 다시 만들 수 있다"(§5 rebuild 23분 17초 전 셀 일치)가 깨진다.
2. **비용 모델을 먼저 재라.** 공백 30초를 메우는 데 302요청·1분. 하루 7회면 7분, 한도의 1/4. 마켓이 1,000개가 되면 다른 설계(공백 시간대에 체결이 있었던 마켓만)가 필요하다 - 지금은 아니다.
3. **못 메우는 것을 기록한다.** 404(상장폐지)·daysAgo>7 은 `skipped`/`status` 로 남겨 "조용히 0행" 과 구분한다. v1 도구는 이 셋을 구분하지 않아 docs/58 에서 사람이 로그를 뒤졌다.
