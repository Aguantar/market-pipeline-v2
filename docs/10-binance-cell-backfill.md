# 10. Binance 체결 REST 백필 - 공백이 아니라 실패한 셀을 메운다 (2026-12-02)

docs/02 §4 "거래소 대조" 는 7일 관찰에서 Binance 가 매일 4~156셀(symbol×hour, ratio<99%) 미달이었다. Upbit 는 docs/09 의 공백 단위 백필로 적용일부터 0셀이 됐지만, 같은 방식을 Binance 에 그대로 옮기면 안 되는 이유가 있었다.

## 결손의 원인은 하나가 아니다 (11-30, 156셀)
| 시간(UTC) | 미달 셀 | 원인 | 공백 단위 백필로 잡히나 |
|---|---|---|---|
| 07시 | 23 | 07:44 planned-reconnect, 두 연결 각 7~9초 | 잡힘 |
| 12시 | 133 | 12:44 심볼 목록 갱신 → resubscribe 재접속 7~10초 **+ 신규 상장 TTWOBUSDT** (12:00:00 상장, 1시간 주기 갱신 전까지 미구독 → 846건 중 768건 결손, ratio 9.2%) | 재접속 공백은 잡히지만 **미구독 44분은 collector_gaps 에 없다** |
| (12-02) | - | CD 배포 재시작 1.5~3.3초 - 수집기는 자기 재시작 공백을 기록하지 못한다(docs/05) | 사람이 넣지 않으면 없다 |

결손의 정의는 어차피 `int_binance_reconcile_hourly` 의 ratio<99% 셀이다. 그러니 **단위를 셀로** 두면 원인을 가리지 않는다.

## 설계
- 입력: 그날 대조 결과의 실패 셀(symbol, hour). 출력: 그 시간 전체의 개별 체결을 거래소에서 다시 받아 자연키 (symbol, trade_id) 로 접는다(RMT). 이미 있던 행은 중복으로 접히고 없던 행만 늘어난다.
- REST(공개, 키 불필요 - 12-02 확인): `aggTrades?startTime&endTime&limit=1` 로 그 시의 첫 개별 체결 id `f` 를 얻고 `historicalTrades?fromId=f&limit=1000` 을 시 끝을 넘을 때까지 넘긴다. 개별 체결(id·price·qty·time·isBuyerMaker)이라 WS `@trade` 와 같은 행이 된다. aggTrades 로 메우면 집계 체결(f~l 묶음)이라 체결 수가 맞지 않는다.
- 가중치: aggTrades 4, historicalTrades 25, 한도 6,000/분. 응답 헤더 `x-mbx-used-weight-1m` 가 4,500 을 넘으면 다음 분까지 쉰다. 7일 실패 셀 기준 하루 191~6,574 → 최악의 날도 1~2분.
- 봉투 경로(docs/09 와 같은 원칙, `pipeline/backfill_common.py` 공유): 조각 `part-<hour_ms>-9NNN.jsonl.gz`(같은 시의 재실행은 seq 를 올려 덮어쓰지 않음 - 줄어든 조각이 export 를 깨지 않게) + envelopes. payload 는 WS 키(e,E,s,t,p,q,T,m,M) + `"src":"rest-backfill"`, E 는 REST 에 없어 T.
- 위치: 별도 DAG 가 아니라 **reconcile_binance 안의 한 단계**. fetch_candles → dbt `run`(모델만) → `backfill_cells` → dbt `build`(모델+테스트) → summarize. 대조가 실패 셀을 찾고, 백필이 메우고, 다시 대조해서 남은 것만 critical 로 알린다. Upbit 는 공백이 reconcile 전에 이미 알려져 있어 06:00 별도 DAG 가 맞았고, Binance 는 실패 셀이 reconcile 의 출력이라 그 뒤에 붙는 게 맞다.
- 기록: `mp2.backfill_runs` 에 시간 단위 1행(markets = 그 시의 실패 심볼 수, skipped = 실패 심볼).
- 코드 `pipeline/backfill_binance.py`(CLI `--day --dry-run`), 테스트 `tests/test_backfill.py`(매핑·조각 이름·seq·페이지 경계, 6개).

## 첫 측정 (ds=2026-11-30, 12-02 수동 CLI)
| 시간(UTC) | 실패 셀 | 요청 | 받은 행 | 새 행 | 초 |
|---|---|---|---|---|---|
| 07시 | 23 | 49 | 8,433 | 180 | 5.9 |
| 12시 | 133 | 345 | 123,462 | 3,755 | 52.5 |
| **합** | **156** | **394** | **131,895** | **3,935** | **58.4** |

- 새 행 3,935 = 백필 전 대조가 센 결손 합(Σ ex_n − ours_n = 3,935)과 **정확히 일치**. 거래소 체결 수(진실값)와 우리 행수가 셀마다 맞아떨어졌다는 뜻이다. 받은 행의 97%는 이미 있던 행(한 시간 통째로 받으니까) → RMT 가 접는다.
- 요청 394 = 셀 156 × aggTrades 1 + historicalTrades 238페이지(= Σ ceil(ex_n/1000)). 가중치 ≈ 6,574, 한도 6,000/분 턱밑이라 12시는 52초 중 일부가 헤더 기준 대기였다. 11-30 은 7일 중 최악의 날이고 다른 날은 191~949 로 10초 안.
- 조각 2개: `dt=2026-11-30/hour=07/part-1796022000000-9000.jsonl.gz`, `hour=12/part-1796040000000-9000.jsonl.gz`.

### 효과 (ds=2026-11-30)
| | 전 | 후 |
|---|---|---|
| ratio<99% 셀 | **156** / 12,753 | **0** |
| TTWOBUSDT 12시 | 78 / 846 (9.2%) | 846 / 846 (100%) |
| `assert_binance_reconcile_no_loss` | FAIL 156 | **PASS** |
| 일 가중 비율 | 99.9%대 | 99.9729% (99~100% 사이 셀의 자잘한 차이는 그대로 - 셀 기준이 합격선) |
| export 재검증 binance/trades 11-30 | 288파일 20,624,515행 | **290파일(+조각 2) 20,628,450행(+3,935), 12,753셀 diff 0, 67초** → backup 수동으로 Oracle 사본 갱신 |

### 뒤따르는 일
- 백필한 날의 컬럼형 Parquet·오프사이트 사본이 구식이 되는 문제(docs/09)는 Binance 에도 같다. 11-30 은 export 재실행 → backup 수동으로 갱신. **정규 순서 제안**: export_columnar 00:20 → 07:00, backup_daily 01:20 → 07:30 으로 옮겨 두 백필(Binance 00:40 안, Upbit 06:00) 뒤에 두기. 결정 대기.
- 수집기가 자기 재시작 공백을 기록하지 않는 문제(docs/05)는 이 셀 단위 백필이 Binance 쪽에서는 흡수한다. Upbit 는 공백 단위라 배포 때 사람이 `collector_gaps` 에 넣고 있다 → 수집기 기동 시 "라이브 마지막 recv_ts ~ 지금" 을 reason=restart 로 기록하는 변경이 후보(전원 뽑기 리허설 전에 있으면 좋다). 결정 대기.


## 교훈
1. **같은 "백필" 이라도 단위는 결손의 모양이 정한다.** Upbit 는 공백 시각이 알려진 사건이라 공백 단위, Binance 는 원인이 셋(재접속·미구독·재시작)이라 결과(실패 셀) 단위.
2. **수집기가 모르는 공백이 있다.** 신규 상장 전 미구독, 배포·전원 공백. 공백 레지스트리(collector_gaps)만 믿으면 이 둘은 영원히 안 보인다. 거래소 진실값과의 대조가 마지막 그물이어야 한다.
3. **미달이 반복되면 테스트를 끄지 말고 메우는 단계를 넣는다.** #10 에서 dbt_hourly 의 대조 테스트를 빼 소음을 줄였고, 여기서는 reconcile 에 복구 단계를 넣어 알림이 "남은 결손" 만 가리키게 했다.
