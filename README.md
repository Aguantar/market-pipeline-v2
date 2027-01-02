# market-pipeline-v2

Upbit·Binance 시세를 웹소켓으로 받아 **불변 파일(JSONL.gz)** 과 **ClickHouse** 두 곳에 쓰고, 파싱은 ClickHouse Materialized View 한 곳에서, 변환은 전부 SQL(dbt)로 하는 파이프라인입니다.
`cdc-realtime-pipeline`(v1: MySQL·Debezium·Kafka·Flink) 을 284일 운영하고 측정한 뒤, 2026-11-20 정전에서 복구까지 3시간 36분(그중 사람 손 1시간 10분)이 든 것을 계기로 다시 만들었습니다.

- 왜 다시 만들었나: `docs/00-v1-stack-consolidated.md` (v1 의 정의·측정·사고·이상 18건(보고서 8건)·결정 총정리, 출처 표기)
- 설계: `docs/01-design.md` (원칙 4, 봉투 계약, 멱등 키, rebuild-from-files 합격선, §10 결정 기록 12항)
- 전·후 비교: `docs/02-v1-v2-comparison.md` (v1 열 채움, v2 열은 7일 관찰 뒤 2026-12-02; §7 관찰 중 발견 11건·수정 11건)
- 변경 연습: `docs/03-schema-version-exercise.md` (거래소 형식이 바뀌면 어디를 어떤 순서로)
- 시간순 기록: `docs/worklog.md`
- 실시간 화면(로그인 없이 보기 전용): [체결 비용](https://grafana.calmee.store/d/mp2-exec-cost) · [수집 품질 · 성능](https://grafana.calmee.store/d/mp2-data-quality) · [작업 운영 (Airflow)](https://grafana.calmee.store/d/mp2-airflow-ops) — 공개 방식과 잠금은 `docs/12-liquidity-cost-draft.md` §25 에 적었습니다.

## 구조

```
Upbit WS ─┐                 ┌─ data/raw/<source>/<stream>/dt=…/hour=…/part-*.jsonl.gz   (원본 봉투, 불변, fsync→rename)
          ├─ 수집기 4 ──────┤
Binance WS┘  (파싱 안 함)   └─ mp2.envelopes (Null) ─MV 4(sql_parse)─▶ mp2.raw_* (ReplacingMergeTree, 자연키)
                                                                          │
                       dbt: staging(FINAL) → 1분 집계(insert_overwrite 일 파티션) → 거래소 대조 → 품질
                                                                          │
  매일 07:00  파일 → 파싱 → 컬럼형 Parquet ─ 라이브 raw 와 (cell, hour) 행수·cityHash64 대조 ─▶ 07:30 Oracle rsync (25일, 로컬 Parquet 30일)
```

- 봉투 = `{source, stream, schema_version, recv_ts, payload(원문)}`. 수집기는 거래소 원문을 그대로 두 곳에 씁니다.
- 파서의 단일 출처는 `pipeline/sql_parse.py`. 라이브 MV·rebuild·컬럼형 내보내기가 같은 SELECT 를 씁니다. `clickhouse/ddl/005_envelopes_mv.sql` 은 그것으로 **생성**된 파일입니다(테스트가 일치를 강제).
- 금액·수량은 JSON 원문 텍스트 → Decimal(20,8). Float 를 거치지 않습니다(v1 교훈: 합계 2e-8 오차).
- 파일이 1순위입니다. "파일에서 전부 다시 만들어 라이브와 셀 단위로 같다" 를 보이는 `pipeline.rebuild` 가 첫 산출물이고, 매일 00:20 의 내보내기가 같은 증명을 하루치로 반복합니다.

## 실행

```
uv venv .venv && uv pip install --python .venv/bin/python websockets clickhouse-connect pyarrow pytest pytest-asyncio dbt-core==1.11.6 dbt-clickhouse==1.10.0
cp .env.example .env                       # CLICKHOUSE_PASSWORD, AIRFLOW_POSTGRES_PASSWORD, AIRFLOW_ADMIN_PASSWORD, AIRFLOW_FERNET_KEY
docker compose up -d                       # clickhouse, 수집기 4, airflow(postgres·init·scheduler·webserver 127.0.0.1:8085)
for f in clickhouse/ddl/*.sql; do docker exec -i mp2-clickhouse clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery < $f; done
.venv/bin/python -m pytest -q              # 단위 19 + 통합(ClickHouse 필요) 3
CH_PASSWORD=… .venv/bin/python -m pipeline.rebuild --from 2026-11-24T00:10:00Z --to 2026-11-24T01:10:00Z   # 파일 → envelopes → MV → 라이브와 셀 대조 (1시간 246만 행 70초)
CH_PASSWORD=… .venv/bin/python -m pipeline.parity --day 2026-11-24                                       # 파이썬 파서 vs SQL 파서 동치
cd dbt && CH_PASSWORD=… ../.venv/bin/dbt build --profiles-dir .                                            # 21/21
```

## 운영

| 무엇 | 어디 | 주기 |
|---|---|---|
| 수집기 상태 | `docker logs mp2-upbit-trades` 의 `[STATS]` (recv/ch inserted/dropped/lag p50·p95) | 30초 |
| Airflow DAG 13 | market_listing(00:10, 종목 마스터 스냅샷) · dbt_hourly(매시 05) · dbt_daily_finalize(00:30) · reconcile_binance(00:40, 실패 셀 REST 백필 포함) · reconcile_upbit(06:35) · health_check(10분) · export_columnar(07:00, 12-02 까지 00:20) · backup_daily(07:30, 12-02 까지 01:20) · alert_canary(07:10, 11-25 추가) · backfill_upbit_gaps(06:00, 12-01 추가) · recompress_raw(09:00, 12-31 추가, 지난 호가 원문 gzip → zstd) · backup_marts(07:40, 12-31 추가, 체결 비용 표 4개의 바깥 사본) · ops_airflow_runs(10분, 01-02 추가, DAG 실행 기록을 ClickHouse 로 옮겨 수집 품질 화면에 표시) | UTC |
| 외부 감시 | `scripts/ops/heartbeat-push.sh` → Oracle cdc-watchdog (세 스트림 모두 0 일 때만 stale, 알림 카나리 26h 부재 → degraded) | 5분 |
| 알림 카나리 | `alert_canary` DAG 가 실제 경로로 Slack 1건 → 마커 → heartbeat → 감시자 (`docs/06`) | 매일 07:10 UTC |
| 관측 지표 | `scripts/observe/collect_metrics.sh` → `mp2.ops_metrics_5m` + CSV (v1 과 같은 단위: 5분 행수, lag p50/p95, 신선도, RSS, 디스크) | 5분 |
| 측정 | `mp2.compaction_runs` (엔진별 하루치 재파싱 시간·메모리·크기), `mp2.pipeline_incidents`, `mp2.collector_gaps`, `mp2.dq_duplicates_daily` (날짜별 중복으로 들어온 행 수) | |
| CD | `~/mp2-bin/mp2-cd`(Go, `cd/`) - GHCR digest 변화 감지 → 수집기 4개 pull·up·검증·롤백. 12-02 부터 `MODE=deploy`, 첫 배포 실측 공백 1.5~3.3초 (`docs/05`) | 5분 |

v2 파이프라인 컨테이너 8개 약 2.2GB(11-24 측정; v1 은 23개 약 10GB), 호스트 전체 약 4GB 입니다. 자원 수치는 `docs/02` 에 있습니다.

## 작업 운영 (Airflow)

수집 뒤의 일(집계, 거래소 값과 대조, 빠진 구간 다시 받기, Parquet 변환, 바깥 백업)은 Airflow DAG 13개가 맡습니다. 실행 기록은 10분마다 ClickHouse 로 옮겨 [작업 운영 화면](https://grafana.calmee.store/d/mp2-airflow-ops)에서 로그인 없이 볼 수 있습니다. Airflow 자체 화면은 실행 버튼과 접속 정보가 있어 공개하지 않았습니다(보기 전용 계정은 따로 있습니다).

![작업 운영 화면](docs/img/grafana-airflow-ops.png)

| DAG 목록 | DAG 하나의 모습 (Binance 대조 → 부족한 칸 다시 받기 → 다시 대조) |
|---|---|
| ![Airflow DAG 목록](docs/img/airflow-dags.png) | ![reconcile_binance](docs/img/airflow-reconcile-binance.png) |

2026-11-24 가동부터 2027-01-02 까지 6,872회 실행 중 100건이 실패로 끝났습니다(성공률 98.5%). 그중 90건이 가동 첫 9일에 났고, 마지막 실패는 12-23 입니다. 실패한 태스크의 로그를 모두 읽어 원인을 나눴습니다.

| 작업 | 건 | 기간 | 원인 | 조치 |
|---|---:|---|---|---|
| 매시 집계 (dbt) | 58 | 11-24 ~ 27 | 매시마다 전 모델·전 테스트를 돌려 ClickHouse 메모리 한도(2.4GiB) 초과 | 매시 실행 대상을 골라 돌리게 수정 |
| 매시 집계 (dbt) | 6 | 12-03 · 05 · 07 | 호가 1분 집계가 메모리 한도 초과 | 일 단위로 통째 다시 쓰는 방식이라 빈 구간 없음을 확인, 이후 재발 없음 |
| Binance 대조 | 8 | 11-25 ~ 12-02 | 대조 테스트가 실제 유실(15 ~ 31칸)을 잡음 | 부족한 칸을 REST 로 다시 받는 단계 추가 |
| Upbit 대조 | 6 | 11-25 ~ 12-01 | 같은 이유(84칸 등) | 공백 다시 받기 DAG 추가 |
| 10분 점검 | 7 | 11-24 | 알림 함수에 넘기는 키 이름 오류(이 1시간 동안 위험 알림 미발송) | 당일 수정, 다음 날 알림 통로 점검 DAG 추가 |
| Parquet 변환 | 6 | 11-25 ~ 27 | 자정 경계 행 때문에 변환 뒤 검증이 거부 | 날짜 경계 처리 수정 뒤 다시 실행 |
| 하루 마감 집계 | 4 | 11-28 ~ 12-01 | 7일치를 통째 다시 계산해 메모리 초과 | 하루치만 계산하게 수정 |
| 바깥 백업 | 3 | 11-24, 12-21 · 22 | 바깥 저장소 여유 부족을 사전 점검이 잡음 | 재압축, 보관 기간 조정 |
| 두 대조 | 2 | 12-23 | 장비를 옮긴 날(약 14.6시간 정지) 분량 | 재기동 뒤 정상 |

성격별로는 메모리 한도가 약 70건, 검증이 실제 문제를 잡아 멈춘 것이 약 25건, 코드 실수가 9건입니다. 같은 실패가 여러 날 이어진 것(매시 집계 3일, 대조 7 ~ 8일)은 알림이 나가지 않았거나 하루 한 번 점검에서야 발견했기 때문이었고, 그래서 알림 통로만 매일 점검하는 DAG(`alert_canary`)를 넣었습니다. 자세한 내용은 `docs/12-liquidity-cost-draft.md` §24 · §26 에 있습니다.

## 디렉터리

```
pipeline/        envelope · filesink(조각 회전·fsync·복구) · chsink(배처) · schema(표·멱등 키) · sql_parse(파서 단일 출처) · parse(파이썬 참조 파서)
pipeline/collectors/  base(Sink·Connection·gap 기록) · upbit · binance
pipeline/rebuild/     파일 → 재구성 → 셀 대조        pipeline/compact.py  하루치 컬럼형 Parquet + 대조        pipeline/parity.py  파서 동치        pipeline/recompress.py  지난 원문 조각 gzip → zstd(해시가 같을 때만 교체)
pipeline/backfill_upbit.py  재접속 공백을 Upbit REST 로 메움 (docs/09)    pipeline/backfill_binance.py  대조 실패 셀을 Binance REST 로 메움 (docs/10)    backfill_common.py  둘의 봉투 경로(조각 + envelopes)
clickhouse/ddl/  001 raw · 002 reference(캔들) · 003 ops(incidents) · 004 compaction_runs · 005 envelopes+MV(생성) · 006 ops_metrics · 007 backfill_runs · 008 market_listing(종목 마스터)
dbt/             staging 4 · intermediate 8(종목 마스터 int_market_status, 체결 비용 int_upbit_exec_cost_1m · int_binance_exec_cost_5m 포함) · marts 5(거래소 간 비교 mart_exchange_cost_daily, mart_market_cost_profile · mart_market_cost_now + 각각의 이력 표, docs/12) · quality 5 · tests
airflow/dags/    위 DAG 13 + mp2_common        airflow/plugins/  ClickHouse hook · Slack 콜백
cd/              main.go - pull 방식 배포기 (docs/05)
spark/           export_day_spark.py - compact 와 같은 입력·출력·검증을 Spark(local) 로. 11-25 1회 실행: ClickHouse 13.5분 vs Spark 87.9분 (docs/08)
grafana/         체결 비용 화면 + 수집 품질 화면(대시보드 3개 + ClickHouse 데이터소스, 127.0.0.1:3000, 바깥은 grafana.calmee.store 보기 전용, docs/12 §13 · §24 · §25)
scripts/         ops/heartbeat-push.sh · observe/collect_metrics.sh
tests/           filesink · parse · chsink(통합) · sql_parse(생성 DDL 일치) · backfill(매핑·조각·페이지)
```

## 지금 상태 (2026-12-02)

**7일 무변경 관찰이 끝났습니다.** 2026-11-25 10:25:33 ~ 12-02 10:25:33 UTC 동안 수집기 4개·ClickHouse·Airflow 를 한 번도 재시작하지 않았고 critical 0건이었습니다. 합격선 8개 중 6개 통과, 2개 미달(호스트 메모리 꼬리 max 5.8GB, 거래소 대조 셀 기준 - Binance 재접속 공백)입니다. 숫자는 `docs/02` §1~§4 의 "v2 7일" 열과 §7 판정에 있습니다. 관찰 중 결함 11건을 찾아 전부 수정했습니다(`docs/02` §7). 12-02 11:28 UTC 에 CD 를 `MODE=deploy` 로 바꾸고 수집기 4개를 GHCR 이미지로 교체했습니다(실제 수집 공백 1.5~3.3초, `docs/05`). 같은 날 Binance 대조 실패 셀을 메우는 REST 백필을 reconcile_binance 에 넣었고(11-30 156 → 0셀, `docs/10`), 종목 마스터로 상폐 마켓의 셀을 "복구 불가" 로 분류해 대조 테스트가 유실만 보게 했습니다(`docs/11`). 다음에 할 것: `exercise/schema-v2` 머지(`docs/03`), 전원 뽑기 리허설.
