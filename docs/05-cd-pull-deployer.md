# 05. CD - pull 방식 배포기 `mp2-cd` (2026-11-25)

## 왜 pull 인가
미니PC 는 공개 IP 가 없고 인바운드를 열지 않는다(SSH 도 WireGuard 안으로 옮기는 중, docs/59 §6 하드닝). GitHub 가 미니PC 로 밀어 넣는(push) 길이 없으니 미니PC 가 5분마다 레지스트리를 보고 끌어온다(pull). GitOps 계열 도구(Argo·Flux·Watchtower)와 같은 방향인데, 컨테이너 4개짜리에 그 도구를 올리는 것은 docs/01 §9 의 "측정 뒤 넣는다" 원칙에 어긋나 **표준 라이브러리만 쓴 Go 바이너리 1개(5.2MB, 250줄)** 로 했다.

## 흐름
```
git push(main) ─CI─▶ test(모든 push) ─▶ changes(pipeline/**·Dockerfile.collector 바뀜?) ─▶ build+push ghcr :latest, :sha-<short>
                                                                                              │
미니PC cron 5분 ─▶ mp2-cd ─▶ GHCR HEAD manifests/latest (익명 토큰, 이미지 안 받음) ─▶ digest 비교(state.json)
     ├─ 같음 → 끝
     ├─ 다름 & MODE=notify → Slack "새 이미지 감지" (12-02 판정 전 기본값)
     └─ 다름 & MODE=deploy → compose pull → up -d --no-deps 수집기 4개 → 75초 뒤 검증 → Slack 결과
                               검증 = 4개 Running + 재기동 뒤 [STATS] inserted>0. 실패 → 이전 이미지 ID 를 같은 태그로 되돌리고 up → Slack "실패+롤백"
```

- 설정 `~/mp2-secrets/cd.env`(600): MODE, SLACK_WEBHOOK_URL, IMAGE, TAG, COMPOSE_FILE, SERVICES, STATE, VERIFY_SEC.
- 상태 `data/logs/cd-state.json`: last_digest / notified_digest / deployed_digest / deployed_at / checked_at. 겹침은 `flock` 으로 막는다.
- 대상은 **수집기 4개만**. ClickHouse·Airflow 는 이 경로로 배포하지 않는다(상태 있는 컴포넌트는 사람이).
- 숫자(배포 때 Slack 에 함께): pull+up 초, 서비스별 첫 STATS 까지 초(= 수집 공백 상한), 전체 초.

## 전제와 순서
- compose 의 수집기 `image:` 는 11-25 에 `ghcr.io/aguantar/market-pipeline-v2-collector:latest` 로 바꿔 **커밋만** 했다. 현재 떠 있는 컨테이너는 로컬 빌드 `mp2-collector` 이미지 그대로다(관찰 중 재시작 금지). 12-02 판정 뒤 `MODE=deploy` 로 바꾸면 다음 digest 변화 때 처음 ghcr 이미지로 교체된다 - 그 첫 배포가 롤백 경로까지 포함한 실측이 된다.
- CI `changes` 잡: docs 커밋마다 수집기가 재배포되는 것을 막는다. `test` 는 모든 push 에서 돈다.
- 롤백 기준은 "검증 실패" 하나다. 배포 뒤 데이터 품질(대조·셀 비교)은 기존 DAG 가 본다.

## 11-25 실측
| 항목 | 값 |
|---|---|
| 바이너리 | 5,218,456 B, 정적, `CGO_ENABLED=0` |
| 단위 테스트 | 2 (설정 파싱·상태 왕복, short) |
| 1회 실행 | 약 1초 (토큰 + HEAD 2 요청) |
| 기준 digest | `a3e6da0e13cd` (13:47:24 UTC, Slack 기준 알림 1건 발송) |
| 배포 실측 | **12-02 11:28 UTC 첫 배포** - 아래 절. 롤백은 아직 실측 없음(검증 실패가 난 적이 없다) |

## 운영
- 켜기/끄기: `cd.env` 의 `MODE` 만 바꾼다(재시작 없음, 다음 cron 에서 반영). 12-02 11:27 부터 `MODE=deploy`.
- 로그 `data/logs/cd.log`. 수동 실행 `/home/calme/mp2-bin/mp2-cd`.
- 다시 빌드: `cd cd && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /home/calme/mp2-bin/mp2-cd .`
- 아직 안 한 것: 배포기 자체의 업데이트(바이너리는 사람이 빌드), ClickHouse·Airflow 이미지, 서명 검증(cosign). 셋 다 이 규모에서 비용 > 효용으로 판단, 필요가 생기면 여기 적는다.

## 12-02 첫 배포 실측 (관찰 판정 뒤)
상황: 컨테이너 4개는 11-25 00:43 로컬 빌드 `mp2-collector`, GHCR `:latest` 는 커밋 8d0c91d 빌드(digest `856a554579f6`). 두 이미지의 수집기 코드는 **바이트 동일**(이미지 안 `pipeline/` 과 HEAD diff 0 - 8016efc 뒤 수집기 파일 변경 없음). 즉 첫 배포는 동작 변경 없는 "이미지 출처 교체" 라 가장 안전한 리허설이다.

절차: `MODE=deploy` 로 바꾸고 state 의 `last_digest` 를 직전 digest(2649e406)로 되돌려 "새 이미지 도착" 과 같은 조건을 만든 뒤 바이너리를 수동 1회 실행.

| 항목 | 값 |
|---|---|
| pull + `up -d --no-deps` 4개 | **4초** (11:28:03 → 11:28:09 새 컨테이너 Started) |
| 첫 STATS 까지(배포기가 보고하는 공백 상한) | upbit-trades 32s / upbit-orderbook 32s / binance-trades 34s / binance-depth 33s (STATS 주기가 30초라 사실상 상수) |
| **실제 수집 공백**(라이브 raw 의 recv_ts 최대 간격, 11:27~11:31) | upbit/trades **2.4초**(11:28:08.300→10.715) / upbit/orderbook 1.5초 / binance/trades 3.3초 / binance/depth 1.7초 |
| 검증 포함 전체 | 81초, 종료 코드 0, Slack "배포 완료" 1건 |
| 파일 | 옛 컨테이너가 열어 둔 조각(seq 2146)은 11:28:08~09 에 닫혀 정상 .gz, 새 컨테이너는 seq 0001 부터. 고아 .tmp 0 |
| 새 컨테이너 첫 2분 | error/warning 0, parse_err 0, dropped 0, poison 0, ch inserted ≈ recv |

- "첫 STATS 32초" 는 측정 해상도가 STATS 주기(30초)에 묶인 값이고 실제 공백은 2~3초다. 배포기 보고를 **첫 수신 프레임 시각**으로 바꾸면 해상도가 올라간다 - 다음 수정 후보.
- 공백 2~3초는 재접속 1회와 같은 크기. 네 공백을 `collector_gaps` 에 `reason='deploy'` 로 적어 두었다(수집기는 자기 재시작 공백을 모른다). upbit/trades 는 12-03 06:00 백필 DAG 가 메운다(docs/09).
- 롤백 경로는 아직 실전 미검증. 검증 실패를 일부러 내는 리허설(예: VERIFY_SEC 을 5초로 줄여 STATS 전에 판정)은 필요할 때 한다.

### 12-02 11:55 두 번째 배포 - 사람 손 없이 끝까지
커밋 `fca353b`(pipeline/ 변경) push 11:54:01 → CI test 11:54:06~37, changes 11:54:07~12, build+push 11:54:40~11:55:05 → cron 11:55:01 의 mp2-cd 가 새 digest `b16819b58fe2` 감지 → pull+up 4초, 새 컨테이너 Started 11:55:07, 검증 81초, Slack 1건. **git push 에서 수집기 4개 교체까지 약 1분 10초**(push 11:54:01 → Started 11:55:07). 실제 수집 공백: upbit/trades 2.0초 / orderbook 1.6초 / binance/trades 2.3초 / depth 1.9초(첫 배포 1.5~3.3초와 같은 크기). 새 컨테이너 error 0·dropped 0·poison 0. 공백 4건은 `collector_gaps` reason='deploy' 로 기록.

이제부터 `pipeline/**`·`Dockerfile.collector` 를 건드린 main 커밋은 곧 배포다. 수집기와 무관한 pipeline 파일(compact·backfill 등)을 바꿔도 이미지가 바뀌므로 재배포된다 - 공백 2~3초를 받아들이거나, CD 가 "수집기가 import 하는 파일만" 비교하게 좁히는 것이 다음 선택지.

### 12-02 ② 재시작 공백 자동 기록
배포 두 번(11:28·11:55)과 11-25 00:43 재배포의 공백을 전부 사람이 `collector_gaps` 에 넣었다. 수집기의 `record_gap` 은 **연결**이 끊긴 공백만 알고, **프로세스**가 끊긴 공백(배포·크래시·정전)은 기동 뒤의 자신이 모른다. 레지스트리에 없는 공백은 백필(docs/09)도 모른다 - 11-25 00시 2셀이 그 결과였다.

수정(`pipeline/collectors/base.py` + `filesink.last_recv_ms`): 기동 시 이 스트림의 **가장 최근 닫힌 조각의 마지막 봉투 recv_ts** 를 읽어, 지금과 1초 이상 차이면 `collector_gaps(conn='startup', reason='restart')` 1행. CH 가 아니라 파일을 보므로 CH 가 늦게 올라오는 정전 복구에서도 값이 맞고, 봉투가 곧 수집 기록이라는 원칙과도 같다. 비용은 조각 1개 gzip 읽기(호가 5분 조각 ~20MB, 1초 안). 테스트 `test_last_recv_ms_reads_newest_closed_chunk`.

이 변경 자체가 pipeline/ 커밋이라 CD 가 자동 배포한다 - 새 컨테이너가 자기 배포 공백을 처음으로 스스로 적는지가 검증이다(아래).

검증(12-02 12:20 세 번째 배포, 커밋 e731915 → CD 자동): 새 컨테이너 4개가 기동하며 스스로 적은 공백과, 라이브 raw 의 recv_ts 최대 간격을 나란히 놓으면

| 스트림 | 스스로 적은 from_ts | 실제 마지막 recv_ts | 적은 길이 | 실제 길이 |
|---|---|---|---|---|
| upbit/trades | 12:20:06.314 | 12:20:06.314 | 1.75초 | 1.86초 |
| upbit/orderbook | 06.841 | 06.841 | 1.46초 | 1.56초 |
| binance/trades | 06.843 | 06.843 | 2.21초 | 2.47초 |
| binance/depth | 06.850 | 06.850 | 1.48초 | 1.71초 |

from_ts 는 네 스트림 모두 **밀리초까지 일치**(파일의 마지막 봉투 = 라이브의 마지막 행). to_ts 는 "기동 시각" 이라 첫 프레임 수신보다 0.1~0.26초 이르다 - 백필이 공백 양쪽에 2초 여유(SLACK_MS)를 두므로 덮인다. 이로써 배포·크래시·정전 공백이 사람 없이 레지스트리에 들어가고, upbit/trades 는 다음 날 06:00 백필이 메운다. 사람이 넣은 'deploy' 행 9건은 그대로 두었다(기록).
