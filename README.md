# airflow-ridership-pipeline

외부 API에서 매일 데이터를 받아 **raw → curated → mart → 리포트**로 넘기는 Airflow 일일 파이프라인입니다.
S3 데이터레이크와 Athena 조회 구조를 로컬 Docker만으로 재현했습니다.

> 실무에서는 외부 시스템의 일일 수집 배치를 Laravel Queue로 운영했습니다.
> 그때 겪은 문제(날짜 오처리로 하루치 누락, 일부 실패가 전체를 멈추는 문제, 외부 응답 형식 차이, 재처리 시 중복 적재)를
> Airflow로 다시 풀어 본 개인 프로젝트입니다. 회사 코드와 데이터는 포함하지 않았고, 원천은 모의 API입니다.

## 구성

```
mock-api (외부 원천 API 흉내)            Airflow 2.10 (LocalExecutor, Postgres 메타DB)
  GET /v1/ridership?date=&line=   ──>   subway_ridership_daily DAG  (매일 00:30 KST)
  · 일시 503 (FAILURE_RATE)               extract ×9 (호선별 병렬, 재시도 3회, 지수 백오프)
  · 장기 장애 (FAIL_LINES)                   └> check_completeness (누락 호선 확인)
  · 미공개 날짜 404                               └> transform (검증 → Parquet)
  · 날짜 2026/12/01, 숫자 "1,234"                       └> build_marts (집계) └> report

S3 호환 저장소 (SeaweedFS, 버킷 lake)
  raw/ridership/dt=YYYY-MM-DD/line=N.json      호선별 원천 (검증·정규화 후)
  curated/ridership/dt=YYYY-MM-DD/data.parquet 하루치 전체, 행 단위
  mart/{line_daily,station_daily,hourly}/dt=…  리포트·대시보드용 집계
  reports/ridership/dt=…/report.md             일일 리포트

DuckDB  sql/catalog.sql 의 뷰로 dt 파티션을 테이블처럼 조회 (Glue Data Catalog + Athena 역할)
```

| AWS 서비스 | 이 저장소에서 대신 쓴 것 | 바꿀 때 |
|---|---|---|
| MWAA | Docker Airflow 2.10 | DAG 코드는 그대로 |
| S3 | SeaweedFS (S3 API 호환) | Airflow 연결 `lake_s3` 에서 `endpoint_url` 만 제거 |
| Glue Data Catalog + Athena | DuckDB 뷰 + `read_parquet(hive_partitioning)` | 같은 경로로 Glue 테이블 생성, 같은 SQL 을 Athena 에서 실행 |
| Slack·메일 알림 | `output/alerts.log` | `ridership/alerts.py` 의 전송부만 교체 |

## 설계에서 신경 쓴 것

| 문제 | 처리 |
|---|---|
| **처리 날짜** | Airflow 의 `{{ ds }}` 는 UTC 기준이라 KST 00:30 실행분이 하루 앞 날짜로 나옵니다. 데이터 구간 시작 시각을 KST 로 바꿔 날짜를 정합니다 (`lake.target_date`, 테스트 포함). 실행 시각이 아니라 데이터 구간 기준이라 자동 실행은 항상 전날이고, 재처리해도 같은 날짜가 나옵니다. |
| **재시도 대상 구분** | 연결 실패·5xx·미공개(404 not_ready)는 `AirflowException` 으로 재시도합니다. 형식 오류·예상 밖 4xx 는 `AirflowFailException` 으로 재시도 없이 바로 실패합니다. 다시 해도 같은 결과인 오류에 재시도를 낭비하지 않기 위해서입니다. |
| **부분 실패 격리** | 호선별 동적 매핑 태스크(`expand`)라 한 호선이 실패해도 나머지는 raw 에 저장됩니다. 재처리 때는 실패한 호선만 다시 받습니다. |
| **부분 데이터 차단** | `check_completeness` 가 누락을 확인하기 전에는 curated·mart·리포트를 만들지 않습니다. 이번 실행에서 실패한 호선은 예전 raw 파일이 남아 있어도 누락으로 봅니다. |
| **응답 검증** | 응답 날짜(슬래시 형식)를 정규화해 요청일과 비교하고, `meta.count` 와 실제 행 수, 값 범위를 확인합니다. 쉼표 숫자·문자열 시간을 정수로 바꿉니다. |
| **멱등 적재** | 모든 쓰기는 날짜 파티션 덮어쓰기입니다. 같은 날짜를 몇 번 다시 돌려도 결과가 같습니다. |
| **적재 검증** | Parquet 저장 후 다시 읽어 행 수·승차·하차 합계가 원천과 같은지 확인합니다. (키 중복도 확인) |
| **알림** | 재시도를 다 쓰고 최종 실패한 태스크마다 알림을 남깁니다. 알림 처리 중 오류는 흡수해 파이프라인 상태를 바꾸지 않습니다. |
| **자격증명** | S3 키는 Airflow 연결 하나에만 두고, DuckDB 도 그 연결에서 읽습니다. |

## 실행

준비물: Docker (메모리 4GB 이상 권장)

```bash
docker compose up -d --build          # 처음엔 이미지 빌드로 몇 분 걸림
# Airflow UI: http://localhost:8080 (admin / admin)

# 7일치 백필 (날짜 지정 재처리)
docker compose exec airflow-scheduler airflow dags backfill subway_ridership_daily \
  -s 2026-11-25T00:30:00+09:00 -e 2026-12-01T00:30:00+09:00

# 레이크 조회 (Athena 대신)
docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py               # sql/examples.sql 전체
docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py partitions
docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py "SELECT * FROM line_daily LIMIT 5"

# 일일 리포트: output/reports/YYYY-MM-DD.md   알림: output/alerts.log

# 단위 테스트
docker compose exec airflow-scheduler python -m pytest -q /opt/airflow/tests
```

날짜는 실행하는 날 기준으로 어제 이전이어야 합니다. 모의 API 는 오늘 이후 날짜를 "미공개"로 응답합니다.

## 실패와 재처리 시나리오

```bash
# 1) 7호선 원천 장애 상태로 실행
FAIL_LINES=7 docker compose up -d --force-recreate mock-api
docker compose exec airflow-scheduler airflow dags backfill subway_ridership_daily \
  -s 2026-11-30T00:30:00+09:00 -e 2026-11-30T00:30:00+09:00 --reset-dagruns -y
#   → extract[6](7호선) 재시도 후 실패, check_completeness 실패, transform 이후는 upstream_failed
#   → output/alerts.log 에 실패 알림 2건

# 2) 원천 복구 후 실패한 태스크만 재실행
docker compose up -d --force-recreate mock-api
docker compose exec airflow-scheduler airflow dags backfill subway_ridership_daily \
  -s 2026-11-30T00:30:00+09:00 -e 2026-11-30T00:30:00+09:00 --rerun-failed-tasks
#   → 7호선 extract 와 하위 태스크만 다시 실행, 성공한 8개 호선은 다시 받지 않음
```

## 확인한 결과 (2026-12-02, 로컬)

- 7일 백필: 실행 7개, 태스크 91개 성공. 모의 API 일시 오류율 10%에서 추출 63건 중 3건이 재시도로 복구됨 (2회 시도 2건, 3회 시도 1건)
- 같은 7일을 `--reset-dagruns` 로 다시 실행: 파티션마다 3,553행 그대로 (중복 적재 없음)
- 7호선 장기 장애: 7호선만 실패하고 하위 단계가 멈춤, 알림 기록 → 복구 후 `--rerun-failed-tasks` 로 7호선과 하위 태스크만 다시 실행해 성공. 다른 호선 추출의 종료 시각은 바뀌지 않음
- 결과 예시: [docs/sample-report.md](docs/sample-report.md), [docs/sample-alerts.log](docs/sample-alerts.log)
  (알림의 시도 횟수는 같은 실행을 여러 번 리셋하며 테스트해 누적된 값입니다)

| 파티션 | 행 수 | 호선 | 승하차 합계 |
|---|---:|---:|---:|
| 2026-11-25 (수) | 3,553 | 9 | 12,312,724 |
| 2026-11-28 (토) | 3,553 | 9 | 7,365,812 |
| 2026-12-01 (화) | 3,553 | 9 | 12,336,977 |

## 파일

| 경로 | 내용 |
|---|---|
| `dags/subway_ridership_daily.py` | DAG 정의 (추출 → 완결성 확인 → 변환 → 집계 → 리포트) |
| `dags/ridership/source.py` | 원천 API 호출, 재시도 구분, 응답 검증·정규화 |
| `dags/ridership/lake.py` | 레이어 경로 규칙, 처리 날짜 계산, DuckDB S3 연결 |
| `dags/ridership/alerts.py` | 최종 실패 알림 |
| `sql/catalog.sql`, `sql/examples.sql` | 조회용 뷰 정의, 예시 쿼리 |
| `mock_api/server.py` | 외부 원천 API 모의 서버 |
| `tests/` | 응답 검증·날짜 계산 단위 테스트 |
| `scripts/` | 버킷 생성, 레이크 조회, 레이크 초기화, 태스크 로그 확인 |

## 남은 과제

- 실제 AWS(MWAA, S3, Glue, Athena)에서의 배포와 권한(IAM) 설계는 해 보지 않았습니다.
- 파티션이 늘어나면 Glue 크롤러 대신 파티션 프로젝션이나 DAG 에서 파티션을 직접 등록하는 방식을 비교해 볼 계획입니다.
- 데이터 품질 검사를 별도 태스크로 분리하고, 기준을 넘으면 경고만 남길지 실패시킬지 정하는 규칙이 필요합니다.
