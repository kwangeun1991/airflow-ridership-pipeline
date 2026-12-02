"""
지하철 호선별·역별·시간대별 승하차 일일 파이프라인.

매일 00:30(KST)에 전날 데이터를 처리한다.
    extract (호선 9개 병렬, 재시도) ─> check_completeness ─> transform ─> build_marts ─> report
"""
from __future__ import annotations

import json
import logging
import os
from datetime import timedelta

import pendulum
import pyarrow as pa
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context
from airflow.utils.trigger_rule import TriggerRule

from ridership import lake
from ridership.alerts import on_task_failure
from ridership.source import fetch_line

log = logging.getLogger(__name__)

LINES = list(range(1, 10))
API_URL = os.environ.get("RIDERSHIP_API_URL", "http://mock-api:8000")


@dag(
    dag_id="subway_ridership_daily",
    description="지하철 승하차 원천 API → raw → curated(Parquet) → mart → 일일 리포트",
    # 12/02 00:30 실행분의 데이터 구간은 12/01 00:30 ~ 12/02 00:30 이다. 처리 날짜는 구간 시작일(KST)로 정한다.
    # 실행 시각이 아니라 데이터 구간으로 날짜를 정하므로, 자동 실행은 항상 전날이고 재처리해도 같은 날짜가 나온다.
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Seoul"),
    # 지난 날짜는 자동으로 몰아서 돌리지 않고, 필요할 때 backfill 로 날짜를 지정해 재처리한다.
    catchup=False,
    max_active_runs=2,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(seconds=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=1),
        "on_failure_callback": on_task_failure,
    },
    tags=["ridership", "daily"],
    doc_md=__doc__,
)
def subway_ridership_daily():

    @task(map_index_template="{{ line_label }}")
    def extract(line: int, data_interval_start=None) -> dict:
        """한 호선을 받아 raw 레이어에 저장한다. 호선별로 따로 실패·재시도한다."""
        get_current_context()["line_label"] = f"{line}호선"
        ds = lake.target_date(data_interval_start)
        data = fetch_line(API_URL, ds, line)
        key = lake.raw_key(ds, line)
        # 같은 날짜를 다시 받으면 같은 키에 덮어써서 중복 적재가 생기지 않는다.
        lake.s3().load_string(json.dumps(data, ensure_ascii=False), key, lake.BUCKET, replace=True)
        log.info("%s호선 %s행 저장: s3://%s/%s", line, data["meta"]["count"], lake.BUCKET, key)
        return {"line": line, "rows": data["meta"]["count"]}

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def check_completeness(data_interval_start=None) -> None:
        """추출이 모두 끝나면(성공·실패 무관) 누락 호선을 확인한다. 누락이 있으면 이 태스크를 실패시켜 하위 단계를 멈추고 알린다."""
        ds = lake.target_date(data_interval_start)

        # 1) 이번 실행에서 실패한 호선. 예전 실행의 raw 파일이 남아 있어도 이번에 갱신하지 못했다면 누락으로 본다.
        dag_run = get_current_context()["dag_run"]
        failed = sorted(
            LINES[ti.map_index]
            for ti in dag_run.get_task_instances(state=["failed", "upstream_failed"])
            if ti.task_id == "extract" and ti.map_index >= 0
        )
        # 2) 레이크에 파일 자체가 없는 호선.
        keys = lake.s3().list_keys(lake.BUCKET, prefix=lake.raw_prefix(ds)) or []
        loaded = {int(k.rsplit("line=", 1)[1].split(".")[0]) for k in keys}
        missing = sorted(set(LINES) - loaded)

        if failed or missing:
            raise AirflowFailException(
                f"{ds} 이번 실행 실패 호선 {failed}, 파일 없는 호선 {missing}. "
                "원천 복구 후 실패한 태스크만 다시 실행하세요 (backfill --rerun-failed-tasks 또는 UI 에서 Clear)."
            )
        log.info("%s 전체 %s개 호선 적재 확인", ds, len(LINES))

    @task
    def transform(data_interval_start=None) -> dict:
        """raw 호선 파일을 합쳐 검증한 뒤 curated 파티션(dt=ds)을 덮어쓴다."""
        ds = lake.target_date(data_interval_start)
        hook = lake.s3()
        keys = sorted(hook.list_keys(lake.BUCKET, prefix=lake.raw_prefix(ds)) or [])
        if not keys:
            raise AirflowFailException(f"{ds} 에 적재된 raw 파일이 없습니다")

        records, expected = [], 0
        for key in keys:
            data = json.loads(hook.read_key(key, lake.BUCKET))
            expected += data["meta"]["count"]
            records.extend(data["rows"])
        raw_rows = pa.Table.from_pylist(records)  # noqa: F841 - 아래 SQL 에서 DuckDB 가 변수명으로 읽는다.

        uri = lake.curated_uri(ds)
        with lake.duck() as db:
            db.execute(
                """
                CREATE TABLE ridership AS
                SELECT CAST(? AS DATE) AS use_date, line::TINYINT AS line, station_id, station_name,
                       hour::TINYINT AS hour, boarding::INTEGER AS boarding, alighting::INTEGER AS alighting
                  FROM raw_rows
                """,
                [ds],
            )
            dup = db.execute(
                "SELECT COUNT(*) FROM (SELECT line, station_id, hour FROM ridership GROUP BY ALL HAVING COUNT(*) > 1)"
            ).fetchone()[0]
            if dup:
                raise AirflowFailException(f"{ds} 같은 (호선, 역, 시간) 키가 {dup}건 중복입니다")

            db.execute(f"COPY (SELECT * FROM ridership ORDER BY line, station_id, hour) TO '{uri}' (FORMAT PARQUET)")

            # 저장한 파일을 다시 읽어 행 수와 합계가 원천과 같은지 확인한다.
            src = db.execute("SELECT COUNT(*), SUM(boarding), SUM(alighting) FROM ridership").fetchone()
            dst = db.execute(f"SELECT COUNT(*), SUM(boarding), SUM(alighting) FROM read_parquet('{uri}')").fetchone()
        if src[0] != expected or src != dst:
            raise AirflowFailException(f"{ds} 검증 실패: 원천 {expected}행, 메모리 {src}, 저장 파일 {dst}")

        log.info("%s curated 저장 %s행 (호선 %s개): %s", ds, dst[0], len(keys), uri)
        return {"rows": dst[0], "lines": len(keys), "boarding": dst[1], "alighting": dst[2]}

    @task
    def build_marts(summary: dict, data_interval_start=None) -> None:
        """리포트·대시보드가 바로 쓰는 집계 테이블을 만든다. 원본을 매번 다시 집계하지 않게 하는 층이다."""
        ds = lake.target_date(data_interval_start)
        src = lake.curated_uri(ds)
        # DuckDB 의 SUM 결과(HUGEINT)는 Parquet 에 DOUBLE 로 저장되므로 BIGINT 로 맞춘다.
        marts = {
            "line_daily": f"""
                WITH by_hour AS (
                    SELECT line, hour, SUM(boarding + alighting)::BIGINT AS total FROM read_parquet('{src}') GROUP BY ALL
                )
                SELECT r.use_date, r.line,
                       SUM(r.boarding)::BIGINT AS boarding, SUM(r.alighting)::BIGINT AS alighting,
                       COUNT(DISTINCT r.station_id) AS stations,
                       (SELECT arg_max(h.hour, h.total) FROM by_hour h WHERE h.line = r.line) AS peak_hour
                  FROM read_parquet('{src}') r
                 GROUP BY r.use_date, r.line
                 ORDER BY r.line
            """,
            "station_daily": f"""
                SELECT use_date, line, station_id, any_value(station_name) AS station_name,
                       SUM(boarding)::BIGINT AS boarding, SUM(alighting)::BIGINT AS alighting,
                       SUM(boarding + alighting)::BIGINT AS total,
                       arg_max(hour, boarding + alighting) AS peak_hour,
                       RANK() OVER (ORDER BY SUM(boarding + alighting) DESC) AS total_rank
                  FROM read_parquet('{src}')
                 GROUP BY use_date, line, station_id
                 ORDER BY total_rank
            """,
            "hourly": f"""
                SELECT use_date, hour, SUM(boarding)::BIGINT AS boarding, SUM(alighting)::BIGINT AS alighting
                  FROM read_parquet('{src}')
                 GROUP BY use_date, hour
                 ORDER BY hour
            """,
        }
        with lake.duck() as db:
            for name, sql in marts.items():
                uri = lake.mart_uri(name, ds)
                db.execute(f"COPY ({sql}) TO '{uri}' (FORMAT PARQUET)")
                rows = db.execute(f"SELECT COUNT(*) FROM read_parquet('{uri}')").fetchone()[0]
                log.info("mart %s %s행 저장: %s", name, rows, uri)

    @task
    def report(data_interval_start=None) -> str:
        """mart 를 읽어 일일 리포트(Markdown)를 만들고 레이크와 output/reports 에 저장한다."""
        ds = lake.target_date(data_interval_start)
        with lake.duck() as db:
            lines = db.execute(f"SELECT * FROM read_parquet('{lake.mart_uri('line_daily', ds)}') ORDER BY line").fetchall()
            top = db.execute(
                f"SELECT total_rank, station_name, total, peak_hour FROM read_parquet('{lake.mart_uri('station_daily', ds)}') "
                "ORDER BY total_rank LIMIT 10"
            ).fetchall()
            hourly = db.execute(
                f"SELECT hour, boarding + alighting FROM read_parquet('{lake.mart_uri('hourly', ds)}') ORDER BY hour"
            ).fetchall()

        total = sum(r[2] + r[3] for r in lines)
        peak = max(v for _, v in hourly) or 1
        md = [
            f"# 지하철 승하차 일일 리포트 {ds}",
            "",
            f"- 전체 승하차: **{total:,}명** (호선 {len(lines)}개, 역 {sum(r[4] for r in lines)}개)",
            "",
            "## 호선별",
            "",
            "| 호선 | 승차 | 하차 | 역 수 | 피크 시간 |",
            "|---|---:|---:|---:|---:|",
            *[f"| {r[1]}호선 | {r[2]:,} | {r[3]:,} | {r[4]} | {r[5]}시 |" for r in lines],
            "",
            "## 승하차 상위 10개 역",
            "",
            "| 순위 | 역 | 승하차 | 피크 시간 |",
            "|---:|---|---:|---:|",
            *[f"| {r[0]} | {r[1]} | {r[2]:,} | {r[3]}시 |" for r in top],
            "",
            "## 시간대별 승하차",
            "",
            "| 시간 | 승하차 | |",
            "|---:|---:|---|",
            *[f"| {h:02d}시 | {v:,} | {'█' * max(1, round(v / peak * 30))} |" for h, v in hourly],
            "",
        ]
        text = "\n".join(md)
        lake.s3().load_string(text, lake.report_key(ds), lake.BUCKET, replace=True)
        os.makedirs(os.path.join(lake.OUTPUT_DIR, "reports"), exist_ok=True)
        path = os.path.join(lake.OUTPUT_DIR, "reports", f"{ds}.md")
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        log.info("리포트 저장: s3://%s/%s, %s", lake.BUCKET, lake.report_key(ds), path)
        return path

    # 호선별 추출은 서로 독립이라 하나가 실패해도 나머지는 raw 에 저장된다. (재처리 때 실패한 호선만 다시 받는다)
    # 하루치가 다 모이기 전에는 curated·mart·리포트를 만들지 않는다. 부분 데이터가 리포트에 섞이는 것을 막기 위해서다.
    summary = transform()
    extract.expand(line=LINES) >> check_completeness() >> summary
    build_marts(summary) >> report()


subway_ridership_daily()
