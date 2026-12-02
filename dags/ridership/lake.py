"""
데이터레이크(S3 호환 저장소) 경로 규칙과 DuckDB 연결.

레이어
- raw/      원천 응답을 검증·정규화한 JSON. 호선별 파일 1개. 같은 날짜를 다시 받으면 덮어쓴다.
- curated/  하루치 전체 호선을 합친 Parquet. 날짜 파티션(dt=) 단위로 덮어쓴다.
- mart/     리포트·대시보드용 집계 Parquet. 날짜 파티션 단위로 덮어쓴다.
- reports/  일일 리포트(Markdown).

모든 쓰기를 "날짜 파티션 덮어쓰기"로 만들어, 같은 날짜를 몇 번 다시 돌려도 결과가 같게(멱등) 한다.
"""
from __future__ import annotations

import os
from contextlib import contextmanager
from urllib.parse import urlparse

import duckdb
import pendulum
from airflow.hooks.base import BaseHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

CONN_ID = "lake_s3"
BUCKET = os.environ.get("LAKE_BUCKET", "lake")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/opt/airflow/output")
KST = pendulum.timezone("Asia/Seoul")


def target_date(data_interval_start) -> str:
    """처리 대상 날짜(KST, YYYY-MM-DD).

    Airflow 의 {{ ds }} 는 UTC 기준이라 KST 00:30 실행분이 하루 앞 날짜로 나온다.
    (예: 12/01 00:30 KST = 11/30 15:30 UTC → ds 는 11/30)
    데이터 구간 시작 시각을 KST 로 바꿔 날짜를 정한다.
    """
    return pendulum.instance(data_interval_start).in_timezone(KST).to_date_string()


def s3() -> S3Hook:
    return S3Hook(aws_conn_id=CONN_ID)


def raw_prefix(ds: str) -> str:
    return f"raw/ridership/dt={ds}/"


def raw_key(ds: str, line: int) -> str:
    return f"{raw_prefix(ds)}line={line}.json"


def curated_uri(ds: str = "*") -> str:
    return f"s3://{BUCKET}/curated/ridership/dt={ds}/data.parquet"


def mart_uri(name: str, ds: str = "*") -> str:
    return f"s3://{BUCKET}/mart/{name}/dt={ds}/data.parquet"


def report_key(ds: str) -> str:
    return f"reports/ridership/dt={ds}/report.md"


def _quote(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


@contextmanager
def duck():
    """S3 를 읽고 쓸 수 있는 DuckDB 메모리 연결. with 블록이 끝나면 닫는다.

    자격증명은 Airflow 연결(lake_s3) 하나에서만 읽어 코드에 키를 두지 않는다.
    """
    conn = BaseHook.get_connection(CONN_ID)
    extra = conn.extra_dejson
    db = duckdb.connect()
    try:
        db.execute("LOAD httpfs")
        options = [
            "TYPE S3",
            f"KEY_ID {_quote(conn.login)}",
            f"SECRET {_quote(conn.password)}",
            f"REGION {_quote(extra.get('region_name', 'ap-northeast-2'))}",
        ]
        endpoint = extra.get("endpoint_url")
        if endpoint:
            # 로컬 S3 호환 저장소(SeaweedFS). 실제 AWS S3 에서는 이 분기가 필요 없다.
            parsed = urlparse(endpoint)
            options += [
                f"ENDPOINT {_quote(parsed.netloc)}",
                "URL_STYLE 'path'",
                f"USE_SSL {'true' if parsed.scheme == 'https' else 'false'}",
            ]
        db.execute(f"CREATE SECRET lake ({', '.join(options)})")
        yield db
    finally:
        db.close()
