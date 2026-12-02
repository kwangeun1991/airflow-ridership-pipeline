import sys

import pendulum

sys.path.insert(0, "/opt/airflow/dags")

from ridership.lake import curated_uri, raw_key, target_date  # noqa: E402


def test_target_date_uses_kst_not_utc():
    # 12/01 00:30 KST 는 UTC 로 11/30 15:30 이다. 처리 날짜는 KST 기준 12/01 이어야 한다.
    start = pendulum.datetime(2026, 12, 1, 0, 30, tz="Asia/Seoul").in_timezone("UTC")
    assert start.to_date_string() == "2026-11-30"
    assert target_date(start) == "2026-12-01"


def test_paths_are_date_partitioned():
    assert raw_key("2026-12-01", 3) == "raw/ridership/dt=2026-12-01/line=3.json"
    assert curated_uri("2026-12-01") == "s3://lake/curated/ridership/dt=2026-12-01/data.parquet"
