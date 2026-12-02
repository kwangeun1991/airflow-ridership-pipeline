import sys

import pytest
from airflow.exceptions import AirflowFailException

sys.path.insert(0, "/opt/airflow/dags")

from ridership.source import normalize_date, parse_payload, to_int  # noqa: E402


def payload(date="2026/12/01", rows=None, count=None):
    rows = rows if rows is not None else [
        {"station_id": "101", "station_name": "1호선 01역", "hour": "07", "boarding": "1,234", "alighting": 56},
    ]
    return {"meta": {"date": date, "line": 1, "count": len(rows) if count is None else count}, "rows": rows}


@pytest.mark.parametrize("raw, expected", [
    ("2026/12/01", "2026-12-01"),
    ("2026-12-01", "2026-12-01"),
    ("2026.12.01", "2026-12-01"),
    ("2026/13/01", None),
    ("20261201", None),
    (None, None),
])
def test_normalize_date(raw, expected):
    assert normalize_date(raw) == expected


def test_to_int_accepts_comma_string():
    assert to_int("1,234") == 1234
    assert to_int(56) == 56
    with pytest.raises(ValueError):
        to_int(True)


def test_parse_payload_normalizes_rows():
    out = parse_payload(payload(), "2026-12-01", 1)
    assert out["meta"] == {"date": "2026-12-01", "line": 1, "count": 1}
    assert out["rows"][0] == {
        "line": 1, "station_id": "101", "station_name": "1호선 01역", "hour": 7, "boarding": 1234, "alighting": 56,
    }


def test_parse_payload_rejects_other_date():
    with pytest.raises(AirflowFailException, match="응답일"):
        parse_payload(payload(date="2026/11/30"), "2026-12-01", 1)


def test_parse_payload_rejects_truncated_response():
    with pytest.raises(AirflowFailException, match="건수 불일치"):
        parse_payload(payload(count=5), "2026-12-01", 1)


def test_parse_payload_rejects_negative_value():
    bad = [{"station_id": "101", "station_name": "x", "hour": "07", "boarding": -1, "alighting": 0}]
    with pytest.raises(AirflowFailException, match="범위"):
        parse_payload(payload(rows=bad), "2026-12-01", 1)
