"""
원천 API 호출과 응답 검증.

예외 종류로 재시도 여부를 나눈다.
- AirflowException: 일시적인 문제(연결 실패, 5xx, 아직 미공개). Airflow 가 retries 만큼 다시 시도한다.
- AirflowFailException: 다시 시도해도 결과가 같은 문제(형식 오류, 4xx). 재시도 없이 바로 실패한다.
"""
from __future__ import annotations

import datetime as dt
import re

import requests
from airflow.exceptions import AirflowException, AirflowFailException

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
_DATE_RE = re.compile(r"^(\d{4})[-/.](\d{2})[-/.](\d{2})$")


def fetch_line(api_url: str, day: str, line: int, timeout: float = 10) -> dict:
    """한 호선의 하루치 데이터를 받아 검증·정규화한 결과를 돌려준다.

    반환: {"meta": {"date": "YYYY-MM-DD", "line": N, "count": 행수}, "rows": [...]}
    """
    try:
        resp = requests.get(f"{api_url}/v1/ridership", params={"date": day, "line": line}, timeout=timeout)
    except requests.RequestException as e:
        raise AirflowException(f"원천 API 연결 실패: {e}") from e

    if resp.status_code in RETRYABLE_STATUS:
        raise AirflowException(f"원천 API 일시 오류 HTTP {resp.status_code}")
    if resp.status_code == 404 and "not_ready" in resp.text:
        # 원천 쪽 공개가 늦어지는 경우. 시간이 지나면 해결되므로 재시도 대상이다.
        raise AirflowException(f"{day} 데이터가 아직 공개되지 않았습니다")
    if resp.status_code != 200:
        raise AirflowFailException(f"예상하지 못한 응답 HTTP {resp.status_code}: {resp.text[:200]}")

    return parse_payload(resp.json(), day, line)


def parse_payload(payload: dict, day: str, line: int) -> dict:
    """응답을 검증하고 저장 형식으로 바꾼다. 형식이 다르면 AirflowFailException."""
    meta = payload.get("meta") or {}
    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise AirflowFailException(f"{line}호선 응답에 rows 목록이 없습니다")

    # 응답 날짜는 2026/12/01 처럼 슬래시로 온다. 저장 형식(하이픈)만 보고 판단하면 안 되므로 원문을 정규화해서 비교한다.
    resp_day = normalize_date(meta.get("date"))
    if resp_day != day:
        raise AirflowFailException(f"요청일 {day} 와 응답일 {meta.get('date')} 이 다릅니다")
    if meta.get("count") != len(rows):
        # 응답이 중간에 잘린 경우를 잡는다.
        raise AirflowFailException(f"{line}호선 응답 건수 불일치: meta {meta.get('count')} / rows {len(rows)}")

    out = []
    for i, r in enumerate(rows):
        try:
            hour = int(r["hour"])
            boarding = to_int(r["boarding"])
            alighting = to_int(r["alighting"])
            station_id = str(r["station_id"])
            station_name = str(r["station_name"])
        except (KeyError, TypeError, ValueError) as e:
            raise AirflowFailException(f"{line}호선 {i}번째 행 형식 오류: {r}") from e
        if not 0 <= hour <= 23 or boarding < 0 or alighting < 0:
            raise AirflowFailException(f"{line}호선 {i}번째 행 값 범위 오류: {r}")
        out.append({
            "line": line,
            "station_id": station_id,
            "station_name": station_name,
            "hour": hour,
            "boarding": boarding,
            "alighting": alighting,
        })
    return {"meta": {"date": day, "line": line, "count": len(out)}, "rows": out}


def normalize_date(value) -> str | None:
    """'2026/12/01', '2026-12-01', '2026.12.01' 을 '2026-12-01' 로 맞춘다. 해석할 수 없으면 None."""
    if not isinstance(value, str):
        return None
    m = _DATE_RE.match(value.strip())
    if not m:
        return None
    try:
        return dt.date(int(m[1]), int(m[2]), int(m[3])).isoformat()
    except ValueError:
        return None


def to_int(value) -> int:
    """1234, '1234', '1,234' 를 정수로 바꾼다. bool 은 숫자로 받지 않는다."""
    if isinstance(value, bool):
        raise ValueError("bool 은 인원 값이 아닙니다")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value.replace(",", "").strip())
    raise ValueError(f"정수로 바꿀 수 없는 값: {value!r}")
