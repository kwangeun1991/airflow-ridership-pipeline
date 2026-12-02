"""
외부 원천 API 를 흉내 내는 모의 서버 (지하철 호선별·역별·시간대별 승하차 인원).

실제 외부 API 에서 자주 겪는 상황을 일부러 넣었다.
- 일시 오류: FAILURE_RATE 비율로 503 을 돌려준다. (재시도로 복구되어야 한다)
- 장기 장애: FAIL_LINES 에 적은 호선은 항상 503 이다. (재시도가 끝나면 실패로 남아야 한다)
- 미공개 데이터: 오늘 이후 날짜는 404 not_ready 다.
- 형식 차이: 날짜는 2026/12/01 처럼 슬래시, 시간은 "07" 문자열, 인원은 가끔 "1,234" 처럼 쉼표가 붙는다.

GET /v1/ridership?date=YYYY-MM-DD&line=N
"""
import datetime as dt
import json
import os
import random
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

KST = dt.timezone(dt.timedelta(hours=9))
LINES = range(1, 10)
FAILURE_RATE = float(os.environ.get("FAILURE_RATE", "0.1"))
FAIL_LINES = {int(x) for x in os.environ.get("FAIL_LINES", "").split(",") if x.strip()}

# 시간대별 이용 비율 (출근 8시, 퇴근 18시 피크)
HOUR_WEIGHT = {
    5: 0.2, 6: 0.6, 7: 1.6, 8: 2.4, 9: 1.3, 10: 0.8, 11: 0.8, 12: 0.9, 13: 0.9, 14: 0.8,
    15: 0.9, 16: 1.1, 17: 1.7, 18: 2.3, 19: 1.4, 20: 0.9, 21: 0.8, 22: 0.7, 23: 0.4,
}


def station_count(line):
    return random.Random(f"stations-{line}").randint(15, 25)


def station_base(line, idx):
    # 역 규모는 날짜와 무관하게 고정해 순위가 날마다 크게 바뀌지 않게 한다.
    return random.Random(f"base-{line}-{idx}").randint(300, 3000)


def build_rows(day, line):
    rnd = random.Random(f"{day.isoformat()}-{line}")
    weekend = 0.6 if day.weekday() >= 5 else 1.0
    rows = []
    for idx in range(1, station_count(line) + 1):
        base = station_base(line, idx)
        for hour, weight in HOUR_WEIGHT.items():
            boarding = int(base * weight * weekend * rnd.uniform(0.85, 1.15))
            alighting = int(base * weight * weekend * rnd.uniform(0.85, 1.15))
            rows.append({
                "station_id": f"{line}{idx:02d}",
                "station_name": f"{line}호선 {idx:02d}역",
                "hour": f"{hour:02d}",
                # 큰 숫자는 쉼표가 붙은 문자열로 내려오는 경우를 섞는다.
                "boarding": f"{boarding:,}" if boarding >= 1000 and rnd.random() < 0.3 else boarding,
                "alighting": f"{alighting:,}" if alighting >= 1000 and rnd.random() < 0.3 else alighting,
            })
    return rows


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/health":
            return self._send(200, {"status": "ok"})
        if url.path != "/v1/ridership":
            return self._send(404, {"error": "not_found"})

        q = parse_qs(url.query)
        try:
            day = dt.date.fromisoformat(q["date"][0])
            line = int(q["line"][0])
        except (KeyError, ValueError):
            return self._send(400, {"error": "bad_request", "message": "date=YYYY-MM-DD, line=1~9"})
        if line not in LINES:
            return self._send(400, {"error": "bad_request", "message": "line=1~9"})
        if day >= dt.datetime.now(KST).date():
            return self._send(404, {"error": "not_ready", "message": "아직 공개되지 않은 날짜입니다"})
        if line in FAIL_LINES or random.random() < FAILURE_RATE:
            return self._send(503, {"error": "temporarily_unavailable"})

        rows = build_rows(day, line)
        return self._send(200, {
            "meta": {"date": day.strftime("%Y/%m/%d"), "line": line, "count": len(rows)},
            "rows": rows,
        })

    def log_message(self, fmt, *args):
        print(f"[mock-api] {self.address_string()} {fmt % args}", flush=True)


if __name__ == "__main__":
    print(f"[mock-api] FAILURE_RATE={FAILURE_RATE} FAIL_LINES={sorted(FAIL_LINES)}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
