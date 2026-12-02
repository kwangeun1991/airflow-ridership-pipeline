"""
실패 알림. 실제 환경이라면 Slack·메일로 보낼 부분을 로그와 파일(output/alerts.log)로 대신한다.

알림이 실패해도 파이프라인 결과에는 영향을 주지 않도록 모든 예외를 여기서 흡수한다.
"""
from __future__ import annotations

import logging
import os

import pendulum

from ridership.lake import OUTPUT_DIR, target_date

log = logging.getLogger(__name__)


def on_task_failure(context) -> None:
    """retries 를 모두 쓰고 최종 실패한 태스크마다 호출된다."""
    try:
        ti = context["task_instance"]
        target = f"{ti.task_id}" + (f"[{ti.map_index}]" if ti.map_index >= 0 else "")
        message = (
            f"[{pendulum.now('Asia/Seoul'):%Y-%m-%d %H:%M:%S}] 실패 알림 "
            f"{ti.dag_id}.{target} 대상일 {target_date(context['data_interval_start'])} 시도 {ti.try_number}회: {context.get('exception')}"
        )
        log.warning(message)
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        with open(os.path.join(OUTPUT_DIR, "alerts.log"), "a", encoding="utf-8") as f:
            f.write(message + "\n")
    except Exception:  # noqa: BLE001 - 알림 실패가 본작업 상태를 바꾸면 안 된다.
        log.exception("실패 알림 처리 중 오류")
