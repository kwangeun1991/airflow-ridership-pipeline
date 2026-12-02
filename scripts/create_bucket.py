"""레이크 버킷이 없으면 만든다. airflow-init 에서 한 번 실행된다."""
import os
import time

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

bucket = os.environ.get("LAKE_BUCKET", "lake")
hook = S3Hook(aws_conn_id="lake_s3")

# S3 저장소가 막 뜬 직후에는 연결이 거부될 수 있어 잠시 재시도한다.
for attempt in range(30):
    try:
        if not hook.check_for_bucket(bucket):
            hook.create_bucket(bucket_name=bucket)
        print(f"bucket ready: {bucket}")
        break
    except Exception as e:  # noqa: BLE001
        print(f"S3 대기 중 ({attempt + 1}/30): {e}")
        time.sleep(2)
else:
    raise SystemExit("S3 저장소에 연결하지 못했습니다")
