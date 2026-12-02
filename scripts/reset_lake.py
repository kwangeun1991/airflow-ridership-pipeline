"""실험을 처음부터 다시 하기 위해 레이크 버킷의 모든 객체를 지운다. (로컬 전용)"""
import os

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

bucket = os.environ.get("LAKE_BUCKET", "lake")
hook = S3Hook(aws_conn_id="lake_s3")
keys = hook.list_keys(bucket) or []
for i in range(0, len(keys), 1000):
    hook.delete_objects(bucket, keys[i:i + 1000])
print(f"{bucket} 객체 {len(keys)}개 삭제")
