FROM apache/airflow:2.10.5-python3.12

RUN pip install --no-cache-dir "duckdb==1.1.3" "pytest==8.3.4"

# DuckDB 의 S3 읽기·쓰기 확장(httpfs)을 이미지에 미리 받아 둔다. (실행 중 외부 다운로드 방지)
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')"
