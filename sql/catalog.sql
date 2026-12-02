-- 레이크 파일을 테이블처럼 조회하기 위한 뷰 정의.
-- AWS 에서는 Glue Data Catalog 테이블 + Athena 가 하는 역할을, 여기서는 DuckDB 뷰가 맡는다.
-- 경로의 dt=YYYY-MM-DD 를 파티션 컬럼(dt)으로 읽는다.

CREATE OR REPLACE VIEW ridership AS
SELECT * FROM read_parquet('s3://lake/curated/ridership/*/data.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW line_daily AS
SELECT * FROM read_parquet('s3://lake/mart/line_daily/*/data.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW station_daily AS
SELECT * FROM read_parquet('s3://lake/mart/station_daily/*/data.parquet', hive_partitioning = true);

CREATE OR REPLACE VIEW hourly AS
SELECT * FROM read_parquet('s3://lake/mart/hourly/*/data.parquet', hive_partitioning = true);
