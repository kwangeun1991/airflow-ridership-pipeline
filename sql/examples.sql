-- name: partitions
-- 적재된 날짜 파티션과 행 수
SELECT dt, COUNT(*) AS rows, COUNT(DISTINCT line) AS lines, SUM(boarding + alighting) AS total
  FROM ridership
 GROUP BY dt
 ORDER BY dt;

-- name: weekday_vs_weekend
-- 평일과 주말의 하루 평균 승하차
SELECT CASE WHEN dayofweek(use_date) IN (0, 6) THEN '주말' ELSE '평일' END AS day_type,
       COUNT(DISTINCT use_date) AS days,
       ROUND(SUM(boarding + alighting) / COUNT(DISTINCT use_date)) AS avg_daily_total
  FROM ridership
 GROUP BY day_type;

-- name: top_stations_period
-- 기간 전체 승하차 상위 10개 역과 가장 붐비는 시간
SELECT station_name, SUM(total) AS total, mode(peak_hour) AS usual_peak_hour, COUNT(*) AS days
  FROM station_daily
 GROUP BY station_name
 ORDER BY total DESC
 LIMIT 10;

-- name: commute_share
-- 호선별 출퇴근 시간대(07~09시, 17~19시) 비중
SELECT line,
       ROUND(100.0 * SUM(boarding + alighting) FILTER (WHERE hour BETWEEN 7 AND 9 OR hour BETWEEN 17 AND 19)
             / SUM(boarding + alighting), 1) AS commute_pct
  FROM ridership
 GROUP BY line
 ORDER BY commute_pct DESC;
