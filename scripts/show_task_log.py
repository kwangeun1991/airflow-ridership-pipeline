"""태스크 로그에서 오류 관련 줄만 보여준다. (로컬 디버깅용)

    python /opt/airflow/scripts/show_task_log.py <run_id 일부> <task_id> [map_index]
"""
import glob
import re
import sys

run_part, task_id = sys.argv[1], sys.argv[2]
map_index = sys.argv[3] if len(sys.argv) > 3 else None
pattern = f"/opt/airflow/logs/dag_id=subway_ridership_daily/run_id=*{run_part}*/task_id={task_id}/"
pattern += f"map_index={map_index}/*.log" if map_index else "*.log"
for path in sorted(glob.glob(pattern)):
    print(f"== {path}")
    for line in open(path, encoding="utf-8", errors="replace"):
        if re.search(r"ERROR|Exception|HTTP|오류|실패|Marking task|누락", line):
            print(line.rstrip()[:300])
