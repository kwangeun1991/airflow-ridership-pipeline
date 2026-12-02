"""
레이크를 SQL 로 조회한다. (Athena 콘솔에서 쿼리하는 것과 같은 용도)

    docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py               # examples.sql 전체
    docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py partitions    # 이름으로 하나만
    docker compose exec airflow-scheduler python /opt/airflow/scripts/query.py "SELECT ..."  # 직접 입력
"""
import re
import sys

sys.path.insert(0, "/opt/airflow/dags")

from ridership import lake  # noqa: E402

SQL_DIR = "/opt/airflow/sql"


def load_examples():
    text = open(f"{SQL_DIR}/examples.sql", encoding="utf-8").read()
    blocks = re.split(r"^-- name: ", text, flags=re.M)[1:]
    return {b.split("\n", 1)[0].strip(): b.split("\n", 1)[1].strip().rstrip(";") for b in blocks}


def main():
    examples = load_examples()
    arg = " ".join(sys.argv[1:]).strip()
    if not arg:
        targets = list(examples.items())
    elif arg in examples:
        targets = [(arg, examples[arg])]
    else:
        targets = [("query", arg)]

    with lake.duck() as db:
        db.execute(open(f"{SQL_DIR}/catalog.sql", encoding="utf-8").read())
        for name, sql in targets:
            print(f"\n== {name} ==")
            db.sql(sql).show(max_width=200)


if __name__ == "__main__":
    main()
