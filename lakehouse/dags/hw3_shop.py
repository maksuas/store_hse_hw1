from pathlib import Path
from datetime import timedelta

import pendulum

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook
from airflow.exceptions import AirflowException

SQL_DIR = Path("/opt/hw3/sql")

@task
def staging():
    sql = (SQL_DIR / "staging.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def intermediate():
    sql = (SQL_DIR / "intermediate.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def facts():
    day = get_current_context()["ds"]
    sql = (SQL_DIR / "facts.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql.replace("{{ ds }}", day), split_statements=True)

@task
def dimensions():
    sql = (SQL_DIR / "dimensions.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def check():
    day = get_current_context()["ds"]
    sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    excep = hook.get_records(sql.replace("{{ ds }}", day))

    if excep:
        raise AirflowException(f"Проверка за {day} выявила нарушения: {excep}")

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="hw3_shop",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
)
def hw3_shop():

    task_staging = staging()
    task_intermediate = intermediate()
    task_facts = facts()
    task_dimensions = dimensions()
    task_check = check()

    task_staging >> task_intermediate >> task_facts >> task_dimensions >> task_check


hw3_shop()