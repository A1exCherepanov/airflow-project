from datetime import datetime
import shutil

from airflow.sdk import DAG, get_current_context
from airflow.providers.standard.operators.python import PythonOperator


def move_csv():
    context = get_current_context()
    logical_date = context["logical_date"]
    date_str = logical_date.strftime("%Y-%m-%d")

    source = "/opt/airflow/data/input/test.csv"
    destination = f"/opt/airflow/data/output/test_{date_str}.csv"
    shutil.copy(source, destination)

default_args = {
    "owner": "airflow",
    "retries": 1,
}
with DAG(
    dag_id = "move_csv_dag",
    start_date = datetime(2026, 8, 31),
    schedule = "@daily",
    catchup = True,
    default_args = default_args,
) as dag:

    move_file = PythonOperator(
        task_id = "move_csv",
        python_callable = move_csv
    )