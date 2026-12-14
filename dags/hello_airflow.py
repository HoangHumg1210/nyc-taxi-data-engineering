from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="hello_airflow",
    start_date= datetime(2025, 1, 1),
    schedule=None, # ko tự chạy, chỉ chạy khi bấm nút
    catchup=False,    # ko chạy bù các lần trc đó
):
    chao = BashOperator(task_id="chao", bash_command="echo 'Xin chao Airflow'")
    gio = BashOperator(task_id="ngay_gio", bash_command="date")

    chao >> gio 