from datetime import datetime, timedelta

import docker
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

# Lệnh spark-submit, giống trong spark.ps1
SPARK_SUBMIT = ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "4g",
                "--conf", "spark.log.level=WARN", "--conf", "spark.local.dir=/spark-tmp"]

PERIOD = "{{ params.period if params.period else data_interval_start.strftime('%Y-%m') }}"


def exec_trong_spark(lenh):
    """Chạy 1 lệnh trong container nyc-spark, in log ra Airflow, trả về mã thoát."""
    client = docker.from_env()
    print("Chạy lệnh:", " ".join(lenh))
    exec_id = client.api.exec_create("nyc-spark", lenh, workdir="/opt/app",
                                     environment={"PYTHONUNBUFFERED": "1"})
    for dong in client.api.exec_start(exec_id, stream=True):
        print(dong.decode("utf-8", errors="replace"), end="")
    return client.api.exec_inspect(exec_id)["ExitCode"]


def chay_trong_spark(lenh):
    ma_thoat = exec_trong_spark(lenh)
    if ma_thoat != 0:
        raise RuntimeError(f"Lệnh lỗi, mã thoát {ma_thoat}")   # -> Airflow tô đỏ


def can_xu_ly(period, force):
    """True = chạy tiếp, False = bỏ qua các task phía sau (màu hồng 'skipped')."""
    ma_thoat = exec_trong_spark(["python3", "scripts/check_changes.py", period, str(force)])
    if ma_thoat == 0:
        return True
    if ma_thoat == 10:
        return False
    raise RuntimeError(f"Kiểm tra lỗi, mã thoát {ma_thoat}")


default_args = {
    "retries": 1,                          # lỗi thì thử lại 1 lần
    "retry_delay": timedelta(minutes=2),   # đợi 2 phút rồi mới thử lại
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    start_date=datetime(2025, 1, 1),
    end_date=datetime(2025, 12, 31),       
    schedule="@monthly",                 
    catchup=True,                         
    max_active_runs=1,                     # mỗi lúc chỉ chạy 1 tháng cho đỡ tốn RAM
    default_args=default_args,
    params={"period": "", "force": False},                 
    tags=["nyc_taxi"],
):
    download_raw = PythonOperator(
        task_id="download_raw",
        python_callable=chay_trong_spark,
        op_args=[["python3", "scripts/download_data.py", PERIOD]],
        execution_timeout=timedelta(hours=1),
    )

    check_changes = ShortCircuitOperator(
        task_id="check_changes",
        python_callable=can_xu_ly,
        op_args=[PERIOD, "{{ params.force }}"],  
    )
    
    ingest_bronze = PythonOperator(
        task_id="ingest_bronze",
        python_callable=chay_trong_spark,
        op_args=[["python3", "scripts/ingest_bronze.py", PERIOD]],                 
        execution_timeout=timedelta(minutes=30),
    )

    clean_silver = PythonOperator(
        task_id="clean_silver",
        python_callable=chay_trong_spark,
        op_args=[SPARK_SUBMIT + ["scripts/clean_silver.py", PERIOD]],              
    )

    dq_silver = PythonOperator(
        task_id="dq_silver",
        python_callable=chay_trong_spark,
        op_args=[["python3", "scripts/quality_check.py", "silver", PERIOD, "{{ run_id }}"]],     
        retries=0,   # dữ liệu không tự đổi nên thử lại cũng vô ích
    )

    load_dw = PythonOperator(
        task_id="load_dw",
        python_callable=chay_trong_spark,
        op_args=[SPARK_SUBMIT + ["scripts/load_dw.py", PERIOD]],               
        execution_timeout=timedelta(hours=1),
    )

    dq_warehouse = PythonOperator(
        task_id="dq_warehouse",
        python_callable=chay_trong_spark,
        op_args=[["python3", "scripts/quality_check.py", "warehouse", PERIOD, "{{ run_id }}"]], 
        retries=0,
    )

    download_raw >> check_changes >> ingest_bronze >> clean_silver >> dq_silver >> load_dw >> dq_warehouse