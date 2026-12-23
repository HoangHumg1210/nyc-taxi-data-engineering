from datetime import datetime, timedelta
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import docker
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sensors.python import PythonSensor

TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_{period}.parquet"

SPARK_SUBMIT = ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "4g",
                "--conf", "spark.log.level=WARN", "--conf", "spark.local.dir=/spark-tmp"]

PERIOD = "{{ params.period if params.period else data_interval_start.strftime('%Y-%m') }}"


def exec_in_spark(command):
    client = docker.from_env()
    print("Chạy lệnh:", " ".join(command))
    exec_id = client.api.exec_create("nyc-spark", command, workdir="/opt/app",
                                     environment={"PYTHONUNBUFFERED": "1"})
    for line in client.api.exec_start(exec_id, stream=True):
        print(line.decode("utf-8", errors="replace"), end="")
    return client.api.exec_inspect(exec_id)["ExitCode"]


def run_in_spark(command):
    exit_code = exec_in_spark(command)
    if exit_code != 0:
        raise RuntimeError(f"Lệnh lỗi, mã thoát {exit_code}")


def is_published(period):
    url = TLC_URL.format(period=period)
    try:
        with urlopen(Request(url, method="HEAD"), timeout=60) as r:
            size = int(r.headers.get("Content-Length", 0))
        print(f"{url} đã công bố ({size / 1024**2:.0f} MB)")
        return size > 0
    except HTTPError as e:
        # file chưa công bố thì CloudFront trả 403 hoặc 404
        if e.code in (403, 404):
            print(f"{url} chưa công bố (HTTP {e.code}), sẽ hỏi lại sau")
            return False
        raise


def need_processing(period, force):
    # check_changes.py thoát với mã 10 khi kỳ này không cần chạy lại
    exit_code = exec_in_spark(["python3", "scripts/check_changes.py", period, str(force)])
    if exit_code == 0:
        return True
    if exit_code == 10:
        return False
    raise RuntimeError(f"Kiểm tra lỗi, mã thoát {exit_code}")


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,  # mỗi lúc 1 tháng cho đỡ tốn RAM
    default_args=default_args,
    params={"period": "", "force": False},
    tags=["nyc_taxi"],
    doc_md=__doc__,
):
    wait_for_tlc = PythonSensor(
        task_id="wait_for_tlc",
        python_callable=is_published,
        op_args=[PERIOD],
        mode="reschedule",  # nhả slot trong lúc chờ
        poke_interval=timedelta(hours=12),
        timeout=timedelta(days=120),  # TLC thường công bố trễ khoảng 2 tháng
        retries=0,
    )

    download_raw = PythonOperator(
        task_id="download_raw",
        python_callable=run_in_spark,
        op_args=[["python3", "scripts/download_data.py", PERIOD]],
        execution_timeout=timedelta(hours=1),
    )

    check_changes = ShortCircuitOperator(
        task_id="check_changes",
        python_callable=need_processing,
        op_args=[PERIOD, "{{ params.force }}"],
    )

    ingest_bronze = PythonOperator(
        task_id="ingest_bronze",
        python_callable=run_in_spark,
        op_args=[["python3", "scripts/ingest_bronze.py", PERIOD]],
        execution_timeout=timedelta(minutes=30),
    )

    clean_silver = PythonOperator(
        task_id="clean_silver",
        python_callable=run_in_spark,
        op_args=[SPARK_SUBMIT + ["scripts/clean_silver.py", PERIOD]],
    )

    dq_silver = PythonOperator(
        task_id="dq_silver",
        python_callable=run_in_spark,
        op_args=[["python3", "scripts/quality_check.py", "silver", PERIOD, "{{ run_id }}"]],
        retries=0,  # dữ liệu không đổi nên thử lại cũng vậy
    )

    load_dw = PythonOperator(
        task_id="load_dw",
        python_callable=run_in_spark,
        op_args=[SPARK_SUBMIT + ["scripts/load_dw.py", PERIOD]],
        execution_timeout=timedelta(hours=1),
    )

    dq_warehouse = PythonOperator(
        task_id="dq_warehouse",
        python_callable=run_in_spark,
        op_args=[["python3", "scripts/quality_check.py", "warehouse", PERIOD, "{{ run_id }}"]],
        retries=0,
    )

    build_mart = PythonOperator(
        task_id="build_mart",
        python_callable=run_in_spark,
        op_args=[["python3", "scripts/build_mart.py", PERIOD]],
    )

    (wait_for_tlc >> download_raw >> check_changes >> ingest_bronze >> clean_silver
     >> dq_silver >> load_dw >> dq_warehouse >> build_mart)
