"""DAG nyc_taxi_pipeline: mỗi lần chạy xử lý đúng 1 tháng dữ liệu HVFHV (cập nhật tăng dần).

    wait_for_tlc -> download_raw -> check_changes -> ingest_bronze -> clean_silver
                 -> dq_silver -> load_dw -> dq_warehouse -> build_mart

- Kỳ xử lý = tháng của data_interval_start (run tháng 2026-01 được Airflow tạo vào 01/02/2026).
  Chạy tay có thể ép kỳ bằng tham số period, và force=True để chạy lại dù file không đổi.
- Không có end_date: tháng mới tới thì Airflow tự tạo lần chạy mới -> dữ liệu được nạp thêm.
- TLC công bố dữ liệu trễ khoảng 2 tháng, nên wait_for_tlc chờ (mỗi 12 giờ hỏi lại 1 lần)
  cho tới khi file có trên TLC. Trong lúc chờ task ở trạng thái up_for_reschedule, không chiếm slot.
- check_changes so sha256 file nguồn với meta.period_state: file không đổi và cả 3 tầng đã
  SUCCESS thì bỏ qua các task phía sau (skipped).
- build_mart tổng hợp tháng vừa nạp vào dw.agg_trip_daily cho dashboard (http://localhost:8501).
"""
from datetime import datetime, timedelta
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import docker
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sensors.python import PythonSensor

TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_{period}.parquet"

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


def tlc_da_cong_bo(period):
    """True khi file của kỳ đã có trên TLC. Chưa có thì CloudFront trả 403/404 -> chờ tiếp."""
    url = TLC_URL.format(period=period)
    try:
        with urlopen(Request(url, method="HEAD"), timeout=60) as r:
            size = int(r.headers.get("Content-Length", 0))
        print(f"{url} đã công bố ({size / 1024**2:.0f} MB)")
        return size > 0
    except HTTPError as e:
        if e.code in (403, 404):
            print(f"{url} chưa công bố (HTTP {e.code}), sẽ hỏi lại sau")
            return False
        raise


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
    start_date=datetime(2025, 1, 1),       # kỳ đầu tiên của hệ thống; không có end_date
    schedule="@monthly",
    catchup=True,                          # chạy bù mọi tháng từ start_date đến nay
    max_active_runs=1,                     # mỗi lúc chỉ chạy 1 tháng cho đỡ tốn RAM
    default_args=default_args,
    params={"period": "", "force": False},
    tags=["nyc_taxi"],
    doc_md=__doc__,
):
    wait_for_tlc = PythonSensor(
        task_id="wait_for_tlc",
        python_callable=tlc_da_cong_bo,
        op_args=[PERIOD],
        mode="reschedule",                 # nhả slot trong lúc chờ
        poke_interval=timedelta(hours=12),
        timeout=timedelta(days=120),       # quá 4 tháng chưa có thì báo lỗi
        retries=0,
    )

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

    build_mart = PythonOperator(
        task_id="build_mart",
        python_callable=chay_trong_spark,
        op_args=[["python3", "scripts/build_mart.py", PERIOD]],
    )

    (wait_for_tlc >> download_raw >> check_changes >> ingest_bronze >> clean_silver
     >> dq_silver >> load_dw >> dq_warehouse >> build_mart)
