import os
import sys
from pathlib import Path

import psycopg2
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from state import update_state, get_state, get_sha256


ROOT = Path(__file__).resolve().parent.parent
CAN_CHAY, BO_QUA = 0, 10

period = sys.argv[1]
force = False
if len(sys.argv) >2:
    # DAG truyền "{{ params.force }}" -> chuỗi "True"/"False"; chạy tay có thể truyền "force"
    if sys.argv[2].strip().lower() in ("force", "true", "1", "yes"):
        force = True

conn = psycopg2.connect(host=os.getenv("POSTGRES_HOST"), port=os.getenv("POSTGRES_PORT"),
                        dbname=os.getenv("POSTGRES_DB"), user=os.getenv("POSTGRES_USER"),
                        password=os.getenv("POSTGRES_PASSWORD"))

path = ROOT / "data" / "raw" / f"fhvhv_tripdata_{period}.parquet"
if not path.exists():
    print(f"Không có file nguồn {path.name}")
    sys.exit(1)

sha = get_sha256(path)
state = get_state(conn, period)
print(f"Kỳ {period} | hash file hiện tại: {sha[:12]}")

if force:
    reason = "Chạy lại thủ công (force)"
elif state is None:
    reason = "Kỳ mới, chưa nạp lần nào"
elif state[0] != sha:
    reason = f"File nguồn thay đổi (hash cũ {(state[0] or '')[:12]})"
elif (state[1] != "SUCCESS" or state[2] != "SUCCESS" or state[3] != "SUCCESS"):
    reason = f"Lần trước chưa xong (Bronze={state[1]}, Silver={state[2]}, DW={state[3]})"
else:
    reason = None

if reason is None:
    print("Hash không đổi, cả 3 tầng đã SUCCESS -> BỎ QUA kỳ này")
    conn.close()
    sys.exit(BO_QUA)

print(f"CẦN XỬ LÝ: {reason}")
update_state(conn, period, reprocess_reason=reason)
conn.close()
sys.exit(CAN_CHAY)