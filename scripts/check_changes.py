import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from connections import connect_postgres
from state import update_state, get_state, get_sha256

ROOT = Path(__file__).resolve().parent.parent
# mã thoát để DAG biết chạy tiếp hay bỏ qua kỳ này
NEED_RUN, SKIP = 0, 10

period = sys.argv[1]
# DAG truyền chuỗi "True"/"False"
force = len(sys.argv) > 2 and sys.argv[2].strip().lower() in ("force", "true", "1", "yes")

conn = connect_postgres()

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
elif any(s != "SUCCESS" for s in state[1:]):
    reason = f"Lần trước chưa xong (Bronze={state[1]}, Silver={state[2]}, DW={state[3]})"
else:
    reason = None

if reason is None:
    print("Hash không đổi, cả 3 tầng đã SUCCESS -> BỎ QUA kỳ này")
    conn.close()
    sys.exit(SKIP)

print(f"CẦN XỬ LÝ: {reason}")
update_state(conn, period, reprocess_reason=reason)
conn.close()
sys.exit(NEED_RUN)
