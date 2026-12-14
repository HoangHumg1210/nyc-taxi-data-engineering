import hashlib
from datetime import datetime

def get_sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            chunk = f.read(1024*1024)
            if not chunk:
                break
            
            h.update(chunk)
    return h.hexdigest()

# Ghi trang thai: chưa có dòng thì thêm, có rồi thù cập nhật
def update_state(conn, period, **cols):
    cols['updated_at'] = datetime.now()
    
    names = list(cols)
    sql = (f"INSERT INTO meta.period_state (period, {', '.join(names)}) "
           f"VALUES (%s, {', '.join(['%s'] * len(names))}) "
           f"ON CONFLICT (period) DO UPDATE SET "
           + ", ".join(f"{c} = EXCLUDED.{c}" for c in names))
    cur = conn.cursor()
    cur.execute(sql, [period] + [cols[c] for c in names])
    conn.commit()
    cur.close()
    
# Đọc trạng thái
def get_state(conn, period):
    cur = conn.cursor()
    cur.execute("SELECT source_sha256, bronze_status, silver_status, dw_status FROM meta.period_state WHERE period = %s", (period,))
    row = cur.fetchone()
    cur.close()
    return row