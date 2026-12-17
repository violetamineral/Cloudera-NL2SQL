"""Iceberg 이력 저장 SQL 확인 (Impala 없이 가짜 커서로 생성 SQL만 출력). 실행: uv run python tests/iceberg_sql_test.py"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ["DATA_DIR"] = os.environ.get("TMPDIR", "/tmp") + "/ice_test"
import app as chat

SQL = []
class Cur:
    description = None
    def execute(self, sql, params=None): SQL.append(sql)
class Conn:
    def cursor(self): return Cur()
    def close(self): pass

chat.save_settings("iceberg", {"enabled": True, "host": "impala.example", "database": "chatbot", "table_prefix": "chat_"})
chat.ICEBERG.connect = lambda c: Conn()
chat.ICEBERG.thread = True  # 백그라운드 저장 스레드 대신 직접 flush
chat.log_instructions("global", "금액은 '억 원' 단위\n기준일은 체결일 \\ 끝", "admin")
chat.ICEBERG.put("turns", {"app_user": "u1", "knox_user": "kim", "question": "it's?", "answer": None, "total_tokens": 10,
                           "duration_sec": 1.5, "started_at": time.time()})
print("written:", chat.ICEBERG.flush())
for s in SQL:
    print(s[:400], "\n")
assert any("STORED BY ICEBERG" in s and "PARTITIONED BY SPEC (DAY(event_time))" in s for s in SQL)
assert any("INSERT INTO chatbot.chat_instructions" in s and "\\'억 원\\'" in s for s in SQL)
print("OK - Iceberg SQL 테스트 통과")
