"""빠른 단위 테스트: 도구 결과 → 표 변환, 생각 과정 분리, 차트 판정, 내려받기 파일. 실행: uv run python tests/unit_test.py"""
import os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())
import app

# 1) 목록 형태 도구 결과(Ranger 서비스, DB 목록 등) → 표
r = app._parse_tool_output('[{"name":"db1","comment":null},{"name":"db2","comment":"x"}]')
assert r["previews"][0]["rows"] == [{"name": "db1", "comment": None}, {"name": "db2", "comment": "x"}], r
r = app._parse_tool_output('{"columns":["name"],"rows":[{"name":"a"}],"row_count":1}')
assert r["previews"][0]["columns"] == ["name"], r
# 2) gemma 생각 과정 분리
assert app._split_thoughts("<|channel>thought\n생각<channel|>답") == ("생각", "답")
# 3) 차트 판정: 단위가 붙은 숫자, 값이 모두 같은 열 제외
cols = ["시각", "건수", "고객"]
rows = [{"시각": f"23:5{i}", "건수": f"{i + 1}건", "고객": "0명"} for i in range(5)]
sp = app.chart_spec(cols, rows)
assert sp and sp["label"] == "시각" and [s["name"] for s in sp["series"]] == ["건수"], sp
# 4) 내려받기 파일
d = {"title": "t", "question": "q", "answer": "## h\n- a", "columns": cols, "rows": rows, "sql": ["SELECT 1"]}
for f in ("xlsx", "docx", "pptx"):
    assert len(app.EXPORTERS[f][0](d)) > 1000, f
# 5) OVER () 총합은 LIMIT 전에 계산되므로, 잘린 행의 합과 다르면 알려 준다
q = "SELECT a, SUM(b) OVER () AS `전체 합계` FROM t ORDER BY b DESC LIMIT 2"
res = lambda t: {"previews": [{"columns": ["지점", "금액 합계", "전체 합계"], "rows": [{"지점": "가", "금액 합계": "30", "전체 합계": t}, {"지점": "나", "금액 합계": "20", "전체 합계": t}]}]}  # noqa: E731
assert "50" in app._limit_note(q, res("90")) and not app._limit_note(q, res("50")) and not app._limit_note(q.replace(" LIMIT 2", ""), res("90"))
print("OK - 단위 테스트 통과")
