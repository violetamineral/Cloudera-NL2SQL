"""온톨로지(Atlas) 세션 로드 테스트: 첫 질문에서 읽고, 두 번째 질문은 세션 캐시를 쓰며, 탐색 도구는 숨깁니다.
실행: uv run python tests/ontology_test.py"""
import base64, json, os, subprocess, sys, tempfile, threading, time
import requests
from flask import Flask, jsonify, request

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
fake = Flask("fake"); SEEN = []; HITS = []


@fake.post("/v1/chat/completions")
def chat():
    b = request.get_json()
    SEEN.append({"system": b["messages"][0]["content"], "tools": [t["function"]["name"] for t in b.get("tools") or []]})
    return jsonify({"model": "m", "choices": [{"message": {"role": "assistant", "content": "확인했습니다."}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}})


@fake.route("/atlas/<path:p>", methods=["GET", "POST"])
def atlas(p):
    HITS.append(p)
    if p == "v2/types/typedefs":
        return jsonify({"classificationDefs": [{"name": "PII", "description": "개인정보", "attributeDefs": [{"name": "level"}]},
                                               {"name": "업무지시_매출", "description": "매출은 취소 건을 빼고 억 원 단위로 답한다"}]})
    if p == "v2/glossary":
        return jsonify([{"guid": "g1", "name": "영업 용어"}])
    if p == "v2/glossary/g1/terms":
        return jsonify([{"name": "약정금액", "shortDescription": "고객이 약정한 총액", "assignedEntities": [{"displayText": "sales.orders.amount"}]}])
    if p == "v2/search/basic":
        return jsonify({"entities": [{"guid": "t1", "attributes": {"qualifiedName": "sales.orders@cm", "description": "주문 내역"},
                                      "classifications": [{"typeName": "Finance"}]}]})
    if p == "v2/entity/bulk":      # 질문과 관련된 테이블 설명 (atlas_table_metadata)
        return jsonify({"entities": [{"guid": "t1", "typeName": "hive_table", "attributes": {"qualifiedName": "sales.orders@cm", "comment": "주문 내역"},
                                      "relationshipAttributes": {"columns": [{"guid": "c1"}, {"guid": "c2"}]}}],
                        "referredEntities": {"c1": {"attributes": {"name": "amount", "type": "decimal(18,2)", "comment": "약정금액", "position": 1}},
                                             "c2": {"attributes": {"name": "cust_id", "type": "string", "comment": "고객번호", "position": 0}}}})
    if p == "v2/entity/guid/t1":
        return jsonify({"entity": {"relationshipAttributes": {"columns": [{"guid": "c1"}, {"guid": "c2"}]}},
                        "referredEntities": {"c1": {"attributes": {"name": "amount", "type": "decimal(18,2)", "comment": "약정금액", "position": 1}},
                                             "c2": {"attributes": {"name": "cust_id", "type": "string", "position": 0}, "classifications": [{"typeName": "PII"}]}}})
    return jsonify({})


def onto_hits():
    """온톨로지를 새로 읽은 횟수. 질문과 관련된 테이블 설명(entity, search)은 질문마다 읽으므로 세지 않는다."""
    return sum(h in ("v2/types/typedefs", "v2/glossary") for h in HITS)


def jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600})}.c2lnbmF0dXJlX3Rlc3Q"


threading.Thread(target=lambda: fake.run(port=18005), daemon=True).start()
B, H = "http://127.0.0.1:18092/", {"Remote-User": "kim", "Content-Type": "application/json"}
env = dict(os.environ, LLM_BASE_URL="http://127.0.0.1:18005/v1", LLM_MODEL="m", LLM_API_KEY="k", DATA_DIR=tempfile.mkdtemp(),
           CDSW_APP_PORT="18092", ADMIN_USERS="kim", ATLAS_URL="http://127.0.0.1:18005/atlas", IMPALA_HOST="impala.invalid")
p = subprocess.Popen([sys.executable, os.path.join(ROOT, "app.py")], env=env, stderr=subprocess.DEVNULL)
try:
    time.sleep(3)
    requests.post(B + "api/knox", headers=H, json={"token": jwt("kim")}).raise_for_status()
    conv = requests.post(B + "api/conversations", headers=H, json={}).json()

    def ask(q):
        t = requests.post(B + f"api/conversations/{conv['id']}/ask", headers=H, json={"question": q}).json()["turn"]
        for _ in range(60):
            if requests.get(B + f"api/traces/{t['trace_id']}", headers=H).json()["done"]:
                break
            time.sleep(0.3)
        return requests.get(B + f"api/conversations/{conv['id']}", headers=H).json()["turns"][-1]

    t1 = ask("이번 달 약정금액 알려줘")
    c1 = next(s for s in t1["steps"] if s["kind"] == "ctx")
    print("1st ctx:", "cached" if c1.get("cached") else "loaded", c1.get("stats"))
    n_hits = onto_hits()
    t2 = ask("고객별로 나눠줘")
    c2 = next(s for s in t2["steps"] if s["kind"] == "ctx")
    print("2nd ctx:", "cached" if c2.get("cached") else "loaded", "| Atlas 추가 호출:", onto_hits() - n_hits)
    sysmsg, tools = SEEN[-1]["system"], SEEN[-1]["tools"]
    print("tools given to LLM:", [t.split("__")[-1] for t in tools])
    assert not c1.get("cached") and c2.get("cached") and onto_hits() == n_hits
    assert "업무지시_매출" in sysmsg and "약정금액" in sysmsg and "cust_id string[PII]" in sysmsg and "[온톨로지 사용 규칙]" in sysmsg
    assert not any(t.endswith("atlas_build_context") for t in tools)
    ask("sales.orders 의 금액 합계")      # DB 이름이 있고 설명을 찾았으면 목록 조회 도구를 숨깁니다
    named = SEEN[-1]["tools"]
    assert not any(t.endswith(("impala_list_databases", "impala_list_tables")) for t in named), named
    assert "cust_id string(고객번호)" in SEEN[-1]["system"], "태그가 없어도 컬럼 설명이 들어가야 합니다"
    assert any(t.endswith("impala_describe_table") for t in tools)
    print("--- system prompt (ontology part) ---\n" + sysmsg[sysmsg.index("[온톨로지 · 업무 지시"):][:600])
    # 새 대화를 열어도 로그인 동안 읽어 둔 온톨로지를 씁니다
    conv = requests.post(B + "api/conversations", headers=H, json={}).json()
    n_hits = onto_hits()
    t3 = ask("새 대화 첫 질문")
    assert next(s for s in t3["steps"] if s["kind"] == "ctx").get("cached") and onto_hits() == n_hits, "새 대화에서도 캐시를 써야 합니다"
    print("new conversation: cached ✓ (Atlas 추가 호출 0)")
    # 로그아웃하면 지워지고 다음 질문에서 다시 읽습니다
    requests.get(B + "logout", headers=H).raise_for_status()
    t4 = ask("로그아웃 후")
    assert not next(s for s in t4["steps"] if s["kind"] == "ctx").get("cached"), "로그아웃 후에는 다시 읽어야 합니다"
    print("after logout: reloaded ✓")
    # '다시 읽기' 버튼
    requests.post(B + f"api/conversations/{conv['id']}/ontology/reset", headers=H, json={}).raise_for_status()
    t5 = ask("다시")
    assert not next(s for s in t5["steps"] if s["kind"] == "ctx").get("cached")
    print("\nOK - 온톨로지 테스트 통과")
finally:
    p.terminate()
