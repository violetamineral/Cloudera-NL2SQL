"""README 화면 만들기 / README screenshots: 가짜 LLM, Atlas, Impala 로 앱을 띄워 찍습니다 (실제 데이터와 계정은 쓰지 않습니다).
실행 / run: pip install playwright && playwright install chromium && python docs/screenshots.py <app folder> <output folder> <prefix>"""
import base64, json, logging, os, subprocess, sys, tempfile, threading, time
import requests
from flask import Flask, jsonify, request
from playwright.sync_api import sync_playwright

APP, OUT, PRE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3]
logging.getLogger("werkzeug").disabled = True
fake = Flask("fake")
KO = [("광화문지점", 57517), ("수지지점", 41794), ("서초지점", 35564), ("분당지점", 34686), ("잠실지점", 33410)]
EN = [("Gwanghwamun", 57517), ("Suji", 41794), ("Seocho", 35564), ("Bundang", 34686), ("Jamsil", 33410)]


def jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")  # noqa: E731
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600})}.c2lnbmF0dXJl"


@fake.post("/v1/chat/completions")
def chat():
    b = request.get_json()
    sysm, tool = b["messages"][0]["content"], any(m["role"] == "tool" for m in b["messages"])
    en = "[Answer language: English]" in sysm
    ref = next((x.split("]")[0] + "]" for x in sysm.split("- ") if x.startswith("[#") and "수탁수수료" in x[:20]), "")
    time.sleep(1)
    if not tool:
        name = next(t["function"]["name"] for t in b["tools"] if t["function"]["name"].endswith("impala_execute_query"))
        sql = ("SELECT o.org_nm AS `%s`, SUM(t.cmsn_amt) AS `%s` FROM demo.tb_trade t JOIN demo.tb_branch o ON t.org_cd = o.org_cd "
               "WHERE t.trd_dt BETWEEN '2026-11-01' AND '2026-11-30' GROUP BY o.org_nm ORDER BY SUM(t.cmsn_amt) DESC LIMIT 5"
               % (("Branch", "Commission") if en else ("지점명", "수탁수수료 합계")))
        msg = {"role": "assistant", "content": "", "tool_calls": [{"id": "c", "type": "function", "function": {"name": name, "arguments": json.dumps({"sql": sql})}}]}
    else:
        rows, head = (EN, "| Branch | Commission |") if en else (KO, "| 지점명 | 수탁수수료 합계 |")
        text = (f"Gwanghwamun had the highest commission in November at KRW 57,517 {ref}. The top 5 branches are below." if en else
                f"11월 수탁수수료가 가장 많은 곳은 광화문지점으로 57,517원입니다 {ref}. 상위 5개 지점은 아래와 같습니다.").replace(" .", ".")
        msg = {"role": "assistant", "content": text + "\n\n" + head + "\n|---|---|\n" + "\n".join(f"| {n} | {v:,} |" for n, v in rows)}
    return jsonify(model="demo-llm", choices=[{"message": msg}], usage={"prompt_tokens": 17660, "completion_tokens": 264, "total_tokens": 17924})


COLS = [("org_cd", "지점코드"), ("cmsn_amt", "수탁수수료"), ("trd_dt", "거래일자")]


@fake.route("/atlas/<path:p>", methods=["GET", "POST"])
def atlas(p):
    names = [("t1", "demo.tb_trade", "거래 내역", COLS), ("t2", "demo.tb_branch", "지점 정보", [("org_cd", "지점코드"), ("org_nm", "지점명")])]
    ents = [{"guid": g, "typeName": "hive_table", "attributes": {"qualifiedName": q + "@demo", "comment": d, "description": d}, "classifications": [{"typeName": "Sales"}],
             "relationshipAttributes": {"columns": [{"guid": g + c} for c, _ in cs]}} for g, q, d, cs in names]
    refs = {g + c: {"attributes": {"name": c, "type": "string", "comment": d, "position": i}} for g, _, _, cs in names for i, (c, d) in enumerate(cs)}
    if p == "v2/types/typedefs":
        return jsonify(classificationDefs=[{"name": "Sales", "description": "영업 데이터", "attributeDefs": []}])
    if p == "v2/glossary":
        return jsonify([{"guid": "g1", "name": "업무 용어집"}])
    if p == "v2/glossary/g1/terms":
        return jsonify([{"name": "수탁수수료", "shortDescription": "주식 매매 체결 시 받는 수수료", "assignedEntities": [{"displayText": "demo.tb_trade.cmsn_amt"}]}])
    if p == "v2/search/basic":
        return jsonify(entities=ents)
    if p == "v2/entity/bulk":
        return jsonify(entities=ents, referredEntities=refs)
    if p.startswith("v2/entity/guid/"):
        return jsonify(entity=next((e for e in ents if e["guid"] == p[-2:]), ents[0]), referredEntities=refs)
    return jsonify({})


threading.Thread(target=lambda: fake.run(port=18205), daemon=True).start()
tmp = tempfile.mkdtemp()
src = open(os.path.join(APP, "mcp_server.py"), encoding="utf8").read()
cut = src.index("@tool(", src.index("def run_sql("))
stub = f'''
def run_sql(sql, max_rows=200):
    en = "`Branch`" in sql
    c = ["Branch", "Commission"] if en else ["지점명", "수탁수수료 합계"]
    return {{"columns": c, "rows": [dict(zip(c, r)) for r in ({EN!r} if en else {KO!r})], "row_count": 5, "effective_user": "demo"}}


'''
open(tmp + "/mcp_server.py", "w", encoding="utf8").write(src[:cut] + stub + src[cut:])
env = dict(os.environ, LLM_BASE_URL="http://127.0.0.1:18205/v1", LLM_MODEL="demo-llm", LLM_API_KEY="k", DATA_DIR=tmp, CDSW_APP_PORT="18292", ADMIN_USERS="demo", TZ="Asia/Seoul",
           ATLAS_URL="http://127.0.0.1:18205/atlas", IMPALA_HOST="demo",
           MCP_SERVERS_JSON=json.dumps([{"name": "cdp", "transport": "stdio", "command": sys.executable, "args": [tmp + "/mcp_server.py"], "env": {}, "enabled": True, "require_knox": True}]))
app = subprocess.Popen([sys.executable, os.path.join(APP, "app.py")], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
B, H = "http://127.0.0.1:18292/", {"Remote-User": "demo", "Content-Type": "application/json"}
try:
    for _ in range(60):
        try:
            requests.get(B + "brand-logo", timeout=1)
            break
        except requests.RequestException:
            time.sleep(0.5)
    requests.post(B + "api/knox", headers=H, json={"token": jwt("demo")}).raise_for_status()
    os.makedirs(OUT, exist_ok=True)
    with sync_playwright() as pw:
        b = pw.chromium.launch(executable_path=os.environ.get("CHROME") or None)
        for loc, tag, q in (("ko-KR", "ko", "11월 수탁수수료 상위 5개 지점을 알려줘"), ("en-US", "en", "Top 5 branches by commission in November")):
            cx = b.new_context(locale=loc, timezone_id="Asia/Seoul", color_scheme="light", viewport={"width": 1180, "height": 800}, device_scale_factor=1.5, extra_http_headers={"Remote-User": "demo"})
            pg = cx.new_page()
            pg.add_init_script("localStorage.setItem('chatW','880')")
            pg.goto(B)
            pg.wait_for_timeout(1500)
            pg.fill("#q", q)
            pg.press("#q", "Enter")
            pg.wait_for_selector(".adm .uinfo", timeout=60000)
            pg.wait_for_timeout(6000)  # 알림이 사라질 때까지
            pg.evaluate("document.activeElement.blur();document.getElementById('scroll').scrollTop=0")
            assert pg.evaluate("LANG") == tag and pg.locator(".rvtable tbody tr").count() == 6
            pg.screenshot(path=f"{OUT}/{PRE}-chat-{tag}.png")
            pg.click("#settings")
            pg.wait_for_timeout(300)
            pg.screenshot(path=f"{OUT}/{PRE}-language-{tag}.png", clip={"x": 780, "y": 0, "width": 400, "height": 330})
            pg.mouse.click(700, 400)
            if pg.locator("[data-proc=srcs]").count():
                pg.click("[data-proc=srcs]")
                pg.click(".srcs .rfc")
                pg.wait_for_timeout(600)
                pg.evaluate("document.getElementById('scroll').scrollTop=1e6")
                pg.wait_for_timeout(300)
                pg.screenshot(path=f"{OUT}/{PRE}-sources-{tag}.png")
        b.close()
finally:
    app.terminate()
