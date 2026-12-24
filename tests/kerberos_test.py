"""Kerberos 연결 시험: 임시 KDC + SPNEGO 가짜 Atlas/Ranger + 챗봇 앱. krb5kdc와 kerberos 패키지가 있을 때만 실행합니다.
앱을 띄운 사람(alice)의 티켓이 다른 로그인 사용자(bob)에게 쓰이지 않는지까지 확인합니다.
실행: uv run python tests/kerberos_test.py
"""
import base64, importlib.util, json, os, shutil, subprocess, sys, tempfile, threading, time
import requests

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
if not shutil.which("krb5kdc") or importlib.util.find_spec("kerberos") is None:
    print("SKIP - krb5kdc 또는 kerberos 패키지가 없습니다"); sys.exit(0)
D = tempfile.mkdtemp(); B = "http://127.0.0.1:18091/"
open(f"{D}/krb5.conf", "w").write("""[libdefaults]
 default_realm = TEST.LOCAL
 dns_lookup_kdc = false
 dns_canonicalize_hostname = false
 rdns = false
[realms]
 TEST.LOCAL = {
  kdc = 127.0.0.1:18089
 }
""")
open(f"{D}/kdc.conf", "w").write(f"""[kdcdefaults]
 kdc_ports = 18089
 kdc_tcp_ports = 18089
[realms]
 TEST.LOCAL = {{
  database_name = {D}/principal
  key_stash_file = {D}/stash
  acl_file = {D}/acl
  max_life = 1h
  max_renewable_life = 7d
 }}
""")
os.environ.update(KRB5_CONFIG=f"{D}/krb5.conf", KRB5_KDC_PROFILE=f"{D}/kdc.conf", KRB5_KTNAME=f"{D}/http.kt")
run = lambda *a, **k: subprocess.run(a, check=True, capture_output=True, text=True, **k)
run("kdb5_util", "create", "-s", "-P", "master", "-r", "TEST.LOCAL")
for q in ("addprinc -pw alicepw alice", "addprinc -pw bobpw bob", "addprinc -randkey HTTP/localhost", f"ktadd -k {D}/http.kt HTTP/localhost"):
    run("kadmin.local", "-r", "TEST.LOCAL", "-q", q)
kdc = subprocess.Popen(["krb5kdc", "-n"])
time.sleep(1)
run("kinit", "-c", f"{D}/owner", "alice", input="alicepw\n")

import kerberos
from flask import Flask, request, jsonify
rest, GOT = Flask("spnego"), []


@rest.route("/<path:p>", methods=["GET", "POST"])
def any_(p):
    h = request.headers.get("Authorization", "")
    if not h.startswith("Negotiate "):
        return "no", 401, {"WWW-Authenticate": "Negotiate"}
    _, ctx = kerberos.authGSSServerInit("HTTP@localhost")
    kerberos.authGSSServerStep(ctx, h.split(" ", 1)[1])
    GOT.append(kerberos.authGSSServerUserName(ctx))
    return jsonify([{"id": 1, "name": "cm_hive", "type": "hive", "isEnabled": True}])


threading.Thread(target=lambda: rest.run(port=18092), daemon=True).start()
env = dict(os.environ, KRB5CCNAME=f"FILE:{D}/owner", LLM_BASE_URL="http://127.0.0.1:18001/v1", LLM_MODEL="m", LLM_API_KEY="k", KRB_CACHE_DIR=f"{D}/cc",
           DATA_DIR=f"{D}/data", CDSW_APP_PORT="18091", ADMIN_USERS="alice,bob,carol")
procs = [kdc, subprocess.Popen([sys.executable, f"{HERE}/fake_llm.py"], env=env), subprocess.Popen([sys.executable, f"{ROOT}/app.py"], env=env)]
H = lambda u: {"Remote-User": u, "Content-Type": "application/json"}


def call(m, path, u, ok=True, **body):
    r = requests.request(m, B + path, headers=H(u), json=body)
    assert r.ok == ok, (path, r.status_code, r.text[:500])
    return r.json()


def tool(u, name):
    return requests.post(B + "api/admin/test/tool", headers=H(u), json={"server": "krb", "tool": name}).json()


try:
    for _ in range(80):
        try:
            requests.get(B + "brand-logo.svg", timeout=1); requests.get("http://127.0.0.1:18001/seen", timeout=1); break
        except Exception:
            time.sleep(0.3)
    k = call("GET", "api/knox", "bob")
    assert k["mode"] == "knox" and k["modes"] == ["knox"], k
    call("POST", "api/auth/mode", "bob", ok=False, mode="kerberos")
    script = json.dumps({"mcpServers": {
        "cdp": {"command": "python", "args": [f"{ROOT}/mcp_server.py"]},
        "krb": {"command": "python", "args": [f"{ROOT}/mcp_server.py"], "auth": "kerberos",
                "env": {"RANGER_URL": "http://localhost:18092", "ATLAS_URL": "http://localhost:18092/api/atlas"}}}})
    assert len(call("PUT", "api/admin/settings/mcp_servers", "alice", text=script)["servers"]) == 2
    # 앱을 띄운 사람과 같은 로그인 사용자는 CAI 티켓을 그대로 쓴다
    a = call("POST", "api/auth/mode", "alice", mode="kerberos")["kerberos"]
    assert a["ok"] and a["source"] == "cai" and a["principal"] == "alice@TEST.LOCAL", a
    # 다른 사용자는 앱을 띄운 사람의 티켓을 쓰지 못한다
    b = call("POST", "api/auth/mode", "bob", mode="kerberos")["kerberos"]
    assert not b["ok"], b
    assert "티켓이 없습니다" in tool("bob", "ranger_list_services").get("error", ""), "bob이 티켓 없이 실행됨"
    assert GOT == [], GOT
    assert "맞지 않습니다" in call("POST", "api/kerberos/login", "bob", ok=False, password="wrong")["error"]
    assert "등록되지 않은" in call("POST", "api/kerberos/login", "carol", ok=False, password="x")["error"]
    b = call("POST", "api/kerberos/login", "bob", password="bobpw")["kerberos"]
    assert b["ok"] and b["source"] == "login" and b["principal"] == "bob@TEST.LOCAL" and b["exp"] > time.time(), b
    r = tool("bob", "ranger_list_services"); assert r.get("ok"), r
    r = tool("alice", "ranger_list_services"); assert r.get("ok"), r
    assert GOT == ["bob@TEST.LOCAL", "alice@TEST.LOCAL"], GOT
    # 질문 끝까지: Kerberos 서버만 연결되고 bob으로 조회
    conv = call("POST", "api/conversations", "bob")
    turn = call("POST", f"api/conversations/{conv['id']}/ask", "bob", question="나는 누구야?")["turn"]
    for _ in range(100):
        if call("GET", f"api/traces/{turn['trace_id']}", "bob")["done"]:
            break
        time.sleep(0.3)
    t = call("GET", f"api/conversations/{conv['id']}", "bob")["turns"][-1]
    assert t["status"] == "completed" and t["knox_user"] == "bob", t
    assert [s["name"] for s in t["steps"] if s["kind"] == "mcp"] == ["krb"], t["steps"]
    # 로그아웃하면 티켓이 지워진다
    requests.get(B + "logout", headers=H("bob"))
    assert not call("GET", "api/knox", "bob")["kerberos"]["ok"]
    blob = "".join(open(os.path.join(r_, f), errors="ignore").read() for r_, _, fs in os.walk(f"{D}/data") for f in fs)
    assert "bobpw" not in blob, "비밀번호가 파일에 남음"
    print("OK - Kerberos 테스트 통과")
finally:
    for p in procs:
        p.terminate()
