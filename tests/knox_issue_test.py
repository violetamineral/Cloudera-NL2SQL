"""Knox 토큰 자동 발급 3가지 경로 확인 (가짜 KnoxSSO/knoxtoken). 실행: uv run python tests/knox_issue_test.py"""
import base64, json, os, subprocess, sys, tempfile, time
import requests
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
B = "http://127.0.0.1:18091/"; H = {"Remote-User": "kim", "Content-Type": "application/json"}

def fake_jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600})}.c2lnbmF0dXJlX3Rlc3Q"

env = dict(os.environ, LLM_BASE_URL="http://127.0.0.1:18001/v1", LLM_MODEL="m", LLM_API_KEY="k", DATA_DIR=tempfile.mkdtemp(),
           CDSW_APP_PORT="18091", ADMIN_USERS="kim", KNOX_GATEWAY_URL="http://127.0.0.1:18001/gateway")
ps = [subprocess.Popen([sys.executable, os.path.join(HERE, "fake_llm.py")], env=env, stderr=subprocess.DEVNULL),
      subprocess.Popen([sys.executable, os.path.join(ROOT, "app.py")], env=env, stderr=subprocess.DEVNULL)]
try:
    time.sleep(3)
    r = requests.post(B + "api/knox/auto", headers=H, json={}).json()
    print("1) 쿠키·서비스계정 없음:", r["ok"], r.get("needs_password"), r.get("reason"))
    assert not r["ok"] and r["needs_password"]
    r = requests.post(B + "api/knox/issue", headers=H, json={"password": "wrong"}).json(); print("2) 틀린 비밀번호:", r)
    r = requests.post(B + "api/knox/issue", headers=H, json={"password": "pw-kim"}).json()
    print("3) 비밀번호 발급:", r["active"]["sub"], r["active"]["source"]); assert r["active"]["sub"] == "kim"
    r = requests.post(B + "api/knox/auto", headers=dict(H, Cookie="hadoop-jwt=" + fake_jwt("kim")), json={"force": True}).json()
    print("4) 브라우저 SSO 쿠키:", r["ok"], r.get("method")); assert r["method"] == "sso_cookie"
    r = requests.post(B + "api/knox/auto", headers=dict(H, Cookie="hadoop-jwt=" + fake_jwt("lee")), json={"force": True}).json()
    print("5) 다른 사용자 쿠키 거부:", r["ok"], r.get("reason")); assert not r["ok"]
    requests.put(B + "api/admin/settings/knox", headers=H, json={"service_user": "svc_knox", "service_password": "pw-svc_knox"}).raise_for_status()
    r = requests.post(B + "api/knox/auto", headers=H, json={"force": True}).json()
    print("6) 서비스 계정 doAs:", r["ok"], r.get("method"), r["active"]["sub"]); assert r["method"] == "service_doas" and r["active"]["sub"] == "kim"
    print("   등록된 토큰:", [(i["label"], i["source"]) for i in r["items"]])
    print("7) 연결 점검:", requests.post(B + "api/admin/test/endpoints", headers=H, json={}).json()[0])
    print("\nOK - Knox 자동 발급 테스트 통과")
finally:
    for p in ps: p.terminate()
