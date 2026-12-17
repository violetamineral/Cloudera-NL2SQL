"""로컬 스모크 테스트: 가짜 LLM + 챗봇 앱 + 통합 MCP(stdio)로 질문 한 번을 끝까지 실행합니다.
실행: uv run python tests/smoke_test.py
"""
import base64, json, os, subprocess, sys, tempfile, time
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
H = {"Remote-User": "demo_user", "Content-Type": "application/json"}
B = "http://127.0.0.1:18090/"


def fake_jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600, 'iss': 'KNOXSSO'})}.c2lnbmF0dXJlX3Rlc3Q"


def wait(url):
    for _ in range(60):
        try:
            requests.get(url, timeout=1)
            return
        except Exception:
            time.sleep(0.3)
    raise SystemExit(f"서버가 뜨지 않았습니다: {url}")


def main():
    data = tempfile.mkdtemp()
    env = dict(os.environ, LLM_BASE_URL="http://127.0.0.1:18001/v1", LLM_MODEL="fake-model", LLM_API_KEY="test-key",
               DATA_DIR=data, CDSW_APP_PORT="18090", ADMIN_USERS="demo_user")
    procs = [subprocess.Popen([sys.executable, os.path.join(HERE, "fake_llm.py")], env=env),
             subprocess.Popen([sys.executable, os.path.join(ROOT, "app.py")], env=env)]
    try:
        wait("http://127.0.0.1:18001/seen"); wait(B + "brand-logo.svg")
        assert "CDP" in requests.get(B, headers=H).text
        for sub in ("analyst_kim", "admin_lee"):  # 두 사용자 등록 → 마지막이 활성
            requests.post(B + "api/knox", headers=H, json={"label": sub, "token": fake_jwt(sub)}).raise_for_status()
        k = requests.get(B + "api/knox", headers=H).json()
        assert k["active"]["sub"] == "admin_lee", k
        # 사용자 바꾸기
        kim = next(i for i in k["items"] if i["sub"] == "analyst_kim")
        requests.post(B + f"api/knox/{kim['id']}/activate", headers=H, json={}).raise_for_status()

        conv = requests.post(B + "api/conversations", headers=H, json={}).json()
        turn = requests.post(B + f"api/conversations/{conv['id']}/ask", headers=H, json={"question": "나는 누구야?"}).json()["turn"]
        for _ in range(100):
            r = requests.get(B + f"api/traces/{turn['trace_id']}", headers=H).json()
            if r["done"]:
                break
            time.sleep(0.3)
        c = requests.get(B + f"api/conversations/{conv['id']}", headers=H).json()
        t = c["turns"][-1]
        print("status:", t["status"]); print("answer:", t["answer"])
        print("steps:", [(s["kind"], s.get("name"), s.get("tools") or s.get("error")) for s in t["steps"]])
        print("usage:", t["usage"])
        seen = requests.get("http://127.0.0.1:18001/seen").json()
        print("LLM saw tools:", seen[0]["tools"], "auth:", seen[0]["auth"])
        assert t["status"] == "completed" and "analyst_kim" in t["answer"], "Knox 토큰이 MCP까지 전달되지 않았습니다"
        assert t["knox_user"] == "analyst_kim"
        assert all("eyJ" not in json.dumps(s) or "eyJ****" in json.dumps(s) for s in t["steps"])
        # 관리자 설정 API
        s = requests.get(B + "api/admin/settings", headers=H).json()
        assert s["llm"]["api_key"] == "••••••••"
        requests.put(B + "api/admin/settings/llm", headers=H, json={"api_key": "••••••••", "temperature": 0.2}).raise_for_status()
        r = requests.post(B + "api/admin/test/llm", headers=H, json={}).json(); print("llm test:", r.get("answer") or r)
        r = requests.post(B + "api/admin/test/mcp", headers=H, json={"name": "cdp"}).json(); print("mcp test:", r)
        r = requests.post(B + "api/knox/test", headers=H, json={}).json(); print("knox test:", r)
        assert r["servers"][0]["whoami"]["knox_user"] == "analyst_kim"
        print("\nOK - 스모크 테스트 통과")
    finally:
        for p in procs:
            p.terminate()


if __name__ == "__main__":
    main()
