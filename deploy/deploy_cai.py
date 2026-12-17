"""CAI Workbench 프로젝트에 챗봇을 src/ 로 올리고 Application을 만들거나 다시 시작합니다.

사용법 (이 폴더의 상위에서):
  export CAI_API_KEY=...      # CAI → User Settings → API Keys 에서 만든 API v2 키
  uv run python deploy/deploy_cai.py --url https://<ml-domain>/<owner>/<project>           # 계획만 출력 (기본)
  uv run python deploy/deploy_cai.py --url https://<ml-domain>/<owner>/<project> --apply   # 실제 업로드 + 앱 배포
옵션:
  --env-file deploy/app.env   앱 환경변수(KEY=VALUE 줄). LLM_BASE_URL, LLM_MODEL, IMPALA_HOST, RANGER_URL 등
  --with-mcp-app              통합 MCP 서버도 별도 앱(HTTP)으로 띄웁니다
  --insecure                  사내 인증서를 확인하지 않습니다 (가능하면 REQUESTS_CA_BUNDLE 사용)
"""
import argparse
import getpass
import json
import os
import re
import sys
import time
from urllib.parse import urlparse

try:  # 사내 CA처럼 OS(키체인)에 등록된 인증서를 그대로 신뢰합니다
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = ["app.py", "mcp_server.py", "launch_app.py", "requirements.txt", "README.md", "mcp_servers.example.json", "ares_ca.pem",
         "cloudera_logo.png"]
REMOTE_DIR = "src"


class CAI:
    def __init__(self, domain, key, verify):
        self.base = f"https://{domain}"
        self.s = requests.Session()
        self.s.headers["Authorization"] = f"Bearer {key}"
        self.s.verify = verify

    def call(self, method, path, **kw):
        r = self.s.request(method, self.base + path, timeout=kw.pop("timeout", 60), **kw)
        if r.status_code >= 400:
            raise SystemExit(f"✗ {method} {path} → HTTP {r.status_code}: {r.text[:500]}")
        return r.json() if r.content and "json" in r.headers.get("Content-Type", "") else r

    def pages(self, path, key, params=None):
        params, out = dict(params or {}, page_size=100), []
        while True:
            d = self.call("GET", path, params=params)
            out += d.get(key) or []
            if not d.get("next_page_token"):
                return out
            params["page_token"] = d["next_page_token"]


def find_project(cai, owner, slug):
    # URL의 프로젝트 부분은 slug(예: data-assistant)이고 이름(예: Data Assistant)과 다를 수 있습니다
    cands = [p for p in cai.pages("/api/v2/projects", "projects") if (p.get("owner") or {}).get("username") == owner]
    norm = lambda x: re.sub(r"[^a-z0-9]+", "-", (x or "").lower()).strip("-")  # noqa: E731
    hit = [p for p in cands if (p.get("slug") or "").split("/")[-1] == slug] or \
          [p for p in cands if norm(p.get("name")) == norm(slug)]
    if not hit:
        raise SystemExit(f"✗ 프로젝트 {owner}/{slug}를 찾지 못했습니다. {owner}의 프로젝트: {[p.get('name') for p in cands]}")
    return hit[0]


def find_upload_op(cai):
    """워크스페이스 swagger에서 파일 업로드 API를 찾습니다 (버전마다 다를 수 있어서)."""
    spec = cai.call("GET", "/api/v2/swagger.json")
    ops = []
    for path, item in (spec.get("paths") or {}).items():
        for method, op in item.items():
            oid = (op.get("operationId") or "")
            if "/files" in path and method in ("put", "post") and re.search(r"upload|file", oid, re.I):
                ops.append({"path": path, "method": method.upper(), "operationId": oid,
                            "params": [(p.get("name"), p.get("in"), p.get("type")) for p in op.get("parameters") or []],
                            "consumes": op.get("consumes") or spec.get("consumes")})
    return ops


def upload(cai, op, project_id, files):
    """찾은 업로드 API 형식에 맞춰 파일을 올립니다."""
    names = [p[0] for p in op["params"]]
    for local, remote in files:
        with open(local, "rb") as f:
            data = f.read()
        if "{path}" in op["path"]:
            url = op["path"].replace("{project_id}", project_id).replace("{path}", requests.utils.quote(remote, safe=""))
            field = next((n for n, i, t in op["params"] if i == "formData"), "file")
            cai.call(op["method"], url, files={field: (os.path.basename(remote), data)})
        else:
            # 이 API는 같은 이름이 있으면 덮어쓰지 않고 'app(1).py'로 저장하므로, 기존 파일을 먼저 지웁니다
            r = cai.s.delete(f"{cai.base}/api/v2/projects/{project_id}/files/{requests.utils.quote(remote, safe='/')}", timeout=60)
            if r.status_code not in (200, 204, 404):
                raise SystemExit(f"✗ 기존 {remote} 삭제 실패 HTTP {r.status_code}: {r.text[:300]}")
            url = op["path"].replace("{project_id}", project_id)
            # UploadFile: form 필드 이름(key)이 저장 경로입니다 (예: src/app.py=@app.py)
            cai.call(op["method"], url, files={remote: (os.path.basename(remote), data)}, timeout=120)
        print(f"  ✓ {remote} ({len(data):,} bytes)  [{op['operationId']} {','.join(names)}]")


def pick_runtime(cai, py="3.12"):
    """기본 Python 3.12: 3.13은 X.509 검증이 엄격해 AKI 확장이 없는 사설 인증서(예: 일부 PvC Base 클러스터)를 거부합니다."""
    rts = cai.pages("/api/v2/runtimes", "runtimes", {"search_filter": json.dumps({"kernel": "Python", "edition": "Standard"})})
    rts = [r for r in rts if "Workbench" in (r.get("editor") or "") and re.search(r"Python 3\.(1[0-9])", r.get("kernel") or "")]
    if not rts:
        raise SystemExit("✗ Python 3.10+ Workbench Standard 런타임을 찾지 못했습니다. --runtime 으로 지정하세요.")
    rts = [r for r in rts if f"Python {py}" in (r.get("kernel") or "")] or rts
    rts.sort(key=lambda r: (r.get("kernel"), r.get("full_version") or r.get("image_identifier")), reverse=True)
    return rts[0]["image_identifier"]


def read_env(path):
    env = {}
    if path and os.path.isfile(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def deploy_app(cai, pid, body, apply):
    apps = cai.pages(f"/api/v2/projects/{pid}/applications", "applications")
    cur = next((a for a in apps if a.get("name") == body["name"]), None)
    shown = {k: v for k, v in body.items() if k != "environment"}
    print(f"  앱 {'업데이트+재시작' if cur else '생성'}: {json.dumps(shown, ensure_ascii=False)}")
    print(f"  환경변수: {sorted(body['environment'])}")
    if not apply:
        return None
    if cur:
        upd = {k: body[k] for k in ("script", "cpu", "memory", "runtime_identifier")}
        upd["environment"] = json.dumps(body["environment"])  # 수정 API(Application)는 environment를 JSON 문자열로 받습니다
        cai.call("PATCH", f"/api/v2/projects/{pid}/applications/{cur['id']}", json=upd)
        cai.call("POST", f"/api/v2/projects/{pid}/applications/{cur['id']}:restart", json={})
        return cur["id"]
    return cai.call("POST", f"/api/v2/projects/{pid}/applications", json=body)["id"]


def wait_running(cai, pid, app_id, name):
    for _ in range(90):
        a = cai.call("GET", f"/api/v2/projects/{pid}/applications/{app_id}")
        st = a.get("status") or ""
        print(f"\r  {name}: {st:<30}", end="", flush=True)
        if "RUNNING" in st:
            print()
            return a
        if re.search(r"FAIL|STOPPED|ERROR", st):
            print()
            raise SystemExit(f"✗ {name} 시작 실패 ({st}). Applications → {name} → Logs를 확인하세요.")
        time.sleep(5)
    print()
    return a


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True, help="https://<ml-domain>/<owner>/<project>")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--env-file", default=os.path.join(ROOT, "deploy", "app.env"))
    ap.add_argument("--with-mcp-app", action="store_true")
    ap.add_argument("--runtime", default="")
    ap.add_argument("--python", default="3.12", help="런타임 Python 버전 (기본 3.12)")
    ap.add_argument("--name", default="data-assistant")
    ap.add_argument("--insecure", action="store_true")
    a = ap.parse_args()

    u = urlparse(a.url)
    owner, slug = [x for x in u.path.split("/") if x][:2]
    domain = u.hostname
    key_file = os.path.join(ROOT, "deploy", ".cai_api_key")  # 대화나 명령 기록에 키가 남지 않게 파일로도 받습니다
    key = os.environ.get("CAI_API_KEY") or (open(key_file).read().strip() if os.path.isfile(key_file) else "") \
        or getpass.getpass("CAI API v2 키: ")
    cai = CAI(domain, key, False if a.insecure else os.environ.get("REQUESTS_CA_BUNDLE", True))

    print(f"■ 프로젝트 {owner}/{slug} @ {domain}")
    proj = find_project(cai, owner, slug)
    pid = proj["id"]
    print(f"  id={pid} name={proj.get('name')}")

    print("■ 파일 업로드 API 확인")
    ops = find_upload_op(cai)
    for o in ops:
        print(f"  - {o['method']} {o['path']} ({o['operationId']}) params={o['params']}")
    if not ops:
        raise SystemExit("✗ swagger에서 파일 업로드 API를 찾지 못했습니다.")
    op = next((o for o in ops if re.search("upload", o["operationId"], re.I)), ops[0])
    files = [(os.path.join(ROOT, f), f"{REMOTE_DIR}/{f}") for f in FILES]
    print(f"■ 업로드 대상 ({op['method']} {op['path']}): {[r for _, r in files]}")
    if a.apply:
        upload(cai, op, pid, files)

    runtime = a.runtime or pick_runtime(cai, a.python)
    print(f"■ 런타임: {runtime}")
    env = read_env(a.env_file)
    env.setdefault("DATA_DIR", "/home/cdsw/.mcp_chats")
    sub = re.sub(r"[^a-z0-9-]", "-", f"{a.name}-{owner}".lower())[:60]
    targets = [({"name": a.name, "subdomain": sub, "description": "CDP MCP 챗봇 (AI Inference + MCP + Knox)",
                 "script": f"{REMOTE_DIR}/launch_app.py", "cpu": 1, "memory": 4, "nvidia_gpu": 0,
                 "runtime_identifier": runtime, "bypass_authentication": False,
                 "environment": dict(env, APP_ENTRY="app.py")}, sub)]
    if a.with_mcp_app:
        msub = re.sub(r"[^a-z0-9-]", "-", f"{a.name}-mcp-{owner}".lower())[:60]
        targets.append(({"name": f"{a.name}-mcp", "subdomain": msub, "description": "CDP 통합 MCP 서버 (/mcp)",
                         "script": f"{REMOTE_DIR}/launch_app.py", "cpu": 1, "memory": 2, "nvidia_gpu": 0,
                         "runtime_identifier": runtime, "bypass_authentication": False,
                         "environment": {k: v for k, v in env.items() if k not in ("ADMIN_USERS", "DATA_DIR", "APP_TITLE", "KNOX_TOKEN_PERSIST")} | {"APP_ENTRY": "mcp_server.py"}}, msub))
    print("■ 애플리케이션")
    for body, s in targets:
        app_id = deploy_app(cai, pid, body, a.apply)
        if app_id:
            wait_running(cai, pid, app_id, body["name"])
        print(f"  → https://{s}.{domain}" + ("/mcp" if body["environment"].get("APP_ENTRY") == "mcp_server.py" else ""))
    if not a.apply:
        print("\n(계획만 출력했습니다. 실제로 반영하려면 --apply 를 붙이세요.)")


if __name__ == "__main__":
    sys.exit(main())
