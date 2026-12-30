"""
CDP MCP 챗봇 (Cloudera AI Application) — Open WebUI 스타일

동작 순서
1. Cloudera AI가 넣어 주는 REMOTE-USER 헤더로 앱 로그인 사용자를 확인합니다.
2. 사용자는 화면에서 자기 Knox 토큰(여러 개 가능)을 등록하고, 어떤 Knox 사용자로 조회할지 고릅니다.
3. 질문하면 앱이 직접 Cloudera AI Inference의 LLM 엔드포인트(OpenAI 호환)를 부르고,
   등록된 MCP 서버의 도구를 LLM에 알려 줍니다. LLM이 도구를 부르면 앱이 MCP 서버에 Knox 토큰을 붙여 실행합니다.
   (HTTP MCP: X-Knox-Token 헤더 / stdio MCP: KNOX_TOKEN 환경변수)
   사용자가 '내 인증'에서 Kerberos를 고르면 Knox 대신 그 사용자의 티켓으로 실행합니다 (stdio MCP: KRB5CCNAME).
4. 대화 이력과 업무 지시문은 로컬 JSON에 저장하고, Iceberg 설정이 있으면 Impala로 Iceberg 테이블에도 쌓습니다.

LLM·MCP·Iceberg 설정은 관리자 화면(전체 채팅 기록 → 설정)에서 바꿀 수 있고, 아래 환경변수는 처음 기본값입니다.

환경변수
  LLM_BASE_URL        AI Inference 엔드포인트 주소 (…/namespaces/serving-default/endpoints/<이름>/v1)
  LLM_MODEL           모델 ID (엔드포인트의 Model ID)
  LLM_API_KEY         (선택) 비우면 CAI가 넣어 주는 /tmp/jwt 의 CDP 토큰을 씁니다
  MCP_SERVERS_JSON    (선택) MCP 서버 목록 JSON. 비우면 같은 폴더의 mcp_server.py를 stdio로 실행
  ICEBERG_JSON        (선택) Iceberg 이력 저장 설정 JSON (화면에서 설정 권장)
  KNOX_TOKEN_PERSIST  (선택) Knox 토큰을 파일(DATA_DIR/_knox, 권한 600)에도 저장, 기본 false(메모리만)
  ADMIN_USERS         (선택) 추가 관리자 ID. 기본 관리자는 CAI 프로젝트 owner와 admin 권한 collaborator
  TEST_USERS          (선택) 관리자가 '일반 사용자로 테스트'에 쓰는 계정 이름, 기본 test_user
  DATA_DIR            (선택) 대화 기록 저장 폴더, 기본 /home/cdsw/.mcp_chats
  APP_TITLE / BRAND_NAME / LOGO_URL / SUGGESTIONS_JSON / SHOW_HISTORY / SHOW_USER_INFO  (선택) 화면 설정
  HISTORY_TURNS       (선택) 함께 보낼 이전 대화 수, 기본 6
  RUN_TIMEOUT_SECONDS (선택) 질문~답변 최대 시간, 기본 300
  PRICE_INPUT_PER_1M / PRICE_OUTPUT_PER_1M / PRICE_CURRENCY  (선택) 비용 계산
  INSTRUCTIONS_FILE / INSTRUCTIONS_MAX  (선택) 업무 지시문 파일과 최대 글자 수
  LOGOUT_URL / WORKBENCH_LOGOUT_URL     (선택) 로그아웃 주소
"""

import asyncio
import base64
import copy
import dataclasses
import glob
import html
import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from decimal import Decimal
from contextlib import AsyncExitStack

import requests
from flask import Flask, Response, abort, jsonify, request

app = Flask(__name__)
app.json.sort_keys = False  # 결과 표의 컬럼 순서를 그대로 유지


def _flag(name, default):
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


HISTORY_TURNS = int(os.environ.get("HISTORY_TURNS", "6"))
DATA_DIR = os.environ.get("DATA_DIR", "/home/cdsw/.mcp_chats")
APP_TITLE = os.environ.get("APP_TITLE", "자연어 분석")
APP_SUB = os.environ.get("APP_SUB", "")
INSTRUCTIONS_FILE = os.environ.get("INSTRUCTIONS_FILE") or os.path.join(DATA_DIR, "_instructions.md")
INSTR_MAX = int(os.environ.get("INSTRUCTIONS_MAX", "20000"))
SETTINGS_FILE = os.path.join(DATA_DIR, "_settings.json")
PRICE_IN = float(os.environ.get("PRICE_INPUT_PER_1M", "0") or 0)
PRICE_OUT = float(os.environ.get("PRICE_OUTPUT_PER_1M", "0") or 0)
PRICE_CURRENCY = os.environ.get("PRICE_CURRENCY", "$")
RUN_TIMEOUT_SEC = max(30, int(os.environ.get("RUN_TIMEOUT_SECONDS", "300")))
KNOX_PERSIST = _flag("KNOX_TOKEN_PERSIST", True)  # 재시작해도 토큰 유지 (DATA_DIR/_knox, 권한 600)

SHOW_HISTORY = _flag("SHOW_HISTORY", True)
SHOW_USER_INFO = _flag("SHOW_USER_INFO", True)
SHOW_FILES = False
DEFAULT_SUGGESTIONS = [
    "내가 접근할 수 있는 데이터베이스와 테이블 목록 보여줘.",
    "sales.orders 테이블 컬럼 구조 알려줘.",
    "지난달 일별 주문 건수 추이 보여줘.",
    "Atlas에서 PII 태그가 붙은 테이블 찾아줘.",
    "sales.orders 테이블의 계보(lineage)를 알려줘.",
    "내 계정에 적용된 Ranger 정책 요약해줘.",
    "오늘 접근이 거부된(denied) 감사 로그 보여줘.",
    "OpenSearch 인덱스 목록과 문서 수 보여줘.",
    "상품 설명 인덱스에서 '환불 정책'과 비슷한 문서 찾아줘.",
    "Iceberg 테이블 sales.orders 스냅샷 이력 보여줘.",
]
try:
    SUGGESTIONS = json.loads(os.environ.get("SUGGESTIONS_JSON", "") or "null") or DEFAULT_SUGGESTIONS
except Exception:
    SUGGESTIONS = DEFAULT_SUGGESTIONS
_LOGO_URL = os.environ.get("LOGO_URL", "").strip()
LOGO_HTML = (f'<img src="{html.escape(_LOGO_URL, quote=True)}" alt="">'
             if _LOGO_URL and "'" not in _LOGO_URL and not _LOGO_URL.lower().startswith("javascript:") else "C")
BRAND_NAME = os.environ.get("BRAND_NAME", "챗봇")
_HERE = os.path.dirname(os.path.abspath(globals().get("__file__") or os.getcwd() + "/_"))
_LOGO_CANDIDATES = [os.environ.get("BRAND_LOGO_FILE") or ""] + [
    os.path.join(d, n) for d in (_HERE, os.path.join(os.getcwd(), "src"), os.getcwd(), "/home/cdsw/src", "/home/cdsw")
    for n in ("cloudera_logo.png", "cloudera_logo.svg")]
BRAND_LOGO_REMOTE = os.environ.get("BRAND_LOGO_REMOTE", "")
BRAND_HTML = ('<img class="cwmimg" src="brand-logo" alt="CLOUDERA" '
              'onerror="this.outerHTML=\'<span class=&quot;cwm&quot;>CLOUDERA</span>\'">'
              f'<span class="bname">{html.escape(BRAND_NAME)}</span>')


def _brand_logo_path() -> str:
    return next((p for p in _LOGO_CANDIDATES if p and os.path.isfile(p)), "")


ADMIN_USERS_EXTRA = {u.strip().split("@", 1)[0].lower()
               for u in (os.environ.get("ADMIN_USERS") or "").split(",") if u.strip()}  # 프로젝트 권한 외 추가 관리자
_DOMAIN = os.environ.get("CDSW_DOMAIN", "")
WORKBENCH_LOGOUT_URL = os.environ.get("WORKBENCH_LOGOUT_URL") or (f"https://{_DOMAIN}/logout" if _DOMAIN else "")
LOGOUT_URL = os.environ.get("LOGOUT_URL") or WORKBENCH_LOGOUT_URL or "/"

_VALID_USER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@-]{0,127}$")
_VALID_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_LOCK = threading.RLock()

# ---- 진단 로그 (CAI는 앱 로그 API가 없어 DATA_DIR 파일로 남깁니다) ----
import faulthandler  # noqa: E402
import logging  # noqa: E402
from logging.handlers import RotatingFileHandler  # noqa: E402

log = logging.getLogger("chatapp")
try:
    os.makedirs(DATA_DIR, exist_ok=True)
    _h = RotatingFileHandler(os.path.join(DATA_DIR, "_app.log"), maxBytes=2_000_000, backupCount=2, encoding="utf-8")
    _h.setFormatter(logging.Formatter("%(asctime)s %(threadName)s %(levelname)s %(message)s"))
    log.addHandler(_h)
    log.setLevel(logging.INFO)
    # werkzeug 요청 로그도 콘솔(ipykernel 스트림) 대신 파일로: 콘솔 쓰기가 멈추면 모든 요청이 멈춥니다
    _wz = logging.getLogger("werkzeug")
    _wz.handlers = [_h]
    _wz.setLevel(logging.WARNING)
    _wz.propagate = False
    if _flag("DIAG_STACKS", False):  # 멈춤 진단용: 모든 스레드 스택을 주기적으로 기록
        _STACKS = open(os.path.join(DATA_DIR, "_stacks.log"), "w")
        faulthandler.dump_traceback_later(int(os.environ.get("DIAG_STACKS_SECONDS", "60")), repeat=True, file=_STACKS)
except Exception:  # noqa: BLE001
    pass


def _mcp_errlog():
    """MCP stdio 자식 프로세스의 stderr는 앱 stderr와 섞지 않고 파일로 받습니다."""
    try:
        return open(os.path.join(DATA_DIR, "_mcp_stderr.log"), "a", encoding="utf-8")
    except Exception:  # noqa: BLE001
        return sys.stderr


# ---------------------------------------------------------------------------
# 앱 설정 (LLM / MCP 서버 / Iceberg) — 환경변수가 기본값, 관리자가 화면에서 바꾸면 _settings.json에 저장
# ---------------------------------------------------------------------------

def _find_mcp_script() -> str:
    for d in (_HERE, os.getcwd(), os.path.join(os.getcwd(), "src"), "/home/cdsw/src",
              os.path.join(os.getcwd(), "cai_mcp_chatbot"), "/home/cdsw/cai_mcp_chatbot"):
        p = os.path.join(d, "mcp_server.py")
        if os.path.isfile(p):
            return p
    return "mcp_server.py"


def _load_en() -> dict:
    """화면 영어 문구 (i18n_en.tsv: 한국어<탭>영어, §와 {0}은 바뀌는 값)."""
    try:
        with open(os.path.join(_HERE, "i18n_en.tsv"), encoding="utf-8") as f:
            return dict(x.rstrip("\n").split("\t", 1) for x in f if "\t" in x)
    except OSError:
        return {}


EN = _load_en()
ANSWER_EN = """[Answer language: English]
The user chose the English screen. This overrides every earlier rule about language.
- Write the whole final answer in English, including table headers, even when the question or data is Korean.
- In SQL, use English aliases in backticks (e.g. `Branch`, `Total commission`) instead of Korean ones.
- Keep data values such as branch or person names exactly as stored. Write amounts in won as KRW 57,517."""


def _env_json(name, default):
    try:
        return json.loads(os.environ.get(name, "") or "null") or default
    except ValueError:
        return default


DEFAULT_SYSTEM_PROMPT = """당신은 Cloudera Data Platform(CDP) 데이터 어시스턴트입니다.
- 사용 가능한 도구(MCP)로 실제 데이터를 확인한 뒤 답하고, 추측으로 숫자나 테이블 이름을 만들지 마세요.
- 테이블 구조를 모르면 먼저 목록·DESCRIBE 도구로 확인한 뒤 SQL을 작성하세요.
- 권한 오류(403/AuthorizationException)가 나면 다른 방법으로 우회하지 말고, 사용자에게 권한이 없다고 알려 주세요.
- 답변은 한국어로, 핵심 요약을 먼저 쓰고 표가 필요하면 마크다운 표로 보여 주세요."""

DEFAULT_SETTINGS = {
    "llm": {"base_url": os.environ.get("LLM_BASE_URL", "").rstrip("/"), "model": os.environ.get("LLM_MODEL", ""),
            "api_key": os.environ.get("LLM_API_KEY", ""), "temperature": 0.1, "max_tokens": 4096,
            "max_tool_rounds": 8, "tool_result_chars": 20000, "verify_ssl": True,
            # 인증: api_key(장기 JWT 토큰, 기본) | cdp_access_key(CDP Access Key로 1시간짜리 토큰을 자동 발급·갱신)
            "auth_mode": "api_key", "cdp_endpoint_url": os.environ.get("CDP_ENDPOINT_URL", "").rstrip("/"),
            "cdp_access_key_id": "", "cdp_private_key": "", "workload_name": "DE",
            "system_prompt": DEFAULT_SYSTEM_PROMPT},
    "mcp_servers": _env_json("MCP_SERVERS_JSON", [
        {"name": "cdp", "transport": "stdio", "command": "python", "args": [_find_mcp_script()],
         "env": {}, "enabled": True, "require_knox": True},
    ]),
    "iceberg": dict({"enabled": False, "host": "", "port": 443, "http_path": "cliservice", "use_ssl": True,
                     "auth": "ldap", "user": "", "password": "", "jwt": "", "knox_user": "", "database": "chatbot",
                     "table_prefix": "chat_", "flush_seconds": 10}, **_env_json("ICEBERG_JSON", {})),
    # CDP 서비스 주소: 통합 MCP(stdio)를 실행할 때 환경변수로 넘깁니다 → 바꾸면 다음 질문부터 반영(앱 재시작 불필요)
    "services": {"atlas_url": os.environ.get("ATLAS_URL", ""), "ranger_url": os.environ.get("RANGER_URL", ""),
                 "opensearch_url": os.environ.get("OPENSEARCH_URL", ""), "opensearch_model_id": os.environ.get("OPENSEARCH_MODEL_ID", ""),
                 "impala_host": os.environ.get("IMPALA_HOST", ""), "impala_port": os.environ.get("IMPALA_PORT", "443"),
                 "impala_http_path": os.environ.get("IMPALA_HTTP_PATH", "cliservice"),
                 "impala_database": os.environ.get("IMPALA_DATABASE", "default"), "impala_auth": os.environ.get("IMPALA_AUTH", "jwt"),
                 "knox_auth_mode": os.environ.get("KNOX_AUTH_MODE", "cookie"), "ca_bundle": os.environ.get("CA_BUNDLE", ""),
                 "verify_ssl": os.environ.get("VERIFY_SSL", "true").lower() not in ("0", "false", "no")},
    # Knox 토큰 자동 발급: KnoxSSO 로그인(websso) → homepage/knoxtoken 으로 로그인 사용자의 토큰을 받습니다
    # 온톨로지(Atlas): 로그인 후 첫 질문에서 한 번 읽어 로그아웃할 때까지(최대 max_age_hours) LLM 지시에 넣습니다
    "atlas_ctx": {"enabled": True, "cache_scope": "login", "max_age_hours": 12, "entity_types": "hive_table", "classification": "_ALL_CLASSIFICATION_TYPES",
                  "max_tables": 100, "detail_tables": 40, "include_glossary": True, "max_terms": 300,
                  "instruction_markers": "업무지시,지시,규칙,instruction,rule", "max_chars": 30000, "hide_explore_tools": True},
    "knox": {"gateway_url": os.environ.get("KNOX_GATEWAY_URL", "").rstrip("/"),
             "sso_path": "knoxsso/api/v1/websso", "token_path": "homepage/knoxtoken/api/v1/token",
             "cookie_name": "hadoop-jwt", "lifespan": "", "use_browser_cookie": True,
             "service_user": "", "service_password": "", "verify_ssl": True, "ca_bundle": os.environ.get("CA_BUNDLE", "")},
}
SECRET_FIELDS = {("llm", "api_key"), ("llm", "cdp_private_key"), ("iceberg", "password"), ("iceberg", "jwt"),
                 ("knox", "service_password")}
MASK = "••••••••"
_SETTINGS = {"data": None}


def get_settings() -> dict:
    with _LOCK:
        if _SETTINGS["data"] is None:
            data = copy.deepcopy(DEFAULT_SETTINGS)
            try:
                saved = json.load(open(SETTINGS_FILE, encoding="utf-8"))
                for sec in ("llm", "iceberg", "knox", "services", "atlas_ctx"):
                    data[sec].update(saved.get(sec) or {})
                if isinstance(saved.get("mcp_servers"), list):
                    data["mcp_servers"] = saved["mcp_servers"]
            except Exception:
                pass
            if isinstance(data["mcp_servers"], dict):  # MCP_SERVERS_JSON에 mcpServers 스크립트를 그대로 넣은 경우
                try:
                    data["mcp_servers"] = mcp_parse(data["mcp_servers"])
                except ValueError as e:
                    log.error("MCP_SERVERS_JSON: %s", e)
                    data["mcp_servers"] = []
            _SETTINGS["data"] = data
        return copy.deepcopy(_SETTINGS["data"])


def save_settings(section: str, value) -> dict:
    with _LOCK:
        data = get_settings()
        if isinstance(value, dict) and isinstance(data.get(section), dict):
            for k, v in value.items():
                if (section, k) in SECRET_FIELDS and v == MASK:
                    continue  # 화면에서 바꾸지 않은 비밀값은 그대로 둡니다
                data[section][k] = v
        else:
            data[section] = value
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = SETTINGS_FILE + ".tmp"
        with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
        os.replace(tmp, SETTINGS_FILE)
        _SETTINGS["data"] = data
        return data


def public_settings() -> dict:
    data = get_settings()
    for sec, key in SECRET_FIELDS:
        if data[sec].get(key):
            data[sec][key] = MASK
    return data


def _expand(v):
    """설정 값의 ${ENV_NAME}을 환경변수로 바꿉니다 (API 키 같은 비밀값을 설정 파일에 쓰지 않게)."""
    if isinstance(v, str):
        return re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", lambda m: os.environ.get(m.group(1), ""), v)
    if isinstance(v, dict):
        return {k: _expand(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_expand(x) for x in v]
    return v


SERVICE_ENV = {"atlas_url": "ATLAS_URL", "ranger_url": "RANGER_URL", "opensearch_url": "OPENSEARCH_URL",
               "opensearch_model_id": "OPENSEARCH_MODEL_ID", "impala_host": "IMPALA_HOST", "impala_port": "IMPALA_PORT",
               "impala_http_path": "IMPALA_HTTP_PATH", "impala_database": "IMPALA_DATABASE", "impala_auth": "IMPALA_AUTH",
               "knox_auth_mode": "KNOX_AUTH_MODE", "ca_bundle": "CA_BUNDLE", "verify_ssl": "VERIFY_SSL"}


def service_env() -> dict:
    """관리 화면의 서비스 주소를 통합 MCP 서버 환경변수로 바꿉니다 (빈 값 = 그 서비스 끔)."""
    svc = _expand(get_settings()["services"])
    return {env: ("true" if svc.get(k) else "false") if isinstance(svc.get(k), bool) else str(svc.get(k) or "")
            for k, env in SERVICE_ENV.items()}


def cdp_jwt() -> str:
    """CAI 워크로드에 들어 있는 CDP 토큰 (앱을 띄운 사용자)."""
    try:
        return json.load(open("/tmp/jwt"))["access_token"]
    except Exception:
        return os.environ.get("CDP_TOKEN", "")


# ---------------------------------------------------------------------------
# Knox 토큰 (앱 사용자별로 여러 개 등록, 하나를 골라 MCP 인증에 사용)
# ---------------------------------------------------------------------------

_KNOX: dict = {}  # app_user -> {"active": id, "items": {id: {"id","label","token","sub","exp","added"}}}
_JWT_RAW = re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b")


def jwt_claims(tok: str) -> dict:
    """서명 검증 없이 JWT 본문만 읽습니다 (화면 표시용). 실제 검증은 Knox와 각 서비스가 합니다."""
    try:
        part = tok.split(".")[1]
        c = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        return c if isinstance(c, dict) else {}
    except Exception:
        return {}


def _knox_file(user):
    return os.path.join(DATA_DIR, "_knox", f"{user}.json")


def _knox(user: str) -> dict:
    with _LOCK:
        if user not in _KNOX:
            d = {"active": None, "items": {}}
            if KNOX_PERSIST:
                try:
                    d = json.load(open(_knox_file(user), encoding="utf-8"))
                except Exception:
                    pass
            _KNOX[user] = d
        return _KNOX[user]


def _knox_save(user: str) -> None:
    if not KNOX_PERSIST:
        return
    os.makedirs(os.path.dirname(_knox_file(user)), mode=0o700, exist_ok=True)
    with open(os.open(_knox_file(user), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        json.dump(_KNOX[user], f)


def knox_public(user: str) -> dict:
    d = _knox(user)
    now = time.time()
    items = [{"id": i["id"], "label": i["label"], "sub": i.get("sub"), "exp": i.get("exp"),
              "expired": bool(i.get("exp") and i["exp"] < now), "active": i["id"] == d["active"],
              "hint": i["token"][:6] + "…" + i["token"][-4:], "source": i.get("source") or "manual",
              "passcode": bool(i.get("passcode")),
              "aud": jwt_claims(i["token"]).get("aud"), "iss": jwt_claims(i["token"]).get("iss")}
             for i in sorted(d["items"].values(), key=lambda x: x.get("added", 0))]
    return {"items": items, "active": next((x for x in items if x["active"]), None), "persist": KNOX_PERSIST}


def knox_add(user: str, label: str, token: str, source: str = "manual", passcode: str = "") -> dict:
    token = re.sub(r"\s+", "", token or "")
    if not token or len(token) > 16000:
        raise ValueError("Knox 토큰을 붙여 넣으세요.")
    c = jwt_claims(token)
    item = {"id": uuid.uuid4().hex[:10], "token": token, "sub": c.get("sub"), "exp": c.get("exp"),
            "label": (label or "").strip()[:60] or c.get("sub") or "Knox 토큰", "added": time.time(), "source": source,
            "passcode": (passcode or "").strip()}
    with _LOCK:
        d = _knox(user)
        if source != "manual":  # 자동 발급 토큰은 같은 방식의 예전 토큰을 바꿉니다
            for k in [k for k, v in d["items"].items() if v.get("source") == source]:
                d["items"].pop(k)
        d["items"][item["id"]] = item
        d["active"] = item["id"]
        _knox_save(user)
    return item


def _base_user(u):
    return (u or "").split("@", 1)[0].lower()


def _knox_cfg() -> dict:
    return _expand(get_settings()["knox"])


_CA = {"path": None, "src": None}


def ca_verify(verify_ssl=True, extra=""):
    """requests용 인증서 확인 값. certifi + OS CA + 사설 CA(CA_BUNDLE)를 합친 파일을 씁니다
    (requests는 OS 인증서 저장소를 쓰지 않아 PvC 사설 CA 주소가 거부되기 때문)."""
    if not verify_ssl:
        return False
    extras = [p for p in {extra or "", os.environ.get("CA_BUNDLE", "")} if p and os.path.isfile(p)]
    if _CA["path"] and _CA["src"] == extras and os.path.isfile(_CA["path"]):
        return _CA["path"]
    parts = []
    try:
        import certifi
        parts.append(certifi.where())
    except Exception:  # noqa: BLE001
        pass
    parts += [p for p in ("/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt") if os.path.isfile(p)]
    parts += extras
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        path = os.path.join(DATA_DIR, "_ca_combined.pem")
        with open(path, "w", encoding="utf-8") as out:
            for p in parts:
                out.write(open(p, encoding="utf-8", errors="ignore").read().strip() + "\n")
        _CA.update(path=path, src=extras)
        return path
    except Exception:  # noqa: BLE001
        return extras[0] if extras else True


def _knox_verify(c):
    return ca_verify(bool(c.get("verify_ssl", True)), c.get("ca_bundle") or "")


def knox_sso_login(c: dict, user: str, password: str) -> str:
    """KnoxSSO에 LDAP 계정으로 로그인해 SSO 쿠키(hadoop-jwt)를 받습니다. 비밀번호는 저장하지 않습니다."""
    gw = c.get("gateway_url") or ""
    if not gw:
        raise ValueError("Knox Gateway 주소가 설정되지 않았습니다 (관리 → Knox).")
    s = requests.Session()
    r = s.post(f"{gw}/{c['sso_path']}", params={"originalUrl": f"{gw}/homepage/home/"}, auth=(user, password),
               verify=_knox_verify(c), allow_redirects=False, timeout=30)
    tok = s.cookies.get(c.get("cookie_name") or "hadoop-jwt") or r.cookies.get(c.get("cookie_name") or "hadoop-jwt")
    if not tok:
        raise ValueError("Knox 로그인 실패: 아이디/비밀번호를 확인하세요." if r.status_code in (401, 403)
                         else f"Knox 로그인 실패 (HTTP {r.status_code})")
    return tok


def knox_issue(c: dict, sso_cookie: str, do_as: str = "") -> dict:
    """SSO 쿠키로 knoxtoken API를 불러 Knox 토큰(JWT)을 발급받습니다."""
    params = {k: v for k, v in {"lifespan": c.get("lifespan"), "doAs": do_as}.items() if v}
    r = requests.get(f"{c['gateway_url']}/{c['token_path']}", params=params, verify=_knox_verify(c),
                     cookies={c.get("cookie_name") or "hadoop-jwt": sso_cookie}, allow_redirects=False, timeout=30)
    if r.status_code in (301, 302, 303, 307, 401):
        raise ValueError("Knox SSO 세션이 유효하지 않습니다.")
    if r.status_code == 403:
        raise ValueError("Knox 토큰 발급 권한이 없습니다" + (" (doAs 대리 발급 허용 필요)" if do_as else "") + ".")
    if r.status_code >= 400:
        raise ValueError(f"Knox 토큰 발급 실패 HTTP {r.status_code}: {scrub(r.text)[:300]}")
    d = r.json() or {}
    if not d.get("access_token"):
        raise ValueError("Knox 응답에 access_token이 없습니다.")
    # passcode: cdp-proxy-api처럼 BASIC만 받는 토폴로지에 'passcode:<passcode>'로 보냅니다 (토큰 상태 서비스가 켜져 있을 때)
    return {"token": d["access_token"], "passcode": d.get("passcode") or ""}


_SVC_SSO = {"cookie": "", "exp": 0}


def knox_auto(user: str, browser_cookie: str = "") -> dict:
    """로그인 사용자 계정으로 Knox 토큰을 자동으로 받습니다.
    1) 브라우저가 보낸 KnoxSSO 쿠키 → 2) 서비스 계정 doAs 대리 발급. 둘 다 안 되면 needs_password."""
    c = _knox_cfg()
    if not c.get("gateway_url"):
        return {"ok": False, "needs_password": False, "reason": "Knox Gateway 주소가 설정되지 않았습니다."}
    reasons = []
    if c.get("use_browser_cookie") and browser_cookie:
        cl = jwt_claims(browser_cookie)
        if _base_user(cl.get("sub")) != _base_user(user):
            reasons.append(f"브라우저 SSO 쿠키 사용자({cl.get('sub')})가 로그인 사용자와 다릅니다.")
        else:
            try:
                it = knox_issue(c, browser_cookie)
                knox_add(user, f"{user} (KnoxSSO 자동)", it["token"], source="auto_sso", passcode=it["passcode"])
                return {"ok": True, "method": "sso_cookie"}
            except Exception as e:  # noqa: BLE001
                reasons.append(f"SSO 쿠키로 발급 실패: {e}")
    if c.get("service_user") and c.get("service_password"):
        try:
            if _SVC_SSO["exp"] < time.time() + 60:
                ck = knox_sso_login(c, c["service_user"], c["service_password"])
                _SVC_SSO.update(cookie=ck, exp=jwt_claims(ck).get("exp") or time.time() + 600)
            it = knox_issue(c, _SVC_SSO["cookie"], do_as=user)
            tok = it["token"]
            if _base_user(jwt_claims(tok).get("sub")) != _base_user(user):
                raise ValueError(f"발급된 토큰 사용자({jwt_claims(tok).get('sub')})가 다릅니다. Knox doAs 설정을 확인하세요.")
            knox_add(user, f"{user} (자동 발급)", tok, source="auto_doas", passcode=it["passcode"])
            return {"ok": True, "method": "service_doas"}
        except Exception as e:  # noqa: BLE001
            _SVC_SSO["exp"] = 0
            reasons.append(f"서비스 계정 대리 발급 실패: {e}")
    return {"ok": False, "needs_password": True, "reason": " / ".join(reasons) or "로그인 비밀번호로 한 번 발급해 주세요."}


def knox_issue_with_password(user: str, password: str) -> dict:
    c = _knox_cfg()
    it = knox_issue(c, knox_sso_login(c, user, password))
    return knox_add(user, f"{user} (로그인 발급)", it["token"], source="auto_login", passcode=it["passcode"])


def knox_passcode_for(token: str) -> str:
    """토큰과 함께 발급된 Knox passcode (없으면 빈 값)."""
    if not token:
        return ""
    with _LOCK:
        for d in _KNOX.values():
            for it in d["items"].values():
                if it.get("token") == token:
                    return it.get("passcode") or ""
    return ""


def knox_active(user: str):
    """(토큰, Knox 사용자, 경고) — 만료된 토큰은 보내지 않습니다."""
    d = _knox(user)
    it = d["items"].get(d["active"] or "")
    if not it:
        return "", None, "Knox 토큰이 등록되지 않았습니다."
    if it.get("exp") and it["exp"] < time.time():
        return "", it.get("sub"), f"Knox 토큰({it['label']})이 만료되었습니다. 새 토큰을 등록하세요."
    return it["token"], it.get("sub") or it["label"], None


# ---------------------------------------------------------------------------
# Kerberos 티켓 (앱 사용자별). Knox를 거치지 않고 서비스에 바로 연결할 때 씁니다.
# CAI 앱 안의 기본 티켓은 '앱을 띄운 사람'의 것이므로, principal이 로그인 사용자와 같을 때만 씁니다.
# ---------------------------------------------------------------------------

KRB_DIR = os.environ.get("KRB_CACHE_DIR") or f"/tmp/_chat_krb_{os.getuid()}"  # 파드 안에만 둡니다 (프로젝트 파일에 남기지 않음)
KRB_REALM = os.environ.get("KRB_REALM", "").strip()                            # 비우면 krb5.conf의 default_realm
NO_CCACHE = "FILE:/nonexistent/krb5cc_none"
_KRB_ERR = [("incorrect", "비밀번호가 맞지 않습니다."), ("Preauthentication failed", "비밀번호가 맞지 않습니다."),
            ("not found in Kerberos database", "Kerberos에 등록되지 않은 사용자입니다."),
            ("Cannot contact any KDC", "Kerberos 서버(KDC)에 연결할 수 없습니다."), ("Cannot find KDC", "Kerberos 서버(KDC)를 찾을 수 없습니다. krb5.conf를 확인하세요."),
            ("default realm", "krb5.conf에 기본 realm이 없습니다. 앱 환경변수 KRB_REALM을 넣으세요."),
            ("expired", "비밀번호가 만료됐습니다. 먼저 비밀번호를 바꾸세요."), ("revoked", "잠긴 계정입니다."), ("Clock skew", "서버 시각이 KDC와 맞지 않습니다.")]


def _krb_run(args, ccache="", **kw):
    env = dict(os.environ, LC_ALL="C")
    if ccache:
        env["KRB5CCNAME"] = ccache
    return subprocess.run(args, capture_output=True, text=True, timeout=30, env=env, **kw)


def _krb_path(user: str) -> str:
    return os.path.join(KRB_DIR, f"{user}.ccache")


def krb_read(ccache: str = "") -> dict:
    """티켓의 principal과 만료 시각. 티켓이 없으면 {}."""
    try:
        out = _krb_run(["klist"], ccache).stdout
    except Exception:  # noqa: BLE001  (klist가 없는 런타임)
        return {}
    p = re.search(r"Default principal:\s*(\S+)", out)
    t = re.search(r"^(\d\S+ \S+)\s+(\d\S+ \S+)\s+krbtgt/\S*(?:\s+renew until (\d\S+ \S+))?", out, re.M)
    if not p or not t:
        return {}

    def ts(v):
        for f in ("%m/%d/%y %H:%M:%S", "%m/%d/%Y %H:%M:%S"):
            try:
                return time.mktime(time.strptime(v.rstrip(","), f))
            except (ValueError, AttributeError):
                pass
        return 0
    return {"principal": p.group(1), "exp": ts(t.group(2)), "renew": ts(t.group(3)) if t.group(3) else 0}


def krb_active(user: str):
    """(ccache, 티켓 정보, 경고) — 로그인 사용자 본인의 유효한 티켓만 돌려줍니다."""
    if not _VALID_USER.match(user or ""):
        return "", {}, "사용자 이름이 올바르지 않습니다."
    own, expired = "FILE:" + _krb_path(user), {}
    for source, cc in (("login", own), ("cai", "")):
        if source == "login" and not os.path.isfile(_krb_path(user)):
            continue
        t = krb_read(cc)
        if not t or _base_user(t["principal"]) != _base_user(user) or "/" in t["principal"].split("@")[0]:
            continue  # 다른 사람(앱을 띄운 사람)의 티켓은 쓰지 않습니다
        if source == "login" and t["exp"] - time.time() < 1800 and t["renew"] > time.time() and t["exp"] > time.time():
            _krb_run(["kinit", "-R"], own)
            t = krb_read(own) or t
        t["source"] = source
        if t["exp"] > time.time() + 60:
            return cc or os.environ.get("KRB5CCNAME") or f"FILE:/tmp/krb5cc_{os.getuid()}", t, None
        expired = t
    return "", expired, ("Kerberos 티켓이 만료됐습니다. '내 인증'에서 다시 받으세요." if expired else
                         "Kerberos 티켓이 없습니다. '내 인증'에서 비밀번호로 한 번 받으세요.")


def krb_login(user: str, password: str) -> dict:
    """로그인 사용자 본인의 principal로 kinit 합니다. 비밀번호는 저장하지 않습니다."""
    if not _VALID_USER.match(user or ""):
        raise ValueError("사용자 이름이 올바르지 않습니다.")
    if not password or "\n" in password or "\r" in password:
        raise ValueError("비밀번호를 입력하세요.")
    os.makedirs(KRB_DIR, mode=0o700, exist_ok=True)
    st = os.lstat(KRB_DIR)
    if st.st_uid != os.getuid() or not os.path.isdir(KRB_DIR) or os.path.islink(KRB_DIR):
        raise ValueError(f"티켓 폴더({KRB_DIR})를 안전하게 쓸 수 없습니다.")
    os.chmod(KRB_DIR, 0o700)
    principal = user.split("@", 1)[0] + (f"@{KRB_REALM}" if KRB_REALM else "")
    tmp = os.path.join(KRB_DIR, f"tmp_{uuid.uuid4().hex}")
    try:
        try:
            p = _krb_run(["kinit", "-r", "7d", principal], "FILE:" + tmp, input=password + "\n")
        except FileNotFoundError:
            raise ValueError("이 런타임에 kinit이 없습니다.")
        except subprocess.TimeoutExpired:
            raise ValueError("Kerberos 서버(KDC)가 응답하지 않습니다.")
        if p.returncode or not os.path.isfile(tmp):
            err = (p.stderr or p.stdout).strip()
            raise ValueError(next((m for k, m in _KRB_ERR if k in err), "Kerberos 로그인 실패: " + err[-200:]))
        os.replace(tmp, _krb_path(user))
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)
    cc, t, warn = krb_active(user)
    if not cc:
        raise ValueError(warn)
    return t


def krb_logout(user: str) -> None:
    if _VALID_USER.match(user or "") and os.path.isfile(_krb_path(user)):
        os.unlink(_krb_path(user))


def krb_renew_all() -> None:
    """만료가 가까운 티켓을 갱신하고, 만료된 티켓 파일은 지웁니다 (감시 스레드가 10분마다 부름)."""
    for f in glob.glob(os.path.join(KRB_DIR, "*.ccache")):
        t = krb_read("FILE:" + f)
        if not t or t["exp"] <= time.time():
            os.unlink(f)
        elif t["exp"] - time.time() < 3600 and t["renew"] > t["exp"]:
            _krb_run(["kinit", "-R"], "FILE:" + f)


@dataclasses.dataclass
class Cred:
    """질문 하나를 실행할 때 MCP에 넘기는 사용자 인증."""
    mode: str = "knox"      # knox | kerberos
    token: str = ""         # Knox 토큰
    ccache: str = ""        # Kerberos 티켓 (KRB5CCNAME)
    user: str = None        # 데이터 조회 사용자
    warn: str = None

    @property
    def ok(self):
        return bool(self.ccache if self.mode == "kerberos" else self.token)


def as_cred(c) -> Cred:
    return c if isinstance(c, Cred) else Cred(token=c or "", user=jwt_claims(c or "").get("sub"))


def cred_for(user: str, mode: str) -> Cred:
    if mode == "kerberos":
        cc, t, warn = krb_active(user)
        return Cred("kerberos", ccache=cc, user=(t.get("principal") or "").split("@")[0] or None if cc else None, warn=warn)
    token, sub, warn = knox_active(user)
    return Cred("knox", token=token, user=sub, warn=warn)


def srv_auth(srv: dict) -> str:
    """MCP 서버의 인증: knox | kerberos | none | knox_optional(토큰이 있으면 보냄)."""
    a = str(srv.get("auth") or "").lower()
    return a if a in AUTHS else "knox" if srv.get("require_knox", True) else "knox_optional"


def auth_modes() -> list:
    """켜져 있는 MCP 서버가 쓰는 인증 방식 (사용자가 고를 수 있는 것)."""
    used = {srv_auth(s).split("_")[0] for s in get_settings()["mcp_servers"] if s.get("enabled", True)}
    return [m for m in ("knox", "kerberos") if m in used] or ["knox"]


def auth_mode(user: str) -> str:
    modes = auth_modes()
    m = _knox(user).get("mode")
    return m if m in modes else modes[0]


def cred_active(user: str) -> Cred:
    return cred_for(user, auth_mode(user))


def auth_public(user: str) -> dict:
    """화면용: Knox 토큰 목록 + 지금 쓰는 인증 방식 + Kerberos 티켓 상태."""
    d = dict(knox_public(user), mode=auth_mode(user), modes=auth_modes())
    if "kerberos" in d["modes"]:
        cc, t, warn = krb_active(user)
        d["kerberos"] = {"ok": bool(cc), "principal": t.get("principal"), "exp": t.get("exp"), "renew": t.get("renew"),
                         "source": t.get("source"), "warn": warn}
    return d


# ---------------------------------------------------------------------------
# MCP 설정 스크립트 (Claude Desktop·Cursor 등이 쓰는 mcpServers JSON을 그대로 붙여 넣기)
# ---------------------------------------------------------------------------

AUTHS = ("knox", "kerberos", "none", "knox_optional")
_HTTP_NAMES = {"http", "streamable-http", "streamable_http", "streamablehttp"}


def _loads_lenient(text: str):
    """코드 블록 표시, 주석, 끝 쉼표가 섞인 JSON도 읽습니다."""
    text = re.sub(r"^\s*```[a-zA-Z]*\s*\n|\n\s*```\s*$", "", text.lstrip("\ufeff")).strip()
    if re.match(r'^"[^"]+"\s*:', text):
        text = "{" + text.rstrip().rstrip(",") + "}"  # 바깥 중괄호 없이 복사한 조각
    try:
        return json.loads(text)
    except ValueError:
        pass
    keep = r'("(?:\\.|[^"\\])*")'
    fixed = re.sub(keep + r"|//[^\n]*|/\*.*?\*/", lambda m: m.group(1) or "", text, flags=re.S)
    fixed = re.sub(keep + r"|,(?=\s*[}\]])", lambda m: m.group(1) or "", fixed)
    try:
        return json.loads(fixed)
    except json.JSONDecodeError as e:
        raise ValueError(f"JSON 형식 오류 ({e.lineno}번째 줄, {e.colno}번째 글자): {e.msg}")


def mcp_parse(value) -> list:
    """붙여 넣은 스크립트(글자 또는 객체) → 저장 형식의 서버 목록."""
    d = _loads_lenient(value) if isinstance(value, str) else value
    if isinstance(d, dict):
        inner = next((d[k] for k in ("mcpServers", "mcp_servers", "servers") if isinstance(d.get(k), (dict, list))), None)
        d = inner if inner is not None else [d] if ("command" in d or "url" in d) else d
    if isinstance(d, dict):
        if not all(isinstance(v, dict) for v in d.values()):
            raise ValueError('형식을 알 수 없습니다. {"mcpServers": {"이름": {...}}} 모양으로 붙여 넣으세요.')
        d = [dict(v, name=k) for k, v in d.items()]
    if not isinstance(d, list) or not all(isinstance(x, dict) for x in d):
        raise ValueError('형식을 알 수 없습니다. {"mcpServers": {"이름": {...}}} 모양으로 붙여 넣으세요.')
    out, seen = [], set()
    for x in d:
        x = dict(x)
        name = str(x.pop("name", "") or "").strip()
        if not name:
            raise ValueError("이름이 없는 MCP 서버가 있습니다.")
        key = re.sub(r"[^A-Za-z0-9_-]", "_", name)[:20]
        if key in seen:
            raise ValueError(f"{name}: 같은 이름의 서버가 있습니다 (영문·숫자 앞 20자로 구분합니다).")
        seen.add(key)
        t = str(x.pop("transport", None) or x.get("type") or ("stdio" if x.get("command") else "http")).lower()
        x.pop("type", None)
        t = "http" if t in _HTTP_NAMES else t
        if t not in ("stdio", "http", "sse"):
            raise ValueError(f"{name}: 모르는 방식입니다 ({t}). stdio, http, sse 중 하나여야 합니다.")
        s = {"name": name, "transport": t}
        if t == "stdio":
            cmd, args = x.pop("command", ""), x.pop("args", None) or []
            if not isinstance(cmd, str) or not cmd.strip():
                raise ValueError(f"{name}: command가 필요합니다.")
            if not isinstance(args, list):
                raise ValueError(f'{name}: args는 ["…"] 목록이어야 합니다.')
            s.update(command=cmd.strip(), args=[str(a) for a in args])
        else:
            url = str(x.pop("url", "") or "")
            if not url.startswith(("http://", "https://")):
                raise ValueError(f"{name}: url이 필요합니다 (https://…/mcp).")
            s["url"] = url
        for k in ("env", "headers"):
            v = x.pop(k, None) or {}
            if not isinstance(v, dict):
                raise ValueError(f'{name}: {k}는 {{"이름": "값"}} 모양이어야 합니다.')
            s[k] = {str(a): ("true" if b is True else "false" if b is False else "" if b is None else str(b)) for a, b in v.items()}
        off = x.pop("disabled", None)
        s["enabled"] = bool(x.pop("enabled", True)) and not off
        auth, req = str(x.pop("auth", "") or "").lower(), x.pop("require_knox", None)
        if not auth:  # 표시가 없으면: 통합 MCP와 예전 설정은 Knox, 밖에서 가져온 서버에는 내 인증을 보내지 않음
            ours = any(os.path.basename(a) == "mcp_server.py" for a in s.get("args", [])) or x.get("knox_header")
            auth = ("knox" if req else "knox_optional") if req is not None else "knox" if ours else "none"
            if ours and s["env"].get("CDP_AUTH", "").lower() == "kerberos":
                auth = "kerberos"
        if auth not in AUTHS:
            raise ValueError(f"{name}: auth는 knox, kerberos, none 중 하나여야 합니다.")
        if auth == "kerberos" and t != "stdio":
            raise ValueError(f"{name}: auth가 kerberos면 stdio(command) 방식만 됩니다. HTTP 서버에는 내 티켓을 넘길 수 없습니다.")
        s["auth"] = auth
        s.update(x)  # allowed_tools, timeout, knox_header 등은 그대로 둡니다
        hole = re.search(r"<[^<>\s]+>", json.dumps([s.get("url"), s.get("args"), s["env"], s["headers"]], ensure_ascii=False))
        if s["enabled"] and hole:
            raise ValueError(f"{name}: 아직 바꾸지 않은 자리가 있습니다: {hole.group(0)}")
        out.append(s)
    return out


def mcp_script(servers: list) -> str:
    """저장된 서버 목록 → 화면에 보여 줄 mcpServers 스크립트 한 덩어리."""
    out = {}
    for x in servers:
        t = (x.get("transport") or "http").lower()
        o = {"command": x.get("command") or "python", "args": x.get("args") or []} if t == "stdio" else {"type": t, "url": x.get("url") or ""}
        for k in ("env", "headers"):
            if x.get(k):
                o[k] = x[k]
        o["auth"] = srv_auth(x)
        for k, v in x.items():
            if k not in ("name", "transport", "command", "args", "url", "env", "headers", "auth", "require_knox", "enabled") \
                    and v not in (None, "", [], {}):
                o[k] = v
        if not x.get("enabled", True):
            o["disabled"] = True
        out[x.get("name") or "mcp"] = o
    return json.dumps({"mcpServers": out}, ensure_ascii=False, indent=2)


def mcp_templates() -> dict:
    """바로 복사해 쓰는 예시. Knox 예시는 지금 저장된 서비스 주소로 채웁니다."""
    env = {k: v for k, v in service_env().items() if v and k not in ("KRB5CCNAME",)}
    script = _find_mcp_script()
    ca = {k: env[k] for k in ("CA_BUNDLE", "VERIFY_SSL") if k in env}
    knox = {"command": "python", "args": [script], "env": env, "auth": "knox"}
    krb = {"command": "python", "args": [script], "auth": "kerberos",
           "env": {"IMPALA_HOST": "<impala-coordinator-host>", "IMPALA_PORT": "21050", "IMPALA_DATABASE": env.get("IMPALA_DATABASE", "default"),
                   "ATLAS_URL": "https://<atlas-host>:31443/api/atlas", "RANGER_URL": "https://<ranger-host>:6182", **ca}}
    http = {"type": "http", "url": "https://<mcp-server-host>/mcp", "headers": {"Authorization": "Bearer ${MY_API_KEY}"}, "auth": "none"}
    return {k: json.dumps({"mcpServers": {n: s}}, ensure_ascii=False, indent=2)
            for k, n, s in (("knox", "cdp", knox), ("kerberos", "cdp_kerberos", krb), ("http", "my_mcp", http))}


_TOKEN_TAG = re.compile(r"\[user_token:[^\]]*\]")


def scrub(text):
    """화면·저장 파일·로그에 토큰이 남지 않게 가립니다."""
    if not isinstance(text, str):
        return text
    return _JWT_RAW.sub("eyJ****", _TOKEN_TAG.sub("", text)).strip()


# ---------------------------------------------------------------------------
# 로그인 사용자
# ---------------------------------------------------------------------------

TEST_USERS = [u.strip() for u in os.environ.get("TEST_USERS", "test_user").split(",") if _VALID_USER.match(u.strip() or "-")]


def real_user() -> str:
    """Cloudera AI가 넣어 주는 REMOTE-USER 헤더의 실제 로그인 사용자."""
    user = (request.headers.get("Remote-User") or os.environ.get("LOCAL_DEV_USER") or "").strip()
    if not user or not _VALID_USER.match(user):
        abort(401, "로그인 사용자 정보(REMOTE-USER)가 없습니다. Cloudera AI 앱 주소로 접속하세요.")
    return user.split("@", 1)[0]


def current_user() -> str:
    """앱 안에서 쓰는 사용자. 관리자가 '일반 사용자로 테스트'를 켰으면 테스트 계정(쿠키 view_as)."""
    real = real_user()
    as_user = request.cookies.get("view_as", "")
    if as_user and as_user in TEST_USERS and as_user != real and is_admin(real):
        return as_user
    return real


# ---------------------------------------------------------------------------
# 대화 저장 (사용자별 JSON 파일)
# ---------------------------------------------------------------------------

_STORE: dict = {}   # user -> {"convs": {conv_id: conv}, "projects": {project_id: project}}
_TRACES: dict = {}  # trace_id -> {"user", "conv_id", "turn_id", "steps", "done", "started"}


def _user_file(user: str) -> str:
    return os.path.join(DATA_DIR, f"{user}.json")


def _doc(user: str) -> dict:
    with _LOCK:
        if user not in _STORE:
            try:
                data = json.load(open(_user_file(user), encoding="utf-8"))
            except Exception:
                data = {}
            if not isinstance(data, dict):
                data = {}
            if "convs" not in data:  # 예전 형식({conv_id: conv})을 새 형식으로 옮깁니다
                data = {"convs": data, "projects": {}}
            data.setdefault("projects", {})
            _STORE[user] = data
        return _STORE[user]


def _load(user: str) -> dict:
    """사용자의 대화 목록 {conv_id: conv}."""
    return _doc(user)["convs"]


def _projects(user: str) -> dict:
    """사용자의 프로젝트 목록 {project_id: project}."""
    return _doc(user)["projects"]


def _save(user: str) -> None:
    with _LOCK:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            tmp = _user_file(user) + ".tmp"
            json.dump(_STORE.get(user, {}), open(tmp, "w", encoding="utf-8"), ensure_ascii=False)
            os.replace(tmp, _user_file(user))
        except Exception:
            pass


def _conv(user: str, conv_id: str) -> dict:
    if not _VALID_ID.match(conv_id or ""):
        abort(404)
    conv = _load(user).get(conv_id)
    if not conv:
        abort(404)
    return conv


# ---------------------------------------------------------------------------
# 업무 지시문 (모든 질문에 시스템 지시로 함께 전달)
# ---------------------------------------------------------------------------

_INSTR_CACHE = {"mtime": None, "text": ""}


def read_instructions() -> str:
    """파일이 바뀌었을 때만 다시 읽습니다."""
    try:
        mtime = os.path.getmtime(INSTRUCTIONS_FILE)
    except OSError:
        return ""
    if mtime != _INSTR_CACHE["mtime"]:
        try:
            with open(INSTRUCTIONS_FILE, encoding="utf-8-sig") as f:
                _INSTR_CACHE.update(mtime=mtime, text=f.read().strip()[:INSTR_MAX])
        except Exception:
            return _INSTR_CACHE["text"]
    return _INSTR_CACHE["text"]


def write_instructions(text: str) -> None:
    os.makedirs(os.path.dirname(INSTRUCTIONS_FILE) or ".", exist_ok=True)
    tmp = INSTRUCTIONS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, INSTRUCTIONS_FILE)
    _INSTR_CACHE["mtime"] = None


# ---------------------------------------------------------------------------
# Iceberg 이력 저장 (Impala로 Iceberg 테이블에 추가만 함: UPDATE/DELETE 없이 이벤트를 쌓는 방식)
#   <db>.<prefix>turns          질문·답변 한 건당 한 행 (도구 사용, 토큰, 걸린 시간, Knox 사용자 포함)
#   <db>.<prefix>conversations  대화 생성·이름 변경·이동·삭제 이벤트
#   <db>.<prefix>instructions   업무 지시문(전체/프로젝트) 버전 이력 — 저장할 때마다 새 버전 행
# ---------------------------------------------------------------------------

ICEBERG_TABLES = {
    "turns": [("event_time", "TIMESTAMP"), ("app_user", "STRING"), ("knox_user", "STRING"), ("conv_id", "STRING"),
              ("conv_title", "STRING"), ("project_id", "STRING"), ("project_name", "STRING"), ("turn_id", "STRING"),
              ("question", "STRING"), ("answer", "STRING"), ("status", "STRING"), ("model", "STRING"),
              ("tools_used", "STRING"), ("steps_json", "STRING"), ("prompt_tokens", "BIGINT"),
              ("completion_tokens", "BIGINT"), ("total_tokens", "BIGINT"), ("llm_calls", "INT"), ("tool_calls", "INT"),
              ("cost", "DOUBLE"), ("duration_sec", "DOUBLE"), ("started_at", "TIMESTAMP"), ("finished_at", "TIMESTAMP")],
    "conversations": [("event_time", "TIMESTAMP"), ("app_user", "STRING"), ("conv_id", "STRING"), ("action", "STRING"),
                      ("title", "STRING"), ("project_id", "STRING"), ("project_name", "STRING")],
    "instructions": [("event_time", "TIMESTAMP"), ("version_id", "STRING"), ("scope", "STRING"), ("project_id", "STRING"),
                     ("project_name", "STRING"), ("owner", "STRING"), ("updated_by", "STRING"), ("action", "STRING"),
                     ("chars", "INT"), ("content", "STRING")],
}
_IDENT = re.compile(r"^[A-Za-z0-9_]{1,64}$")


def _ts(t=None):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t or time.time()))


def _lit(v, typ):
    if v is None or v == "":
        return "NULL" if typ != "STRING" or v is None else "''"
    if typ in ("BIGINT", "INT"):
        return str(int(v))
    if typ == "DOUBLE":
        return repr(float(v))
    if typ == "TIMESTAMP":
        return f"CAST('{_ts(v) if isinstance(v, (int, float)) else str(v)[:19]}' AS TIMESTAMP)"
    s = str(v).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\x00", "")
    return f"'{s}'"


class IcebergSink:
    def __init__(self):
        self.queue = []
        self.lock = threading.Lock()
        self.ready_key = None
        self.status = {"last_ok": None, "last_error": None, "written": 0, "pending": 0}
        self.thread = None

    def cfg(self) -> dict:
        return _expand(get_settings()["iceberg"])

    def enabled(self) -> bool:
        c = self.cfg()
        return bool(c.get("enabled") and c.get("host"))

    def names(self, c) -> dict:
        db, p = c.get("database") or "default", c.get("table_prefix") or ""
        if not _IDENT.match(db) or (p and not _IDENT.match(p)):
            raise ValueError("database / table_prefix에는 영문·숫자·_만 쓸 수 있습니다.")
        return {k: f"{db}.{p}{k}" for k in ICEBERG_TABLES}

    def connect(self, c):
        from impala.dbapi import connect
        kw = dict(host=c["host"], port=int(c.get("port") or 443), use_http_transport=True,
                  http_path=c.get("http_path") or "cliservice", use_ssl=bool(c.get("use_ssl", True)), timeout=120)
        if os.environ.get("CA_BUNDLE"):
            kw["ca_cert"] = os.environ["CA_BUNDLE"]
        auth = (c.get("auth") or "ldap").lower()
        if auth == "knox_user":  # 지정한 앱 사용자의 Knox 토큰 (Knox 경유 Base Impala)
            tok, _sub, warn = knox_active(c.get("knox_user") or "")
            if not tok:
                raise RuntimeError(f"Iceberg 저장용 Knox 토큰 없음 ({c.get('knox_user')}): {warn}")
            last = None
            for auth_kw in [dict(auth_mechanism="NOSASL", get_user_custom_headers_func=lambda: [("Cookie", f"hadoop-jwt={tok}")])] + \
                    ([dict(auth_mechanism="LDAP", user="passcode", password=knox_passcode_for(tok))]
                     if knox_passcode_for(tok) else []) + [dict(auth_mechanism="JWT", jwt=tok)]:
                try:
                    conn = connect(**kw, **auth_kw)
                    conn.cursor().close()  # impyla는 세션을 열 때 실제로 인증합니다
                    return conn
                except Exception as e:  # noqa: BLE001
                    last = e
            raise RuntimeError(f"Iceberg용 Impala 연결 실패 (Knox 경유): {type(last).__name__}: {str(last)[:200]}")
        elif auth == "jwt":
            kw.update(auth_mechanism="JWT", jwt=c.get("jwt") or cdp_jwt())
        elif auth == "knox_passcode":
            kw.update(auth_mechanism="LDAP", user="passcode", password=c.get("jwt"))
        else:
            kw.update(auth_mechanism="LDAP", user=c.get("user"), password=c.get("password"))
        return connect(**kw)

    def ensure(self, cur, c) -> list:
        names, done = self.names(c), []
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {(c.get('database') or 'default')}")
        for k, cols in ICEBERG_TABLES.items():
            ddl = (f"CREATE TABLE IF NOT EXISTS {names[k]} ({', '.join(f'`{n}` {t}' for n, t in cols)}) "
                   "{part}STORED BY ICEBERG TBLPROPERTIES ('format-version'='2')")
            try:
                cur.execute(ddl.format(part="PARTITIONED BY SPEC (DAY(event_time)) "))
            except Exception:  # 파티션 스펙을 지원하지 않는 버전이면 파티션 없이 만듭니다
                cur.execute(ddl.format(part=""))
            done.append(names[k])
        self.ready_key = json.dumps([c.get("host"), names], sort_keys=True)
        return done

    def put(self, kind: str, row: dict) -> None:
        if not self.enabled():
            return
        row.setdefault("event_time", time.time())
        with self.lock:
            self.queue.append((kind, row))
            del self.queue[:-5000]  # 저장소가 오래 안 될 때 메모리가 끝없이 늘지 않게
            self.status["pending"] = len(self.queue)
        if not self.thread:
            self.thread = threading.Thread(target=self._loop, daemon=True)
            self.thread.start()

    def _loop(self):
        while True:
            time.sleep(max(3, int(self.cfg().get("flush_seconds") or 10)))
            try:
                self.flush()
            except Exception:
                pass

    def flush(self) -> int:
        with self.lock:
            batch, self.queue = self.queue, []
        if not batch:
            return 0
        c = self.cfg()
        try:
            conn = self.connect(c)
            try:
                cur = conn.cursor()
                key = json.dumps([c.get("host"), self.names(c)], sort_keys=True)
                if self.ready_key != key:
                    self.ensure(cur, c)
                names = self.names(c)
                for kind in ICEBERG_TABLES:
                    rows = [r for k, r in batch if k == kind]
                    cols = ICEBERG_TABLES[kind]
                    for i in range(0, len(rows), 50):
                        values = ",\n".join("(" + ", ".join(_lit(r.get(n), t) for n, t in cols) + ")" for r in rows[i:i + 50])
                        cur.execute(f"INSERT INTO {names[kind]} ({', '.join(f'`{n}`' for n, _ in cols)}) VALUES {values}")
            finally:
                conn.close()
        except Exception as e:  # noqa: BLE001  실패하면 다음 번에 다시 넣습니다
            with self.lock:
                self.queue = batch + self.queue
                self.status.update(last_error=f"{_ts()} {scrub(str(e))[:500]}", pending=len(self.queue))
            raise
        with self.lock:
            self.status.update(last_ok=_ts(), last_error=None, written=self.status["written"] + len(batch),
                               pending=len(self.queue))
        return len(batch)

    def query(self, sql: str, params=None) -> dict:
        c = self.cfg()
        conn = self.connect(c)
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            cols = [d[0] for d in cur.description or []]
            txt = lambda v: None if v is None else (v.decode("utf-8", "ignore") if isinstance(v, (bytes, bytearray)) else str(v))  # noqa: E731
            return {"columns": cols, "rows": [dict(zip(cols, [txt(v) for v in r])) for r in cur.fetchmany(500)]}
        finally:
            conn.close()


ICEBERG = IcebergSink()


def log_instructions(scope, content, updated_by, action="save", project=None, owner=None):
    ICEBERG.put("instructions", {"version_id": uuid.uuid4().hex[:16], "scope": scope, "content": content,
                                 "chars": len(content or ""), "updated_by": updated_by, "action": action,
                                 "project_id": (project or {}).get("id"), "project_name": (project or {}).get("name"),
                                 "owner": owner})


def log_conv(user, conv, action, project_name=None):
    ICEBERG.put("conversations", {"app_user": user, "conv_id": conv.get("id"), "action": action,
                                  "title": conv.get("title"), "project_id": conv.get("project_id"),
                                  "project_name": project_name})


# ---------------------------------------------------------------------------
# 결과 정리 (도구 결과 → 화면 표)
# ---------------------------------------------------------------------------

def _short(s, n=600):
    s = scrub(s if isinstance(s, str) else json.dumps(s, ensure_ascii=False, default=str))
    return s if len(s) <= n else s[:n] + "…"


def _cell(v):
    if v is None:
        return None
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)


def _as_table(items):
    """dict 목록을 화면 표로 바꿉니다 (Ranger 정책, Atlas 엔터티, OpenSearch 검색 결과 등)."""
    cols = []
    for it in items[:200]:
        for k in it:
            if k not in cols and len(cols) < 20:
                cols.append(str(k))
    return {"columns": cols, "rows": [{c: _cell(it.get(c)) for c in cols} for it in items[:200]],
            "row_count": len(items), "truncated": len(items) > 200}


def _parse_tool_output(raw: str) -> dict:
    text = scrub(raw or "")
    try:
        val = json.loads(text) if text[:1] in "[{" and len(text) < 2_000_000 else None
    except ValueError:
        val = None
    if isinstance(val, dict):
        if val.get("error") and len(val) <= 3:
            return {"error": _short(val["error"], 2000)}
        if isinstance(val.get("columns"), list) and isinstance(val.get("rows"), list):
            cols = [str(c) for c in val["columns"]][:40]
            rows = [r if isinstance(r, dict) else dict(zip(cols, r)) for r in val["rows"][:200]]
            return {"previews": [{"columns": cols, "rows": [{c: _cell(r.get(c)) for c in cols} for r in rows],
                                  "row_count": val.get("row_count", len(rows)), "truncated": val.get("truncated")}],
                    "effective_user": val.get("effective_user")}
        for key in ("entities", "hits", "items", "results", "data"):
            lst = val.get(key)
            if isinstance(lst, list) and lst and all(isinstance(x, dict) for x in lst):
                return {"previews": [_as_table(lst)], "text": _short({k: v for k, v in val.items() if k != key}, 1500)}
    if isinstance(val, list) and val and all(isinstance(x, dict) for x in val):
        return {"previews": [_as_table(val)]}
    return {"text": _short(text, 3000)}


_GEMMA_THOUGHT = re.compile(r"<\|channel\|?>\s*thought\b(.*?)<\|?channel\|>", re.S)  # gemma-4: <|channel>thought … <channel|>
_HARMONY_FINAL = re.compile(r"<\|channel\|>\s*final\s*<\|message\|>(.*?)(?:<\|end\|>|<\|return\|>|$)", re.S)  # gpt-oss
_CTRL_TOKENS = re.compile(r"<\|?(?:channel|message|start|end|return|constrain)\|?>|<\|[a-z_]+\|>")


def _split_thoughts(output: str):
    """모델의 생각 과정과 최종 답변을 나눕니다 (<think>, gemma-4 channel, gpt-oss harmony 형식)."""
    text = scrub(output or "")
    thoughts = ""
    if "</think>" in text:
        thoughts, text = text.rsplit("</think>", 1)
        thoughts = thoughts.replace("<think>", "")
    m = _HARMONY_FINAL.search(text)
    if m:
        thoughts += text[:m.start()]
        text = m.group(1)
    found = _GEMMA_THOUGHT.findall(text)
    if found:
        thoughts += "\n".join(found)
        text = _GEMMA_THOUGHT.sub("", text)
    clean = lambda t: _CTRL_TOKENS.sub("", t).strip()  # noqa: E731
    return clean(thoughts), clean(text)


def summarize_usage(steps, started=None, finished=None) -> dict:
    llm = [s for s in steps if s.get("kind") == "llm"]
    tin, tout = sum(s.get("in") or 0 for s in llm), sum(s.get("out") or 0 for s in llm)
    total = sum(s.get("tokens") or ((s.get("in") or 0) + (s.get("out") or 0)) for s in llm)
    cost = tin / 1e6 * PRICE_IN + tout / 1e6 * PRICE_OUT if (PRICE_IN or PRICE_OUT) else 0
    return {"llm_calls": len(llm), "tokens": total, "in": tin, "out": tout,
            "cached": sum(s.get("cached") or 0 for s in llm), "cost": round(cost, 6) if cost else None,
            "currency": PRICE_CURRENCY, "sql_calls": sum(1 for s in steps if s.get("kind") == "tool"),
            "seconds": round(finished - started, 1) if started and finished else None,
            "models": sorted({s["model"] for s in llm if s.get("model")})}


# ---------------------------------------------------------------------------
# LLM (Cloudera AI Inference, OpenAI 호환 /chat/completions)
# ---------------------------------------------------------------------------

_WL = {"token": "", "exp": 0.0, "key": ""}


def cdp_signed_headers(method: str, url: str, key_id: str, private_key: str, ctype="application/json") -> dict:
    """CDP API 요청 서명(cdpcli와 같은 방식): x-altus-date + x-altus-auth(ed25519v1 / rsav1 / ecdsav1)."""
    from base64 import b64decode, urlsafe_b64encode
    from email.utils import formatdate
    from urllib.parse import urlsplit
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa
    date = formatdate(usegmt=True)
    pk = (private_key or "").strip()
    if len(pk) == 44 and "BEGIN" not in pk:
        sk, method_name = ed25519.Ed25519PrivateKey.from_private_bytes(b64decode(pk)), "ed25519v1"
    else:
        sk = serialization.load_pem_private_key(pk.replace("\\n", "\n").encode(), password=None)
        method_name = "rsav1" if isinstance(sk, rsa.RSAPrivateKey) else "ecdsav1"
    to_sign = f"{method.upper()}\n{ctype}\n{date}\n{urlsplit(url).path}\n{method_name}".encode()
    if method_name == "ed25519v1":
        sig = sk.sign(to_sign)
    elif method_name == "rsav1":
        sig = sk.sign(to_sign, padding.PKCS1v15(), hashes.SHA256())
    else:
        sig = sk.sign(to_sign, ec.ECDSA(hashes.SHA512()))
    params = urlsafe_b64encode(json.dumps({"access_key_id": key_id, "auth_method": method_name}).encode()).decode().strip()
    return {"Content-Type": ctype, "x-altus-date": date,
            "x-altus-auth": f"{params}.{urlsafe_b64encode(sig).decode().strip()}"}


def cdp_workload_token(cfg: dict, force=False) -> str:
    """CDP Access Key로 AI Inference용 토큰(generateWorkloadAuthToken)을 받습니다. 만료 5분 전에 새로 받습니다."""
    ident = f"{cfg.get('cdp_endpoint_url')}|{cfg.get('cdp_access_key_id')}|{cfg.get('workload_name')}"
    with _LOCK:
        if not force and _WL["key"] == ident and _WL["token"] and _WL["exp"] - time.time() > 300:
            return _WL["token"]
    if not (cfg.get("cdp_endpoint_url") and cfg.get("cdp_access_key_id") and cfg.get("cdp_private_key")):
        raise RuntimeError("CDP Access Key 방식인데 CDP 콘솔 주소·Access Key ID·Private Key가 비어 있습니다.")
    url = cfg["cdp_endpoint_url"].rstrip("/") + "/iam/generateWorkloadAuthToken"
    body = json.dumps({"workloadName": cfg.get("workload_name") or "DE"})
    r = requests.post(url, data=body, timeout=30, verify=ca_verify(cfg.get("verify_ssl", True)),
                      headers=cdp_signed_headers("POST", url, cfg["cdp_access_key_id"], cfg["cdp_private_key"]))
    if r.status_code >= 400:
        raise RuntimeError(f"CDP 토큰 발급 실패 HTTP {r.status_code}: {scrub(r.text)[:300]}")
    tok = (r.json() or {}).get("token") or ""
    if not tok:
        raise RuntimeError("CDP 응답에 token이 없습니다.")
    exp = jwt_claims(tok).get("exp") or time.time() + 3000
    with _LOCK:
        _WL.update(token=tok, exp=float(exp), key=ident)
    log.info("cdp workload token refreshed, exp=%s", time.strftime("%H:%M", time.localtime(exp)))
    return tok


def llm_auth_mode(cfg: dict) -> str:
    """실제로 쓸 인증 방식. JWT 방식인데 토큰이 비어 있고 CDP Access Key가 있으면 자동 발급으로 넘어갑니다."""
    if cfg.get("auth_mode") == "cdp_access_key":
        return "cdp_access_key"
    if not cfg.get("api_key") and all(cfg.get(k) for k in ("cdp_endpoint_url", "cdp_access_key_id", "cdp_private_key")):
        return "cdp_access_key"
    return "api_key"


def llm_key(cfg: dict, force=False) -> str:
    if llm_auth_mode(cfg) == "cdp_access_key":
        return cdp_workload_token(cfg, force)
    return cfg.get("api_key") or cdp_jwt()


def llm_chat(cfg: dict, messages: list, tools=None) -> dict:
    if not cfg.get("base_url") or not cfg.get("model"):
        raise RuntimeError("LLM 엔드포인트가 설정되지 않았습니다. 관리자 설정에서 주소와 모델 ID를 넣어 주세요.")
    body = {"model": cfg["model"], "messages": messages, "temperature": float(cfg.get("temperature") or 0),
            "max_tokens": int(cfg.get("max_tokens") or 4096)}
    if tools:
        body.update(tools=tools, tool_choice="auto")
    base = cfg["base_url"].rstrip("/")
    post = lambda b, k: requests.post(b + "/chat/completions", json=body, timeout=240,  # noqa: E731
                                      headers={"Authorization": f"Bearer {k}", "Content-Type": "application/json"},
                                      verify=ca_verify(cfg.get("verify_ssl", True)))
    key = llm_key(cfg)
    r = post(base, key)
    if r.status_code == 401 and llm_auth_mode(cfg) == "cdp_access_key":  # 토큰이 막 만료됐으면 새로 받아 한 번 더
        key = llm_key(cfg, force=True)
        r = post(base, key)
    if r.status_code == 404 and base.endswith("/v1") and not base.endswith("/openai/v1"):
        r = post(base[:-3] + "/openai/v1", key)  # KServe ModelServer(AI Inference)는 OpenAI API가 /openai/v1 아래에 있습니다
    if r.status_code >= 400:
        raise RuntimeError(f"LLM 호출 실패 HTTP {r.status_code}: {scrub(r.text)[:600]}")
    return r.json()


# ---------------------------------------------------------------------------
# MCP 클라이언트
# ---------------------------------------------------------------------------

async def mcp_open(stack: AsyncExitStack, srv: dict, knox_token: str):
    from datetime import timedelta
    from mcp import ClientSession
    srv = _expand(srv)
    cred, auth = as_cred(knox_token), srv_auth(srv)
    knox_token = cred.token if auth in ("knox", "knox_optional") else ""
    t = (srv.get("transport") or "http").lower()
    if t == "stdio":
        from mcp import StdioServerParameters
        from mcp.client.stdio import stdio_client
        cmd = srv.get("command") or "python"
        cmd = sys.executable if cmd in ("python", "python3") else cmd
        env = {k: v for k, v in os.environ.items() if k not in ("KNOX_TOKEN", "CDSW_APP_PORT", "CDP_AUTH", *SERVICE_ENV.values())}
        common = service_env()  # 관리 화면의 서비스 주소 (재시작 없이 반영)
        if auth == "kerberos":  # Knox 주소는 Kerberos로 쓸 수 없으므로 인증서 설정만 물려받고, 주소는 스크립트의 env에서 받습니다
            common = {k: v for k, v in common.items() if k in ("CA_BUNDLE", "VERIFY_SSL", "IMPALA_DATABASE", "OPENSEARCH_MODEL_ID")}
        env.update(common)
        env.update({k: str(v) for k, v in (srv.get("env") or {}).items()})
        env["MCP_TRANSPORT"] = "stdio"
        # 사용자 티켓이 없으면 없는 파일을 가리켜, 앱을 띄운 사람의 기본 티켓으로 넘어가지 않게 합니다
        env["KRB5CCNAME"] = (cred.ccache if auth == "kerberos" and cred.mode == "kerberos" else "") or NO_CCACHE
        for k in ("KRB5_KTNAME", "KRB5_CLIENT_KTNAME"):
            env.pop(k, None)
        if auth == "kerberos":
            env["CDP_AUTH"] = "kerberos"
        if knox_token:
            env["KNOX_TOKEN"] = knox_token
            if knox_passcode_for(knox_token):
                env["KNOX_PASSCODE"] = knox_passcode_for(knox_token)
        log.info("mcp stdio start: %s %s", cmd, srv.get("args"))
        read, write = await stack.enter_async_context(
            stdio_client(StdioServerParameters(command=cmd, args=[str(a) for a in srv.get("args") or []], env=env),
                         errlog=_mcp_errlog()))
    else:
        # ${ENV}가 비어 'Bearer '만 남은 헤더는 보내지 않습니다
        headers = {k: str(v) for k, v in (srv.get("headers") or {}).items()
                   if str(v).strip() and str(v).strip().lower() not in ("bearer", "basic")}
        if knox_token:
            headers[srv.get("knox_header") or "X-Knox-Token"] = knox_token
            if knox_passcode_for(knox_token):
                headers["X-Knox-Passcode"] = knox_passcode_for(knox_token)
        if t == "sse":
            from mcp.client.sse import sse_client
            read, write = await stack.enter_async_context(sse_client(srv["url"], headers=headers, timeout=30))
        else:
            from mcp.client.streamable_http import streamablehttp_client
            read, write, _ = await stack.enter_async_context(
                streamablehttp_client(srv["url"], headers=headers, timeout=30))
    session = await stack.enter_async_context(
        ClientSession(read, write, read_timeout_seconds=timedelta(seconds=int(srv.get("timeout") or 180))))
    log.info("mcp initialize: %s", srv.get("name"))
    await session.initialize()
    log.info("mcp ready: %s", srv.get("name"))
    return session


def _tool_name(server, name):
    return re.sub(r"[^A-Za-z0-9_-]", "_", f"{server}__{name}")[:64]


async def mcp_connect_all(stack, servers, knox_token, knox_warn, emit):
    """등록된 MCP 서버에 모두 연결하고 LLM에 줄 도구 목록을 만듭니다. 실패한 서버는 건너뜁니다."""
    tools, route = [], {}
    cred = as_cred(knox_token)
    for srv in servers:
        auth = srv_auth(srv)
        if not srv.get("enabled", True) or (auth in ("knox", "kerberos") and auth != cred.mode):
            continue  # 사용자가 고른 인증 방식의 서버만 연결합니다 (같은 도구가 두 번 보이지 않게)
        name = re.sub(r"[^A-Za-z0-9_-]", "_", srv.get("name") or "mcp")[:20]
        if auth in ("knox", "kerberos") and not cred.ok:
            emit({"kind": "mcp", "name": name, "error": knox_warn or cred.warn or "인증이 필요합니다."})
            continue
        t0 = time.time()
        sub = AsyncExitStack()
        try:
            session = await mcp_open(sub, srv, cred)
            listed = (await session.list_tools()).tools
        except BaseException as e:  # noqa: BLE001  (anyio ExceptionGroup 포함)
            try:
                await sub.aclose()
            except BaseException:
                pass
            if isinstance(e, (KeyboardInterrupt, SystemExit)):
                raise
            msg = "; ".join(str(x) for x in getattr(e, "exceptions", [])) or str(e)
            emit({"kind": "mcp", "name": name, "error": f"연결 실패: {scrub(msg)[:400]}", "sec": round(time.time() - t0, 1)})
            continue
        stack.push_async_callback(sub.aclose)
        allow = set(srv.get("allowed_tools") or [])
        n = 0
        for t in listed:
            if allow and t.name not in allow:
                continue
            fq = _tool_name(name, t.name)
            route[fq] = (session, t.name, name)
            tools.append({"type": "function", "function": {
                "name": fq, "description": f"[{name}] " + (t.description or "")[:1000],
                "parameters": t.inputSchema or {"type": "object", "properties": {}}}})
            n += 1
        emit({"kind": "mcp", "name": name, "tools": n, "sec": round(time.time() - t0, 1)})
    return tools, route


async def mcp_list_tools(srv: dict, knox_token: str) -> list:
    """관리자 화면의 '연결 테스트'."""
    async with AsyncExitStack() as stack:
        session = await mcp_open(stack, srv, knox_token)
        return [{"name": t.name, "description": (t.description or "")[:300]} for t in (await session.list_tools()).tools]


# ---------------------------------------------------------------------------
# 에이전트 실행 (질문 하나 = 백그라운드 스레드 하나)
# ---------------------------------------------------------------------------

def _emit(trace_id, step):
    with _LOCK:
        tr = _TRACES.get(trace_id)
        if not tr or tr["done"]:
            return
        step.setdefault("ts", time.time())
        tr["steps"].append(step)
        if len(tr["raw"]) < 400:
            tr["raw"].append(_short(step, 3000))


def _cancelled(trace_id) -> bool:
    tr = _TRACES.get(trace_id)
    return not tr or tr["done"] or tr.get("cancel")


def _sql_of(tool, args):
    if not isinstance(args, dict):
        return ""
    if args.get("sql"):
        return str(args["sql"])
    return str(args.get("query") or "") if re.search(r"execute|sql|impala", tool, re.I) else ""


ONTO_GUIDE = """[온톨로지 사용 규칙]
- 아래 Atlas 온톨로지(업무 지시·분류 태그·비즈니스 용어·테이블/컬럼 설명)를 질문 해석의 1순위 근거로 쓰세요.
- 질문의 용어는 비즈니스 용어·태그로 해석해 대상 테이블과 컬럼을 정하세요. 업무 지시는 반드시 지키세요.
- 여기 나온 테이블·컬럼은 DB/테이블 목록이나 구조 조회 없이 바로 SQL을 작성하세요.
- 온톨로지에 없는 것만 먼저 온톨로지 검색(atlas_search)으로 찾고, Impala 구조 조회(impala_describe_table)는 마지막 수단으로 최소한만 쓰세요.
- 데이터 값 조회(impala_execute_query)는 가능하면 한 번에 끝내세요.
- SQL의 컬럼과 조건값은 컬럼 설명(description)과 코드값을 근거로 고르세요. 이름만 보고 짐작하지 마세요.
- 맞는 테이블이 없으면 DB 목록을 뒤지기 전에 atlas_table_metadata에 업무 낱말을 넣어 찾고, 없으면 비슷한 말(예: 예금 → 예수금, 잔고)로 다시 찾으세요.
- 고객·계좌·직원별 집계는 이름이 아니라 고유 번호(예: cust_no, acnt_no)로 GROUP BY 하고 이름은 함께 표시하세요. 이름만으로 묶으면 동명이인이 합쳐집니다.
- 금액·건수 같은 숫자는 이번 질문에서 조회한 결과만 쓰세요. 앞 대화의 숫자를 다시 쓰거나 암산하지 마세요.
- SQL의 출력 컬럼에는 항상 한글 별칭을 백틱으로 붙이세요. 이름은 ① 컬럼 설명(description)의 이름 부분(코드값·단위·부연 설명은 빼기), ② 설명이 없으면 업무 지시·비즈니스 용어·분류 태그의 한글 이름 순으로 정합니다. 예: o.org_nm AS `지점명`, SUM(t.cmsn) AS `수탁수수료 합계`. 집계는 이름 뒤에 합계·평균·건수처럼 붙이고, ORDER BY 에는 별칭 대신 원래 식을 쓰세요.
- 질문이 여러 가지를 물으면(예: 총액과 가장 많은 곳, 적은 곳) 답변 첫 문장에서 각각의 이름과 값을 단위와 함께 모두 답하고, 필요할 때만 표를 덧붙이세요. 표만 보여 주고 끝내지 마세요. 금액은 소수점 아래 0을 빼고, 문장에서는 58,004원처럼 단위를 붙이세요. 표 안의 값에는 원·건·명 같은 단위를 붙이지 말고 숫자만 쓰세요.
- 총액과 항목별 값을 함께 물으면 표의 값을 직접 더하지 말고, 항목별 GROUP BY 쿼리에 SUM(SUM(값)) OVER () AS `전체 합계` 를 넣어 총액도 조회하세요. 전체 합계 열은 답변 표에서 빼세요. 이때 상위 N곳만 뽑으면, OVER () 는 LIMIT 보다 먼저 계산되어 모든 항목의 합이 됩니다. N곳의 합이 필요하면 LIMIT 까지 넣은 쿼리를 서브쿼리로 감싼 뒤 바깥에서 SUM(...) OVER () 를 쓰고, 문장에는 '상위 N곳 합계'인지 '전체 합계'인지 정확히 구분해 쓰세요.
- Impala에는 KEEP (DENSE_RANK ...) 문법이 없습니다. 가장 많은 곳과 적은 곳은 GROUP BY 결과를 정렬해 찾으세요."""
INTERNAL_TOOLS = {"atlas_build_context"}           # LLM에게는 주지 않는 도구
EXPLORE_TOOLS = {"impala_list_databases", "impala_list_tables"}  # 온톨로지에 테이블이 있으면 숨김


def format_atlas_ctx(d: dict, c: dict):
    """atlas_build_context 결과를 LLM 지시용 텍스트로 압축합니다. (text, stats)"""
    marks = [m.strip().lower() for m in str(c.get("instruction_markers") or "").split(",") if m.strip()]
    is_instr = lambda *names: any(m in str(n or "").lower() for n in names for m in marks)  # noqa: E731
    instr, tags, terms, tables = [], [], [], []
    for x in d.get("classifications") or []:
        line = f"- {x.get('name')}: {(x.get('description') or '').strip()}" + (f" (속성: {', '.join(x['attributes'])})" if x.get("attributes") else "")
        (instr if is_instr(x.get("name"), *(x.get("supers") or [])) else tags).append(line)
    for g in d.get("glossaries") or []:
        for t in g.get("terms") or []:
            desc = (t.get("long") or t.get("short") or "").strip().replace("\n", " ")
            line = f"- {t.get('name')}" + (f"({t['abbr']})" if t.get("abbr") else "") + (f": {desc}" if desc else "") + \
                (f" → {', '.join(t['assigned'][:8])}" if t.get("assigned") else "")
            (instr if is_instr(g.get("name"), t.get("name")) else terms).append(line)
    ncols = 0
    for t in d.get("tables") or []:
        tg = [x.get("name") for x in t.get("classifications") or [] if x.get("name")]
        qn = str(t.get("qualifiedName") or t.get("name") or "").split("@")[0]  # 'db.table@cluster' → SQL에 쓰는 이름
        head = f"- {qn}" + (f" [{', '.join(tg)}]" if tg else "") + \
            (f": {t['description']}" if t.get("description") else "")
        cols = t.get("columns") or []
        ncols += len(cols)
        if cols:
            head += "\n  컬럼: " + ", ".join(f"{x.get('name')} {x.get('type') or ''}".strip() + (f"({x['comment']})" if x.get("comment") else "") +
                                         (f"[{','.join(x['tags'])}]" if x.get("tags") else "") +
                                         (f"<용어 {', '.join(x['meanings'])}>" if x.get("meanings") else "") for x in cols)
        tables.append(head)
    parts = []
    for title, lines in (("업무 지시", instr), ("비즈니스 용어", terms), ("분류 태그", tags), ("테이블", tables)):
        if lines:
            parts.append(f"## {title}\n" + "\n".join(lines))
    text = "\n\n".join(parts)
    limit = int(c.get("max_chars") or 30000)
    if len(text) > limit:
        text = text[:limit] + "\n…(온톨로지가 길어 일부만 넣었습니다. 나머지는 atlas_search로 찾으세요)"
    stats = {"instructions": len(instr), "terms": len(terms), "tags": len(tags), "tables": len(tables), "columns": ncols,
             "chars": len(text), "errors": (d.get("errors") or [])[:5]}
    return text, stats


async def load_ontology(route, ctxinfo, emit, force=False):
    """저장된 온톨로지를 쓰고, 없으면 Atlas에서 한 번 읽어 저장합니다.
    cache_scope=login: 사용자 단위(로그아웃하거나 max_age_hours가 지날 때까지) / conversation: 대화마다."""
    c = _expand(get_settings()["atlas_ctx"])
    if not c.get("enabled") or not ctxinfo:
        return "", {}
    user, conv_id, knox_user = ctxinfo["user"], ctxinfo["conv_id"], ctxinfo.get("knox_user")
    per_login = (c.get("cache_scope") or "login") != "conversation"
    holder = lambda: _doc(user) if per_login else _load(user).get(conv_id)  # noqa: E731
    with _LOCK:
        saved = (holder() or {}).get("atlas_ctx")
    fresh = saved and time.time() - (saved.get("built_at") or 0) < float(c.get("max_age_hours") or 12) * 3600
    if saved and fresh and not force and saved.get("knox_user") == knox_user and saved.get("text") is not None and saved.get("v") == 2:
        emit({"kind": "ctx", "cached": True, "stats": saved.get("stats") or {}, "built_at": saved.get("built_at")})
        return saved["text"], saved.get("stats") or {}
    hit = next((v for v in route.values() if v[1] == "atlas_build_context"), None)
    if not hit:
        return "", {}
    t0 = time.time()
    emit({"kind": "ctx_start"})
    args = {k: c[k] for k in ("entity_types", "classification", "max_tables", "detail_tables", "include_glossary", "max_terms") if k in c}
    try:
        r = await hit[0].call_tool("atlas_build_context", args)
        raw = "\n".join(getattr(x, "text", "") for x in r.content if getattr(x, "type", "") == "text")
        data = json.loads(raw) if raw.strip().startswith("{") else {"errors": [raw[:300]]}
        if data.get("error"):
            raise RuntimeError(data["error"])
        text, stats = format_atlas_ctx(data, c)
    except BaseException as e:  # noqa: BLE001
        if isinstance(e, (KeyboardInterrupt, SystemExit)):
            raise
        emit({"kind": "ctx", "error": f"온톨로지를 읽지 못했습니다: {scrub(str(e))[:300]}", "sec": round(time.time() - t0, 1)})
        return "", {}
    stats["sec"] = round(time.time() - t0, 1)
    with _LOCK:
        h = holder()
        if h is not None:
            h["atlas_ctx"] = {"text": text, "stats": stats, "built_at": time.time(), "knox_user": knox_user, "v": 2}
            _save(user)
    emit({"kind": "ctx", "cached": False, "stats": stats, "built_at": time.time(), "preview": text[:3000]})
    return text, stats


async def load_table_meta(route, messages, c, ctxinfo=None):
    """이번 질문과 관련된 테이블·컬럼 설명을 Atlas에서 읽습니다 (태그가 없어도). → (text, stats, DB 이름으로 찾았는지)
    질문에 적힌 DB → 최근 대화에 나온 DB → 질문 낱말이 컬럼 설명과 맞는 DB 순서로 찾습니다."""
    hit = next((v for v in route.values() if v[1] == "atlas_table_metadata"), None)
    if not hit or not c.get("enabled"):
        return "", {}, False

    async def ask(q):
        try:
            r = await hit[0].call_tool("atlas_table_metadata", {"question": q[:1500]})
            raw = "\n".join(getattr(x, "text", "") for x in r.content if getattr(x, "type", "") == "text")
            return json.loads(raw) if raw.strip().startswith("{") else {}
        except Exception as e:  # noqa: BLE001
            log.warning("table meta failed: %s", scrub(str(e))[:200])
            return {}
    question = messages[-1]["content"]
    got = [await ask(question)]
    if not got[0].get("by_name"):
        recent = "\n".join(str(m.get("content") or "") for m in messages[1:-1][-4:])
        names = re.findall(r"(?<![A-Za-z0-9_.])([A-Za-z][A-Za-z0-9_]+\.[A-Za-z][A-Za-z0-9_]+)", recent) or \
            re.findall(r"(?<![A-Za-z0-9_.])([A-Za-z][A-Za-z0-9]*_[A-Za-z0-9_]+)", recent)
        with _LOCK:  # 답변 글에 DB 이름이 없어도, 이 대화에서 쓰던 DB를 기억해 둡니다
            used_db = list((_load(ctxinfo["user"]).get(ctxinfo["conv_id"]) or {}).get("meta_db") or []) if ctxinfo else []
        for q in (" ".join(list(dict.fromkeys(reversed(names)))[:3]), " ".join(used_db)):
            prev = await ask(q) if q else {}
            if prev.get("by_name"):
                got = [prev] + got
                break
    tables = {}
    for d in got:
        for t in d.get("tables") or []:
            tables.setdefault(t.get("qualifiedName"), t)
    if not tables:
        return "", {}, False
    dbs = list(dict.fromkeys(str(q or "").split(".")[0] for q in tables))[:2]
    with _LOCK:
        conv = _load(ctxinfo["user"]).get(ctxinfo["conv_id"]) if ctxinfo else None
        if conv is not None and conv.get("meta_db") != dbs:
            conv["meta_db"] = dbs
            _save(ctxinfo["user"])
    text, stats = format_atlas_ctx({"tables": list(tables.values())}, {**c, "max_chars": 20000})
    return text, stats, bool(got[0].get("by_name"))


META_TOOLS = {"whoami", "impala_list_databases", "impala_list_tables", "impala_describe_table"}  # 값이 아닌 구조만 보는 도구
AMOUNT = re.compile(r"\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?\s*(?:원|%|억|만\s*원|건|명|주|달러|won|KRW|USD|rows|records|customers|accounts|people)")
MUST_QUERY = ("방금 답변에는 이번 질문에서 조회하지 않은 숫자가 들어 있습니다. 앞 대화의 숫자를 다시 쓰거나 암산·추정하지 말고, "
              "지금 impala_execute_query 같은 조회 도구로 실제 값을 확인한 뒤 답을 다시 작성하세요. "
              "합계·평균·건수도 SQL로 계산하세요. 조회할 수 없으면 숫자를 쓰지 말고 이유를 설명하세요. 이 지시는 답변에서 언급하지 마세요.")


LEFT_OUT = ("방금 답변에 이번에 조회한 값이 빠져 있습니다: %s. 질문에서 물은 값이면 단위와 함께 답변 첫 문장에 넣고, 나머지 내용과 표는 유지해 최종 답변을 다시 작성하세요. "
            "질문과 관계없는 값이면 답변을 그대로 다시 쓰세요. 이 지시는 답변에서 언급하지 마세요.")


def _single_values(result: dict) -> dict:
    """한 행짜리 조회 결과(총액, 건수 등)의 숫자 → {컬럼: 값}. 답변에서 빠지기 쉬워 따로 기억한다."""
    p = (result.get("previews") or [{}])[0]
    rows = p.get("rows") or []
    if len(rows) != 1 or len(p.get("columns") or []) > 4:
        return {}
    return {c: str(v) for c, v in rows[0].items() if re.fullmatch(r"-?\d[\d,]*(?:\.\d+)?", str(v).strip())}


def _left_out(answer: str, values: dict) -> list:
    """values 중 답변에 나오지 않는 것. 반올림해 쓸 수 있어 정수 부분만 비교한다."""
    text, out = answer.replace(",", ""), []
    for c, v in values.items():
        n = v.replace(",", "").strip().lstrip("-").split(".")[0]
        if n.strip("0") and not re.search(r"(?<![\d.])" + n + r"(?!\d)", text):
            out.append(f"{c} = {v}")
    return out


def _header_note(sql: str, result: dict) -> str:
    """조회 결과의 머리글이 영문이면 답변 표에서는 한글 이름을 쓰게 한다."""
    cols = [c for c in ((result.get("previews") or [{}])[0].get("columns") or []) if re.fullmatch(r"[A-Za-z_][\x20-\x7e]*", c)]
    if not cols or not re.match(r"\s*(?:select|with)\b", sql or "", re.I):
        return ""
    return ("\n\n[표시 규칙] 영문 머리글: " + ", ".join(cols[:20]) + ". 답변 표의 머리글은 컬럼 설명, 없으면 업무 지시·비즈니스 용어·태그의 한글 이름으로 바꿔 쓰세요. "
            "이 이유로 다시 조회하지는 마세요.")


def _limit_note(sql: str, result: dict) -> str:
    """OVER () 총합은 LIMIT 보다 먼저 계산된다. 잘린 행의 합과 다르면 두 값을 구분해 알려 준다."""
    p = (result.get("previews") or [{}])[0]
    rows, cols = p.get("rows") or [], p.get("columns") or []
    m = re.search(r"\blimit\s+(\d+)\s*;?\s*$", sql or "", re.I)
    if not m or len(rows) < 2 or len(rows) != int(m.group(1)) or not re.search(r"\bover\s*\(\s*\)", sql, re.I):
        return ""
    nums = {}
    for c in cols:
        v = [str(r.get(c)).replace(",", "").strip() for r in rows]
        if all(re.fullmatch(r"-?\d+(?:\.\d+)?", x) for x in v):
            nums[c] = [Decimal(x) for x in v]
    out = []
    for c, v in nums.items():
        if len(set(v)) > 1 or not re.search(r"전체|총|합계|total|sum", c, re.I):
            continue
        parts = {k: sum(x) for k, x in nums.items() if k != c and len(set(x)) > 1 and not re.search(r"평균|비율|비중|율$|순위|번호|코드|avg|average|rate|ratio|rank", k, re.I)}
        if parts and v[0] not in parts.values():
            out.append(f"`{c}` {v[0]:,} 은 LIMIT 으로 자르기 전 모든 항목의 합입니다. 조회된 {len(rows)}행만의 합은 " + ", ".join(f"`{k}` {x:,}" for k, x in list(parts.items())[:4]) + " 입니다.")
    return "\n\n[합계 구분] " + " ".join(out) + f" 답변에서 '상위 {len(rows)}개의 합계'와 '전체 합계'를 섞지 말고, 질문이 물은 쪽을 맞는 이름으로 쓰세요. 이 지시는 답변에서 언급하지 마세요." if out else ""


def _needs_query(answer: str, used: set, tools: list) -> bool:
    """이번 질문에서 데이터 조회가 한 번도 성공하지 않았는데 답변에 값이 있으면 True."""
    looked = {t for t in used if t not in META_TOOLS and not t.startswith("atlas_")}
    return bool(tools) and not looked and bool(AMOUNT.search(answer or ""))


async def run_agent(trace_id, messages, servers, knox_token, knox_warn, ctxinfo=None):
    cfg = _expand(get_settings()["llm"])
    emit = lambda s: _emit(trace_id, s)  # noqa: E731
    max_chars = int(cfg.get("tool_result_chars") or 20000)
    async with AsyncExitStack() as stack:
        tools, route = await mcp_connect_all(stack, servers, knox_token, knox_warn, emit)
        held = []  # 온톨로지 단계는 관련 테이블까지 읽은 뒤 한 번에 보여 줍니다
        onto, ostats = await load_ontology(route, ctxinfo, lambda s: held.append(s) if s["kind"] == "ctx" else emit(s)) if route else ("", {})
        meta, mstats, named = await load_table_meta(route, messages, get_settings()["atlas_ctx"], ctxinfo) if route else ("", {}, False)
        for s in held:
            if meta:
                st = s.get("stats") or {}
                s = {**s, "stats": {**st, **{k: (st.get(k) or 0) + (mstats.get(k) or 0) for k in ("tables", "columns")}},
                     "preview": (meta[:3000] + "\n\n" + (s.get("preview") or ""))[:6000]}
            emit(s)
        if onto:
            messages[0]["content"] += "\n\n" + ONTO_GUIDE + "\n\n[온톨로지 · 업무 지시 (Atlas)]\n" + onto
        if meta:
            messages[0]["content"] += "\n\n[이번 질문과 관련된 테이블 · 컬럼 설명 (Atlas)] 괄호 안이 컬럼 설명과 코드값입니다\n" + meta
        english = (ctxinfo or {}).get("lang") == "en"
        if english:
            messages[0]["content"] += "\n\n" + ANSWER_EN
        hide = set(INTERNAL_TOOLS) | (EXPLORE_TOOLS if meta and named and
                                      get_settings()["atlas_ctx"].get("hide_explore_tools", True) else set())
        tools = [t for t in tools if route[t["function"]["name"]][1] not in hide]
        if not tools:
            messages[0]["content"] += "\n\n(지금은 사용할 수 있는 도구가 없습니다. 데이터 조회가 필요하면 이유를 설명하세요.)"
        rounds = int(cfg.get("max_tool_rounds") or 8)
        used, nudged = set(), False  # 이번 질문에서 성공한 도구, 조회를 한 번 재촉했는지
        singles, draft = {}, None  # 한 행짜리 조회 값, 값이 빠져 다시 쓰게 한 답변
        for i in range(rounds + 1):
            if _cancelled(trace_id):
                return
            last = i == rounds
            if last:
                messages.append({"role": "user", "content": "도구 호출 횟수 한도에 도달했습니다. 지금까지의 결과만으로 최종 답변을 작성하세요."})
            emit({"kind": "llm_start"})
            log.info("llm call %s round=%d tools=%d", trace_id[:8], i, len(tools))
            resp = await asyncio.to_thread(llm_chat, cfg, messages, None if last else tools)
            u = resp.get("usage") or {}
            choice = (resp.get("choices") or [{}])[0]
            msg = choice.get("message") or {}
            calls = msg.get("tool_calls") or []
            emit({"kind": "llm", "text": f"도구 호출 {len(calls)}개" if calls else "응답 생성",
                  "tokens": u.get("total_tokens"), "in": u.get("prompt_tokens"), "out": u.get("completion_tokens"),
                  "cached": (u.get("prompt_tokens_details") or {}).get("cached_tokens"), "model": resp.get("model") or cfg["model"]})
            if not calls:
                thoughts, answer = _split_thoughts((msg.get("reasoning_content") and f"<think>{msg['reasoning_content']}</think>" or "")
                                                   + (msg.get("content") or ""))
                if not last and not nudged and _needs_query(answer, used, tools):
                    nudged = True
                    log.info("unverified number, asking for a query %s", trace_id[:8])
                    messages += [{"role": "assistant", "content": answer}, {"role": "user", "content": MUST_QUERY}]
                    continue
                lost = _left_out(answer, singles) if draft is None and not last and answer else []
                if lost:
                    draft = answer
                    log.info("answer left out %d value(s) %s", len(lost), trace_id[:8])
                    messages += [{"role": "assistant", "content": answer}, {"role": "user", "content": LEFT_OUT % ", ".join(lost[:6])}]
                    continue
                emit({"kind": "final", "thoughts": thoughts, "answer": answer or draft or "(빈 응답)"})
                return
            messages.append({"role": "assistant", "content": msg.get("content") or "", "tool_calls": calls})
            for tc in calls:
                if _cancelled(trace_id):
                    return
                fq = (tc.get("function") or {}).get("name") or ""
                session, real, srv_name = route.get(fq, (None, fq, ""))
                try:
                    args = json.loads((tc.get("function") or {}).get("arguments") or "{}")
                except ValueError:
                    args = None
                sql = _sql_of(real, args)
                emit({"kind": "tool_start", "name": real, "agent": srv_name, "sql": _short(sql, 4000),
                      "reasoning": _short(msg.get("content") or "", 500), "args": _short(args, 1500)})
                failed = False
                if session is None:
                    text, failed = json.dumps({"error": f"알 수 없는 도구: {fq}"}, ensure_ascii=False), True
                elif args is None or not isinstance(args, dict):
                    text, failed = json.dumps({"error": "도구 인자가 올바른 JSON이 아닙니다."}, ensure_ascii=False), True
                else:
                    try:
                        r = await session.call_tool(real, args)
                        text = "\n".join(getattr(c, "text", "") for c in r.content if getattr(c, "type", "") == "text")
                        if not text and getattr(r, "structuredContent", None):
                            text = json.dumps(r.structuredContent, ensure_ascii=False, default=str)
                        failed = bool(getattr(r, "isError", False))
                    except BaseException as e:  # noqa: BLE001
                        if isinstance(e, (KeyboardInterrupt, SystemExit)):
                            raise
                        text, failed = json.dumps({"error": f"도구 실행 실패: {e}"}, ensure_ascii=False), True
                result = _parse_tool_output(text)
                if not failed and not result.get("error"):
                    used.add(real)
                    if sql:
                        singles.update(_single_values(result))
                emit({"kind": "tool", "name": real, "agent": srv_name, "sql": _short(sql, 4000), "result": result,
                      "files": [], "failed": failed or bool(result.get("error"))})
                messages.append({"role": "tool", "tool_call_id": tc.get("id") or fq, "name": fq,
                                 "content": scrub(text)[:max_chars] + ("" if failed or english else _header_note(sql, result)) + ("" if failed else _limit_note(sql, result))})


def _run_thread(trace_id, messages, servers, knox_token, knox_warn, ctxinfo=None):
    try:
        asyncio.run(run_agent(trace_id, messages, servers, knox_token, knox_warn, ctxinfo))
        final = None
    except BaseException as e:  # noqa: BLE001
        msg = "; ".join(str(x) for x in getattr(e, "exceptions", [])) or str(e)
        log.exception("run failed %s", trace_id[:8])
        final = {"kind": "failed", "text": _short(f"실행 실패: {msg}", 2000)}
    with _LOCK:
        tr = _TRACES.get(trace_id)
        if not tr or tr["done"]:
            return
        final = final or next((s for s in tr["steps"] if s["kind"] == "final"), None) or \
            {"kind": "failed", "text": "답변을 만들지 못했습니다."}
        if final["kind"] == "failed":
            tr["steps"].append(final)
        _finish(trace_id, final)


def build_messages(user, conv, question, knox_user):
    s = get_settings()["llm"]
    project = _projects(user).get(conv.get("project_id") or "")
    proj_txt = (project.get("instructions") or "").strip()[:INSTR_MAX] if project else ""
    system = [(s.get("system_prompt") or DEFAULT_SYSTEM_PROMPT).strip(),
              f"[현재 사용자]\n- 앱 로그인 사용자: {user}\n- 데이터 조회 권한 사용자: {knox_user or '없음'}\n"
              f"- 오늘 날짜: {time.strftime('%Y-%m-%d (%a)')}"]
    instructions = read_instructions()
    if instructions:
        system.append("[업무 지시문 - 전체 공통]\n" + instructions)
    if proj_txt:
        system.append(f"[추가 지시문 - 프로젝트 '{project['name']}'] (전체 지시문과 다르면 이것을 우선)\n" + proj_txt)
    msgs = [{"role": "system", "content": "\n\n".join(system)}]
    for t in [t for t in conv["turns"] if t.get("status") == "completed"][-HISTORY_TURNS:]:
        msgs.append({"role": "user", "content": t["question"]})
        msgs.append({"role": "assistant", "content": (t.get("answer") or "")[:3000]})
    msgs.append({"role": "user", "content": question})
    return msgs


def start_run(user, conv, turn, question) -> str:
    mode = auth_mode(user)
    token, knox_user, warn = knox_active(user) if mode == "knox" else ("", None, None)
    it = _knox(user)["items"].get(_knox(user)["active"] or "") or {}
    if token and it.get("exp") and it["exp"] - time.time() < 600:
        token = ""  # 10분 안에 만료되면 질문 도중 끊기지 않게 새로 받습니다
    if mode == "knox" and not token:  # 토큰이 없거나 만료됐으면 로그인 계정으로 자동 발급을 한 번 시도합니다
        try:
            if knox_auto(user, request.cookies.get(_knox_cfg().get("cookie_name") or "hadoop-jwt", "")).get("ok"):
                token, knox_user, warn = knox_active(user)
        except Exception:
            pass
    cred = Cred("knox", token=token, user=knox_user, warn=warn) if mode == "knox" else cred_for(user, mode)
    knox_user, warn = cred.user, cred.warn
    trace_id = uuid.uuid4().hex
    with _LOCK:
        _TRACES[trace_id] = {"user": user, "conv_id": conv["id"], "turn_id": turn["id"], "steps": [], "raw": [],
                             "done": False, "started": time.time(), "cancel": False}
    turn.update(trace_id=trace_id, knox_user=knox_user)
    messages = build_messages(user, conv, question, knox_user)
    servers = get_settings()["mcp_servers"]
    if warn:
        _emit(trace_id, {"kind": "task", "text": f"⚠ {warn} (인증이 필요한 MCP는 건너뜁니다)"})
    log.info("run start %s user=%s auth=%s as=%s servers=%d", trace_id[:8], user, mode, knox_user, len(servers))
    threading.Thread(target=_run_thread, args=(trace_id, messages, servers, cred, warn,
                                               {"user": user, "conv_id": conv["id"], "knox_user": knox_user, "lang": turn.get("lang")}), daemon=True,
                     name=f"run-{trace_id[:8]}").start()
    return trace_id


def _timeout(trace_id: str) -> None:
    _TRACES[trace_id]["cancel"] = True
    _finish(trace_id, None, timed_out=True)


def _watchdog() -> None:
    """화면을 닫아 아무도 결과를 기다리지 않는 실행도 제한 시간이 지나면 중단합니다."""
    renewed = 0
    while True:
        time.sleep(5)
        try:
            if time.time() - renewed > 600:
                renewed = time.time()
                krb_renew_all()
            with _LOCK:
                for tid, tr in list(_TRACES.items()):
                    if not tr["done"] and time.time() - tr["started"] > RUN_TIMEOUT_SEC:
                        _timeout(tid)
                    elif tr["done"] and time.time() - tr["started"] > 3600:
                        _TRACES.pop(tid, None)
        except Exception:
            pass


def _finish(trace_id: str, final, timed_out=False, stopped=False):
    tr = _TRACES[trace_id]
    tr["done"] = True
    conv = _load(tr["user"]).get(tr["conv_id"])
    turn = next((t for t in (conv or {}).get("turns", []) if t["id"] == tr["turn_id"]), None)
    if not turn:
        return
    turn["steps"] = [s for s in tr["steps"] if s["kind"] not in ("final", "llm_start")]
    if final and final["kind"] == "final":
        turn.update(status="completed", answer=final["answer"], thoughts=final["thoughts"])
    else:
        turn.update(status="stopped" if stopped else "timeout" if timed_out else "failed",
                    answer=("실행을 중지했습니다." if stopped else
                            f"응답 시간이 {RUN_TIMEOUT_SEC}초를 넘어 실행을 중단했습니다. 질문을 더 구체적으로 바꿔 다시 시도해 주세요."
                            if timed_out else (final or {}).get("text", "실행 실패")))
    turn["finished_at"] = time.time()
    turn["log"] = list(tr.get("raw") or [])
    turn["usage"] = u = summarize_usage(tr["steps"], turn.get("started_at"), turn["finished_at"])
    _save(tr["user"])
    project = _projects(tr["user"]).get(conv.get("project_id") or "") or {}
    tools_used = [f"{s.get('agent')}.{s.get('name')}" for s in turn["steps"] if s["kind"] == "tool"]
    ICEBERG.put("turns", {
        "app_user": tr["user"], "knox_user": turn.get("knox_user"), "conv_id": conv["id"], "conv_title": conv.get("title"),
        "project_id": conv.get("project_id"), "project_name": project.get("name"), "turn_id": turn["id"],
        "question": turn.get("question"), "answer": turn.get("answer"), "status": turn["status"],
        "model": ",".join(u["models"]), "tools_used": json.dumps(tools_used, ensure_ascii=False),
        "steps_json": json.dumps(turn["steps"], ensure_ascii=False, default=str)[:200000],
        "prompt_tokens": u["in"], "completion_tokens": u["out"], "total_tokens": u["tokens"], "llm_calls": u["llm_calls"],
        "tool_calls": u["sql_calls"], "cost": u["cost"], "duration_sec": u["seconds"],
        "started_at": turn.get("started_at"), "finished_at": turn["finished_at"]})


# ---------------------------------------------------------------------------
# 라우트
# ---------------------------------------------------------------------------

@app.get("/")
def index():
    user, real = current_user(), real_user()
    cfg = {"showHistory": SHOW_HISTORY, "showUser": SHOW_USER_INFO, "showFiles": SHOW_FILES,
           "logoutUrl": "logout", "isAdmin": is_admin(user), "monitorBase": "",
           "realUser": real, "realIsAdmin": is_admin(real), "testUsers": TEST_USERS if is_admin(real) else [],
           "suggestions": [str(x) for x in SUGGESTIONS][:30], "timeoutSec": RUN_TIMEOUT_SEC}
    return (PAGE.replace("{{CFG}}", json.dumps(cfg)).replace("{{EN}}", json.dumps(EN, ensure_ascii=False).replace("</", "<\\/"))
            .replace("{{BRAND}}", BRAND_HTML).replace("{{LOGO}}", LOGO_HTML).replace("{{USER}}", user)
            .replace("{{TITLE}}", html.escape(APP_TITLE)).replace("{{SUB}}", html.escape(APP_SUB)))


FAVICON_SVG = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><circle cx="32" cy="32" r="32" fill="#0d0142"/>'
               '<path d="M43.5 22A14 14 0 1 0 43.5 42" fill="none" stroke="#ec622e" stroke-width="7.5" stroke-linecap="round"/></svg>')


@app.get("/favicon.svg")
@app.get("/favicon.ico")
def favicon():
    """브라우저 탭 아이콘: 남색 원에 주황 C (앱 안의 로고와 같은 모양)."""
    return Response(FAVICON_SVG, mimetype="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/brand-logo")
@app.get("/brand-logo.svg")
def brand_logo():
    """src/cloudera_logo.png (또는 .svg) 로고. 로그인 정보가 필요 없는 정적 파일입니다."""
    try:
        path = _brand_logo_path()
        with open(path, "rb") as f:
            data = f.read()
        return Response(data, mimetype="image/png" if path.endswith(".png") else "image/svg+xml",
                        headers={"Cache-Control": "public, max-age=86400"})
    except OSError:
        if BRAND_LOGO_REMOTE.startswith("https://"):
            return Response(status=302, headers={"Location": BRAND_LOGO_REMOTE})
        abort(404)


@app.get("/logout")
def logout():
    """워크벤치 세션과 SSO 세션을 차례로 끝냅니다. 로그인 동안 보관한 온톨로지도 지웁니다."""
    try:
        for u in {real_user(), current_user()}:
            krb_logout(u)
            with _LOCK:
                if _doc(u).pop("atlas_ctx", None) is not None:
                    _save(u)
    except Exception:  # noqa: BLE001  (로그인 정보가 없어도 로그아웃 화면은 보여 줌)
        pass
    page = """<!doctype html><html lang="ko"><head><meta charset="utf-8"><title>로그아웃</title>
<style>body{font-family:-apple-system,"Apple SD Gothic Neo","Malgun Gothic",sans-serif;display:grid;place-items:center;height:100vh;margin:0;color:#555}</style></head>
<body>로그아웃 중…<script>
const WB=%s, SSO=%s;
const go=()=>location.replace(SSO);
if(WB&&WB!==SSO){const t=setTimeout(go,3000);
  fetch(WB,{mode:"no-cors",credentials:"include",cache:"no-store"}).catch(()=>{}).finally(()=>{clearTimeout(t);go()});}
else go();
</script></body></html>""" % (json.dumps(WORKBENCH_LOGOUT_URL), json.dumps(LOGOUT_URL))
    return Response(page, mimetype="text/html", headers={"Cache-Control": "no-store"})


@app.get("/api/conversations")
def list_conversations():
    user = current_user()
    convs = sorted(_load(user).values(), key=lambda c: c.get("updated", 0), reverse=True)
    return jsonify([{"id": c["id"], "title": c["title"], "updated": c.get("updated"),
                     "project_id": c.get("project_id")} for c in convs])


@app.post("/api/conversations")
def new_conversation():
    user = current_user()
    project_id = (request.get_json(silent=True) or {}).get("project_id") or None
    if project_id and project_id not in _projects(user):
        return jsonify(error="프로젝트를 찾을 수 없습니다."), 404
    conv = {"id": uuid.uuid4().hex[:16], "title": "새 대화", "turns": [],
            "project_id": project_id, "created": time.time(), "updated": time.time()}
    with _LOCK:
        _load(user)[conv["id"]] = conv
        _save(user)
    return jsonify({"id": conv["id"], "title": conv["title"]})


@app.get("/api/conversations/<conv_id>")
def get_conversation(conv_id):
    user = current_user()
    conv = _conv(user, conv_id)
    with _LOCK:
        # 앱이 재시작돼 실행 정보가 사라진 질문은 '중단됨'으로 정리합니다
        changed = False
        for t in conv["turns"]:
            if t.get("status") == "running" and t.get("trace_id") not in _TRACES:
                t.update(status="failed", answer="앱이 다시 시작되어 실행이 중단되었습니다. 다시 질문해 주세요.",
                         finished_at=time.time())
                changed = True
        if changed:
            _save(user)
    return jsonify({"id": conv["id"], "title": conv["title"], "turns": _public_turns(conv["turns"]),
                    "project_id": conv.get("project_id")})


@app.patch("/api/conversations/<conv_id>")
def update_conversation(conv_id):
    """대화 이름 바꾸기, 프로젝트로 옮기기(project_id=null이면 프로젝트에서 빼기)."""
    user = current_user()
    conv = _conv(user, conv_id)
    body = request.get_json(silent=True) or {}
    with _LOCK:
        if "project_id" in body:
            pid = body["project_id"] or None
            if pid and pid not in _projects(user):
                return jsonify(error="프로젝트를 찾을 수 없습니다."), 404
            conv["project_id"] = pid
            log_conv(user, conv, "move", (_projects(user).get(pid or "") or {}).get("name"))
        if (body.get("title") or "").strip():
            conv["title"] = body["title"].strip()[:80]
            log_conv(user, conv, "rename")
        _save(user)
    return jsonify(ok=True)


# ---------------------------------------------------------------------------
# 프로젝트 (사용자별)
# ---------------------------------------------------------------------------

def _project(user, project_id):
    if not _VALID_ID.match(project_id or ""):
        abort(404)
    p = _projects(user).get(project_id)
    if not p:
        abort(404)
    return p


@app.get("/api/projects")
def list_projects():
    user = current_user()
    ps = sorted(_projects(user).values(), key=lambda p: p.get("created", 0))
    return jsonify(ps)


@app.post("/api/projects")
def new_project():
    user = current_user()
    body = request.get_json(silent=True) or {}
    name = (body.get("name") or "").strip()[:60]
    if not name:
        return jsonify(error="프로젝트 이름을 입력하세요."), 400
    p = {"id": uuid.uuid4().hex[:12], "name": name, "instructions": (body.get("instructions") or "").strip()[:INSTR_MAX],
         "created": time.time()}
    with _LOCK:
        # 10초 안에 같은 이름·지침으로 다시 온 요청은 중복 전송으로 보고 기존 프로젝트를 돌려줍니다
        dup = next((q for q in _projects(user).values() if q.get("name") == p["name"]
                    and q.get("instructions", "") == p["instructions"] and p["created"] - q.get("created", 0) < 10), None)
        if dup:
            return jsonify(dup)
        _projects(user)[p["id"]] = p
        _save(user)
    if p["instructions"]:
        log_instructions("project", p["instructions"], user, "create", project=p, owner=user)
    return jsonify(p)


@app.patch("/api/projects/<project_id>")
def update_project(project_id):
    user = current_user()
    p = _project(user, project_id)
    body = request.get_json(silent=True) or {}
    with _LOCK:
        if (body.get("name") or "").strip():
            p["name"] = body["name"].strip()[:60]
        changed = False
        if "instructions" in body:
            new = (body.get("instructions") or "").strip()[:INSTR_MAX]
            changed = new != (p.get("instructions") or "")
            p["instructions"] = new
        _save(user)
    if changed:
        log_instructions("project", p["instructions"], user, "save", project=p, owner=user)
    return jsonify(p)


@app.delete("/api/projects/<project_id>")
def delete_project(project_id):
    """프로젝트만 지우고, 안에 있던 채팅은 지우지 않고 '프로젝트 없음'으로 옮깁니다."""
    user = current_user()
    p = _project(user, project_id)
    log_instructions("project", "", user, "delete", project=p, owner=user)
    with _LOCK:
        _projects(user).pop(project_id, None)
        for c in _load(user).values():
            if c.get("project_id") == project_id:
                c["project_id"] = None
        _save(user)
    return jsonify(ok=True)


# ---------------------------------------------------------------------------
# 관리자: 모든 사용자의 채팅 기록 (읽기 전용, ADMIN_USERS만)
# ---------------------------------------------------------------------------

_PROJ_ADMINS = {"at": 0.0, "users": set(), "error": None, "source": ""}


def project_admins() -> set:
    """CAI 프로젝트 owner + admin 권한 collaborator (5분 캐시). CAI가 앱에 넣어 주는 CDSW_APIV2_KEY로 조회합니다."""
    if _PROJ_ADMINS["at"] and time.time() - _PROJ_ADMINS["at"] < 300:
        return _PROJ_ADMINS["users"]
    users, err, src = set(), None, ""
    key, pid = os.environ.get("CDSW_APIV2_KEY", ""), os.environ.get("CDSW_PROJECT_ID", "")
    dom = os.environ.get("CDSW_DOMAIN") or re.sub(r"^https?://([^/]+).*$", r"\1", os.environ.get("CDSW_API_URL", ""))
    if key and pid and dom:
        try:
            base, h = f"https://{dom}/api/v2/projects/{pid}", {"Authorization": f"Bearer {key}"}
            p = requests.get(base, headers=h, timeout=10, verify=ca_verify()).json()
            if (p.get("owner") or {}).get("username"):
                users.add(p["owner"]["username"].split("@", 1)[0].lower())
            token = ""
            while True:
                d = requests.get(base + "/collaborators", headers=h, timeout=10, verify=ca_verify(),
                                 params={"page_size": 100, **({"page_token": token} if token else {})}).json()
                for c in d.get("collaborators") or []:
                    u = (c.get("user") or {}).get("username") or c.get("username") or ""
                    if u and str(c.get("permission") or "").lower() in ("admin", "administrator", "project_admin"):
                        users.add(u.split("@", 1)[0].lower())
                token = d.get("next_page_token") or ""
                if not token:
                    break
            src = "project"
        except Exception as e:  # noqa: BLE001
            err = f"프로젝트 권한 조회 실패: {e}"
            log.warning(err)
    if not src:  # CAI 밖(로컬)이거나 조회 실패: 앱을 띄운 사용자
        users |= {u for u in [os.environ.get("HADOOP_USER_NAME", "").lower()] if u}
        src = "fallback"
    users |= ADMIN_USERS_EXTRA
    users -= {u.lower() for u in TEST_USERS}
    _PROJ_ADMINS.update(at=time.time() if src == "project" else time.time() - 240, users=users, error=err, source=src)
    return users


def is_admin(user: str) -> bool:
    return (user or "").lower() in project_admins()


def _can_view(owner: str) -> str:
    """관리자는 모두, 일반 사용자는 자기 기록만 볼 수 있습니다."""
    user = current_user()
    if not is_admin(user) and user != owner:
        abort(403)
    return user


def _require_admin() -> str:
    user = current_user()
    if not is_admin(user):
        abort(403)
    return user


def _all_users() -> list:
    try:
        names = os.listdir(DATA_DIR)
    except Exception:
        names = []
    users = {n[:-5] for n in names if n.endswith(".json") and _VALID_USER.match(n[:-5])}
    with _LOCK:
        users |= set(_STORE)
    return sorted(users)


def _audit(admin: str, action: str) -> None:
    """관리자가 다른 사람의 기록을 본 내역을 남깁니다."""
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(os.path.join(DATA_DIR, "_admin_audit.log"), "a", encoding="utf-8") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S')}\t{admin}\t{action}\n")
    except Exception:
        pass


@app.get("/api/admin/users")
def admin_users():
    me = current_user()
    out = []
    for u in (_all_users() if is_admin(me) else [me]):
        convs = _load(u).values()
        if not convs:
            continue
        out.append({"user": u, "conversations": len(convs),
                    "questions": sum(len(c.get("turns", [])) for c in convs),
                    "last": max((c.get("updated", 0) for c in convs), default=0)})
    return jsonify(sorted(out, key=lambda x: x["last"], reverse=True))


@app.get("/api/admin/conversations")
def admin_conversations():
    me = current_user()
    who = (request.args.get("user") or "").strip() if is_admin(me) else me  # 일반 사용자는 자기 것만
    q = (request.args.get("q") or "").strip().lower()
    rows = []
    for u in ([who] if who else _all_users()):
        if not _VALID_USER.match(u):
            continue
        projects = _projects(u)
        for c in _load(u).values():
            turns = c.get("turns", [])
            if q and q not in (c.get("title") or "").lower() and not any(q in (t.get("question") or "").lower() for t in turns):
                continue
            rows.append({"user": u, "id": c["id"], "title": c.get("title"), "updated": c.get("updated"),
                         "questions": len(turns), "failed": sum(1 for t in turns if t.get("status") == "failed"),
                         "tokens": sum(((t.get("usage") or {}).get("tokens") or 0) for t in turns),
                         "cost": round(sum(((t.get("usage") or {}).get("cost") or 0) for t in turns), 6) or None,
                         "project": (projects.get(c.get("project_id") or "") or {}).get("name")})
    rows.sort(key=lambda r: r.get("updated") or 0, reverse=True)
    return jsonify(rows[:500])


@app.get("/api/admin/conversations/<owner>/<conv_id>")
def admin_conversation(owner, conv_id):
    if not _VALID_USER.match(owner or "") or not _VALID_ID.match(conv_id or ""):
        abort(404)
    viewer = _can_view(owner)
    conv = _load(owner).get(conv_id)
    if not conv:
        abort(404)
    if viewer != owner:
        _audit(viewer, f"view {owner}/{conv_id}")
    project = (_projects(owner).get(conv.get("project_id") or "") or {}).get("name")
    return jsonify({"id": conv["id"], "title": conv["title"], "turns": _public_turns(conv["turns"]), "owner": owner,
                    "project": project, "readonly": True})


def _public_turns(turns):
    out = []
    for t in turns:
        t = {k: v for k, v in t.items() if k not in ("log", "raw_answer")}
        if "channel" in (t.get("answer") or "") or "<|" in (t.get("answer") or ""):  # 예전 답변의 모델 제어 토큰 정리
            th, t["answer"] = _split_thoughts(t["answer"])
            t["thoughts"] = t.get("thoughts") or th
        out.append(t)
    return out



def _admin_turn(owner, conv_id, turn_id):
    _can_view(owner)
    if not _VALID_USER.match(owner or "") or not _VALID_ID.match(conv_id or "") or not _VALID_ID.match(turn_id or ""):
        abort(404)
    conv = _load(owner).get(conv_id)
    turn = next((t for t in (conv or {}).get("turns", []) if t["id"] == turn_id), None)
    if not turn:
        abort(404)
    return conv, turn


@app.get("/api/admin/runs/<owner>/<conv_id>/<turn_id>/log")
def admin_run_log(owner, conv_id, turn_id):
    _, turn = _admin_turn(owner, conv_id, turn_id)
    log = turn.get("log")
    if log is None and turn.get("trace_id") in _TRACES:  # 실행 중
        log = list(_TRACES[turn["trace_id"]].get("raw") or [])
    return jsonify(trace_id=turn.get("trace_id"), log=log or [], note=None if log else "저장된 로그가 없습니다.")


# ---------------------------------------------------------------------------
# 업무 지시문 (전체 공통) — 파일에 저장하고, Iceberg에 버전 이력을 쌓습니다
# ---------------------------------------------------------------------------

@app.get("/api/admin/instructions")
def get_instructions():
    _require_admin()
    try:
        updated = os.stat(INSTRUCTIONS_FILE).st_mtime
    except OSError:
        updated = None
    return jsonify(text=read_instructions(), updated=updated, path=INSTRUCTIONS_FILE, max=INSTR_MAX,
                   iceberg=ICEBERG.enabled())


@app.put("/api/admin/instructions")
def put_instructions():
    admin = _require_admin()
    body = request.get_json(silent=True) or {}
    text = (body.get("text") or "").replace("\r\n", "\n").strip()
    if len(text) > INSTR_MAX:
        return jsonify(error=f"지시문이 너무 깁니다 ({len(text):,}자). 최대 {INSTR_MAX:,}자입니다."), 400
    try:
        write_instructions(text)
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"저장 실패: {e}"), 500
    _audit(admin, f"instructions updated ({len(text)} chars)")
    log_instructions("global", text, admin, action=body.get("action") or "save")
    return jsonify(ok=True, updated=time.time(), chars=len(text))


@app.get("/api/admin/instructions/history")
def instructions_history():
    """Iceberg에 쌓인 지시문 버전 목록 (scope=global 또는 project)."""
    _require_admin()
    if not ICEBERG.enabled():
        return jsonify(error="Iceberg 이력 저장이 꺼져 있습니다. 설정에서 켜 주세요."), 409
    c = ICEBERG.cfg()
    t = ICEBERG.names(c)["instructions"]
    vid = (request.args.get("version") or "").strip()
    try:
        if vid:
            if not _VALID_ID.match(vid):
                abort(404)
            r = ICEBERG.query(f"SELECT version_id, event_time, `scope`, project_name, `owner`, updated_by, `action`, content "
                              f"FROM {t} WHERE version_id = '{vid}' LIMIT 1")
        else:
            r = ICEBERG.query(f"SELECT version_id, event_time, `scope`, project_name, `owner`, updated_by, `action`, `chars`, "
                              f"substr(content, 1, 120) AS preview FROM {t} ORDER BY event_time DESC LIMIT 100")
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"Iceberg 조회 실패: {scrub(str(e))[:500]}"), 502
    return jsonify(r)


# ---------------------------------------------------------------------------
# 채팅 삭제 / 질문 / 진행 상황 / 중지
# ---------------------------------------------------------------------------

@app.post("/api/conversations/delete")
def delete_conversations():
    user = current_user()
    ids = (request.get_json(silent=True) or {}).get("ids") or []
    if not isinstance(ids, list) or not ids:
        return jsonify(error="지울 채팅을 고르세요."), 400
    with _LOCK:
        convs = _load(user)
        deleted = [convs.pop(i) for i in ids if isinstance(i, str) and _VALID_ID.match(i) and i in convs]
        _save(user)
    for c in deleted:
        log_conv(user, c, "delete")
    return jsonify(ok=True, deleted=len(deleted))


@app.delete("/api/conversations/<conv_id>")
def delete_conversation(conv_id):
    user = current_user()
    conv = _conv(user, conv_id)
    with _LOCK:
        _load(user).pop(conv_id, None)
        _save(user)
    log_conv(user, conv, "delete")
    return jsonify(ok=True)


@app.post("/api/conversations/<conv_id>/ontology/reset")
def ontology_reset(conv_id):
    """저장해 둔 온톨로지를 지워 다음 질문에서 Atlas를 다시 읽게 합니다 (사용자 단위 + 이 대화)."""
    user = current_user()
    conv = _conv(user, conv_id)
    with _LOCK:
        conv.pop("atlas_ctx", None)
        _doc(user).pop("atlas_ctx", None)
        _save(user)
    return jsonify(ok=True)


@app.post("/api/admin/ontology/preview")
def ontology_preview():
    """관리자: 저장된 설정과 내 인증으로 온톨로지를 읽어 LLM에 들어갈 내용을 미리 봅니다."""
    user = _require_admin()
    cred = cred_active(user)
    c = _expand(get_settings()["atlas_ctx"])

    async def _go():
        async with AsyncExitStack() as stack:
            steps = []
            _tools, route = await mcp_connect_all(stack, get_settings()["mcp_servers"], cred, None, steps.append)
            hit = next((v for v in route.values() if v[1] == "atlas_build_context"), None)
            err = next((s["error"] for s in steps if s.get("error")), "")
            if not hit and err:
                raise RuntimeError(err)
            if not hit:
                raise RuntimeError("MCP 서버에 atlas_build_context 도구가 없습니다 (Atlas 주소 설정을 확인하세요).")
            args = {k: c[k] for k in ("entity_types", "classification", "max_tables", "detail_tables", "include_glossary", "max_terms") if k in c}
            r = await hit[0].call_tool("atlas_build_context", args)
            return json.loads("\n".join(getattr(x, "text", "") for x in r.content))
    t0 = time.time()
    try:
        data = asyncio.run(_go())
    except BaseException as e:  # noqa: BLE001
        msg = "; ".join(str(x) for x in getattr(e, "exceptions", [])) or str(e)
        return jsonify(error=scrub(msg)[:600]), 502
    if data.get("error"):
        return jsonify(error=data["error"]), 502
    text, stats = format_atlas_ctx(data, c)
    stats["sec"] = round(time.time() - t0, 1)
    return jsonify(stats=stats, text=text)


@app.post("/api/conversations/<conv_id>/ask")
def ask(conv_id):
    user = current_user()
    conv = _conv(user, conv_id)
    body = request.get_json(silent=True) or {}
    question = (body.get("question") or "").strip()
    if not question:
        return jsonify(error="질문을 입력하세요."), 400
    if any(t.get("status") == "running" for t in conv["turns"]):
        return jsonify(error="이전 질문이 아직 실행 중입니다."), 409
    turn = {"id": uuid.uuid4().hex[:12], "question": question, "status": "running", "started_at": time.time(),
            "lang": "en" if body.get("lang") == "en" else "ko"}
    with _LOCK:
        first = not conv["turns"]
        try:
            start_run(user, conv, turn, question)
        except Exception as e:  # noqa: BLE001
            return jsonify(error=f"실행 시작 실패: {scrub(str(e))}"), 502
        conv["turns"].append(turn)
        if conv["title"] == "새 대화":
            conv["title"] = question[:40]
        conv["updated"] = time.time()
        _save(user)
    if first:
        log_conv(user, conv, "create", (_projects(user).get(conv.get("project_id") or "") or {}).get("name"))
    return jsonify(turn=turn, title=conv["title"])


def _owned_trace(user, trace_id):
    with _LOCK:
        tr = _TRACES.get(trace_id)
    if not tr or tr["user"] != user:
        abort(404)
    return tr


@app.get("/api/traces/<trace_id>")
def trace_status(trace_id):
    user = current_user()
    _owned_trace(user, trace_id)
    since = max(0, request.args.get("since", 0, type=int))
    with _LOCK:
        tr = _TRACES[trace_id]
        if not tr["done"] and time.time() - tr["started"] > RUN_TIMEOUT_SEC:
            _timeout(trace_id)
        return jsonify(steps=tr["steps"][since:], total=len(tr["steps"]), done=tr["done"], warning=tr.get("warning"))


@app.post("/api/traces/<trace_id>/stop")
def stop(trace_id):
    user = current_user()
    _owned_trace(user, trace_id)
    with _LOCK:
        tr = _TRACES[trace_id]
        tr["cancel"] = True
        if not tr["done"]:
            _finish(trace_id, None, stopped=True)
    return jsonify(ok=True)


# ---------------------------------------------------------------------------
# 내 인증: Knox 토큰 / Kerberos 티켓 (사용자별)
# ---------------------------------------------------------------------------

@app.get("/api/knox")
def knox_list():
    return jsonify(auth_public(current_user()))


@app.post("/api/auth/mode")
def auth_mode_set():
    """조회에 쓸 인증 방식을 고릅니다 (knox | kerberos). 관리자가 켜 둔 MCP 서버가 쓰는 방식만 고를 수 있습니다."""
    user = current_user()
    mode = (request.get_json(silent=True) or {}).get("mode")
    if mode not in auth_modes():
        return jsonify(error="이 방식을 쓰는 MCP 서버가 없습니다. 관리자 설정 → MCP 서버에서 먼저 추가하세요."), 400
    with _LOCK:
        _knox(user)["mode"] = mode
        _knox_save(user)
    _audit(user, f"auth mode {mode}")
    return jsonify(auth_public(user))


@app.post("/api/kerberos/login")
def kerberos_login():
    """로그인 사용자 본인의 Kerberos 티켓을 받습니다 (비밀번호는 저장하지 않음)."""
    user = current_user()
    try:
        t = krb_login(user, (request.get_json(silent=True) or {}).get("password") or "")
    except ValueError as e:
        return jsonify(error=str(e)), 400
    _audit(user, f"kerberos ticket issued principal={t.get('principal')}")
    return jsonify(auth_public(user))


@app.delete("/api/kerberos")
def kerberos_delete():
    user = current_user()
    krb_logout(user)
    return jsonify(auth_public(user))


@app.post("/api/knox")
def knox_create():
    user = current_user()
    body = request.get_json(silent=True) or {}
    try:
        item = knox_add(user, body.get("label") or "", body.get("token") or "")
    except ValueError as e:
        return jsonify(error=str(e)), 400
    _audit(user, f"knox token added sub={item.get('sub')}")
    return jsonify(auth_public(user))


@app.post("/api/knox/<item_id>/activate")
def knox_activate(item_id):
    user = current_user()
    with _LOCK:
        d = _knox(user)
        if item_id not in d["items"]:
            abort(404)
        d["active"] = item_id
        _knox_save(user)
    return jsonify(auth_public(user))


@app.delete("/api/knox/<item_id>")
def knox_delete(item_id):
    user = current_user()
    with _LOCK:
        d = _knox(user)
        d["items"].pop(item_id, None)
        if d["active"] == item_id:
            d["active"] = next(iter(d["items"]), None)
        _knox_save(user)
    return jsonify(auth_public(user))


@app.post("/api/test-user/start")
def test_user_start():
    """관리자 전용: 이 브라우저를 일반 사용자 테스트 계정으로 바꾸고, 내 Knox 토큰을 그 계정에 복사합니다."""
    real = real_user()
    if not is_admin(real):
        abort(403)
    name = (request.get_json(silent=True) or {}).get("name") or (TEST_USERS[0] if TEST_USERS else "")
    if name not in TEST_USERS:
        return jsonify(error="허용되지 않은 테스트 계정입니다."), 400
    copied = None
    d = _knox(real)
    it = d["items"].get(d["active"] or "")
    if it and not (it.get("exp") and it["exp"] < time.time()):
        copied = knox_add(name, f"{real}의 토큰 (테스트용 복사)", it["token"], source="copied").get("sub")
    _audit(real, f"test user start as {name} (knox copied sub={copied})")
    resp = jsonify(ok=True, name=name, knox_copied=copied)
    resp.set_cookie("view_as", name, httponly=True, secure=request.is_secure, samesite="Lax", max_age=8 * 3600)
    return resp


@app.post("/api/test-user/stop")
def test_user_stop():
    real = real_user()
    _audit(real, "test user stop")
    resp = jsonify(ok=True)
    resp.delete_cookie("view_as")
    return resp


@app.get("/api/admin/whoami")
def admin_whoami():
    """관리자 판정 근거 (프로젝트 owner/admin 조회 결과)."""
    real = real_user()
    admins = project_admins()
    return jsonify(real=real, current=current_user(), is_admin=is_admin(real),
                   admins=sorted(admins) if is_admin(real) else None, source=_PROJ_ADMINS["source"],
                   error=_PROJ_ADMINS["error"] if is_admin(real) else None)


@app.post("/api/knox/auto")
def knox_auto_route():
    """화면을 열 때: 유효한 토큰이 없으면 로그인 계정으로 자동 발급을 시도합니다."""
    user = current_user()
    tok, _sub, _w = knox_active(user)
    force = (request.get_json(silent=True) or {}).get("force")
    ice = get_settings()["iceberg"]
    for_ice = ice.get("enabled") and ice.get("auth") == "knox_user" and ice.get("knox_user") == user  # 이력 저장용 토큰은 계속 갱신
    if auth_mode(user) != "knox" and not force and not for_ice:  # Kerberos를 쓰는 사용자에게는 Knox 토큰을 받지 않습니다
        return jsonify(dict(auth_public(user), ok=True, method="existing", gateway=bool(_knox_cfg().get("gateway_url"))))
    cur_it = _knox(user)["items"].get(_knox(user)["active"] or "") or {}
    cookie = request.cookies.get(_knox_cfg().get("cookie_name") or "hadoop-jwt", "")
    if tok and cookie and not cur_it.get("passcode") and str(cur_it.get("source", "")).startswith("auto"):
        force = True  # passcode가 없는 예전 자동 토큰 → 새로 받아 passcode까지 저장
    if tok and cur_it.get("exp") and cur_it["exp"] - time.time() < 86400 and \
            str(cur_it.get("source", "")).startswith("auto") and (cookie or _knox_cfg().get("service_user")):
        force = True  # 만료 24시간 전: SSO 쿠키나 서비스 계정으로 미리 새로 받기
    res = {"ok": True, "method": "existing"} if tok and not force else \
        knox_auto(user, request.cookies.get(_knox_cfg().get("cookie_name") or "hadoop-jwt", ""))
    if res.get("ok") and res.get("method") != "existing":
        _audit(user, f"knox token auto-issued via {res['method']}")
    return jsonify(dict(res, **auth_public(user), gateway=bool(_knox_cfg().get("gateway_url"))))


@app.post("/api/knox/issue")
def knox_issue_route():
    """로그인 사용자 본인의 LDAP 비밀번호로 Knox 토큰을 발급합니다 (비밀번호는 저장하지 않음)."""
    user = current_user()
    password = (request.get_json(silent=True) or {}).get("password") or ""
    if not password:
        return jsonify(error="비밀번호를 입력하세요."), 400
    try:
        item = knox_issue_with_password(user, password)
    except ValueError as e:
        return jsonify(error=str(e)), 400
    except requests.RequestException as e:
        return jsonify(error=f"Knox 연결 실패: {scrub(str(e))[:300]}"), 502
    _audit(user, f"knox token issued with login sub={item.get('sub')}")
    return jsonify(auth_public(user))


@app.post("/api/admin/test/endpoints")
def test_endpoints():
    """앱 컨테이너에서 Knox·서비스 주소로 TLS/네트워크가 되는지 인증 없이 확인합니다 (401이면 정상 도달)."""
    _require_admin()
    c = _knox_cfg()
    sv = _expand(get_settings()["services"])
    targets = {"Knox Gateway": c.get("gateway_url") and c["gateway_url"] + "/homepage/home/",
               "Atlas": sv.get("atlas_url") and sv["atlas_url"].rstrip("/") + "/admin/version",
               "Ranger": sv.get("ranger_url"), "OpenSearch": sv.get("opensearch_url"),
               "Impala": sv.get("impala_host") and
               f"https://{sv['impala_host']}:{sv.get('impala_port') or 443}/{(sv.get('impala_http_path') or '').lstrip('/')}"}
    out = []
    for name, url in targets.items():
        if not url:
            out.append({"name": name, "url": "", "result": "설정 안 됨"})
            continue
        try:
            r = requests.get(url, verify=ca_verify(bool(sv.get("verify_ssl", True)), sv.get("ca_bundle") or ""),
                             timeout=10, allow_redirects=False)
            out.append({"name": name, "url": url, "result": f"HTTP {r.status_code}",
                        "ok": r.status_code in (200, 302, 401, 403)})
        except requests.exceptions.SSLError as e:
            out.append({"name": name, "url": url, "result": f"인증서 오류: {str(e)[-240:]}", "ok": False})
        except Exception as e:  # noqa: BLE001
            out.append({"name": name, "url": url, "result": f"연결 실패: {str(e)[-240:]}", "ok": False})
    return jsonify(out)


@app.post("/api/knox/test")
def knox_test():
    """내 인증(Knox 토큰 또는 Kerberos 티켓)으로 MCP 서버의 whoami 도구를 불러 실제 인증 사용자를 확인합니다."""
    user = current_user()
    cred = cred_active(user)
    if not cred.ok:
        return jsonify(error=cred.warn), 400

    async def _go():
        out = []
        async with AsyncExitStack() as stack:
            for srv in get_settings()["mcp_servers"]:
                if not srv.get("enabled", True) or (srv_auth(srv) in ("knox", "kerberos") and srv_auth(srv) != cred.mode):
                    continue
                try:
                    s = await mcp_open(stack, srv, cred)
                    names = [t.name for t in (await s.list_tools()).tools]
                    who = None
                    if "whoami" in names:
                        r = await s.call_tool("whoami", {})
                        who = json.loads(r.content[0].text) if r.content else None
                    out.append({"server": srv.get("name"), "ok": True, "tools": len(names), "whoami": who})
                except BaseException as e:  # noqa: BLE001
                    out.append({"server": srv.get("name"), "ok": False, "error": scrub(str(e))[:300]})
        return out
    return jsonify(sub=cred.user, mode=cred.mode, servers=asyncio.run(_go()))


# ---------------------------------------------------------------------------
# 관리자 설정: LLM / MCP 서버 / Iceberg
# ---------------------------------------------------------------------------

@app.get("/api/admin/settings")
def settings_get():
    _require_admin()
    s = public_settings()
    s["iceberg_status"] = ICEBERG.status
    s["defaults"] = {"system_prompt": DEFAULT_SYSTEM_PROMPT}
    s["mcp_text"], s["mcp_templates"] = mcp_script(s["mcp_servers"]), mcp_templates()
    for x in s["mcp_servers"]:
        x["auth"] = srv_auth(x)
    return jsonify(s)


@app.put("/api/admin/settings/<section>")
def settings_put(section):
    admin = _require_admin()
    if section not in ("llm", "mcp_servers", "iceberg", "knox", "services", "atlas_ctx"):
        abort(404)
    value = request.get_json(silent=True)
    if section == "mcp_servers":
        try:  # {"text": "붙여 넣은 스크립트"} 또는 예전처럼 서버 목록
            value = mcp_parse(value["text"] if isinstance(value, dict) and isinstance(value.get("text"), str) else value)
        except ValueError as e:
            return jsonify(error=str(e)), 400
    elif not isinstance(value, dict):
        return jsonify(error="설정 형식이 올바르지 않습니다."), 400
    if section == "iceberg":
        try:
            ICEBERG.names(dict(ICEBERG.cfg(), **value))
        except ValueError as e:
            return jsonify(error=str(e)), 400
        ICEBERG.ready_key = None
    save_settings(section, value)
    _audit(admin, f"settings {section} updated")
    if section == "mcp_servers":
        return jsonify(ok=True, servers=value, text=mcp_script(value))
    return jsonify(ok=True)


@app.post("/api/admin/llm/models")
def llm_models():
    """엔드포인트의 /v1/models 로 Model ID 목록을 가져옵니다 (화면의 입력값이 있으면 그것으로)."""
    _require_admin()
    body = request.get_json(silent=True) or {}
    cfg = _expand(get_settings()["llm"])
    for k in ("base_url", "api_key", "auth_mode"):
        if body.get(k) and body[k] != MASK:
            cfg[k] = body[k]
    if not cfg.get("base_url"):
        return jsonify(error="엔드포인트 주소를 입력하세요."), 400
    try:
        r = requests.get(cfg["base_url"].rstrip("/") + "/models", timeout=30, verify=ca_verify(cfg.get("verify_ssl", True)),
                         headers={"Authorization": f"Bearer {llm_key(cfg)}"})
    except requests.exceptions.SSLError as e:
        return jsonify(error=f"인증서 오류: {str(e)[-240:]}"), 502
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"연결 실패: {str(e)[-240:]}"), 502
    if r.status_code >= 400:
        hint = {401: " (토큰이 없거나 만료)", 403: " (이 사용자에게 엔드포인트 접근 권한이 없음)",
                404: " (주소의 서비스 도메인이나 엔드포인트 이름 확인, 이름은 소문자)"}.get(r.status_code, "")
        tok = llm_key(cfg)
        cl = jwt_claims(tok)
        who = ("CDP Access Key 자동 토큰" if llm_auth_mode(cfg) == "cdp_access_key" else
               "JWT 토큰" if cfg.get("api_key") else "CAI 앱 CDP 토큰(/tmp/jwt)") + (
            f", 사용자 {cl.get('sub') or cl.get('username') or cl.get('email') or '?'}, 만료 {time.strftime('%m-%d %H:%M', time.localtime(cl['exp']))}"
            if cl.get("exp") else (" (JWT 아님)" if tok else " 없음"))
        return jsonify(error=f"HTTP {r.status_code}{hint}: {scrub(r.text)[:300]} · 사용한 인증: {who}"), 502
    try:
        data = r.json() if r.content else {}
    except ValueError:
        data = {}
    lst = data if isinstance(data, list) else (data.get("data") or data.get("models") or []) if isinstance(data, dict) else []
    ids = [m if isinstance(m, str) else (m.get("id") or m.get("name") or m.get("model")) for m in lst]
    ids = [i for i in ids if i]
    return jsonify(models=ids, raw=None if ids else scrub(r.text)[:800], status=r.status_code,
                   content_type=r.headers.get("Content-Type"), token="CDP Access Key 자동 토큰" if llm_auth_mode(cfg) == "cdp_access_key" else "JWT 토큰" if cfg.get("api_key") else ("CAI 앱 CDP 토큰(/tmp/jwt)" if cdp_jwt() else "없음"))


@app.post("/api/admin/llm/probe")
def llm_probe():
    """저장된 엔드포인트에서 OpenAI 호환 경로 후보와 openapi.json(제공 경로 목록)을 확인합니다."""
    _require_admin()
    cfg = _expand(get_settings()["llm"])
    base = (cfg.get("base_url") or "").rstrip("/")
    if not base:
        return jsonify(error="엔드포인트 주소가 없습니다."), 400
    root = re.sub(r"/v1$", "", base)
    h = {"Authorization": f"Bearer {llm_key(cfg)}", "Content-Type": "application/json"}
    v = ca_verify(cfg.get("verify_ssl", True))
    msg = {"model": cfg.get("model") or "x", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 5}
    out, paths = [], None
    for method, url, body in [("GET", root + "/openapi.json", None), ("GET", base + "/models", None),
                              ("POST", base + "/chat/completions", msg), ("POST", root + "/openai/v1/chat/completions", msg),
                              ("POST", base + "/completions", {"model": msg["model"], "prompt": "hi", "max_tokens": 5}),
                              ("POST", root + "/v1/responses", {"model": msg["model"], "input": "hi"})]:
        try:
            r = requests.request(method, url, headers=h, json=body, timeout=60, verify=v)
            if url.endswith("openapi.json") and r.ok:
                try:
                    paths = sorted(r.json().get("paths", {}))[:80]
                except ValueError:
                    pass
            out.append({"method": method, "path": url[len(root):] or "/", "status": r.status_code,
                        "body": scrub(r.text)[:200]})
        except Exception as e:  # noqa: BLE001
            out.append({"method": method, "path": url[len(root):], "status": None, "body": str(e)[-200:]})
    return jsonify(root=root, results=out, openapi_paths=paths)


@app.post("/api/admin/llm/cdp-token")
def llm_cdp_token_test():
    """CDP Access Key로 토큰 발급을 시험합니다 (토큰 값은 돌려주지 않음)."""
    _require_admin()
    try:
        tok = cdp_workload_token(_expand(get_settings()["llm"]), force=True)
    except Exception as e:  # noqa: BLE001
        return jsonify(error=scrub(str(e))[:600]), 502
    c = jwt_claims(tok)
    return jsonify(ok=True, sub=c.get("sub") or c.get("username"),
                   expires=time.strftime("%Y-%m-%d %H:%M", time.localtime(c["exp"])) if c.get("exp") else None)


@app.post("/api/admin/test/tool")
def test_tool():
    """내 인증으로 MCP 도구 하나를 실제로 실행해 봅니다 (예: impala_list_databases)."""
    user = _require_admin()
    body = request.get_json(silent=True) or {}
    srv = next((s for s in get_settings()["mcp_servers"] if s.get("name") == body.get("server")), None)
    if not srv:
        abort(404)
    cred = cred_for(user, "kerberos" if srv_auth(srv) == "kerberos" else "knox")
    if srv_auth(srv) in ("knox", "kerberos") and not cred.ok:
        return jsonify(error=cred.warn), 400

    async def _go():
        async with AsyncExitStack() as stack:
            s = await mcp_open(stack, srv, cred)
            r = await s.call_tool(body.get("tool") or "whoami", body.get("args") or {})
            return "\n".join(getattr(c, "text", "") for c in r.content), bool(getattr(r, "isError", False))
    try:
        text, is_err = asyncio.run(_go())
    except BaseException as e:  # noqa: BLE001
        msg = "; ".join(str(x) for x in getattr(e, "exceptions", [])) or str(e)
        return jsonify(error=f"실행 실패: {scrub(msg)[:800]}"), 502
    return jsonify(ok=not is_err, result=_parse_tool_output(text), raw=scrub(text)[:4000])


@app.post("/api/admin/test/llm")
def test_llm():
    _require_admin()
    try:
        r = llm_chat(_expand(get_settings()["llm"]), [{"role": "user", "content": "한 문장으로 자기소개 해 주세요."}])
        return jsonify(ok=True, model=r.get("model"), answer=_split_thoughts(r["choices"][0]["message"].get("content") or "")[1][:500],
                       usage=r.get("usage"))
    except Exception as e:  # noqa: BLE001
        return jsonify(error=scrub(str(e))[:800]), 502


@app.post("/api/admin/test/mcp")
def test_mcp():
    user = _require_admin()
    name = (request.get_json(silent=True) or {}).get("name")
    srv = next((s for s in get_settings()["mcp_servers"] if s.get("name") == name), None)
    if not srv:
        abort(404)
    cred = cred_for(user, "kerberos" if srv_auth(srv) == "kerberos" else "knox")
    try:
        return jsonify(ok=True, tools=asyncio.run(mcp_list_tools(srv, cred)), warn=cred.warn if srv_auth(srv) in ("knox", "kerberos") else None)
    except BaseException as e:  # noqa: BLE001
        msg = "; ".join(str(x) for x in getattr(e, "exceptions", [])) or str(e)
        return jsonify(error=f"연결 실패: {scrub(msg)[:800]}"), 502


@app.post("/api/admin/iceberg/setup")
def iceberg_setup():
    """연결을 확인하고 이력 테이블(Iceberg)을 만듭니다."""
    admin = _require_admin()
    c = ICEBERG.cfg()
    if not c.get("host"):
        return jsonify(error="Impala 호스트를 먼저 저장하세요."), 400
    try:
        conn = ICEBERG.connect(c)
        try:
            tables = ICEBERG.ensure(conn.cursor(), c)
        finally:
            conn.close()
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"Iceberg 테이블 준비 실패: {scrub(str(e))[:800]}"), 502
    _audit(admin, f"iceberg tables ready {tables}")
    if read_instructions() and c.get("enabled"):
        log_instructions("global", read_instructions(), admin, action="baseline")
    return jsonify(ok=True, tables=tables)


@app.post("/api/admin/iceberg/flush")
def iceberg_flush():
    _require_admin()
    try:
        n = ICEBERG.flush()
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"저장 실패: {scrub(str(e))[:800]}", status=ICEBERG.status), 502
    return jsonify(ok=True, written=n, status=ICEBERG.status)


@app.get("/api/admin/iceberg/recent")
def iceberg_recent():
    _require_admin()
    if not ICEBERG.enabled():
        return jsonify(error="Iceberg 이력 저장이 꺼져 있습니다."), 409
    t = ICEBERG.names(ICEBERG.cfg())["turns"]
    try:
        return jsonify(ICEBERG.query(
            f"SELECT event_time, app_user, knox_user, conv_title, substr(question, 1, 80) AS question, `status`, "
            f"tools_used, total_tokens, duration_sec FROM {t} ORDER BY event_time DESC LIMIT 30"))
    except Exception as e:  # noqa: BLE001
        return jsonify(error=f"Iceberg 조회 실패: {scrub(str(e))[:500]}"), 502


# ---------------------------------------------------------------------------
# 내려받기: 엑셀 / 워드 / 파워포인트 (결과 표 + 차트 + 질문·답변·SQL)
# ---------------------------------------------------------------------------

CHART_COLORS = ["5455F0", "EC622E", "00A37A"]  # 검증한 범주 팔레트 (라이트), 시리즈 최대 3개
_NUMISH = re.compile(r"^\s*(-?[\d,]*\.?\d+)\s*([^\d\s]{0,3})\s*$")


def _num_or_none(v):
    m = _NUMISH.match(str(v)) if v is not None else None
    if not m or not re.search(r"\d", m.group(1)):
        return None
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return None


def chart_spec(cols, rows):
    """그릴 수 있는 표인지 판단: 숫자 열(최대 3개)과 이름표 열(값이 가장 다양한 비숫자 열)."""
    if not cols or not rows or len(rows) < 2:
        return None
    get = (lambda r, i, c: r[i] if isinstance(r, list) else r.get(c))
    num, lab = [], []
    for i, c in enumerate(cols):
        vals = [get(r, i, c) for r in rows]
        ok = sum(_num_or_none(v) is not None for v in vals)
        (num if ok >= 0.8 * len(vals) else lab).append((i, c, len(set(map(str, vals)))))
    if not num:
        return None
    if not lab:  # 모두 숫자면 첫 열을 이름표로
        lab, num = [num[0]], num[1:]
        if not num:
            return None
    li, lc, _ = max(lab, key=lambda x: x[2])
    series = [{"name": c, "values": [_num_or_none(get(r, i, c)) or 0 for r in rows]} for i, c, _ in num]
    series = [s for s in series if len(set(s["values"])) > 1][:3]  # 값이 모두 같은 열(예: 전부 0명)은 그리지 않음
    if not series:
        return None
    return {"label": lc, "labels": [str(get(r, li, lc)) for r in rows], "series": series}


X_EN = {"결과": "Result", "질문·답변": "Q&A", "질문": "Question", "답변": "Answer", "사용자": "User", "내려받은 시각": "Downloaded at",
        "자연어 분석 결과": "Analysis result", "요약": "Summary", "차트": "Chart"}


def _xt(d, k):
    return X_EN.get(k, k) if d.get("lang") == "en" else k


def _md_lines(md_text):
    """마크다운 답변을 문단/글머리 목록으로 (표와 코드 블록은 제외)."""
    out, in_code = [], False
    for line in (md_text or "").splitlines():
        if line.strip().startswith("```"):
            in_code = not in_code
            continue
        if in_code or re.match(r"^\s*\|", line) or not line.strip():
            continue
        kind = "h" if re.match(r"^#{1,4}\s", line) else "li" if re.match(r"^\s*([-*+]|\d+\.)\s", line) else "p"
        text = re.sub(r"^#{1,4}\s+|^\s*([-*+]|\d+\.)\s+", "", line)
        text = re.sub(r"\*\*([^*]+)\*\*|`([^`]+)`", lambda m: m.group(1) or m.group(2), text)
        out.append((kind, text.strip()))
    return out


def _xcell(r, i, c):
    v = r[i] if isinstance(r, list) else r.get(c)
    return "" if v is None else str(v)


def export_xlsx(d) -> bytes:
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.chart import BarChart, LineChart, Reference
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter
    wb = Workbook()
    ws = wb.active
    ws.title = _xt(d, "결과")
    cols, rows = d.get("columns") or [], d.get("rows") or []
    spec = chart_spec(cols, rows)
    numeric = {s["name"] for s in (spec or {}).get("series", [])}
    ws.append([str(c) for c in cols])
    for c in ws[1]:
        c.font, c.fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="0D0142")
    for r in rows:
        ws.append([(_num_or_none(_xcell(r, i, c)) if c in numeric else _xcell(r, i, c)) for i, c in enumerate(cols)])
    for i, c in enumerate(cols, 1):
        width = max([len(str(c))] + [len(_xcell(r, i - 1, c)) for r in rows[:300]]) + 2
        ws.column_dimensions[get_column_letter(i)].width = min(max(width * 1.2, 8), 60)
    ws.freeze_panes = "A2"
    if spec and rows:
        ch = LineChart() if d.get("chart_type") == "line" else BarChart()
        ch.title, ch.height, ch.width = d.get("title") or _xt(d, "결과"), 9, 22
        li = cols.index(spec["label"]) + 1
        for k, s in enumerate(spec["series"]):
            ci = cols.index(s["name"]) + 1
            ch.add_data(Reference(ws, min_col=ci, min_row=1, max_row=len(rows) + 1), titles_from_data=True)
            ser = ch.series[-1]
            if isinstance(ch, BarChart):
                ser.graphicalProperties.solidFill = CHART_COLORS[k]
            else:
                ser.graphicalProperties.line.solidFill = CHART_COLORS[k]
                ser.graphicalProperties.line.width = 22000
        ch.set_categories(Reference(ws, min_col=li, min_row=2, max_row=len(rows) + 1))
        if len(spec["series"]) > 1:
            ch.legend.position = "b"
        else:
            ch.legend = None  # 시리즈가 하나면 범례 없음 (차트 제목·축으로 충분)
        ws.add_chart(ch, f"{get_column_letter(len(cols) + 2)}2")
    info = wb.create_sheet(_xt(d, "질문·답변"))
    for k, v in [(_xt(d, "질문"), d.get("question")), (_xt(d, "답변"), d.get("answer")), ("SQL", "\n\n".join(d.get("sql") or [])),
                 (_xt(d, "사용자"), d.get("user")), (_xt(d, "내려받은 시각"), _ts())]:
        info.append([k, v or ""])
    info.column_dimensions["A"].width, info.column_dimensions["B"].width = 14, 110
    for row in info.iter_rows():
        row[0].font = Font(bold=True)
        row[1].alignment = Alignment(wrap_text=True, vertical="top")
    bio = BytesIO()
    wb.save(bio)
    return bio.getvalue()


def export_docx(d) -> bytes:
    from io import BytesIO
    from docx import Document
    from docx.shared import Pt, RGBColor
    doc = Document()
    doc.styles["Normal"].font.size = Pt(10.5)
    doc.add_heading(d.get("title") or _xt(d, "자연어 분석 결과"), level=1)
    meta = doc.add_paragraph()
    meta.add_run(f"{_ts()} · {d.get('user') or ''}").font.color.rgb = RGBColor(0x6B, 0x68, 0x80)
    doc.add_heading(_xt(d, "질문"), level=2)
    doc.add_paragraph(d.get("question") or "")
    doc.add_heading(_xt(d, "답변"), level=2)
    for kind, text in _md_lines(d.get("answer")):
        if kind == "h":
            doc.add_heading(text, level=3)
        else:
            doc.add_paragraph(text, style="List Bullet" if kind == "li" else None)
    cols, rows = d.get("columns") or [], d.get("rows") or []
    if cols and rows:
        doc.add_heading(_xt(d, "결과"), level=2)
        t = doc.add_table(rows=1, cols=len(cols))
        t.style = "Light Grid Accent 1"
        for i, c in enumerate(cols):
            t.rows[0].cells[i].text = str(c)
        for r in rows[:500]:
            cells = t.add_row().cells
            for i, c in enumerate(cols):
                cells[i].text = _xcell(r, i, c)
        if len(rows) > 500:
            doc.add_paragraph(f"(First 500 of {len(rows):,} rows. Download Excel for all rows.)" if d.get("lang") == "en" else f"(전체 {len(rows):,}행 중 500행만 넣었습니다. 전체는 엑셀로 받으세요.)")
    for q in d.get("sql") or []:
        doc.add_heading("SQL", level=2)
        p = doc.add_paragraph()
        run = p.add_run(q)
        run.font.name, run.font.size = "Consolas", Pt(9)
    bio = BytesIO()
    doc.save(bio)
    return bio.getvalue()


def export_pptx(d) -> bytes:
    from io import BytesIO
    from pptx import Presentation
    from pptx.chart.data import CategoryChartData
    from pptx.dml.color import RGBColor
    from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION
    from pptx.util import Inches, Pt
    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    navy, muted = RGBColor(0x0D, 0x01, 0x42), RGBColor(0x6B, 0x68, 0x80)

    def title_box(slide, text, size=28):
        tb = slide.shapes.add_textbox(Inches(0.6), Inches(0.4), Inches(12), Inches(0.9)).text_frame
        tb.text = text
        tb.paragraphs[0].runs[0].font.size, tb.paragraphs[0].runs[0].font.bold = Pt(size), True
        tb.paragraphs[0].runs[0].font.color.rgb = navy

    blank = prs.slide_layouts[6]
    s = prs.slides.add_slide(blank)  # 표지
    title_box(s, d.get("title") or _xt(d, "자연어 분석 결과"), 34)
    tf = s.shapes.add_textbox(Inches(0.6), Inches(1.6), Inches(12), Inches(3)).text_frame
    tf.word_wrap = True
    tf.text = d.get("question") or ""
    tf.paragraphs[0].runs[0].font.size = Pt(20)
    p = tf.add_paragraph()
    p.text = f"{_ts()} · {d.get('user') or ''}"
    p.runs[0].font.size, p.runs[0].font.color.rgb = Pt(12), muted
    lines = [t for k, t in _md_lines(d.get("answer")) if k != "h"][:10]
    if lines:  # 요약
        s = prs.slides.add_slide(blank)
        title_box(s, _xt(d, "요약"))
        tf = s.shapes.add_textbox(Inches(0.6), Inches(1.4), Inches(12), Inches(5.6)).text_frame
        tf.word_wrap = True
        for i, t in enumerate(lines):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.text = "• " + t
            p.runs[0].font.size = Pt(16)
    cols, rows = d.get("columns") or [], d.get("rows") or []
    if cols and rows:  # 결과 표 (슬라이드에 들어가는 만큼)
        s = prs.slides.add_slide(blank)
        title_box(s, _xt(d, "결과") + ((f" (first 15 of {len(rows):,} rows)" if d.get("lang") == "en" else f" (상위 15행 / 전체 {len(rows):,}행)") if len(rows) > 15 else ""))
        shown, cc = rows[:15], cols[:8]
        tbl = s.shapes.add_table(len(shown) + 1, len(cc), Inches(0.6), Inches(1.4), Inches(12.1), Inches(0.4) * (len(shown) + 1)).table
        for i, c in enumerate(cc):
            tbl.cell(0, i).text = str(c)
        for r_i, r in enumerate(shown, 1):
            for i, c in enumerate(cc):
                tbl.cell(r_i, i).text = _xcell(r, cols.index(c), c)
        for row in tbl.rows:
            for cell in row.cells:
                for para in cell.text_frame.paragraphs:
                    for run in para.runs:
                        run.font.size = Pt(11)
    spec = chart_spec(cols, rows)
    if spec:  # 편집 가능한 차트
        s = prs.slides.add_slide(blank)
        title_box(s, d.get("title") or _xt(d, "차트"))
        cd = CategoryChartData()
        cd.categories = spec["labels"][:60]
        for ser in spec["series"]:
            cd.add_series(ser["name"], ser["values"][:60])
        kind = XL_CHART_TYPE.LINE_MARKERS if d.get("chart_type") == "line" else XL_CHART_TYPE.COLUMN_CLUSTERED
        ch = s.shapes.add_chart(kind, Inches(0.6), Inches(1.4), Inches(12.1), Inches(5.7), cd).chart
        ch.has_legend = len(spec["series"]) > 1
        if ch.has_legend:
            ch.legend.position, ch.legend.include_in_layout = XL_LEGEND_POSITION.BOTTOM, False
        for k, plot_ser in enumerate(ch.plots[0].series):
            col = RGBColor.from_string(CHART_COLORS[k])
            if kind == XL_CHART_TYPE.COLUMN_CLUSTERED:
                plot_ser.format.fill.solid()
                plot_ser.format.fill.fore_color.rgb = col
            else:
                plot_ser.format.line.color.rgb = col
                plot_ser.format.line.width = Pt(2)
        ch.font.size = Pt(11)
    bio = BytesIO()
    prs.save(bio)
    return bio.getvalue()


EXPORTERS = {"xlsx": (export_xlsx, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
             "docx": (export_docx, "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
             "pptx": (export_pptx, "application/vnd.openxmlformats-officedocument.presentationml.presentation")}


@app.post("/api/export/<fmt>")
def export_file(fmt):
    user = current_user()
    if fmt not in EXPORTERS:
        abort(404)
    d = request.get_json(silent=True) or {}
    d["user"] = user
    d["rows"] = (d.get("rows") or [])[:20000]
    fn, mime = EXPORTERS[fmt]
    try:
        data = fn(d)
    except ImportError as e:
        return jsonify(error=f"내보내기 라이브러리가 없습니다 ({e.name}). requirements.txt를 설치하세요."), 500
    except Exception as e:  # noqa: BLE001
        log.exception("export failed")
        return jsonify(error=f"파일 만들기 실패: {type(e).__name__}: {str(e)[:300]}"), 500
    name = re.sub(r'[\\/:*?"<>|\s]+', "_", (d.get("title") or "결과"))[:50] or "결과"
    return Response(data, mimetype=mime, headers={
        "Content-Disposition": f"attachment; filename*=UTF-8''{requests.utils.quote(name)}.{fmt}"})


@app.errorhandler(401)
def _unauth(e):
    return jsonify(error=e.description), 401


@app.errorhandler(403)
def _forbidden(e):
    return jsonify(error="권한이 없습니다."), 403


PAGE = r"""<!doctype html>
<html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{{TITLE}}</title>
<link rel="icon" type="image/svg+xml" href="favicon.svg">
<style>
:root{--navy:#0d0142;--orange:#ec622e;--blue:#5455f0;--bluesoft:#ededfd;--link:#4446d8;
--bg:#fff;--side:#f7f7fc;--fg:#14112b;--muted:#6b6880;--line:#e8e7f1;--bubble:#ededfd;--card:#fafafd;--hover:#ececf8;--accent:#0d0142;--accentfg:#fff;--err:#b42318;--ok:#067647;--code:#f6f6f6}
.dark{--bluesoft:#26245a;--link:#9b9cff;--bg:#14122a;--side:#0d0142;--fg:#ecebf5;--muted:#a09dbb;--line:#2e2b52;--bubble:#2a2766;--card:#1b1838;--hover:#25224a;--accent:#5455f0;--accentfg:#fff;--err:#f97066;--ok:#47cd89;--code:#1a1a1a}
*{box-sizing:border-box}html,body{height:100%;margin:0}
body{font-family:Inter,-apple-system,"Apple SD Gothic Neo","Malgun Gothic","Segoe UI",sans-serif;background:var(--bg);color:var(--fg);font-size:15px;display:flex}
button{font:inherit;color:inherit;background:none;border:0;cursor:pointer}
:root{--sidew:260px;--chatw:820px}
aside{width:var(--sidew);background:var(--side);display:flex;flex-direction:column;padding:10px;gap:6px;flex-shrink:0;transition:margin .2s;position:relative}
aside.hide{margin-left:calc(-1 * var(--sidew))}
body.dragging aside{transition:none}
.grip{position:absolute;top:0;right:-4px;width:8px;height:100%;cursor:col-resize;z-index:4}
.grip:hover,.grip.on{background:linear-gradient(90deg,transparent 3px,var(--blue) 3px,var(--blue) 5px,transparent 5px)}
.cgrip{position:absolute;top:0;bottom:0;width:10px;cursor:col-resize;z-index:3}
.cgrip:hover,.cgrip.on{background:linear-gradient(90deg,transparent 4px,var(--line) 4px,var(--line) 6px,transparent 6px)}
body.dragging,body.dragging *{user-select:none!important;cursor:col-resize!important}
.menu .range{display:block;padding:8px 10px;font-size:14px}.menu .range input{width:100%;margin-top:6px}.menu .range span{color:var(--muted);font-size:12px;float:right}
.brand{display:flex;align-items:center;gap:8px;padding:8px 8px 12px;font-weight:600}
.logo{width:26px;height:26px;border-radius:50%;background:var(--navy);display:grid;place-items:center;color:var(--orange);font-size:15px;font-weight:800;font-family:Arial,"Helvetica Neue",sans-serif;flex-shrink:0;overflow:hidden;line-height:1}
.logo img{width:100%;height:100%;object-fit:contain;background:#fff}
.newbtn{display:flex;align-items:center;gap:8px;padding:9px 10px;border-radius:10px;font-weight:500}
.newbtn:hover,.conv:hover{background:var(--hover)}
.convs{flex:1;overflow:auto;margin-top:6px}
.convs h6{margin:14px 10px 6px;font-size:12px;color:var(--muted);font-weight:500}
.conv{display:flex;align-items:center;padding:8px 10px;border-radius:10px;font-size:14px;width:100%;text-align:left}
.conv span{flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.conv.active{background:var(--hover)}.conv .del{visibility:hidden;color:var(--muted);padding:0 2px}.conv:hover .del{visibility:visible}
.me{display:flex;align-items:center;gap:10px;padding:10px;border-radius:10px;font-size:14px}
.addrw{position:relative;display:block;margin-top:6px}.addrw input{margin-top:0!important;padding-right:42px!important}
.eye{position:absolute;right:6px;top:50%;transform:translateY(-50%);width:32px;height:30px;border-radius:8px;display:grid;place-items:center;color:var(--muted)}.eye:hover{background:var(--hover);color:var(--fg)}
.seg{display:inline-flex;gap:4px;border:1px solid var(--line);border-radius:12px;padding:4px;margin-bottom:12px}
.segb{border:0;background:none;color:var(--fg);padding:7px 16px;border-radius:9px;cursor:pointer;font:inherit}.segb.on{background:var(--accent);color:var(--accentfg);font-weight:600}
#mcptext{width:100%;min-height:340px;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13px;line-height:1.55;white-space:pre;overflow:auto;tab-size:2}
.mcptbl td{vertical-align:middle}.mcpname{color:var(--link);font-weight:600;padding:0}.mcpname:hover{text-decoration:underline}
.stepper{display:flex;align-items:center;flex-wrap:wrap;gap:5px 4px;padding:2px 0 8px}
button.schip{cursor:pointer;font:inherit;font-size:12px}button.schip:hover{border-color:var(--blue)}.schip.sel{border-color:var(--blue);background:var(--bluesoft);color:var(--navy)}.dark .schip.sel{color:#fff}
.schip .cnt{background:var(--bluesoft);color:var(--link);border-radius:999px;padding:0 5px;font-size:10.5px;font-weight:600}.schip.sqlc{font-family:ui-monospace,Menlo,monospace}
.schip.stmore{color:var(--link);border-style:dashed}.schip.warn{color:#b54708;border-color:#f5c27a}.stinfo{margin-left:auto;padding-left:10px;font-size:12px;color:var(--muted);white-space:nowrap;font-variant-numeric:tabular-nums}.stinfo.warn{color:var(--err)}
.stpanel{border:1px solid var(--line);border-radius:12px;background:var(--card);padding:10px 14px;margin:0 0 12px;max-height:480px;overflow:auto}
.sthead{margin-bottom:6px}.stcallh{display:flex;align-items:center;gap:6px;margin-bottom:2px;font-size:13.5px}
.stcallh .cnt{background:var(--bluesoft);color:var(--link);border-radius:999px;padding:0 7px;font-size:11px;font-weight:600}.stcall{border-top:1px dashed var(--line);padding:6px 0}.stcall:first-of-type{border-top:0}
.schip{white-space:nowrap;display:inline-flex;align-items:center;gap:4px;border:1px solid var(--line);border-radius:999px;padding:2px 9px;font-size:12px;line-height:1.5;background:var(--card);color:var(--muted)}.schip svg.cached{opacity:.55}
.schip.ok{color:var(--fg)}.schip.run{border-color:var(--blue);color:var(--fg)}.schip.err{color:var(--err);border-color:currentColor}.sarrow{color:var(--muted);font-size:12px;opacity:.7}
:root{--s1:#5455f0;--s2:#ec622e;--s3:#00a37a}.dark{--s1:#7f80ff;--s2:#ef7440;--s3:#15a884}
.vtabs{margin-left:auto;display:inline-flex;border:1px solid var(--line);border-radius:9px;padding:2px;gap:2px;background:var(--bg)}
.vtabs button{display:inline-flex;align-items:center;gap:5px;padding:4px 10px;border-radius:7px;font-size:12.5px;color:var(--muted)}.vtabs button:hover{color:var(--fg)}
.vtabs button.on{background:var(--bluesoft);color:var(--navy);font-weight:600}.dark .vtabs button.on{color:#fff}
.rvchart{border:1px solid var(--line);border-radius:10px;padding:10px 8px 2px;margin:10px 0;background:var(--bg)}.cwrap{position:relative}.cwrap svg{width:100%;height:auto;display:block}
.cgrid{stroke:var(--line);stroke-width:1}.cbase{stroke:var(--muted);stroke-width:1;opacity:.5}.cax{font-size:11px;fill:var(--muted)}.clg{font-size:12px;fill:var(--fg)}
.cs1{fill:var(--s1)}.cs2{fill:var(--s2)}.cs3{fill:var(--s3)}.cl1{stroke:var(--s1)}.cl2{stroke:var(--s2)}.cl3{stroke:var(--s3)}
polyline.cl1,polyline.cl2,polyline.cl3{stroke-width:2;stroke-linejoin:round;stroke-linecap:round}.cdot{stroke:var(--bg);stroke-width:2}
.chit{fill:transparent}.cx{stroke:var(--muted);stroke-width:1;stroke-dasharray:3 3}
.ctip{position:absolute;pointer-events:none;background:var(--bg);border:1px solid var(--line);border-radius:8px;box-shadow:0 6px 18px rgba(0,0,0,.12);padding:6px 10px;font-size:12px;white-space:nowrap;z-index:3}
.ctip i{display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:6px;background:var(--s1)}.ctip i.cs2{background:var(--s2)}.ctip i.cs3{background:var(--s3)}
.adm .dlbtn{display:inline-flex;align-items:center;gap:4px}
.bottomnav{border-top:1px solid var(--line);padding-top:6px;display:flex;flex-direction:column;gap:1px}.bottomnav .newbtn{padding:7px 10px;font-size:14px}
.thread.manage{max-width:max(var(--chatw),1180px)}
.mgwrap{display:flex;flex-direction:column;margin-top:10px}
.mgtabs{display:flex;flex-wrap:wrap;gap:2px;border-bottom:1px solid var(--line);margin-bottom:18px;position:sticky;top:0;background:var(--bg);z-index:2}
.mgtab{padding:10px 14px;border-radius:8px 8px 0 0;font-size:14px;color:var(--muted);white-space:nowrap}.mgtab:hover{background:var(--hover);color:var(--fg)}
.mgtab.on{background:var(--bluesoft);color:var(--navy);font-weight:600;box-shadow:inset 0 -2px 0 var(--blue)}.dark .mgtab.on{color:#fff}
.mgpane{flex:1;min-width:0}.mgpane h3{margin:0 0 4px;font-size:18px}.mgpane>section>.sub{margin-bottom:10px}
.mgpane details.instr{margin:8px 0 0}.mgpane details.instr>summary{display:none}.mgpane details.instr .ib{padding-top:14px}

.avatar{width:30px;height:30px;border-radius:50%;background:var(--blue);color:#fff;display:grid;place-items:center;font-weight:600;font-size:13px;flex-shrink:0}
main{flex:1;display:flex;flex-direction:column;min-width:0;position:relative}
header{height:52px;display:flex;align-items:center;gap:8px;padding:0 12px}
.iconbtn{width:34px;height:34px;border-radius:8px;display:grid;place-items:center;color:var(--muted)}.iconbtn:hover{background:var(--hover);color:var(--fg)}
.model{font-weight:600;font-size:17px;padding:6px 8px;border-radius:8px}
.model small{font-weight:400;color:var(--muted);font-size:13px;margin-left:6px}
#scroll{flex:1;overflow:auto}
.thread{max-width:var(--chatw);margin:0 auto;padding:12px 20px 40px}
.welcome{max-width:var(--chatw);margin:8vh auto 0;padding:0 20px;text-align:center}
.welcome h1{font-size:30px;font-weight:500;margin:10px 0 28px}
.chips{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:8px;margin:22px 0 30px}
.chip{border:1px solid var(--line);border-radius:12px;padding:10px 13px;font-size:13.5px;text-align:left;line-height:1.4}
.chips.three{grid-template-columns:repeat(3,1fr);max-width:760px;margin-left:auto;margin-right:auto}@media(max-width:800px){.chips.three{grid-template-columns:1fr}}
.chip:hover{background:var(--hover)}.chip b{display:block;font-weight:500}.chip span{color:var(--muted);font-size:13px}
.u{display:flex;justify-content:flex-end;margin:22px 0}
.u div{background:var(--bubble);padding:10px 16px;border-radius:22px;max-width:75%;white-space:pre-wrap;word-break:break-word}
.a{display:flex;gap:12px;margin:10px 0 26px}
.a .body{flex:1;min-width:0}
.a .who{font-weight:600;font-size:14px;margin:4px 0 6px}
.a .who small{color:var(--muted);font-weight:400;margin-left:6px}
details.box{border:1px solid var(--line);border-radius:12px;margin:6px 0 10px;background:var(--card)}
details.box>summary{list-style:none;cursor:pointer;padding:9px 12px;font-size:14px;color:var(--muted);display:flex;align-items:center;gap:8px}
details.box>summary::-webkit-details-marker{display:none}
details.box>summary:after{content:"›";margin-left:auto;transition:transform .15s}details.box[open]>summary:after{transform:rotate(90deg)}
.steps{padding:2px 12px 10px}
.step{display:flex;gap:10px;padding:6px 0;font-size:14px;border-top:1px dashed var(--line)}
.step:first-child{border-top:0}
.dot{width:18px;height:18px;border-radius:50%;flex-shrink:0;display:grid;place-items:center;font-size:11px;margin-top:2px;background:var(--hover)}
.dot.ok{color:var(--ok)}.dot.err{color:var(--err)}
.step .t{flex:1;min-width:0}.step .sub{color:var(--muted);font-size:13px;margin-top:2px}
.thoughts{padding:4px 14px 12px;color:var(--muted);font-size:14px;white-space:pre-wrap;border-left:2px solid var(--line);margin:0 12px 10px}
.spin{width:14px;height:14px;border:2px solid var(--line);border-top-color:var(--fg);border-radius:50%;animation:sp .8s linear infinite;display:inline-block}
@keyframes sp{to{transform:rotate(360deg)}}
.shimmer{background:linear-gradient(90deg,var(--muted) 30%,var(--fg) 50%,var(--muted) 70%);background-size:200% 100%;-webkit-background-clip:text;background-clip:text;color:transparent;animation:sh 1.6s linear infinite}
@keyframes sh{to{background-position:-200% 0}}
.md{line-height:1.7;word-break:break-word}.md>*:first-child{margin-top:0}
.md h1,.md h2,.md h3,.md h4{margin:18px 0 8px;line-height:1.35}.md h1{font-size:22px}.md h2{font-size:19px}.md h3{font-size:16px}
.md p{margin:8px 0}.md ul,.md ol{padding-left:22px;margin:8px 0}.md li{margin:3px 0}
.md code{background:var(--code);padding:1px 5px;border-radius:5px;font-size:13px;font-family:ui-monospace,Menlo,Consolas,monospace}
.md pre{background:var(--code);border:1px solid var(--line);border-radius:10px;padding:0;overflow:auto;position:relative}
.md pre code{display:block;padding:12px 14px;background:none;white-space:pre-wrap;word-break:break-word;font-size:12px;line-height:1.6}
.md pre .lang{display:flex;justify-content:space-between;font-size:12px;color:var(--muted);padding:6px 12px;border-bottom:1px solid var(--line)}
.md blockquote{border-left:3px solid var(--line);margin:8px 0;padding:2px 12px;color:var(--muted)}
.md hr{border:0;border-top:1px solid var(--line);margin:16px 0}
.tbl{overflow:auto;margin:10px 0;border:1px solid var(--line);border-radius:10px}
table{border-collapse:collapse;width:100%;font-size:13.5px}
th,td{padding:7px 10px;border-bottom:1px solid var(--line);text-align:left;white-space:nowrap}
th{background:var(--card);font-weight:600}tr:last-child td{border-bottom:0}
td.num{text-align:right;font-variant-numeric:tabular-nums}
.sql{margin:6px 0;font-size:13px}.sql pre code{white-space:pre-wrap;word-break:break-word}
.err{color:var(--err)}
.files{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.file{display:flex;align-items:center;gap:8px;border:1px solid var(--line);border-radius:10px;padding:7px 10px;font-size:13px}
.file:hover{background:var(--hover)}.file .ic{width:26px;height:26px;border-radius:6px;background:var(--blue);color:#fff;display:grid;place-items:center;font-size:10px;font-weight:700}
.file .ic.json{background:var(--orange)}
.actions{display:flex;gap:2px;margin-top:6px}
.composer{max-width:var(--chatw);margin:0 auto;width:100%;padding:0 20px 14px}
.inbox{border:1px solid var(--line);border-radius:26px;padding:10px 10px 10px 18px;display:flex;align-items:flex-end;gap:8px;background:var(--bg);box-shadow:0 4px 18px rgba(0,0,0,.06)}
.dark .inbox{background:var(--bubble);border-color:transparent}
textarea{flex:1;border:0;outline:0;resize:none;background:transparent;color:var(--fg);font:inherit;line-height:1.5;max-height:200px;padding:6px 0}
.send{width:36px;height:36px;border-radius:50%;background:var(--accent);color:var(--accentfg);display:grid;place-items:center;flex-shrink:0}
.send:disabled{opacity:.3;cursor:default}
.hint{text-align:center;color:var(--muted);font-size:12px;margin-top:8px}
.modal{position:fixed;inset:0;background:rgba(0,0,0,.45);display:none;align-items:center;justify-content:center;z-index:9}
.modal.show{display:flex}.modal .in{background:var(--bg);border-radius:14px;width:min(1000px,94vw);max-height:84vh;display:flex;flex-direction:column}
.modal .hd{display:flex;align-items:center;padding:12px 16px;border-bottom:1px solid var(--line);font-weight:600;gap:8px}
.modal .bd{overflow:auto;padding:12px 16px}
.toast{position:fixed;bottom:90px;left:50%;transform:translateX(-50%);background:var(--fg);color:var(--bg);padding:9px 14px;border-radius:10px;font-size:14px;display:none;z-index:10}
.badge{display:inline-block;font-size:12px;padding:1px 8px;border-radius:999px;background:var(--hover);color:var(--muted);margin-left:4px;font-weight:500}
.badge.err{color:var(--err)}
details.box>summary:has(.elapsed):after{margin-left:8px}
.elapsed{margin-left:auto;font-size:12px;color:var(--muted);font-variant-numeric:tabular-nums}.elapsed.warn{color:var(--err)}
.why{margin:2px 0 4px}.small{font-size:13px;margin-top:4px}
details.mini{margin:4px 0}details.mini>summary{cursor:pointer;color:var(--muted);font-size:12.5px;list-style:none;display:inline-flex;align-items:center;gap:4px}
details.mini>summary::-webkit-details-marker{display:none}details.mini>summary:before{content:"▸";font-size:10px}details.mini[open]>summary:before{content:"▾"}
.peek .tbl,details.mini .tbl{margin:6px 0;max-height:260px}.peek table,details.mini table{font-size:12.5px}.peek th,.peek td,details.mini th,details.mini td{padding:5px 9px}
.kv{display:inline-flex;gap:10px;align-items:baseline;border:1px solid var(--line);border-radius:10px;padding:6px 12px;margin:6px 0;font-size:13px}.kv span{color:var(--muted)}
pre.raw{white-space:pre-wrap;font-size:12px;margin:6px 0;max-height:200px;overflow:auto;background:var(--code);padding:8px;border-radius:8px}
.sechead{display:flex;align-items:center;justify-content:space-between;margin:12px 4px 2px 10px;font-size:12px;color:var(--muted);font-weight:500}
.iconbtn.sm{width:24px;height:24px;font-size:16px}
.empty{color:var(--muted);font-size:12.5px;padding:4px 10px}
.morebtn{display:block;width:100%;text-align:left;padding:6px 10px;font-size:12.5px;color:var(--muted);border-radius:8px}.morebtn:hover{background:var(--hover);color:var(--fg)}
.proj,.conv{display:flex;align-items:center;gap:6px;padding:7px 8px 7px 10px;border-radius:10px;font-size:14px;width:100%;cursor:pointer}
.proj:hover{background:var(--hover)}.proj.active{background:var(--hover);font-weight:600}
.proj .pname{flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.proj .cnt{font-size:11px;color:var(--muted)}
.caret{width:14px;font-size:10px;color:var(--muted);transition:transform .15s;display:inline-block;text-align:center}.caret.open{transform:rotate(90deg)}
.projchats{margin-left:18px;border-left:1px solid var(--line);padding-left:4px}
.more{visibility:hidden;color:var(--muted);width:24px;height:24px;border-radius:6px;display:grid;place-items:center;flex-shrink:0}
.more:hover{background:var(--line);color:var(--fg)}.conv:hover .more,.proj:hover .more{visibility:visible}
.newbtn.active{background:var(--hover)}
.pop{position:fixed;background:var(--bg);border:1px solid var(--line);border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.14);padding:5px;min-width:200px;z-index:20;max-height:60vh;overflow:auto}
.pop a{display:flex;align-items:center;gap:10px;padding:8px 12px;border-radius:8px;font-size:14px;cursor:pointer}.pop a svg{flex-shrink:0;color:var(--muted)}.pop a.danger svg{color:currentColor}
.ahead svg{color:var(--blue)}.pop a:hover{background:var(--hover)}.pop a.danger{color:var(--err)}.pop hr{border:0;border-top:1px solid var(--line);margin:4px 0}
.pchip{display:none;align-items:center;gap:6px;border:1px solid var(--line);border-radius:999px;padding:4px 10px;font-size:13px;color:var(--muted)}.pchip:hover{background:var(--hover);color:var(--fg)}
.projhome{text-align:left;margin-top:8vh}.ptitle{display:flex;align-items:center;gap:10px}.ptitle h1{margin:0;font-size:26px}.ptitle svg{width:26px;height:26px}
.pinst{margin-top:16px;border:1px solid var(--line);border-radius:12px;padding:12px 14px;background:var(--card);font-size:14px;white-space:pre-wrap}.pinst b{display:block;font-size:12px;color:var(--muted);margin-bottom:4px;font-weight:500}
.link{color:var(--muted);font-size:14px;margin-top:14px;padding:0}.link:hover{color:var(--fg)}
.plist{border:1px solid var(--line);border-radius:12px;overflow:hidden}
.prow{display:flex;justify-content:space-between;width:100%;padding:11px 14px;border-bottom:1px solid var(--line);text-align:left;font-size:14px}.prow:last-child{border-bottom:0}.prow:hover{background:var(--hover)}.prow small{color:var(--muted)}
.composer.off .inbox{opacity:.5}
/* 질문창: 파란 테두리 + 연보라 바깥 테두리, 보내기 버튼 */
.inbox{border:1.5px solid #5555e7!important;box-shadow:0 0 0 4px #e6e6f9!important;border-radius:26px;padding:5px 6px 5px 20px;align-items:center}
.inbox textarea{padding:4px 0;line-height:1.45}
.dark .inbox{border-color:#6d6cf0!important;box-shadow:0 0 0 5px #24214f!important;background:var(--bg)}
.send{width:34px;height:34px;background:#4e4de0!important;color:#fff!important}
.send:not(:disabled):hover{background:#3d35d7!important}
.send:disabled{opacity:1!important;background:#cacaf6!important}.dark .send:disabled{background:#3a3870!important}
.send svg{width:16px;height:16px;margin-left:-2px;margin-top:1px}
/* 채팅 시각 */
.u .ubox{background:none!important;padding:0!important;max-width:75%;display:flex;flex-direction:column;align-items:flex-end;border-radius:0!important}
.u .ubub{max-width:100%}
.u .utime{background:none!important;padding:3px 6px 0!important;font-size:11.5px;white-space:nowrap;color:var(--muted);border-radius:0!important}
.adm .atime{color:var(--muted);white-space:nowrap}
.tbl th{position:sticky;top:0;z-index:1}
.tbl tbody tr:nth-child(even) td{background:rgba(13,1,66,.025)}.dark .tbl tbody tr:nth-child(even) td{background:rgba(255,255,255,.03)}
.tbl tr.sum .agk{margin-right:8px;font-weight:500;font-size:.86em;color:var(--muted)}.tbl tr.sum td{font-weight:700;background:var(--bluesoft)!important;border-top:2px solid var(--line)}
details.sqlfold{margin:10px 0 4px}details.sqlfold>summary{cursor:pointer;list-style:none;display:inline-flex;align-items:center;gap:4px;font-size:13px;color:var(--muted);padding:3px 0}
details.sqlfold>summary::-webkit-details-marker{display:none}details.sqlfold>summary:before{content:"▸";font-size:10px}details.sqlfold[open]>summary:before{content:"▾"}
details.sqlfold>summary:hover{color:var(--fg)}details.sqlfold pre{margin-top:6px}
.adm .uinfo{color:var(--muted);font-variant-numeric:tabular-nums;cursor:help;white-space:nowrap}
.adm .sep{width:1px;height:14px;background:var(--line);margin:0 4px}
.adm .monlink{color:var(--link);text-decoration:none;padding:2px 8px;border-radius:8px}.adm .monlink:hover{background:var(--hover)}
.adm .actions .iconbtn{width:26px;height:26px;font-size:14px}.adm .actions{margin-top:0;display:inline-flex}
.sq-k{color:#a626a4}.sq-f{color:#4078f2}.sq-s{color:#50a14f}.sq-n{color:#c18401}.sq-c{color:#a0a1a7;font-style:italic}
.dark .sq-k{color:#c678dd}.dark .sq-f{color:#61afef}.dark .sq-s{color:#98c379}.dark .sq-n{color:#d19a66}.dark .sq-c{color:#7f848e}
/* ---- Cloudera 색 ---- */
.brand{color:var(--navy)}.dark .brand{color:#fff}
.brand{gap:10px;padding:10px 8px 14px}
.cwmimg{height:17px;width:auto;display:block;flex-shrink:0}
.cwm{color:var(--orange);font-family:Montserrat,"Arial Black","Helvetica Neue",Arial,sans-serif;font-weight:800;font-size:18px;letter-spacing:1.2px;line-height:1}
.bname{font-size:18px;font-weight:600;line-height:1}
.dark .logo{box-shadow:0 0 0 1.5px #3b3680}
.conv.active,.proj.active,.newbtn.active{background:var(--bluesoft);color:var(--navy);box-shadow:inset 3px 0 0 var(--blue)}
.dark .conv.active,.dark .proj.active,.dark .newbtn.active{color:#fff}
.inbox:focus-within{border-color:var(--blue);box-shadow:0 0 0 3px rgba(84,85,240,.12),0 4px 18px rgba(13,1,66,.06)}
.send:not(:disabled):hover{background:var(--blue)}
.spin{border-top-color:var(--blue)!important}
.chip:hover{border-color:var(--blue);background:var(--bluesoft)}
.csvdl:hover{border-color:var(--blue);color:var(--blue)}
.btn.primary{background:var(--navy);border-color:var(--navy)}.btn.primary:hover{background:var(--blue);border-color:var(--blue)}.dark .btn.primary{background:var(--blue);border-color:var(--blue)}
.badge{background:var(--bluesoft);color:var(--link)}
.model small{color:var(--blue)}
.dot.ok{color:var(--blue)}
.md a{color:var(--link)}
.adm .tid a{color:var(--link)}
header{border-bottom:1px solid var(--line)}
aside{border-right:1px solid var(--line)}
.welcome h1{color:var(--navy)}.dark .welcome h1{color:#fff}
.evhead{display:flex;align-items:center;gap:6px;margin-bottom:6px}.evsec{font-weight:600;font-size:13px;margin:12px 0 4px;color:var(--fg)}
.evt td,.evt th{font-size:12.5px;white-space:nowrap}.evview{color:var(--link)!important;border:0!important;padding:0!important}.evview:hover{text-decoration:underline;background:none!important}
.evb{display:inline-flex;align-items:center;gap:3px;border:1px solid var(--line);border-radius:6px;padding:1px 7px;font-size:12px;color:var(--muted);background:var(--bg)}
.evb.ok{color:var(--ok);border-color:currentColor}.evb.bad{color:var(--err);border-color:currentColor}
.evdetail{font-size:14px}.evdesc{color:var(--muted);margin-bottom:10px}.evbadges{display:flex;flex-wrap:wrap;align-items:center;gap:6px;padding-bottom:12px;border-bottom:1px solid var(--line)}
.kvg{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:14px 18px;background:var(--card);border-radius:10px;padding:14px;margin-top:12px}
.kvc span{display:block;color:var(--muted);font-size:12.5px;margin-bottom:3px}.kvc b{font-weight:500;word-break:break-all}
.evtext{white-space:pre-wrap;background:var(--card);border-radius:8px;padding:10px;font-size:13.5px}.evtext.bad{color:var(--err)}
.evcopy{font-size:11px;color:var(--link);padding:0 4px}
.adm{margin-top:10px;border-top:1px dashed var(--line);padding:6px 2px 0;font-size:13px;opacity:.8;transition:opacity .15s}
.adm:hover,.adm:has(.on){opacity:1}
.adm .panel{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:8px 10px}
.adm .bar{display:flex;flex-wrap:wrap;align-items:center;gap:6px}.adm .tid{font-family:ui-monospace,Menlo,Consolas,monospace;color:var(--muted)}
.adm .tid a{color:var(--link);text-decoration:none}.adm .tid a:hover{text-decoration:underline}
.adm button{border:1px solid transparent;border-radius:8px;padding:2px 8px;font-size:13px;color:var(--muted)}.adm button:hover,.adm button.on{background:var(--hover);color:var(--fg)}
.adm .panel{margin-top:8px;max-height:420px;overflow:auto}.adm .panel pre{white-space:pre-wrap;word-break:break-all;font-size:11.5px;background:var(--code);padding:6px 8px;border-radius:6px;margin:4px 0}
.adm .ev{border-top:1px solid var(--line);padding:6px 0}.adm .ev:first-child{border-top:0}.adm .ok{color:var(--ok)}.adm .bad{color:var(--err)}
details.instr{border:1px solid var(--line);border-radius:12px;margin:14px 0;background:var(--card)}details.instr>summary{cursor:pointer;padding:10px 14px;font-weight:600;font-size:14px}
details.instr .ib{padding:0 14px 14px}details.instr textarea{width:100%;min-height:260px;border:1px solid var(--line);border-radius:10px;padding:10px;background:var(--bg);font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13px;resize:vertical}
.irow{display:flex;align-items:center;gap:8px;margin-top:8px;font-size:12.5px;color:var(--muted)}.irow .sp{flex:1}
.adm .uinfo .tio{margin-left:4px;opacity:.85}.adm .uinfo .tio i{font-style:normal;font-size:12px;font-weight:700;margin:0 1px 0 5px}.adm .uinfo .tio i.tin{color:#4446d8}.adm .uinfo .tio i.tout{color:#ec622e}
.dark .adm .uinfo .tio i.tin{color:#9b9cff}.dark .adm .uinfo .tio i.tout{color:#ff9a6b}
.usage{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px}.usage span{border:1px solid var(--line);border-radius:999px;padding:2px 10px;font-size:12px;color:var(--muted);font-variant-numeric:tabular-nums}.usage b{color:var(--fg);font-weight:500}
.result .rhead{display:flex;align-items:center;gap:8px;margin:14px 0 6px}.result .rhead h3{margin:0}.result .rhead .sub{color:var(--muted);font-size:13px}
.csvdl{margin-left:auto;display:inline-flex;align-items:center;gap:5px;border:1px solid var(--line);border-radius:8px;padding:4px 10px;font-size:12.5px;color:var(--muted)}.csvdl:hover{background:var(--hover);color:var(--fg)}
.result .tbl{max-height:480px}.result .note{color:var(--muted);font-size:12.5px;margin:-4px 0 8px}
.abar{display:flex;align-items:center;gap:8px;margin:6px 0}.btn.danger{color:var(--err)}.btn:disabled{opacity:.4;cursor:default}
.atable .ck{width:34px;text-align:center}.rowdel{opacity:.35;font-size:14px}.atable tr:hover .rowdel{opacity:.8}.rowdel:hover{opacity:1!important}
.admin .ahead{display:flex;align-items:center;gap:10px;margin-top:12px}.admin h2{margin:0;font-size:22px}
.afilter{display:flex;gap:8px;margin:14px 0 6px}.afilter select,.afilter input,.fl input,.fl textarea,.fl select{border:1px solid var(--line);border-radius:10px;padding:8px 10px;font:inherit;font-size:14px;background:var(--bg);color:var(--fg)}
.afilter input{flex:1}.atable tr[data-id]{cursor:pointer}.atable tr[data-id]:hover td{background:var(--hover)}.atable td{white-space:normal}
.rbanner{display:flex;align-items:center;gap:12px;background:var(--card);border:1px solid var(--line);border-radius:12px;padding:8px 12px;margin-top:10px;font-size:14px}.rbanner .link{margin:0}
.dlg{width:min(560px,94vw)}.fl{display:block;font-size:14px;font-weight:500;margin-bottom:14px}.fl input,.fl textarea,.fl select{display:block;width:100%;margin-top:6px;resize:vertical;font-weight:400}
.ft{display:flex;justify-content:flex-end;gap:8px;padding:12px 16px;border-top:1px solid var(--line)}
.btn{border:1px solid var(--line);border-radius:10px;padding:7px 14px;font-size:14px}.btn:hover{background:var(--hover)}.btn.primary{background:var(--accent);color:var(--accentfg);border-color:var(--accent)}
.menuwrap{position:relative}
.menu{position:absolute;right:0;top:40px;background:var(--bg);border:1px solid var(--line);border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.12);padding:6px;min-width:190px;display:none;z-index:8}
.menu.show{display:block}.menu label,.menu a{display:flex;align-items:center;gap:8px;padding:8px 10px;border-radius:8px;font-size:14px;cursor:pointer;color:var(--fg);text-decoration:none}
.menu label:hover,.menu a:hover{background:var(--hover)}.menu hr{border:0;border-top:1px solid var(--line);margin:4px 0}
.me .uname{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.logout{text-decoration:none}
body.nohist .convs>*{display:none}body.nouser .me,body.nouser .uonly{display:none}
@media(max-width:800px){aside{position:fixed;z-index:5;height:100%}}
/* ==== Ontology Manager 와 공통 톤: 상단 네이비 바, 밝은 왼쪽 메뉴, 주황 밑줄 탭 (이 블록을 지우면 이전 디자인) ==== */
body{padding-top:48px;font-size:14px}
header{position:fixed;top:0;left:0;right:0;height:48px;z-index:7;background:#0e0142;color:#fff;border-bottom:0;padding:0 14px 0 222px}
.brand{position:fixed;top:0;left:0;height:48px;z-index:8;padding:0 0 0 18px;gap:10px}
.brand,.brand *{color:#fff!important;font-size:15px!important}
.brand img{height:15px!important;width:auto!important}
header .iconbtn{color:#c9c6ea}header .iconbtn:hover{background:#241a63;color:#fff}
.menu{color:var(--fg)}.dark header{border-bottom:1px solid #2e2b52}
.model{font-size:14px;color:#dcdaf5}
header .pchip{color:#dcdaf5;border-color:#5a4fa3}
header .pchip:hover{background:#241a63;color:#fff}
.newbtn,.conv,.bottomnav .newbtn{border-radius:7px;font-size:13.5px}
.conv.active{background:#ededfd;color:#3d3dd1;font-weight:600}.dark .conv.active{background:#2a2766;color:#fff}
.mgtabs{background:#f6f6fe;gap:4px;padding:8px 8px 0}.dark .mgtabs{background:var(--card)}
.mgtab{border-radius:7px 7px 0 0;border-bottom:3px solid transparent;font-size:13px;padding:9px 16px 8px}
.mgtab.on{background:var(--bg);color:#3d3dd1;font-weight:700;box-shadow:none;border-color:#ec622e}.dark .mgtab.on{color:#fff}
.btn{border-radius:6px;font-size:13px;padding:6px 13px}.btn.primary{background:#5455f0;border-color:#5455f0}.btn.primary:hover{background:#3d3dd1;border-color:#3d3dd1}
@media(max-width:800px){header{z-index:4}aside{top:48px;height:calc(100% - 48px)}}
/* 답변 카드·표·글씨: Ontology Manager 와 같은 규칙 (공통 톤 계속) */
body{font-size:13px;line-height:1.55}
:root:not(.dark){--fg:#17112f;--muted:#5d5a75;--line:#dedcee}
.md{line-height:1.65}.md h1{font-size:17px}.md h2{font-size:15px}.md h3{font-size:14px}.md h4{font-size:13px}.md code,.md pre{font-size:12px}
.newbtn,.conv,.proj,.bottomnav .newbtn,.me,.menu label,.menu a,.menu .range{font-size:13px}
.welcome h1{font-size:24px}.chip{font-size:13px;border-radius:8px}
.schip{font-size:12px}.adm,.adm button{font-size:12px}.adm{border-top:0;margin-top:0}.inbox textarea{font-size:13px}
table{font-size:13px}th{background:#ededfb;font-size:12px}.dark th{background:#25224a}
.result table:has(td.num:nth-child(1)) th:nth-child(1),
.result table:has(td.num:nth-child(2)) th:nth-child(2),
.result table:has(td.num:nth-child(3)) th:nth-child(3),
.result table:has(td.num:nth-child(4)) th:nth-child(4),
.result table:has(td.num:nth-child(5)) th:nth-child(5),
.result table:has(td.num:nth-child(6)) th:nth-child(6),
.result table:has(td.num:nth-child(7)) th:nth-child(7),
.result table:has(td.num:nth-child(8)) th:nth-child(8),
.result table:has(td.num:nth-child(9)) th:nth-child(9),
.result table:has(td.num:nth-child(10)) th:nth-child(10){text-align:right}
.u div{padding:9px 16px}.chip{border-radius:14px!important}
.stepper{background:#f1f1fc;border-radius:22px;padding:7px 12px;margin:0 0 12px}.dark .stepper{background:#1f1c40}.stepper .schip{background:var(--bg)}
.result .rhead h3{font-size:15px}.result .tbl{border-radius:14px}.result .tbl th,.result .tbl td{padding:8px 14px}.result .tbl tbody tr:nth-child(even) td{background:none}
/* 로고는 과정 줄 안에, 핵심 값은 크게 (공통 톤 계속) */
.u .utime{max-width:none}
.a:has(.stepper){position:relative;display:block}.a:has(.stepper)>.logo{position:absolute;left:8px;top:7px;width:24px;height:24px;font-size:14px;z-index:1}.a .stepper{padding:7px 14px 7px 42px;min-height:38px}
.kpis{display:flex;flex-wrap:wrap;gap:10px;margin:4px 0 14px}
.kpi{background:#f1f1fc;border-radius:18px;padding:12px 20px 13px;min-width:180px}.dark .kpi{background:#1f1c40}
.kpi-l{font-size:12px;color:var(--muted);line-height:1.4}.kpi-v{font-size:27px;font-weight:700;line-height:1.3;color:#3d3dd1;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.dark .kpi-v{color:#b3b4ff}.kpi-s{font-size:12.5px;color:var(--muted)}
.kpi-warn{background:#fdf1d8;color:#6d4700;border-radius:18px;padding:11px 18px;margin:4px 0 14px;line-height:1.55}.dark .kpi-warn{background:#40310f;color:#ffdc94}.kpi-warn b{font-size:15px}
.a .adm{border-top:1px dashed #b9b6d9;margin-top:16px;padding-top:9px;font-size:11.5px}.a .adm button,.a .adm .sub{font-size:11.5px}.dark .a .adm{border-top-color:#4b4680}.a{margin-bottom:38px}
.a .md .hv{font-weight:700;color:#3d3dd1;font-variant-numeric:tabular-nums}.dark .a .md .hv{color:#b3b4ff}
.rvtable.kpi-hide{display:none!important}.cval{fill:var(--fg);font-weight:600;paint-order:stroke;stroke:var(--bg);stroke-width:3px;stroke-linejoin:round;pointer-events:none;font-variant-numeric:tabular-nums}
.langrow{display:flex;align-items:center;justify-content:space-between;gap:14px;padding:6px 10px;font-size:13px}.langseg{display:inline-flex;border:1px solid var(--line);border-radius:8px;padding:2px}
.langrow>span{white-space:nowrap}.langseg button{white-space:nowrap;padding:3px 10px;border-radius:6px;font-size:12.5px;color:var(--muted)}.langseg button.on{background:var(--blue);color:#fff}
</style></head>
<body>
<aside id="side">
  <div class="brand">{{BRAND}}</div>
  <button class="newbtn" id="newchat"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z"/></svg>새 채팅</button>
  <div class="convs" id="convs"></div>
  <div class="grip" id="grip" title="끌어서 채팅 기록 창 너비 조절 (더블클릭: 기본값)"></div>
  <div class="bottomnav">
  <button class="newbtn" id="managebtn" style="display:none"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M12 2v3M12 19v3M4.2 4.2l2.1 2.1M17.7 17.7l2.1 2.1M2 12h3M19 12h3M4.2 19.8l2.1-2.1M17.7 6.3l2.1-2.1"/></svg>관리</button>
  <button class="newbtn" id="adminbtn"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 3 4 6v6c0 5 3.5 8 8 9 4.5-1 8-4 8-9V6Z"/><path d="m9 12 2 2 4-4"/></svg>전체 채팅 기록</button>
  <button class="newbtn" id="knoxnav"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.8-9.8"/><path d="m16 7 3 3"/><path d="m18.5 4.5 2 2"/></svg>내 인증</button>
  </div>
  <div class="me" id="me"><div class="avatar" id="av"></div><div style="flex:1;min-width:0"><div class="uname" id="mename" title="메뉴">{{USER}} <span style="color:var(--muted);font-size:11px">▾</span></div><div style="color:var(--muted);font-size:12px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis" id="knoxwho">인증 확인 중…</div></div>
    <button class="iconbtn" id="knoxbtn" title="내 인증 · 조회 사용자 바꾸기" style="display:none"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.8-9.8"/><path d="m16 7 3 3"/><path d="m18.5 4.5 2 2"/></svg></button>
    <a class="iconbtn logout" title="로그아웃" data-logout><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><path d="m16 17 5-5-5-5"/><path d="M21 12H9"/></svg></a></div>
</aside>
<main>
  <header>
    <button class="iconbtn" id="toggle" title="사이드바"><svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M9 4v16"/></svg></button>
    <div class="model">{{TITLE}}<small>{{SUB}}</small></div>
    <button class="pchip" id="pchip" title="프로젝트 열기"></button>
    <span id="asbar" style="display:none;align-items:center;gap:8px;background:#fff4e5;color:#8a4b00;border:1px solid #f5c27a;border-radius:999px;padding:3px 6px 3px 12px;font-size:13px"></span>
    <div style="flex:1"></div>
    <div class="menuwrap"><button class="iconbtn" id="settings" title="표시 설정"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.7 1.7 0 0 0-1.1-1.5 1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.7 1.7 0 0 0 1.5-1.1 1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1Z"/></svg></button>
      <div class="menu" id="menu">
        <div class="langrow" data-raw><span>언어 · Language</span><div class="langseg"><button type="button" data-lang="auto" title="브라우저 언어를 따릅니다 · Follow the browser language">자동 · Auto</button><button type="button" data-lang="ko">한국어</button><button type="button" data-lang="en">English</button></div></div><hr>
        <label><input type="checkbox" id="optHistory"> 채팅 이력 표시</label>
        <label><input type="checkbox" id="optUser"> 로그인 사용자 표시</label>
        <hr><div class="range">채팅 기록 창 너비 <span id="sideVal"></span><input type="range" id="sideW" min="200" max="480" step="10"></div>
        <div class="range">대화 창 너비 <span id="chatVal"></span><input type="range" id="chatW" min="600" max="1600" step="20"></div>
        <a id="resetW">너비 기본값으로</a>
        <hr><a data-logout>로그아웃</a>
      </div></div>
    <button class="iconbtn" id="theme" title="테마"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z"/></svg></button>
  </header>
  <div id="scroll"><div id="view"></div></div>
  <div class="cgrip" id="cgripL" title="끌어서 대화 창 너비 조절"></div><div class="cgrip" id="cgripR" title="끌어서 대화 창 너비 조절"></div>
  <div class="composer" id="composer">
    <div class="inbox">
      <textarea id="q" rows="1" placeholder="메시지를 입력하세요"></textarea>
      <button class="send" id="send" disabled title="보내기"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4"><path d="M21.5 2.5 10.6 13.4"/><path d="M21.5 2.5 14.6 21.5l-4-8.1-8.1-4Z"/></svg></button>
    </div>
    <div class="hint">조회 사용자(<b id="knoxhint">-</b>)의 데이터 권한 안에서 조회합니다. 결과는 확인 후 사용하세요.</div>
  </div>
</main>
<div class="modal" id="modal"><div class="in"><div class="hd"><span id="mtitle"></span><div style="flex:1"></div><a id="mdl" class="iconbtn" title="다운로드">⤓</a><button class="iconbtn" id="mclose">✕</button></div><div class="bd" id="mbody"></div></div></div>
<div class="modal" id="dlg"><div class="in dlg"><div class="hd"><span id="dtitle"></span></div><div class="bd" id="dbody"></div><div class="ft"><button class="btn" id="dcancel">취소</button><button class="btn primary" id="dok">저장</button></div></div></div>
<div class="toast" id="toast"></div>
<script>
/* ---------- 언어: 기본은 자동(브라우저 언어가 한국어면 한국어, 아니면 영어). 톱니바퀴 메뉴에서 한국어·영어로 고정하거나 자동으로 되돌린다 ---------- */
const EN={{EN}};
const LANG_PICK=(()=>{let v=null;try{localStorage.removeItem("lang");v=localStorage.getItem("langPick")}catch(e){}return v==="ko"||v==="en"?v:"auto"})();
const LANG=LANG_PICK!=="auto"?LANG_PICK:/^ko\b/i.test((navigator.languages||[])[0]||navigator.language||"")?"ko":"en";
const LOCALE=LANG==="ko"?"ko-KR":"en-US";document.documentElement.lang=LANG;
const EN_PAT=Object.entries(EN).filter(([k])=>k.includes("§")).sort((a,b)=>b[0].length-a[0].length).map(([k,v])=>[new RegExp("^"+k.split("§").map(x=>x.replace(/[.*+?^${}()|[\]\\]/g,"\\$&")).join("([\\s\\S]+?)")+"$"),v]);
const HAN=/[가-힣]/;
function tr(s){  // 한국어 문장이 곧 번역 키입니다. 번역이 없으면 그대로 둡니다
  s=String(s??"");if(LANG!=="en"||!HAN.test(s))return s;
  const m=s.match(/^([\s·]*)([\s\S]*?)([\s·]*)$/),t=m[2].replace(/\s+/g," ");let r=Object.hasOwn(EN,t)&&!t.includes("§")?EN[t]:null;
  if(r===null)for(const [re,v] of EN_PAT){const g=re.exec(t);if(g&&!g.slice(1).some(x=>x.includes(" · "))){r=v.replace(/\{(\d)\}/g,(_,i)=>tr(g[+i+1]));break}}
  if(r===null&&t.includes(" · "))r=t.split(" · ").map(tr).join(" · ");
  if(r===null){const g=/^([^\p{L}\p{N}(]+)(\S[\s\S]*)$/u.exec(t);if(g){const w=tr(g[2]);if(w!==g[2])r=g[1]+w}}  // 앞에 붙은 ✓ ⏱ 같은 기호
  return r===null?s:m[1]+r+m[3];
}
const RAW=".ubub,.md:not(.err),.rhead h3:not([data-ui]),.conv>span,.pname,textarea,pre,code,.prow>span,.ptitle h1,.pinst>div,.chip,.rfh b,.rfd td,.steps .tbl,.kv,.why,.thoughts,#mename,#alist td,#pchip,[data-raw]",UI_IN=".cp,tr.sum,.cite,.kpi-warn,.pop,.vtabs,[data-ui]";
const isRaw=el=>{const u=el.closest(UI_IN),r=el.closest(RAW);return r&&!(u&&r.contains(u))};
function trNode(n){
  if(n.nodeType===3){const p=n.parentElement;if(!p||!HAN.test(n.data)||/^(SCRIPT|STYLE)$/.test(p.tagName)||isRaw(p))return;
    const c=p.closest(".rfc"),v=c?n.data.replace(/^[^·]+(?= · )/,x=>tr(x)):tr(n.data);if(v!==n.data)n.data=v;return}
  if(n.nodeType!==1)return;
  for(const el of [n,...n.querySelectorAll("[title],[placeholder],[aria-label]")])for(const k of ["title","placeholder","aria-label"]){const v=el.getAttribute(k);if(v&&HAN.test(v)&&!el.closest(".rfc,.conv")){const w=tr(v);if(w!==v)el.setAttribute(k,w)}}
  const w=document.createTreeWalker(n,NodeFilter.SHOW_TEXT),L=[];while(w.nextNode())L.push(w.currentNode);L.forEach(trNode);
}
if(LANG==="en"){
  document.title=tr(document.title);trNode(document.body);
  new MutationObserver(ms=>ms.forEach(m=>m.type==="childList"?m.addedNodes.forEach(trNode):m.type==="attributes"?trNode(m.target):trNode(m.target))).observe(document.body,{childList:true,subtree:true,characterData:true,attributes:true,attributeFilter:["title","placeholder","aria-label"]});
  for(const k of ["confirm","prompt"]){const f=window[k].bind(window);window[k]=(m,...a)=>f(tr(m),...a)}
}
const USER="{{USER}}";const CFG={{CFG}};
const $=id=>document.getElementById(id);
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const api=async(url,opt={})=>{const r=await fetch(url,{headers:{"Content-Type":"application/json"},...opt});let j={};try{j=await r.json()}catch(e){}if(!r.ok)throw new Error(j.error||("HTTP "+r.status));return j};
const toast=m=>{const t=$("toast");t.textContent=m;t.style.display="block";clearTimeout(t._h);t._h=setTimeout(()=>t.style.display="none",3500)};
$("av").textContent=USER.slice(0,1).toUpperCase();

/* ---------- 테마 / 사이드바 ---------- */
const setTheme=d=>{document.documentElement.classList.toggle("dark",d);try{localStorage.setItem("theme",d?"dark":"light")}catch(e){}};
let saved=null;try{saved=localStorage.getItem("theme")}catch(e){}
setTheme(saved?saved==="dark":matchMedia("(prefers-color-scheme: dark)").matches);
$("theme").onclick=()=>setTheme(!document.documentElement.classList.contains("dark"));
$("toggle").onclick=()=>$("side").classList.toggle("hide");

/* ---------- 표시 설정 (기본값은 앱 환경변수, 사용자가 바꾸면 이 브라우저에 기억) ---------- */
const pref=(k,d)=>{try{const v=localStorage.getItem(k);return v===null?d:v==="1"}catch(e){return d}};
const savePref=(k,v)=>{try{localStorage.setItem(k,v?"1":"0")}catch(e){}};
let showHistory=pref("showHistory",CFG.showHistory),showUser=pref("showUser",CFG.showUser);
function applyPrefs(){
  document.body.classList.toggle("nohist",!showHistory);document.body.classList.toggle("nouser",!showUser);
  $("optHistory").checked=showHistory;$("optUser").checked=showUser;
  if(!cur&&$("view").querySelector(".welcome"))renderWelcome();
}
$("optHistory").onchange=e=>{showHistory=e.target.checked;savePref("showHistory",showHistory);applyPrefs()};
$("optUser").onchange=e=>{showUser=e.target.checked;savePref("showUser",showUser);applyPrefs()};
document.querySelectorAll("[data-lang]").forEach(b=>{b.classList.toggle("on",b.dataset.lang===LANG_PICK);b.setAttribute("aria-pressed",b.dataset.lang===LANG_PICK);
  b.onclick=()=>{if(b.dataset.lang===LANG_PICK)return;try{b.dataset.lang==="auto"?localStorage.removeItem("langPick"):localStorage.setItem("langPick",b.dataset.lang);sessionStorage.setItem("resume",JSON.stringify({conv:cur&&!adminMode?cur.id:null,q:$("q").value}))}catch(e){}location.reload()}});
$("settings").onclick=e=>{e.stopPropagation();$("menu").classList.toggle("show")};
document.addEventListener("click",e=>{if(!e.target.closest(".menu"))$("menu").classList.remove("show")});
document.querySelectorAll("[data-logout]").forEach(a=>{a.href=CFG.logoutUrl;a.onclick=e=>{if(!confirm("로그아웃할까요?"))e.preventDefault()}});

/* ---------- 마크다운 (외부 라이브러리 없이) ---------- */
function inline(s){
  return s.replace(/`([^`]+)`/g,(m,c)=>"\u0000"+btoa(unescape(encodeURIComponent(c)))+"\u0000")
   .replace(/\*\*([^*]+)\*\*/g,"<strong>$1</strong>").replace(/(^|[^*])\*([^*\s][^*]*)\*/g,"$1<em>$2</em>")
   .replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g,'<a href="$2" target="_blank" rel="noopener">$1</a>')
   .replace(/\u0000([^\u0000]*)\u0000/g,(m,b)=>"<code>"+decodeURIComponent(escape(atob(b)))+"</code>");
}
const isNum=v=>v!==null&&v!==""&&/^-?[\d,]+(\.\d+)?$/.test(String(v).trim());
// 1234567.5 -> 1,234,567.5 (앞자리가 0인 코드값이나 이미 쉼표가 있는 값은 그대로)
const fmtNum=v=>{const s=String(v).trim();if(!/^-?\d{4,}(\.\d+)?$/.test(s)||/^-?0\d/.test(s))return s;const [i,d]=s.split(".");return i.replace(/\B(?=(\d{3})+(?!\d))/g,",")+(d!==undefined?"."+d:"")};
const isSumRow=v=>/^\s*(\*\*)?\s*(합계|총계|총합|전체|소계|total|sum)\s*(\*\*)?\s*$/i.test(String(v??""));
function tableHTML(cols,rows){
  return '<div class="tbl"><table><thead><tr>'+cols.map(c=>"<th>"+esc(c)+"</th>").join("")+"</tr></thead><tbody>"+
    rows.map(r=>"<tr"+(isSumRow(Array.isArray(r)?r[0]:r[cols[0]])?' class="sum"':"")+">"+cols.map((c,i)=>{const v=Array.isArray(r)?r[i]:r[c];return '<td class="'+(isNum(v)?"num":"")+'">'+(v===null||v===undefined?'<span style="color:var(--muted)">NULL</span>':esc(isNum(v)?fmtNum(v):v))+"</td>"}).join("")+"</tr>").join("")+"</tbody></table></div>";
}
function parseCSV(t){const rows=[];let row=[],f="",q=false;for(let i=0;i<t.length;i++){const c=t[i];if(q){if(c=='"'){if(t[i+1]=='"'){f+='"';i++}else q=false}else f+=c}else if(c=='"')q=true;else if(c==","){row.push(f);f=""}else if(c=="\n"){row.push(f);rows.push(row);row=[];f=""}else if(c!="\r")f+=c}if(f||row.length){row.push(f);rows.push(row)}return rows.filter(r=>r.length>1||r[0]!=="")}
/* ---------- SQL 색 표시: 예약어 / 연산자·함수 / 문자열 / 숫자 / 주석 ---------- */
const SQL_KW=new Set(("SELECT FROM WHERE JOIN LEFT RIGHT INNER OUTER FULL CROSS SEMI ANTI ON USING AS GROUP BY ORDER HAVING LIMIT OFFSET "+
  "UNION ALL DISTINCT CASE WHEN THEN ELSE END OVER PARTITION ASC DESC NULLS FIRST LAST WITH INSERT INTO VALUES UPDATE SET DELETE "+
  "CREATE TABLE VIEW DROP ALTER ROWS RANGE PRECEDING FOLLOWING UNBOUNDED CURRENT ROW TRUE FALSE INTERVAL DESCRIBE SHOW TABLES DATABASES").split(" "));
const SQL_OP=new Set("AND OR NOT IN IS NULL LIKE ILIKE RLIKE REGEXP BETWEEN EXISTS".split(" "));
function hlSQL(src){
  const re=/(--[^\n]*|\/\*[\s\S]*?\*\/)|('(?:[^'\\]|\\.|'')*'?)|(\b\d+(?:\.\d+)?\b)|([A-Za-z_][A-Za-z0-9_]*)(?=(\s*\()?)/g;
  let out="",last=0,m;
  while((m=re.exec(src))){
    out+=esc(src.slice(last,m.index));last=re.lastIndex;
    const t=m[0],U=t.toUpperCase(),prev=src[m.index-1];
    const cls=m[1]?"c":m[2]?"s":m[3]?(/[\w.]/.test(prev||"")?"":"n"):prev==="."?"":SQL_KW.has(U)?"k":SQL_OP.has(U)||m[5]?"f":"";
    out+=cls?'<span class="sq-'+cls+'">'+esc(t)+"</span>":esc(t);
  }
  return out+esc(src.slice(last));
}
function md(src){
  const blocks=[];
  src=String(src||"").replace(/```(\w*)\n([\s\S]*?)```/g,(m,lang,code)=>{
    let html;
    if(lang==="csv"){const r=parseCSV(code.trim());html=r.length?tableHTML(r[0],r.slice(1)):""}
    else html='<pre><div class="lang"><span>'+esc(lang||"code")+'</span><button class="cp">복사</button></div><code>'+(/^sql$/i.test(lang)?hlSQL(code.replace(/\n$/,"")):esc(code.replace(/\n$/,"")))+"</code></pre>";
    blocks.push(html);return "\n\u0001"+(blocks.length-1)+"\u0001\n";
  });
  const lines=esc(src).split("\n");let out=[],i=0;
  while(i<lines.length){
    let l=lines[i];
    let m;
    if((m=l.match(/^\u0001(\d+)\u0001$/))){out.push(blocks[+m[1]]);i++;continue}
    if(/^\s*\|.*\|\s*$/.test(l)&&i+1<lines.length&&/^\s*\|?\s*:?-{2,}/.test(lines[i+1])){
      const cells=x=>x.trim().replace(/^\||\|$/g,"").split("|").map(c=>c.trim());
      const head=cells(l);i+=2;const body=[];while(i<lines.length&&/^\s*\|.*\|\s*$/.test(lines[i])){body.push(cells(lines[i]));i++}
      out.push('<div class="tbl"><table><thead><tr>'+head.map(h=>"<th>"+inline(h)+"</th>").join("")+"</tr></thead><tbody>"+body.map(r=>"<tr"+(isSumRow(r[0])?' class="sum"':"")+">"+r.map(c=>'<td class="'+(isNum(c.replace(/<[^>]+>/g,""))?"num":"")+'">'+inline(c)+"</td>").join("")+"</tr>").join("")+"</tbody></table></div>");continue}
    if((m=l.match(/^(#{1,4})\s+(.*)/))){out.push("<h"+m[1].length+">"+inline(m[2])+"</h"+m[1].length+">");i++;continue}
    if(/^\s*(-{3,}|\*{3,})\s*$/.test(l)){out.push("<hr>");i++;continue}
    if(/^&gt;\s?/.test(l)){const q=[];while(i<lines.length&&/^&gt;\s?/.test(lines[i])){q.push(lines[i].replace(/^&gt;\s?/,""));i++}out.push("<blockquote>"+inline(q.join("<br>"))+"</blockquote>");continue}
    if(/^\s*([-*+]|\d+\.)\s+/.test(l)){
      const ordered=/^\s*\d+\./.test(l);const items=[];
      while(i<lines.length&&(/^\s*([-*+]|\d+\.)\s+/.test(lines[i])||(/^\s{2,}\S/.test(lines[i])&&items.length))){
        if(/^\s*([-*+]|\d+\.)\s+/.test(lines[i])){const ind=lines[i].match(/^\s*/)[0].length;items.push({ind,t:lines[i].replace(/^\s*([-*+]|\d+\.)\s+/,"")})}
        else items[items.length-1].t+=" "+lines[i].trim();i++}
      out.push((ordered?"<ol>":"<ul>")+items.map(it=>'<li style="margin-left:'+Math.min(it.ind,8)*8+'px">'+inline(it.t)+"</li>").join("")+(ordered?"</ol>":"</ul>"));continue}
    if(!l.trim()){i++;continue}
    const p=[];while(i<lines.length&&lines[i].trim()&&!/^(#{1,4}\s|\u0001|\s*([-*+]|\d+\.)\s|&gt;|\s*\|)/.test(lines[i])){p.push(lines[i]);i++}
    if(!p.length){p.push(l);i++}
    out.push("<p>"+inline(p.join("<br>"))+"</p>");
  }
  return out.join("");
}
document.addEventListener("click",e=>{if(e.target.classList.contains("cp")){navigator.clipboard.writeText(e.target.closest("pre").querySelector("code").innerText);e.target.textContent="복사됨";setTimeout(()=>e.target.textContent="복사",1200)}});

/* ---------- 상태 ---------- */
let convs=[],projects=[],cur=null,curProject=null,adminMode=false,polling=null;
const openProjects=new Set((()=>{try{return JSON.parse(localStorage.getItem("openProjects")||"[]")}catch(e){return []}})());
const saveOpen=()=>{try{localStorage.setItem("openProjects",JSON.stringify([...openProjects]))}catch(e){}};
const SUGGEST=(CFG.suggestions||[]).map(tr);
const projName=id=>(projects.find(p=>p.id===id)||{}).name;
const ICON={folder:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2Z"/></svg>',
  download:'<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 3v12"/><path d="m7 10 5 5 5-5"/><path d="M5 21h14"/></svg>',
  more:'<svg width="16" height="16" viewBox="0 0 24 24" fill="currentColor"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>'};

async function loadConvs(){[convs,projects]=await Promise.all([api("api/conversations"),api("api/projects")]);renderConvs();renderProjectChip()}
function convRow(c){
  return '<div class="conv'+(cur&&cur.id===c.id&&!adminMode?" active":"")+'" data-id="'+c.id+'"><span>'+esc(c.title)+'</span><button class="more" data-conv-menu="'+c.id+'" title="더보기">'+ICON.more+"</button></div>";
}
/* 사이드바 목록은 처음 몇 개만 보이고 '더보기'로 펼칩니다 */
const SIDE_LIMIT=5;
const expanded=new Set((()=>{try{return JSON.parse(localStorage.getItem("sideExpanded")||"[]")}catch(e){return []}})());
function moreList(key,list){
  const open=expanded.has(key),act=cur&&!adminMode?list.findIndex(c=>c.id===cur.id):-1;
  const n=open?list.length:Math.max(SIDE_LIMIT,act+1);  // 지금 보는 채팅은 접혀 있어도 보이게
  let h=list.slice(0,n).map(convRow).join("");
  if(list.length>SIDE_LIMIT)h+='<button class="morebtn" data-more="'+esc(key)+'">'+(open?"접기 ▴":"더보기 ("+(list.length-n)+"개) ▾")+"</button>";
  return h;
}
function renderConvs(){
  let h='<div class="sechead"><span>프로젝트</span><button class="iconbtn sm" id="newproj" title="새 프로젝트">＋</button></div>';
  if(!projects.length)h+='<div class="empty">프로젝트로 채팅을 묶어 관리할 수 있습니다.</div>';
  projects.forEach(p=>{
    const open=openProjects.has(p.id),list=convs.filter(c=>c.project_id===p.id);
    h+='<div class="proj'+(curProject===p.id&&!cur&&!adminMode?" active":"")+'" data-proj="'+p.id+'"><span class="caret'+(open?" open":"")+'" data-toggle="'+p.id+'">▸</span>'+ICON.folder+
       '<span class="pname">'+esc(p.name)+'</span><span class="cnt">'+list.length+'</span><button class="more" data-proj-menu="'+p.id+'" title="더보기">'+ICON.more+"</button></div>";
    if(open)h+='<div class="projchats">'+(list.length?moreList("p:"+p.id,list):'<div class="empty">아직 채팅이 없습니다</div>')+"</div>";
  });
  const loose=convs.filter(c=>!c.project_id||!projName(c.project_id));
  const now=Date.now()/1000,g={"오늘":[],"지난 7일":[],"이전":[]};
  loose.forEach(c=>{const d=now-(c.updated||0);(d<86400?g["오늘"]:d<604800?g["지난 7일"]:g["이전"]).push(c)});
  h+=Object.entries(g).filter(([k,v])=>v.length).map(([k,v])=>'<h6>'+k+"</h6>"+moreList("g:"+k,v)).join("");
  $("convs").innerHTML=h;
  $("newproj").onclick=e=>{e.stopPropagation();editProject(null)};
  const mg=adminMode&&!!$("sllm");$("adminbtn").classList.toggle("active",adminMode&&!mg);$("managebtn").classList.toggle("active",mg);
}
$("convs").onclick=async e=>{
  const t=e.target.closest("[data-more],[data-toggle],[data-conv-menu],[data-proj-menu],.proj,.conv");if(!t)return;
  if(t.dataset.more){const k=t.dataset.more;expanded.has(k)?expanded.delete(k):expanded.add(k);try{localStorage.setItem("sideExpanded",JSON.stringify([...expanded]))}catch(err){}renderConvs();return}
  if(t.dataset.toggle){const id=t.dataset.toggle;openProjects.has(id)?openProjects.delete(id):openProjects.add(id);saveOpen();renderConvs();return}
  if(t.dataset.convMenu){e.stopPropagation();return convMenu(t,t.dataset.convMenu)}
  if(t.dataset.projMenu){e.stopPropagation();return projMenu(t,t.dataset.projMenu)}
  if(t.classList.contains("proj"))return openProject(t.dataset.proj);
  if(t.classList.contains("conv"))return openConv(t.dataset.id);
};
$("newchat").onclick=()=>{stopPolling();cur=null;adminMode=false;curProject=null;renderConvs();renderWelcome();$("q").focus()};

/* ---------- 작은 팝업 메뉴 ---------- */
function popup(anchor,items){
  closePopup();const r=anchor.getBoundingClientRect(),m=document.createElement("div");
  m.className="pop";m.id="pop";m.innerHTML=items.map((it,i)=>it==="-"?"<hr>":'<a data-i="'+i+'" class="'+(it.danger?"danger":"")+'">'+it.label+"</a>").join("");
  document.body.appendChild(m);
  m.style.top=Math.min(r.bottom+4,innerHeight-m.offsetHeight-8)+"px";m.style.left=Math.min(r.left,innerWidth-m.offsetWidth-8)+"px";
  m.onclick=ev=>{const a=ev.target.closest("a");if(!a)return;closePopup();items[+a.dataset.i].run()};
}
function closePopup(){const m=$("pop");if(m)m.remove()}
document.addEventListener("click",e=>{if(!e.target.closest("#pop"))closePopup()});
function convMenu(anchor,id){
  const c=convs.find(x=>x.id===id);
  const moves=projects.filter(p=>p.id!==c.project_id).map(p=>({label:"📁 "+esc(p.name)+"(으)로 이동",run:()=>moveConv(id,p.id)}));
  popup(anchor,[
    {label:"이름 바꾸기",run:async()=>{const t=prompt("채팅 이름",c.title);if(t&&t.trim()){await api("api/conversations/"+id,{method:"PATCH",body:JSON.stringify({title:t})});if(cur&&cur.id===id)cur.title=t;loadConvs()}}},
    ...(moves.length||c.project_id?["-"]:[]),...moves,
    ...(c.project_id?[{label:"프로젝트에서 빼기",run:()=>moveConv(id,null)}]:[]),
    ...(!projects.length?["-",{label:"새 프로젝트를 만들어 이동",run:()=>editProject(null,id)}]:[]),
    "-",{label:"삭제",danger:true,run:async()=>{if(!confirm("이 대화를 삭제할까요?"))return;await api("api/conversations/"+id,{method:"DELETE"});if(cur&&cur.id===id){cur=null;renderWelcome()}loadConvs()}}
  ]);
}
async function moveConv(id,pid){await api("api/conversations/"+id,{method:"PATCH",body:JSON.stringify({project_id:pid})});if(pid){openProjects.add(pid);saveOpen()}if(cur&&cur.id===id)cur.project_id=pid;await loadConvs();toast(pid?"프로젝트로 옮겼습니다":"프로젝트에서 뺐습니다")}
function projMenu(anchor,id){
  popup(anchor,[
    {label:"이 프로젝트에서 새 채팅",run:()=>openProject(id)},
    {label:"이름·지침 편집",run:()=>editProject(id)},
    "-",{label:"프로젝트 삭제",danger:true,run:async()=>{if(!confirm("프로젝트를 삭제할까요? 안의 채팅은 지워지지 않고 일반 채팅으로 옮겨집니다."))return;await api("api/projects/"+id,{method:"DELETE"});if(curProject===id)curProject=null;loadConvs();if(!cur)renderWelcome()}}
  ]);
}

/* ---------- 프로젝트 만들기 / 편집 ---------- */
function editProject(id,moveConvId){
  const p=projects.find(x=>x.id===id)||{name:"",instructions:""};
  $("dtitle").textContent=id?"프로젝트 편집":"새 프로젝트";
  $("dbody").innerHTML='<label class="fl">이름<input id="pname" maxlength="60" value="'+esc(p.name)+'" placeholder="예: 11월 영업실적 점검"></label>'+
    '<label class="fl">지침 <span class="sub">(선택) 이 프로젝트의 모든 질문에 함께 전달됩니다</span><textarea id="pinst" rows="8" maxlength="20000" placeholder="예: 금액은 억 원 단위로, 기준일은 항상 체결일, 취소 건은 제외">'+esc(p.instructions||"")+'</textarea></label><button class="btn" id="pfile" type="button">md 파일 불러오기</button>';
  $("pfile").onclick=async()=>{try{$("pinst").value=await pickTextFile();toast("파일 내용을 불러왔습니다")}catch(e){toast(e.message)}};
  $("dok").textContent=id?"저장":"만들기";$("dlg").classList.add("show");setTimeout(()=>$("pname").focus(),50);
  $("dok").onclick=async()=>{
    if($("dok").disabled)return;
    $("dok").disabled=true;  // 응답 전 중복 전송 방지
    const body=JSON.stringify({name:$("pname").value,instructions:$("pinst").value});
    try{
      const r=id?await api("api/projects/"+id,{method:"PATCH",body}):await api("api/projects",{method:"POST",body});
      $("dlg").classList.remove("show");openProjects.add(r.id);saveOpen();
      if(moveConvId)await moveConv(moveConvId,r.id);
      await loadConvs();if(!id&&!moveConvId)openProject(r.id);else if(curProject===r.id&&!cur)renderWelcome();
    }catch(e){toast(e.message)}
    finally{$("dok").disabled=false}
  };
}
$("dcancel").onclick=()=>$("dlg").classList.remove("show");
$("dlg").onclick=e=>{if(e.target.id==="dlg")$("dlg").classList.remove("show")};
function openProject(id){stopPolling();cur=null;adminMode=false;curProject=id;openProjects.add(id);saveOpen();renderConvs();renderWelcome();renderProjectChip();$("q").focus()}
function renderProjectChip(){
  const pid=adminMode?null:(cur?cur.project_id:curProject),n=pid&&projName(pid);
  $("pchip").innerHTML=n?ICON.folder+"<span>"+esc(n)+"</span>":"";$("pchip").style.display=n?"inline-flex":"none";$("pchip").dataset.pid=pid||"";
}
$("pchip").onclick=()=>{if($("pchip").dataset.pid)openProject($("pchip").dataset.pid)};

function renderWelcome(){
  setComposer(true);renderProjectChip();
  const p=curProject&&projects.find(x=>x.id===curProject);
  if(p){
    const list=convs.filter(c=>c.project_id===p.id);
    $("view").innerHTML='<div class="welcome projhome"><div class="ptitle">'+ICON.folder+"<h1>"+esc(p.name)+'</h1><button class="iconbtn" id="pedit" title="이름·지침 편집">✎</button></div>'+
      (p.instructions?'<div class="pinst"><b>프로젝트 지침</b><div>'+esc(p.instructions)+"</div></div>":'<button class="link" id="paddinst">＋ 프로젝트 지침 추가</button>')+
      '<div class="sub" style="margin:22px 0 8px;text-align:left">이 프로젝트의 채팅 '+list.length+"개</div>"+
      '<div class="plist">'+(list.length?list.map(c=>'<button class="prow" data-id="'+c.id+'"><span>'+esc(c.title)+'</span><small>'+new Date((c.updated||0)*1000).toLocaleString(LOCALE,{month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit"})+"</small></button>").join(""):'<div class="empty" style="padding:14px">아래 입력창에 질문하면 이 프로젝트에 채팅이 만들어집니다.</div>')+"</div></div>";
    $("pedit").onclick=()=>editProject(p.id);if($("paddinst"))$("paddinst").onclick=()=>editProject(p.id);
    $("view").querySelectorAll(".prow").forEach(b=>b.onclick=()=>openConv(b.dataset.id));
    return;
  }
  $("view").innerHTML='<div class="welcome"><div class="logo" style="width:48px;height:48px;margin:0 auto;font-size:28px">{{LOGO}}</div><h1>안녕하세요'+(showUser?", "+esc(USER)+"님":"")+'</h1>'+
   '<div style="color:var(--muted);line-height:1.6">자연어로 질문하면 <b style="color:var(--fg);font-weight:600">권한</b>과 <b style="color:var(--fg);font-weight:600">온톨로지</b>를 반영해<br>Cloudera의 정형·비정형 데이터에서 답을 찾아 드립니다.</div><div class="chips three">'+
   [...SUGGEST].sort(()=>Math.random()-.5).slice(0,3).map(q=>'<button class="chip" data-q="'+esc(q)+'">'+esc(q)+"</button>").join("")+"</div></div>";
  $("view").querySelectorAll(".chip").forEach(c=>c.onclick=()=>{$("q").value=c.dataset.q;send()});
}

async function openConv(id){
  stopPolling();adminMode=false;setComposer(true);
  cur=await api("api/conversations/"+id);admCtx={owner:USER,conv:id};curProject=cur.project_id||null;renderConvs();renderThread();renderProjectChip();
  const running=cur.turns.find(t=>t.status==="running");if(running)startPolling(running);
}
function setComposer(on){$("composer").classList.toggle("off",!on);$("q").disabled=!on;$("q").placeholder=on?"메시지를 입력하세요":"기록 보기에서는 질문할 수 없습니다. 새 채팅을 눌러 질문하세요"}

/* ---------- md 파일 불러오기 ---------- */
function pickTextFile(){return new Promise((ok,no)=>{const i=document.createElement("input");i.type="file";i.accept=".md,.markdown,.txt,text/markdown,text/plain";
  i.onchange=()=>{const f=i.files[0];if(!f)return;if(f.size>2e6)return no(new Error("파일이 너무 큽니다 (2MB 이하)"));const r=new FileReader();r.onload=()=>ok(String(r.result).replace(/^\uFEFF/,""));r.onerror=()=>no(new Error("파일을 읽지 못했습니다"));r.readAsText(f,"utf-8")};i.click()})}

/* ---------- 관리자: 업무 지시문 ---------- */
async function loadInstr(){
  try{const r=await api("api/admin/instructions");$("itext").value=r.text||"";$("itext").maxLength=r.max;instrInfo(r.updated);$("ipath").textContent=r.path}
  catch(e){$("iinfo").textContent=e.message}
}
const instrInfo=u=>{$("iinfo").textContent=($("itext").value.length).toLocaleString()+"자"+(u?" · 저장 "+new Date(u*1000).toLocaleString(LOCALE):" · 아직 없음")};
function bindInstr(){
  $("ifile").onclick=async()=>{try{const t=await pickTextFile();$("itext").value=t;instrInfo();toast("파일 내용을 불러왔습니다. 저장을 눌러 적용하세요")}catch(e){toast(e.message)}};
  $("isave").onclick=async()=>{try{const r=await api("api/admin/instructions",{method:"PUT",body:JSON.stringify({text:$("itext").value})});instrInfo(r.updated);toast("업무 지시문을 저장했습니다. 다음 질문부터 적용됩니다")}catch(e){toast(e.message)}};
  $("idl").onclick=()=>{const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([$("itext").value],{type:"text/markdown"}));a.download="업무지시문.md";a.click()};
  $("itext").oninput=()=>instrInfo();
  loadInstr();
}

/* ---------- 내 인증: Knox 토큰(조회 사용자 바꾸기) / Kerberos 티켓 ---------- */
let KNOX=null;
async function loadKnox(){
  try{KNOX=await api("api/knox")}catch(e){return}
  if(KNOX.mode==="kerberos"){const t=KNOX.kerberos||{};
    $("knoxwho").textContent=t.ok?"🎫 "+t.principal:"Kerberos 티켓 없음 · 눌러서 받기";$("knoxwho").style.color=t.ok?"":"var(--err)";
    $("knoxhint").textContent=t.ok?t.principal+", Kerberos":"티켓 없음";return}
  const a=KNOX.active,ok=a&&!a.expired,who=a?(a.sub||a.label):"";
  $("knoxwho").textContent=a?"🔑 "+who+(a.expired?" (만료)":""):"Knox 토큰 없음 · 🔑 눌러 등록";
  $("knoxwho").style.color=ok?"":"var(--err)";$("knoxhint").textContent=a?who:"토큰 없음";
}
const authTabs=k=>(k.modes||[]).length<2?"":'<div class="seg" role="group" aria-label="연결 방식">'+[["knox","🔑 Knox 토큰"],["kerberos","🎫 Kerberos"]].map(([m,l])=>
  '<button class="segb'+(k.mode===m?" on":"")+'" data-amode="'+m+'" aria-pressed="'+(k.mode===m)+'">'+l+"</button>").join("")+"</div>";
function bindAuthTabs(){
  $("mbody").querySelectorAll("[data-amode]").forEach(b=>b.onclick=async()=>{if(KNOX&&KNOX.mode===b.dataset.amode)return;
    try{KNOX=await api("api/auth/mode",{method:"POST",body:JSON.stringify({mode:b.dataset.amode})});await loadKnox();openKnox();toast("연결 방식을 바꿨습니다. 다음 질문부터 적용됩니다")}catch(e){toast(e.message)}});
  $("ktest").onclick=async()=>{$("kres").innerHTML='<span class="spin"></span>';try{const r=await api("api/knox/test",{method:"POST",body:"{}"});
    $("kres").innerHTML=r.servers.map(s=>s.ok?'<div class="kv"><span>'+esc(s.server)+"</span><b>✓ 도구 "+s.tools+"개"+(s.whoami?" · 조회 사용자 "+esc(s.whoami.principal||s.whoami.knox_user||"-")+(s.whoami.expires_at?" · 만료 "+esc(s.whoami.expires_at):""):"")+"</b></div>":'<div class="err small">'+esc(s.server)+": "+esc(s.error)+"</div>").join("")||'<div class="sub">사용 중인 MCP 서버가 없습니다.</div>'}
    catch(e){$("kres").innerHTML='<div class="err small">'+esc(e.message)+"</div>"}};
}
function openKerberos(k){
  const t=k.kerberos||{},d=x=>x?new Date(x*1000).toLocaleString(LOCALE):"-";
  $("mbody").innerHTML=authTabs(k)+'<div class="sub" style="margin-bottom:8px">Knox를 거치지 않고 Impala·Atlas·Ranger에 <b>내 Kerberos 티켓</b>으로 바로 연결합니다. 조회 결과는 내 Ranger 권한 안에서만 나옵니다.</div>'+
    (t.ok?'<div class="kv"><span>사용자</span><b>'+esc(t.principal)+'</b></div><div class="kv"><span>만료</span><b>'+d(t.exp)+(t.renew>t.exp?" (자동 연장 "+d(t.renew)+"까지)":"")+'</b></div><div class="kv"><span>티켓</span><b>'+(t.source==="cai"?"Cloudera AI의 내 Hadoop Authentication 티켓":"비밀번호로 받은 티켓")+"</b></div>"
      :'<div class="err small">'+esc(t.warn||"Kerberos 티켓이 없습니다.")+"</div>")+
    '<div class="pinst" style="margin:12px 0"><b>'+(t.ok?"티켓 다시 받기":"비밀번호로 티켓 받기")+'</b><div style="display:flex;gap:8px;align-items:center;margin-top:6px;flex-wrap:wrap"><span style="font-weight:600">'+esc(USER)+'</span>'+
    '<input id="krbpw" type="password" autocomplete="current-password" aria-label="Kerberos 비밀번호" placeholder="Kerberos(회사 계정) 비밀번호" style="flex:1;min-width:180px;border:1px solid var(--line);border-radius:10px;padding:7px 10px;background:var(--bg);color:var(--fg)">'+
    '<button class="btn primary" id="krbgo">티켓 받기</button></div><div class="sub" style="margin-top:6px">비밀번호는 저장하지 않습니다. 티켓은 앱을 다시 시작하거나 로그아웃하면 지워집니다.</div><div id="krbres" class="small"></div></div>'+
    '<div class="irow">'+(t.source==="login"?'<button class="btn danger" id="krbdel">티켓 지우기</button>':"")+'<span class="sp"></span><button class="btn" id="ktest">내 티켓으로 MCP 확인 (whoami)</button></div><div id="kres" style="margin-top:8px"></div>';
  $("modal").classList.add("show");bindAuthTabs();
  $("krbgo").onclick=async()=>{const pw=$("krbpw").value;if(!pw)return toast("비밀번호를 입력하세요");resBox("krbres",'<span class="spin"></span>');
    try{KNOX=await api("api/kerberos/login",{method:"POST",body:JSON.stringify({password:pw})});await loadKnox();openKnox();toast("Kerberos 티켓을 받았습니다")}catch(e){$("krbpw").value="";resBox("krbres",errHTML(e))}};
  $("krbpw").onkeydown=e=>{if(e.key==="Enter")$("krbgo").click()};
  if($("krbdel"))$("krbdel").onclick=async()=>{try{KNOX=await api("api/kerberos",{method:"DELETE"});await loadKnox();openKnox()}catch(e){toast(e.message)}};
}
function openKnox(){
  const k=KNOX||{items:[]};
  $("mtitle").textContent="내 인증 · 조회 사용자";$("mdl").style.display="none";
  if(k.mode==="kerberos")return openKerberos(k);
  $("mbody").innerHTML=authTabs(k)+'<div class="sub" style="margin-bottom:8px">MCP 도구(Impala·Ranger·Atlas·OpenSearch)는 선택한 Knox 토큰 사용자의 권한으로 실행됩니다. 토큰은 '+
    (k.persist?"서버 파일(권한 600)":"앱 메모리(앱을 다시 시작하면 지워짐)")+"에만 보관되고 LLM에는 보내지 않습니다.</div>"+
    '<div class="tbl"><table><thead><tr><th>사용</th><th>이름</th><th>Knox 사용자</th><th>만료</th><th>토큰</th><th></th></tr></thead><tbody>'+
    (k.items.length?k.items.map(i=>'<tr><td><input type="radio" name="kact" data-kact="'+i.id+'"'+(i.active?" checked":"")+"></td><td>"+esc(i.label)+({auto_sso:" <span class='badge'>SSO</span>",auto_doas:" <span class='badge'>자동</span>",auto_login:" <span class='badge'>로그인</span>"}[i.source]||"")+"</td><td><b>"+esc(i.sub||"-")+'</b></td><td class="'+(i.expired?"err":"")+'">'+(i.exp?new Date(i.exp*1000).toLocaleString(LOCALE):"-")+(i.expired?" (만료)":"")+"</td><td><code>"+esc(i.hint)+'</code></td><td><button class="rowdel" data-kdel="'+i.id+'" title="삭제">🗑</button></td></tr>').join("")
      :'<tr><td colspan="6" class="sub">등록된 토큰이 없습니다.</td></tr>')+"</tbody></table></div>"+
    '<div class="pinst" style="margin:12px 0"><b>로그인 계정으로 발급</b><div style="display:flex;gap:8px;align-items:center;margin-top:6px;flex-wrap:wrap">'+
    '<span style="font-weight:600">'+esc(USER)+'</span><button class="btn" id="kauto">자동 발급</button>'+
    '<input id="kpw" type="password" autocomplete="current-password" placeholder="자동 발급이 안 되면 비밀번호" style="flex:1;min-width:180px;border:1px solid var(--line);border-radius:10px;padding:7px 10px;background:var(--bg);color:var(--fg)">'+
    '<button class="btn primary" id="kissue">비밀번호로 발급</button></div><div id="kautores" class="small"></div></div>'+
    '<details class="mini"><summary>직접 붙여 넣기 (다른 사용자 토큰으로 바꿔 보기)</summary>'+
    '<label class="fl">이름 (선택)<input id="klabel" maxlength="60" placeholder="예: 분석가 kim / 데이터 관리자"></label>'+
    '<label class="fl">Knox 토큰<textarea id="ktoken" rows="4" placeholder="Knox Token Management에서 발급한 토큰(JWT)을 붙여 넣으세요"></textarea></label>'+
    '<div class="irow"><button class="btn" id="kadd">등록하고 이 사용자로 조회</button></div></details>'+
    '<div class="irow"><span class="sp"></span><button class="btn" id="ktest">선택한 토큰으로 MCP 확인 (whoami)</button></div><div id="kres" style="margin-top:8px"></div>';
  $("modal").classList.add("show");bindAuthTabs();
  const after=async r=>{KNOX=r;await loadKnox();openKnox()};
  $("mbody").querySelectorAll("[data-kact]").forEach(x=>x.onchange=async()=>{try{await after(await api("api/knox/"+x.dataset.kact+"/activate",{method:"POST",body:"{}"}));toast("조회 사용자를 바꿨습니다. 다음 질문부터 적용됩니다")}catch(e){toast(e.message)}});
  $("mbody").querySelectorAll("[data-kdel]").forEach(x=>x.onclick=async()=>{if(!confirm("이 토큰을 삭제할까요?"))return;try{await after(await api("api/knox/"+x.dataset.kdel,{method:"DELETE"}))}catch(e){toast(e.message)}});
  $("kauto").onclick=async()=>{resBox("kautores",'<span class="spin"></span>');try{const r=await api("api/knox/auto",{method:"POST",body:JSON.stringify({force:true})});
    if(r.ok){await after(r);toast("Knox 토큰을 자동 발급했습니다")}else resBox("kautores",'<span class="err">'+esc(r.reason||"자동 발급 실패")+"</span>")}catch(e){resBox("kautores",errHTML(e))}};
  $("kissue").onclick=async()=>{const pw=$("kpw").value;if(!pw)return toast("비밀번호를 입력하세요");resBox("kautores",'<span class="spin"></span>');
    try{const r=await api("api/knox/issue",{method:"POST",body:JSON.stringify({password:pw})});$("kpw").value="";await after(r);toast("로그인 계정으로 Knox 토큰을 발급했습니다")}catch(e){$("kpw").value="";resBox("kautores",errHTML(e))}};
  $("kpw").onkeydown=e=>{if(e.key==="Enter")$("kissue").click()};
  $("kadd").onclick=async()=>{try{await after(await api("api/knox",{method:"POST",body:JSON.stringify({label:$("klabel").value,token:$("ktoken").value})}));toast("Knox 토큰을 등록했습니다")}catch(e){toast(e.message)}};
}
$("knoxbtn").onclick=openKnox;$("knoxwho").style.cursor="pointer";$("knoxwho").onclick=openKnox;

/* ---------- 관리자 설정: LLM / MCP / Iceberg ---------- */
const FIELDS={
  llm:[["base_url","엔드포인트 주소 (KServe는 …/openai/v1)","https://<inference-service>.<domain>/namespaces/serving-default/endpoints/<endpoint>/openai/v1","addr"],["model","모델 ID","예: meta/llama-3.1-70b-instruct"],
    ["auth_mode","인증 방식","","select",[["api_key","JWT 토큰 (장기 토큰, 기본)"],["cdp_access_key","CDP Access Key (1시간 토큰 자동 발급·갱신)"]]],
    ["api_key","JWT 토큰 (비우면 저장된 CDP Access Key로 자동 발급, 그것도 없으면 /tmp/jwt)","","password"],
    ["cdp_endpoint_url","CDP 콘솔 주소","https://console-cdp.apps.<domain>","addr"],["cdp_access_key_id","CDP Access Key ID"],
    ["cdp_private_key","CDP Private Key (ED25519 한 줄 또는 PEM)","","password"],["workload_name","Workload 이름","DE"],["temperature","temperature","","number"],["max_tokens","max_tokens","","number"],
    ["max_tool_rounds","최대 도구 호출 라운드","","number"],["tool_result_chars","LLM에 넘길 도구 결과 최대 글자","","number"],["verify_ssl","SSL 인증서 확인","","bool"],["system_prompt","시스템 프롬프트","","textarea"]],
  atlas_ctx:[["enabled","온톨로지 읽어 쓰기","","bool"],["cache_scope","보관 범위: login(로그아웃할 때까지) | conversation(대화마다)","login"],
    ["max_age_hours","최대 보관 시간 (로그아웃하지 않을 때, 시간)","12","number"],["entity_types","읽을 엔터티 종류 (쉼표)","hive_table"],
    ["classification","태그 조건 (_ALL_CLASSIFICATION_TYPES = 태그가 붙은 것만, 비우면 전체)","_ALL_CLASSIFICATION_TYPES"],
    ["max_tables","최대 테이블 수","100","number"],["detail_tables","컬럼까지 읽을 테이블 수","40","number"],["include_glossary","용어집(비즈니스 용어) 포함","","bool"],
    ["max_terms","용어집별 최대 용어 수","300","number"],["instruction_markers","업무 지시로 볼 이름 표지어 (쉼표)","업무지시,지시,규칙"],
    ["max_chars","LLM에 넣을 최대 글자 수","30000","number"],["hide_explore_tools","온톨로지에 테이블이 있으면 DB/테이블 목록 도구 숨기기","","bool"]],
  services:[["atlas_url","Atlas","https://<knox>:8443/gateway/cdp-proxy-api/atlas/api/atlas","addr"],["ranger_url","Ranger","https://<knox>:8443/gateway/cdp-proxy-api/ranger","addr"],
    ["opensearch_url","OpenSearch (CSS)","https://<knox>:8443/gateway/cdp-proxy-api/opensearch","addr"],["opensearch_model_id","OpenSearch 임베딩 모델 ID (semantic 검색, 선택)"],
    ["impala_host","Impala 호스트 (Knox 경유면 Knox 호스트)","","addr"],["impala_port","Impala 포트","443"],["impala_http_path","Impala HTTP path","gateway/cdp-proxy-api/impala"],
    ["impala_database","Impala 기본 DB","default"],["impala_auth","Impala 인증: jwt | passcode | ldap","jwt"],["knox_auth_mode","REST 인증 우선 방식: bearer | cookie | basic (실패하면 나머지도 시도)","bearer"],
    ["ca_bundle","CA 인증서 파일 경로","/home/cdsw/certs/cluster_ca.pem"],["verify_ssl","SSL 인증서 확인","","bool"]],
  knox:[["gateway_url","Knox Gateway 주소","https://<knox-host>:8443/gateway","addr"],["sso_path","KnoxSSO 로그인 경로","knoxsso/api/v1/websso"],["token_path","토큰 발급 경로","homepage/knoxtoken/api/v1/token"],
    ["lifespan","토큰 유효기간 (비우면 Knox 기본, 예: P0DT8H0M)"],["use_browser_cookie","브라우저 KnoxSSO 쿠키(hadoop-jwt)로 자동 발급","","bool"],
    ["service_user","서비스 계정 (doAs 대리 발급, 선택)"],["service_password","서비스 계정 비밀번호","","password"],["verify_ssl","SSL 인증서 확인","","bool"],["ca_bundle","CA 인증서 파일 경로 (선택)"]],
  iceberg:[["enabled","Iceberg 이력 저장 사용","","bool"],["host","Impala 호스트","<knox-host>","addr"],["port","포트","","number"],["http_path","HTTP path","cliservice"],
    ["use_ssl","SSL","","bool"],["auth","인증: knox_user(앱 사용자의 Knox 토큰) | ldap | jwt | knox_passcode","knox_user"],["knox_user","Knox 토큰을 쓸 앱 사용자 (knox_user 방식)"],["user","사용자 (ldap)"],["password","비밀번호 (ldap)","","password"],
    ["jwt","JWT 또는 Knox 토큰 (jwt/knox_passcode, 비우면 /tmp/jwt)","","password"],["database","데이터베이스","chatbot"],["table_prefix","테이블 접두어","chat_"],["flush_seconds","저장 주기(초)","","number"]]};
function formHTML(sec,v){return FIELDS[sec].map(([k,l,ph,t,opts])=>t==="select"?'<label class="fl">'+esc(l)+'<select data-f="'+k+'">'+opts.map(o=>'<option value="'+esc(o[0])+'"'+(o[0]===v[k]?" selected":"")+">"+esc(o[1])+"</option>").join("")+"</select></label>"
  :t==="bool"?'<label class="fl" style="display:flex;gap:8px;align-items:center"><input type="checkbox" data-f="'+k+'"'+(v[k]?" checked":"")+' style="width:auto;margin:0;display:inline">'+esc(l)+"</label>"
  :t==="addr"?'<label class="fl">'+esc(l)+'<span class="addrw"><input data-f="'+k+'" type="password" autocomplete="off" value="'+esc(v[k]??"")+'" placeholder="'+esc(ph||"")+'"><button type="button" class="eye" data-eye title="보기">'+EYE+"</button></span></label>"
  :t==="json"?'<label class="fl">'+esc(l)+'<input data-f="'+k+'" type="text" spellcheck="false" autocomplete="off" value="'+esc(v[k]===undefined?"":JSON.stringify(v[k]))+'" placeholder="'+esc(ph||"")+'" style="font-family:ui-monospace,Menlo,monospace;font-size:13px"></label>'
  :t==="textarea"?'<label class="fl">'+esc(l)+'<textarea data-f="'+k+'">'+esc(v[k]??"")+"</textarea></label>"
  :'<label class="fl">'+esc(l)+'<input data-f="'+k+'" type="'+(t==="password"?"password":t==="number"?"number":"text")+'" step="any" autocomplete="off" value="'+esc(v[k]??"")+'" placeholder="'+esc(ph||"")+'"></label>').join("")}
function formVal(el,sec){const o={};FIELDS[sec].forEach(([k,l,ph,t])=>{const x=el.querySelector('[data-f="'+k+'"]');
  if(t==="json"){const v=x.value.trim();if(!v)return;try{o[k]=JSON.parse(v)}catch(e){throw new Error(l+": JSON 형식 오류")}return}
  o[k]=t==="bool"?x.checked:t==="number"?(x.value===""?null:+x.value):x.value.trim()});return o}
const EYE='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z"/><circle cx="12" cy="12" r="3"/></svg>';
const EYE_OFF='<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 3l18 18"/><path d="M10.6 5.1A10 10 0 0 1 12 5c6.5 0 10 7 10 7a17 17 0 0 1-3.2 4.2M6.6 6.6C3.9 8.4 2 12 2 12s3.5 7 10 7c1.6 0 3-.4 4.3-1"/><path d="M9.9 9.9a3 3 0 0 0 4.2 4.2"/></svg>';
document.addEventListener("click",e=>{const b=e.target.closest("[data-eye]");if(!b)return;e.preventDefault();const i=b.previousElementSibling;const show=i.type==="password";i.type=show?"text":"password";b.innerHTML=show?EYE_OFF:EYE;b.title=show?"가리기":"보기"});
const resBox=(id,html)=>{$(id).innerHTML=html};
const errHTML=e=>'<div class="err small">'+esc(e.message||e)+"</div>";
async function bindManage(){
  let s;try{s=await api("api/admin/settings")}catch(e){resBox("sllm",errHTML(e));return}
  /* LLM */
  $("sllm").innerHTML=formHTML("llm",s.llm)+'<div class="irow"><button class="btn" id="llmdef">기본 프롬프트로</button><span class="sp"></span><button class="btn" id="llmcdp">CDP 토큰 발급 테스트</button><button class="btn" id="llmmodels">모델 목록 불러오기</button><button class="btn" id="llmtest">연결 테스트</button><button class="btn primary" id="llmsave">저장</button></div><div id="llmres" class="small"></div>';
  const llmF=k=>$("sllm").querySelector('[data-f="'+k+'"]');
  const llmAuthUI=()=>{const cdp=llmF("auth_mode").value==="cdp_access_key";
    llmF("api_key").closest("label").style.display=cdp?"none":"";
    ["cdp_endpoint_url","cdp_access_key_id","cdp_private_key","workload_name"].forEach(k=>{llmF(k).closest("label").style.display=cdp?"":"none"});
    $("llmcdp").style.display=cdp?"":"none"};
  llmF("auth_mode").onchange=llmAuthUI;llmAuthUI();
  $("llmcdp").onclick=async()=>{resBox("llmres",'<span class="spin"></span> 저장된 Access Key로 토큰 발급 중…');try{const r=await api("api/admin/llm/cdp-token",{method:"POST",body:"{}"});
    resBox("llmres",'<div class="kv"><span>✓ CDP 토큰 발급</span><b>'+esc(r.sub||"")+" · 만료 "+esc(r.expires||"-")+"</b></div>")}catch(e){resBox("llmres",errHTML(e))}};
  $("llmmodels").onclick=async()=>{const v=formVal($("sllm"),"llm");resBox("llmres",'<span class="spin"></span> /v1/models 조회 중…');
    try{const r=await api("api/admin/llm/models",{method:"POST",body:JSON.stringify({base_url:v.base_url,api_key:v.api_key,auth_mode:v.auth_mode})});
      resBox("llmres",r.models.length?'<div class="sub">인증: '+esc(r.token)+' · 눌러서 모델 ID에 넣기</div>'+r.models.map(m=>'<button class="btn" data-mid="'+esc(m)+'" style="margin:4px 4px 0 0">'+esc(m)+"</button>").join(""):'<div class="sub">모델 목록을 읽지 못했습니다 (HTTP '+esc(r.status)+", "+esc(r.content_type||"")+'). 응답 내용:</div><pre class="raw">'+esc(r.raw||"(빈 응답)")+"</pre>");
      $("llmres").querySelectorAll("[data-mid]").forEach(b=>b.onclick=()=>{$("sllm").querySelector('[data-f="model"]').value=b.dataset.mid;toast("모델 ID를 넣었습니다. 저장을 누르세요")})}
    catch(e){resBox("llmres",errHTML(e))}};
  $("llmdef").onclick=()=>{$("sllm").querySelector('[data-f="system_prompt"]').value=s.defaults.system_prompt};
  $("llmsave").onclick=async()=>{try{await api("api/admin/settings/llm",{method:"PUT",body:JSON.stringify(formVal($("sllm"),"llm"))});toast("LLM 설정을 저장했습니다")}catch(e){toast(e.message)}};
  $("llmtest").onclick=async()=>{resBox("llmres",'<span class="spin"></span> 저장된 설정으로 호출 중…');try{const r=await api("api/admin/test/llm",{method:"POST",body:"{}"});resBox("llmres",'<div class="kv"><span>✓ '+esc(r.model||"")+"</span><b>"+esc(r.answer)+"</b></div>")}catch(e){resBox("llmres",errHTML(e))}};
  /* MCP: 설정 스크립트 전체를 붙여 넣고 저장. 아래 목록은 저장된 내용을 보여 주고 연결을 시험합니다 */
  let MCPS=s.mcp_servers||[];const TPL=s.mcp_templates||{};
  $("smcp").innerHTML='<div class="sub">다른 곳에서 복사한 MCP 설정(<code>mcpServers</code> JSON)을 <b>통째로 붙여 넣고 저장</b>하면 됩니다. 아래 칸이 지금 적용된 전체 설정입니다.</div>'+
    '<div class="irow" style="margin:10px 0 6px"><span class="sub">예시 넣기</span><button class="btn" data-tpl="knox">Knox 토큰</button><button class="btn" data-tpl="kerberos">Kerberos</button><button class="btn" data-tpl="http">외부 HTTP 서버</button><span class="sp"></span><button class="btn" id="mcpcopy">전체 복사</button></div>'+
    '<textarea id="mcptext" spellcheck="false" aria-label="MCP 설정 스크립트"></textarea>'+
    '<div class="irow"><button class="btn" id="mcprevert">되돌리기</button><span class="sp"></span><button class="btn primary" id="mcpsave">저장</button></div><div id="mcpmsg" class="small"></div>'+
    '<details class="mini"><summary>작성 방법</summary><div class="sub" style="line-height:1.8"><b>auth</b>: <code>knox</code>(내 Knox 토큰) · <code>kerberos</code>(내 Kerberos 티켓, command 방식만) · <code>none</code>(내 인증을 보내지 않음). 적지 않으면 통합 MCP(mcp_server.py)는 knox, 그 밖의 서버는 none입니다.<br>'+
    'Knox와 Kerberos 서버를 함께 켜 두면 사용자가 <b>내 인증</b>에서 하나를 고릅니다. Kerberos 서버의 <b>env</b>에는 Knox가 아닌 서비스 직접 주소를 넣으세요.<br>'+
    'env에 적지 않은 주소는 \'서비스 주소\' 탭 값을 씁니다(knox만). 잠시 끄려면 <code>"disabled": true</code>, 비밀값은 <code>${환경변수이름}</code>으로 적으세요.</div></details>'+
    '<div id="mcplist" style="margin-top:14px"></div><div id="mcpres"></div>'+
    '<div class="pinst" style="margin-top:14px"><b>도구 실행 테스트 (내 인증으로 실제 실행)</b><div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:6px">'+
    '<select id="ttsrv" class="btn" aria-label="MCP 서버"></select><input id="tttool" class="btn" style="flex:1;min-width:180px;text-align:left" value="impala_list_databases" placeholder="도구 이름">'+
    '<input id="ttargs" class="btn" style="flex:2;min-width:200px;text-align:left" value="{}" placeholder=\'인자 JSON (예: {"database":"default"})\'><button class="btn primary" id="ttrun">실행</button></div><div id="ttres"></div></div>';
  const target=x=>(x.transport||"http")==="stdio"?[x.command||"python",...(x.args||[])].join(" "):(x.url||"");
  const AUTHN={knox:"🔑 Knox 토큰",kerberos:"🎫 Kerberos",none:"보내지 않음",knox_optional:"Knox (있으면)"};
  let savedText=s.mcp_text||"";$("mcptext").value=savedText;
  function renderMcp(){
    $("ttsrv").innerHTML=MCPS.map(x=>"<option>"+esc(x.name)+"</option>").join("");
    $("mcplist").innerHTML=MCPS.length?'<div class="tbl"><table class="mcptbl"><thead><tr><th>이름</th><th>대상</th><th>인증</th><th>상태</th><th></th></tr></thead><tbody>'+
      MCPS.map(x=>'<tr><td><b>'+esc(x.name)+'</b></td><td style="word-break:break-all">'+esc(target(x))+"</td><td>"+esc(AUTHN[x.auth]||x.auth||"")+"</td><td>"+(x.enabled===false?'<span class="badge">꺼짐</span>':'<span class="badge">사용</span>')+'</td><td style="white-space:nowrap"><button class="btn" data-mtest="'+esc(x.name)+'">연결 테스트</button></td></tr>').join("")+"</tbody></table></div>"
      :'<div class="empty" style="padding:12px 0">등록된 MCP 서버가 없습니다. 위 칸에 설정을 붙여 넣고 저장하세요.</div>';
  }
  /* 예시는 지금 칸의 mcpServers에 더합니다. 칸을 읽을 수 없으면 바꿔도 되는지 묻습니다 */
  $("smcp").querySelectorAll("[data-tpl]").forEach(b=>b.onclick=()=>{const add=JSON.parse(TPL[b.dataset.tpl]);let d;
    try{d=JSON.parse($("mcptext").value.trim()||"{}")}catch(e){if(!confirm("지금 칸의 내용은 JSON으로 읽을 수 없습니다. 예시로 바꿀까요?"))return;d={}}
    const m=d.mcpServers||(d.mcpServers={});for(const [n,v] of Object.entries(add.mcpServers)){let k=n,i=2;while(m[k])k=n+"_"+i++;m[k]=v}
    $("mcptext").value=JSON.stringify(d,null,2);$("mcptext").scrollTop=1e6;resBox("mcpmsg",'<div class="sub">예시를 넣었습니다. &lt; &gt; 자리를 실제 값으로 바꾼 뒤 저장하세요.</div>')});
  $("mcpcopy").onclick=async()=>{try{await navigator.clipboard.writeText($("mcptext").value)}catch(e){$("mcptext").select();document.execCommand("copy")}toast("전체 설정을 복사했습니다")};
  $("mcprevert").onclick=()=>{$("mcptext").value=savedText;resBox("mcpmsg","")};
  $("mcpsave").onclick=async()=>{try{const r=await api("api/admin/settings/mcp_servers",{method:"PUT",body:JSON.stringify({text:$("mcptext").value})});
    MCPS=r.servers;s.mcp_servers=r.servers;savedText=r.text;$("mcptext").value=r.text;resBox("mcpmsg",'<div class="sub">✓ 저장했습니다. MCP 서버 '+MCPS.length+"개 · 다음 질문부터 적용됩니다</div>");renderMcp();loadKnox()}
    catch(e){resBox("mcpmsg",errHTML(e))}};
  $("mcplist").onclick=async e=>{const b=e.target.closest("[data-mtest]");if(!b)return;resBox("mcpres",'<span class="spin"></span> 저장된 설정과 내 인증으로 연결 중…');
    try{const r=await api("api/admin/test/mcp",{method:"POST",body:JSON.stringify({name:b.dataset.mtest})});resBox("mcpres",(r.warn?'<div class="err small">'+esc(r.warn)+"</div>":"")+'<div class="sub">✓ '+esc(b.dataset.mtest)+" · 도구 "+r.tools.length+"개</div>"+tableHTML(["name","description"],r.tools))}catch(err){resBox("mcpres",errHTML(err))}};
  $("ttrun").onclick=async()=>{let args;try{args=JSON.parse($("ttargs").value||"{}")}catch(e){return toast("인자 JSON 형식 오류")}
    resBox("ttres",'<span class="spin"></span> 실행 중…');
    try{const r=await api("api/admin/test/tool",{method:"POST",body:JSON.stringify({server:$("ttsrv").value,tool:$("tttool").value.trim(),args})});
      const res=r.result||{};resBox("ttres",(r.ok&&!res.error?'<div class="sub">✓ 성공</div>':'<div class="err small">✕ '+esc(res.error||"도구 오류")+"</div>")+((res.previews||[]).map(compactTable).join(""))+(res.text?'<pre class="raw">'+esc(res.text)+"</pre>":""))}
    catch(e){resBox("ttres",errHTML(e))}};
  renderMcp();
  /* 온톨로지 */
  $("sonto").innerHTML=formHTML("atlas_ctx",s.atlas_ctx||{})+'<div class="irow"><span class="sp"></span><button class="btn" id="ontoprev">내 권한으로 미리 읽어 보기</button><button class="btn primary" id="ontosave">저장</button></div><div id="ontores"></div>';
  $("ontosave").onclick=async()=>{try{await api("api/admin/settings/atlas_ctx",{method:"PUT",body:JSON.stringify(formVal($("sonto"),"atlas_ctx"))});toast("저장했습니다. 새로 시작하는 대화부터 적용됩니다")}catch(e){toast(e.message)}};
  $("ontoprev").onclick=async()=>{resBox("ontores",'<span class="spin"></span> 저장된 설정으로 Atlas를 읽는 중…');try{const r=await api("api/admin/ontology/preview",{method:"POST",body:"{}"}),st=r.stats;
    resBox("ontores",'<div class="sub" style="margin:6px 0">'+st.sec+"초 · 업무 지시 "+st.instructions+" · 용어 "+st.terms+" · 태그 "+st.tags+" · 테이블 "+st.tables+" · 컬럼 "+st.columns+" · "+st.chars.toLocaleString()+"자</div>"+
      ((st.errors||[]).length?'<div class="err small">'+st.errors.map(esc).join("<br>")+"</div>":"")+'<pre class="raw" style="max-height:420px">'+esc(r.text||"(읽은 내용이 없습니다. 태그 조건이나 엔터티 종류를 확인하세요)")+"</pre>")}catch(e){resBox("ontores",errHTML(e))}};
  /* 서비스 주소 */
  $("ssvc").innerHTML=formHTML("services",s.services)+'<div class="irow"><span class="sp"></span><button class="btn" id="svctest">연결 점검</button><button class="btn" id="svcmcp">MCP 도구 확인</button><button class="btn primary" id="svcsave">저장</button></div><div id="svcres"></div>';
  $("svcsave").onclick=async()=>{try{await api("api/admin/settings/services",{method:"PUT",body:JSON.stringify(formVal($("ssvc"),"services"))});toast("서비스 주소를 저장했습니다. 다음 질문부터 적용됩니다 (재시작 불필요)")}catch(e){toast(e.message)}};
  $("svctest").onclick=()=>{$("eptest").click();showMg("knox")};
  $("svcmcp").onclick=async()=>{resBox("svcres",'<span class="spin"></span> 저장된 주소로 MCP를 띄워 도구 목록을 확인 중…');try{const name=(s.mcp_servers.find(x=>(x.transport||"")==="stdio")||s.mcp_servers[0]||{}).name;
    const r=await api("api/admin/test/mcp",{method:"POST",body:JSON.stringify({name})});resBox("svcres",'<div class="sub">✓ '+esc(name)+" · 도구 "+r.tools.length+"개</div>"+tableHTML(["name","description"],r.tools))}catch(e){resBox("svcres",errHTML(e))}};
  /* Knox */
  $("sknox").innerHTML='<div class="sub">로그인 사용자 계정으로 Knox 토큰을 자동 발급합니다: ① 브라우저가 보낸 KnoxSSO 쿠키 → ② 서비스 계정 doAs 대리 발급 → ③ 둘 다 안 되면 사용자가 비밀번호를 한 번 입력. 비밀번호는 저장하지 않습니다.</div>'+formHTML("knox",s.knox)+
    '<div class="irow"><span class="sp"></span><button class="btn" id="eptest">연결 점검 (Knox·Atlas·Ranger·OpenSearch·Impala)</button><button class="btn primary" id="knoxsave">저장</button></div><div id="epres"></div>';
  $("knoxsave").onclick=async()=>{try{await api("api/admin/settings/knox",{method:"PUT",body:JSON.stringify(formVal($("sknox"),"knox"))});toast("Knox 설정을 저장했습니다")}catch(e){toast(e.message)}};
  $("eptest").onclick=async()=>{resBox("epres",'<span class="spin"></span> 앱 컨테이너에서 접속 확인 중…');try{const r=await api("api/admin/test/endpoints",{method:"POST",body:"{}"});
    resBox("epres",tableHTML(["서비스","주소","결과"],r.map(x=>({"서비스":x.name,"주소":x.url||"-","결과":(x.ok?"✓ ":x.url?"✕ ":"")+x.result}))))}catch(e){resBox("epres",errHTML(e))}};
  /* Iceberg */
  const st=s.iceberg_status||{};
  $("sice").innerHTML='<div class="sub">대화 이벤트·질문/답변·지시문 버전을 Impala로 Iceberg 테이블(<code>&lt;db&gt;.&lt;접두어&gt;turns</code> / <code>conversations</code> / <code>instructions</code>)에 추가합니다. 로컬 JSON 기록은 그대로 유지됩니다.</div>'+formHTML("iceberg",s.iceberg)+
    '<div class="irow"><span>'+(st.last_ok?"마지막 저장 "+esc(st.last_ok)+" · ":"")+"저장 "+(st.written||0)+"건 · 대기 "+(st.pending||0)+"건"+(st.last_error?' · <span class="err">'+esc(st.last_error)+"</span>":"")+
    '</span><span class="sp"></span><button class="btn" id="icesetup">연결 확인·테이블 만들기</button><button class="btn" id="iceflush">대기 건 지금 저장</button><button class="btn" id="icerecent">최근 이력 보기</button><button class="btn primary" id="icesave">저장</button></div><div id="iceres"></div>';
  $("icesave").onclick=async()=>{try{await api("api/admin/settings/iceberg",{method:"PUT",body:JSON.stringify(formVal($("sice"),"iceberg"))});toast("Iceberg 설정을 저장했습니다")}catch(e){toast(e.message)}};
  $("icesetup").onclick=async()=>{resBox("iceres",'<span class="spin"></span> 저장된 설정으로 연결 중…');try{const r=await api("api/admin/iceberg/setup",{method:"POST",body:"{}"});resBox("iceres",'<div class="sub">✓ 준비된 테이블: '+r.tables.map(t=>"<code>"+esc(t)+"</code>").join(", ")+"</div>")}catch(e){resBox("iceres",errHTML(e))}};
  $("iceflush").onclick=async()=>{resBox("iceres",'<span class="spin"></span>');try{const r=await api("api/admin/iceberg/flush",{method:"POST",body:"{}"});resBox("iceres",'<div class="sub">✓ '+r.written+"건 저장</div>")}catch(e){resBox("iceres",errHTML(e))}};
  $("icerecent").onclick=async()=>{resBox("iceres",'<span class="spin"></span>');try{const r=await api("api/admin/iceberg/recent");resBox("iceres",r.rows.length?tableHTML(r.columns,r.rows):'<div class="sub">아직 저장된 이력이 없습니다.</div>')}catch(e){resBox("iceres",errHTML(e))}};
}
function bindInstrHist(){
  $("ihistbtn").onclick=async()=>{resBox("ihist",'<span class="spin"></span>');
    try{const r=await api("api/admin/instructions/history");
      resBox("ihist",r.rows.length?'<div class="tbl"><table><thead><tr><th>시각</th><th>범위</th><th>프로젝트</th><th>변경자</th><th>작업</th><th>글자</th><th>미리보기</th><th></th></tr></thead><tbody>'+
        r.rows.map(x=>"<tr><td>"+esc(x.event_time)+"</td><td>"+(x.scope==="global"?"전체":"프로젝트")+"</td><td>"+esc(x.project_name||"-")+"</td><td>"+esc(x.updated_by)+"</td><td>"+esc(x.action)+'</td><td class="num">'+esc(x.chars)+"</td><td>"+esc(x.preview||"")+"</td><td>"+(x.scope==="global"&&x.action!=="delete"?'<button class="btn" data-iver="'+esc(x.version_id)+'">불러오기</button>':"")+"</td></tr>").join("")+"</tbody></table></div>"
        :'<div class="sub">저장된 버전이 없습니다. Iceberg 설정을 켜고 지시문을 저장하면 버전이 쌓입니다.</div>');
      $("ihist").querySelectorAll("[data-iver]").forEach(b=>b.onclick=async()=>{try{const v=await api("api/admin/instructions/history?version="+b.dataset.iver);if(v.rows[0]){$("itext").value=v.rows[0].content||"";instrInfo();toast("이 버전을 불러왔습니다. 저장을 누르면 복원됩니다")}}catch(e){toast(e.message)}});
    }catch(e){resBox("ihist",errHTML(e))}};
}

/* ---------- 관리자: 전체 채팅 기록 ---------- */
let adminFilter={user:"",q:""};
const INSTR_HTML='<div class="ib">'+
    '<textarea id="itext" placeholder="# 업무 지시문\n- 금액은 억 원 단위로 표시\n- 기준일은 체결일\n- 결과 컬럼 이름은 한글로"></textarea>'+
    '<div class="irow"><span id="iinfo"></span><span class="sp"></span><button class="btn" id="ifile">md 파일 불러오기</button><button class="btn" id="idl">md로 받기</button><button class="btn primary" id="isave">저장</button></div>'+
    '<div class="irow">파일 위치: <code id="ipath"></code><span class="sp"></span><button class="btn" id="ihistbtn">버전 이력 (Iceberg)</button></div><div id="ihist"></div></div>';
let adminBack=()=>openAdmin();
async function openAdmin(pane){
  const inManage=!!(pane&&pane.nodeType);  // 관리 > 채팅 기록 탭 안에 그릴 때
  if(!inManage){$("view").innerHTML="";stopPolling();adminMode=true;cur=null;curProject=null;setComposer(false);renderConvs();renderProjectChip();adminBack=()=>openAdmin()}
  if(!CFG.isAdmin)adminFilter.user=USER;
  (inManage?pane:$("view")).innerHTML=(inManage?'<div class="admin">':'<div class="thread admin"><div class="ahead"><h2>'+(CFG.isAdmin?"전체 채팅 기록":"내 채팅 기록")+"</h2>"+(CFG.isAdmin?'<span class="badge">관리자</span>':"")+"</div>")+
    (!CFG.isAdmin||inManage?"":'<details class="instr"><summary>📄 업무 지시문 (모든 사용자의 모든 질문에 시스템 지시로 전달)</summary>'+INSTR_HTML+'</details>')+
    '<div class="afilter"><select id="auser"'+(CFG.isAdmin?"":' style="display:none"')+'><option value="">모든 사용자</option></select><input id="aq" placeholder="제목·질문 검색" value="'+esc(adminFilter.q)+'"></div>'+
    '<div class="abar"><span id="astats" class="sub"></span><span style="flex:1"></span><button class="btn danger" id="adel" disabled>선택 삭제</button></div><div id="alist"><span class="spin"></span></div></div>';
  try{
    const users=await api("api/admin/users");
    $("auser").innerHTML='<option value="">모든 사용자 ('+users.length+"명)</option>"+users.map(u=>'<option value="'+esc(u.user)+'"'+(u.user===adminFilter.user?" selected":"")+">"+esc(u.user)+" · 채팅 "+u.conversations+" · 질문 "+u.questions+"</option>").join("");
  }catch(e){$("alist").innerHTML='<div class="err">'+esc(e.message)+"</div>";return}
  if(CFG.isAdmin&&!inManage){bindInstr();bindInstrHist()}
  $("auser").onchange=()=>{adminFilter.user=$("auser").value;loadAdminList()};
  let tmr;$("aq").oninput=()=>{clearTimeout(tmr);tmr=setTimeout(()=>{adminFilter.q=$("aq").value;loadAdminList()},300)};
  loadAdminList();
}
async function loadAdminList(){
  try{
    const rows=await api("api/admin/conversations?user="+encodeURIComponent(adminFilter.user)+"&q="+encodeURIComponent(adminFilter.q));
    $("astats").textContent="채팅 "+rows.length+"개"+(rows.length>=500?" (최근 500개만 표시)":"");
    const mineN=rows.filter(r=>r.user===USER).length;
    $("alist").innerHTML=rows.length?'<div class="tbl"><table class="atable"><thead><tr><th class="ck">'+(mineN?'<input type="checkbox" id="ackall" title="내 채팅 모두 선택">':"")+'</th><th>사용자</th><th>제목</th><th>프로젝트</th><th>질문</th><th>토큰</th><th>비용</th><th>최근</th><th></th></tr></thead><tbody>'+
      rows.map(r=>{const mine=r.user===USER;return '<tr data-u="'+esc(r.user)+'" data-id="'+r.id+'"><td class="ck">'+(mine?'<input type="checkbox" class="ack" value="'+r.id+'">':"")+"</td><td>"+esc(r.user)+"</td><td>"+esc(r.title)+"</td><td>"+(r.project?esc(r.project):'<span class="sub">-</span>')+'</td><td class="num">'+r.questions+(r.failed?' <span class="err">('+r.failed+" 실패)</span>":"")+'</td><td class="num">'+(r.tokens?r.tokens.toLocaleString():"-")+'</td><td class="num">'+(r.cost?fmtCost(r.cost):"-")+"</td><td>"+new Date((r.updated||0)*1000).toLocaleString(LOCALE)+'</td><td class="ck">'+(mine?'<button class="rowdel" data-del="'+r.id+'" title="이 채팅 삭제">🗑</button>':"")+"</td></tr>"}).join("")+"</tbody></table></div>"
      :'<div class="empty" style="padding:20px 0">조건에 맞는 채팅이 없습니다.</div>';
    $("alist").querySelectorAll("tr[data-id]").forEach(tr=>tr.onclick=e=>{if(e.target.closest(".ck"))return;openAdminConv(tr.dataset.u,tr.dataset.id)});
    const sel=()=>[...$("alist").querySelectorAll(".ack:checked")].map(x=>x.value);
    const upd=()=>{const n=sel().length;$("adel").disabled=!n;$("adel").textContent=n?"선택 삭제 ("+n+"개)":"선택 삭제"};
    $("alist").querySelectorAll(".ack").forEach(x=>x.onchange=upd);
    if($("ackall"))$("ackall").onchange=e=>{$("alist").querySelectorAll(".ack").forEach(x=>x.checked=e.target.checked);upd()};
    $("alist").querySelectorAll(".rowdel").forEach(b=>b.onclick=()=>deleteChats([b.dataset.del]));
    $("adel").onclick=()=>deleteChats(sel());upd();
  }catch(e){$("alist").innerHTML='<div class="err">'+esc(e.message)+"</div>"}
}
async function deleteChats(ids){
  if(!ids.length)return;
  if(!confirm(ids.length===1?"이 채팅을 삭제할까요? 되돌릴 수 없습니다.":"선택한 채팅 "+ids.length+"개를 삭제할까요? 되돌릴 수 없습니다."))return;
  try{
    const r=await api("api/conversations/delete",{method:"POST",body:JSON.stringify({ids})});
    if(cur&&ids.includes(cur.id))cur=null;
    toast("채팅 "+r.deleted+"개를 삭제했습니다");await loadConvs();loadAdminList();
  }catch(e){toast(e.message)}
}
async function openAdminConv(owner,id){
  try{
    const c=await api("api/admin/conversations/"+encodeURIComponent(owner)+"/"+id);admCtx={owner,conv:id};
    $("view").innerHTML='<div class="thread"><div class="rbanner"><button class="link" id="aback">← '+(CFG.isAdmin?"전체":"내")+' 채팅 기록</button><span>'+(c.owner!==USER?"관리자 보기 · ":"")+"<b>"+esc(c.owner)+"</b>님의 채팅"+(c.project?" · 📁 "+esc(c.project):"")+' · 읽기 전용</span></div><h3 style="margin:14px 0 0">'+esc(c.title)+"</h3>"+
      c.turns.map(t=>userBubble(t)+'<div class="a">'+assistantInner(t).replace('<span class="actions">','<span class="actions" style="display:none">')+"</div>").join("")+"</div>";
    $("aback").onclick=()=>adminBack();bindTurns();$("scroll").scrollTop=0;
  }catch(e){toast(e.message)}
}
$("adminbtn").onclick=()=>openAdmin();
$("knoxnav").onclick=openKnox;
const MG_TABS=[["llm","⚙ 모델 엔드포인트"],["mcp","🔌 MCP 서버"],["svc","🌐 서비스 주소"],["onto","🧭 온톨로지"],["knox","🔑 Knox 토큰 발급"],["ice","🧊 Iceberg 이력"],["instr","📄 업무 지시문"],["chats","💬 채팅 기록"]];
let mgTab=(()=>{try{return localStorage.getItem("mgTab")||"llm"}catch(e){return "llm"}})();
const mgSec=(k,title,desc,inner)=>'<section data-pane="'+k+'" hidden><h3>'+title+"</h3>"+(desc?'<div class="sub">'+desc+"</div>":"")+inner+"</section>";
const mgBox=id=>'<details class="instr" open><summary></summary><div class="ib" id="'+id+'"><span class="spin"></span></div></details>';
function openManage(tab){
  if(!CFG.isAdmin)return toast("관리자만 볼 수 있습니다");
  if(typeof tab==="string")mgTab=tab;
  stopPolling();adminMode=true;cur=null;curProject=null;setComposer(false);
  $("view").innerHTML='<div class="thread admin manage"><div class="ahead">'+MI.settings.replace('width="16" height="16"','width="22" height="22"')+'<h2>관리자 설정</h2></div><div class="mgwrap"><nav class="mgtabs">'+
    MG_TABS.map(([k,l])=>'<button class="mgtab" data-mg="'+k+'">'+l+"</button>").join("")+'</nav><div class="mgpane">'+
    mgSec("llm","모델 엔드포인트","Cloudera AI Inference의 OpenAI 호환 엔드포인트. 저장하면 다음 질문부터 바로 적용됩니다.",mgBox("sllm"))+
    mgSec("mcp","MCP 서버","설정 스크립트를 그대로 붙여 넣어 MCP 서버를 등록합니다. 등록한 서버의 도구를 LLM에 알려 줍니다.",mgBox("smcp"))+
    mgSec("svc","서비스 주소","통합 MCP(stdio)를 Knox 토큰으로 쓸 때의 기본 CDP 서비스 주소입니다. MCP 설정의 env에 적은 주소가 먼저이고, Kerberos 서버는 env의 주소만 씁니다. 질문할 때마다 MCP를 새로 띄우며 이 값을 넘기므로 앱을 재시작하지 않아도 됩니다.",mgBox("ssvc"))+
    mgSec("onto","온톨로지 (Atlas)","로그인 후 첫 질문에서 Atlas의 분류 태그·용어집·태그된 테이블/컬럼을 한 번 읽어, 로그아웃할 때까지(최대 보관 시간) 모든 대화의 LLM 지시에 넣습니다. 이름에 업무 지시 표지어가 들어간 분류/용어는 '업무 지시'로 따로 넣습니다.",mgBox("sonto"))+
    mgSec("knox","Knox 토큰 발급","로그인 사용자 계정으로 Knox 토큰을 발급하는 방법과 연결 점검.",mgBox("sknox"))+
    mgSec("ice","Iceberg 채팅 이력","질문·답변, 대화 이벤트, 지시문 버전을 Iceberg 테이블에 쌓습니다.",mgBox("sice"))+
    mgSec("instr","업무 지시문","모든 사용자의 모든 질문에 시스템 지시로 전달됩니다.",'<details class="instr" open><summary></summary>'+INSTR_HTML+"</details>")+
    mgSec("chats","채팅 기록","모든 사용자의 채팅을 읽기 전용으로 봅니다.",'<div id="schats"></div>')+"</div></div></div>";
  $("view").querySelectorAll(".mgtab").forEach(b=>b.onclick=()=>showMg(b.dataset.mg));
  renderConvs();renderProjectChip();bindManage();bindInstr();bindInstrHist();showMg(mgTab);
}
function showMg(k){
  mgTab=k;try{localStorage.setItem("mgTab",k)}catch(e){}
  $("view").querySelectorAll(".mgtab").forEach(b=>b.classList.toggle("on",b.dataset.mg===k));
  $("view").querySelectorAll("[data-pane]").forEach(p=>p.hidden=p.dataset.pane!==k);
  if(k==="chats"&&$("schats")&&!$("schats").dataset.loaded){$("schats").dataset.loaded="1";openAdmin($("schats")).then(()=>{adminBack=()=>openManage("chats")})}
  $("scroll").scrollTop=0;
}
$("managebtn").onclick=openManage;  // 사이드바에는 보이지 않고, 이름 메뉴의 '관리자 설정'으로만 엽니다
$("mename").style.cursor="pointer";
const TESTING=CFG.realUser&&CFG.realUser!==USER;
const testStart=async name=>{try{const r=await api("api/test-user/start",{method:"POST",body:JSON.stringify({name})});
  toast(r.knox_copied?"Knox 토큰("+r.knox_copied+")을 복사했습니다":"복사할 내 Knox 토큰이 없어 토큰 없이 시작합니다");setTimeout(()=>location.reload(),700)}catch(e){toast(e.message)}};
const testStop=async()=>{try{await api("api/test-user/stop",{method:"POST",body:"{}"});location.reload()}catch(e){toast(e.message)}};
if(TESTING){$("asbar").style.display="inline-flex";$("asbar").innerHTML='🧪 일반 사용자 테스트 중: <b>'+esc(USER)+'</b> (실제 '+esc(CFG.realUser)+')<button class="btn" id="asstop" style="padding:2px 10px;font-size:12px">원래 계정으로</button>';$("asstop").onclick=testStop}
const MI={settings:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 6h9M17 6h3M4 12h3M11 12h9M4 18h11M19 18h1"/><circle cx="15" cy="6" r="2"/><circle cx="9" cy="12" r="2"/><circle cx="17" cy="18" r="2"/></svg>',
  user:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="8" r="4"/><path d="M4 21a8 8 0 0 1 16 0"/></svg>',
  back:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M9 14 4 9l5-5"/><path d="M4 9h11a5 5 0 0 1 0 10h-3"/></svg>',
  key:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.8-9.8M16 7l3 3M18.5 4.5l2 2"/></svg>',
  logout:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><path d="m16 17 5-5-5-5M21 12H9"/></svg>'};
$("mename").onclick=e=>{e.stopPropagation();popup($("mename"),[
  ...(CFG.isAdmin?[{label:MI.settings+"관리자 설정",run:openManage}]:[]),
  ...(TESTING?[{label:MI.back+"원래 계정("+esc(CFG.realUser)+")으로",run:testStop}]:(CFG.testUsers||[]).map(n=>({label:MI.user+"일반 사용자("+esc(n)+")로 보기",run:()=>testStart(n)}))),
  {label:MI.key+"내 인증 (Knox · Kerberos)",run:openKnox},"-",
  {label:MI.logout+"로그아웃",danger:true,run:()=>{if(confirm("로그아웃할까요?"))location.href=CFG.logoutUrl}}])};
if(!CFG.isAdmin)$("adminbtn").lastChild.textContent="내 채팅 기록";

/* ---------- 대화 그리기 ---------- */
function renderThread(){
  $("view").innerHTML='<div class="thread" id="thread">'+cur.turns.map(turnHTML).join("")+"</div>";
  bindTurns();scrollEnd();
}
function turnHTML(t){
  return userBubble(t)+'<div class="a" id="t-'+t.id+'">'+assistantInner(t)+"</div>";
}
const liveTokens=steps=>steps.filter(s=>s.kind==="llm").reduce((a,s)=>a+(+s.tokens||(+s.in||0)+(+s.out||0)),0);
const TURNS={};
function assistantInner(t){
  const running=t.status==="running";const steps=t.steps||[];
  const nTools=steps.filter(s=>s.kind==="tool").length;
  const dur=t.finished_at&&t.started_at?Math.round(t.finished_at-t.started_at):null;
  const el=running&&t.started_at?Math.max(0,Math.round(Date.now()/1000-t.started_at)):0;
  let label=running?'<span class="spin"></span><span class="shimmer">'+esc(currentLabel(steps))+'</span><span class="elapsed'+(el>CFG.timeoutSec*0.75?" warn":"")+'">'+el+"초 / "+CFG.timeoutSec+"초"+(liveTokens(steps)?" · 토큰 "+liveTokens(steps).toLocaleString():"")+"</span>":
    (t.status==="completed"?"✓ ":t.status==="timeout"?"⏱ 시간 초과 · ":"⚠ ")+"실행 과정 · 단계 "+steps.filter(s=>["mcp","task","tool","failed"].includes(s.kind)).length+(nTools?" · 도구 "+nTools+"회":"")+(dur!==null?" · "+dur+"초":"")+(liveTokens(steps)?" · 토큰 "+liveTokens(steps).toLocaleString():"");
  let h='<div class="logo" style="margin-top:2px">{{LOGO}}</div><div class="body">';
  TURNS[t.id]={t,label};
  const info=running?'<span class="stinfo'+(el>CFG.timeoutSec*0.75?" warn":"")+'">'+el+"초"+(liveTokens(steps)?" · 토큰 "+liveTokens(steps).toLocaleString():"")+"</span>":"";
  if(running||steps.length)h+='<div class="stepper" data-turn="'+t.id+'">'+stepperHTML(steps,running)+info+'</div><div class="stpanel" id="sp-'+t.id+'" hidden></div>';
  const rv=!running&&t.status==="completed"?resultView(t):"";
  if(t.thoughts&&!rv)h+='<details class="box"><summary>💭 생각 과정</summary><div class="thoughts">'+esc(t.thoughts)+"</div></details>";
  if(!running){
    h+=rv||'<div class="md'+(t.status==="completed"?"":" err")+'">'+md(t.answer||"")+"</div>";
    const files=[...new Set(steps.flatMap(s=>s.files||[]))];
    if(CFG.showFiles&&files.length)h+='<div class="files">'+files.map(fileChip).join("")+"</div>";
    h+=footHTML(t);
  }
  return h+"</div>";
}
/* ---------- 결과 화면 통일: 마지막 성공한 SQL 조회의 결과 표 + SQL ---------- */
const RES={};
function lastResult(steps){
  for(let i=steps.length-1;i>=0;i--){
    const s=steps[i],r=s.result||{};
    if(s.kind==="tool"&&s.sql&&!s.failed&&!r.error&&(r.previews||[]).some(p=>p.columns&&p.columns.length))return s;
  }
  return null;
}
function pickAnswer(ans){  // LLM 답변에서 첫 제목, 첫 설명 한 줄, 첫 표, SQL만 골라냅니다
  const out={title:"",desc:"",table:null,sql:""};
  const sq=ans.match(/```sql[^\n]*\n([\s\S]*?)```/i);if(sq)out.sql=sq[1].trim();
  const cs=ans.match(/```csv[^\n]*\n([\s\S]*?)```/i);
  const lines=ans.replace(/```[\s\S]*?```/g,"\n").split("\n");
  const cells=x=>x.trim().replace(/^\||\|$/g,"").split("|").map(c=>c.trim().replace(/\*\*/g,""));
  for(let i=0;i<lines.length;i++){
    const l=lines[i];let m;
    if((m=l.match(/^#{1,4}\s+(.*)/))){if(!out.title)out.title=m[1].replace(/\*\*/g,"").trim();continue}
    if(/^\s*\|.*\|\s*$/.test(l)&&i+1<lines.length&&/^\s*\|?\s*:?-{2,}/.test(lines[i+1])){
      const head=cells(l),body=[];i+=2;
      while(i<lines.length&&/^\s*\|.*\|\s*$/.test(lines[i])){body.push(cells(lines[i]));i++}
      out.table={cols:head,rows:body};break;
    }
    const tl=l.trim();
    if(!out.desc&&tl&&!/^([-*+]|\d+\.)\s|^&gt;|^>/.test(tl)&&!/^\**\s*(SQL|결과)/i.test(tl))out.desc=tl;
  }
  if(!out.table&&cs){const r=parseCSV(cs[1].trim());if(r.length)out.table={cols:r[0],rows:r.slice(1)}}
  return out;
}
function resultView(t){
  const s=lastResult(t.steps||[]),a=pickAnswer(t.answer||"");
  const pv=s?s.result.previews.filter(p=>p.columns&&p.columns.length).pop():null;
  const disp=a.table||(pv?{cols:pv.columns,rows:pv.rows||[]}:null);
  if(!disp)return "";
  const sql=(s&&s.sql)||a.sql;
  // CSV: 화면에 보이는 표. 실제 조회 결과가 더 많으면 조회 결과(워크플로우 CSV 파일이 있으면 그 파일)
  const convId=cur&&!adminMode?cur.id:null;
  const file=convId&&s?((s.files||[]).filter(f=>/\.csv$/i.test(f)).map(f=>String(f).split("/").pop()).pop()||""):"";
  const bigger=pv&&(pv.row_count||0)>disp.rows.length;
  RES[t.id]=bigger?{cols:pv.columns,rows:pv.rows||[],file,convId,name:a.title||t.question}
                  :{cols:disp.cols,rows:disp.rows,file:"",convId,name:a.title||t.question};
  const spec=chartSpec(disp.cols,disp.rows,sql),v=spec?(CHART_VIEW[t.id]||"table"):"table";RES[t.id].spec=spec;
  let h='<div class="md result"><div class="rhead"><h3'+(a.title?"":" data-ui")+'>'+esc(a.title||"결과")+"</h3>"+
        (spec?'<div class="vtabs" data-res="'+t.id+'">'+[["table","표",VI.table],["bar","막대",VI.bar],["line","선",VI.line]].map(([k,l,ic])=>'<button data-v="'+k+'" class="'+(v===k?"on":"")+'" title="'+l+'로 보기">'+ic+l+"</button>").join("")+"</div>":"")+"</div>";
  if(a.desc)h+="<p>"+inline(esc(a.desc))+"</p>";
  h+='<div class="rvtable"'+(v==="table"?"":" hidden")+">"+tableHTML(disp.cols,disp.rows)+'</div><div class="rvchart" id="ch-'+t.id+'"'+(v==="table"?" hidden":"")+">"+(v!=="table"?chartSVG(spec,v):"")+"</div>";
  return h+"</div>";
}
/* ---------- 차트 (인라인 SVG): 검증한 3색 팔레트, 기준선에 붙은 둥근 막대 / 2px 선, 옅은 격자, 툴팁 ---------- */
const CHART_VIEW={};
const VI={table:'<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 10h18M3 15h18M9 4v16"/></svg>',
  bar:'<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M6 20V11M12 20V5M18 20v-7M3 20h18"/></svg>',
  line:'<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M3 17l5-6 4 3 7-8M3 21h18"/></svg>'};
const NUMISH=/^\s*(-?[\d,]*\.?\d+)\s*([^\d\s]{0,3})\s*$/;
const numOf=v=>{const m=NUMISH.exec(String(v??""));return m&&/\d/.test(m[1])?parseFloat(m[1].replace(/,/g,"")):null};
const RANKCOL=/^(순위|순번|번호|rank|ranking|no|rn|row_num)$/i,RATIO=/(율|률|비중|비율|_rate|_ratio|\brate|\bratio)$/i;
function chartSpec(cols,rows,sql){  // 0~1 로 저장된 비율은 %로 바꿉니다. SQL 이 이미 100을 곱했으면 그대로 둡니다
  if(!cols||!rows||rows.length<2||rows.length>400)return null;
  const get=(r,i,c)=>Array.isArray(r)?r[i]:r[c];let num=[],lab=[];
  cols.forEach((c,i)=>{const vals=rows.map(r=>get(r,i,c)),ok=vals.filter(v=>numOf(v)!==null).length;(ok>=0.8*vals.length?num:lab).push([i,c,new Set(vals.map(String)).size])});
  if(!num.length)return null;if(!lab.length){lab=[num[0]];num=num.slice(1)}
  const [li,lc]=lab.reduce((a,b)=>b[2]>a[2]?b:a);
  const series=num.map(([i,c])=>({name:c,unit:(NUMISH.exec(String(get(rows[0],i,c)??""))||[])[2]||"",values:rows.map(r=>numOf(get(r,i,c))??0)})).filter((s,i,a)=>new Set(s.values).size>1&&(!RANKCOL.test(s.name.trim())||a.every(x=>RANKCOL.test(x.name.trim())))).slice(0,3);
  if(!/\*\s*100(\.0+)?\b|\b100(\.0+)?\s*\*/.test(sql||""))series.forEach(s=>{if(!s.unit&&RATIO.test(s.name.trim())&&s.values.every(v=>Math.abs(v)<=1)){s.unit="%";s.values=s.values.map(v=>+(v*100).toPrecision(12))}});
  return series.length?{label:lc,labels:rows.map(r=>String(get(r,li,lc)??"")),series}:null;
}
const niceMax=m=>{if(m<=0)return 1;const p=Math.pow(10,Math.floor(Math.log10(m))),n=m/p;return (n<=1?1:n<=2?2:n<=2.5?2.5:n<=5?5:10)*p};
const fmtV=v=>Math.abs(v)>=1e4?Math.round(v).toLocaleString():(Math.round(v*100)/100).toLocaleString();
function chartSVG(sp,type){
  if(!sp)return "";const n=sp.labels.length,k=sp.series.length,top=s=>Math.max(...s.values.map(Math.abs)),big=sp.series.reduce((a,b)=>top(b)>top(a)?b:a);
  // 크기가 20배 넘게 차이 나는 계열은 오른쪽 축에 그립니다. 두 축의 0은 같은 높이에 둡니다
  const second=sp.series.map(s=>top(s)>0&&top(big)/top(s)>=20&&!(s.unit&&s.unit===big.unit)),dual=second.includes(true),ru=dual&&new Set(sp.series.filter((s,j)=>second[j]).map(s=>s.unit)).size===1?sp.series[second.indexOf(true)].unit:"",lu=sp.series.every((s,j)=>second[j]||s.unit==="%")?"%":"";
  const W=760,H=300,L=56,R=dual?56:16,T=k>1?34:16,B=58,pw=W-L-R,ph=H-T-B;
  const range=b=>{const v=sp.series.filter((s,j)=>second[j]===b).flatMap(s=>s.values);return [Math.min(0,...v),niceMax(Math.max(...v))]};
  let [lo,hi]=range(false),[lo2,hi2]=dual?range(true):[lo,hi];if(dual){const z=Math.max(-lo/(hi-lo),-lo2/(hi2-lo2));lo=-z/(1-z)*hi;lo2=-z/(1-z)*hi2}
  const y=(v,j)=>{const [a,b]=second[j]?[lo2,hi2]:[lo,hi];return T+ph-(v-a)/(b-a||1)*ph},bw=pw/n,x=i=>L+bw*i+bw/2;
  let g="";for(let t=0;t<=4;t++){const v=lo+(hi-lo)*t/4,yy=y(v);g+='<line x1="'+L+'" x2="'+(W-R)+'" y1="'+yy+'" y2="'+yy+'" class="cgrid"/><text x="'+(L-8)+'" y="'+(yy+4)+'" class="cax" text-anchor="end">'+fmtV(v)+lu+"</text>";
    if(dual){const u=lo2+(hi2-lo2)*t/4;g+='<text x="'+(W-R+8)+'" y="'+(yy+4)+'" class="cax" text-anchor="start">'+(Math.abs(u)<1?+u.toPrecision(2):fmtV(u))+esc(ru)+"</text>"}}
  const every=Math.max(1,Math.ceil(n/(pw/64))),rot=sp.labels.some(l=>l.length>6)&&n>6;
  sp.labels.forEach((l,i)=>{if(i%every)return;const t=l.length>14?l.slice(0,13)+"…":l;
    g+=rot?'<text class="cax" text-anchor="end" transform="translate('+x(i)+","+(T+ph+14)+') rotate(-30)">'+esc(t)+"</text>":'<text class="cax" text-anchor="middle" x="'+x(i)+'" y="'+(T+ph+18)+'">'+esc(t)+"</text>"});
  let m="";
  if(type==="bar"){const gw=Math.min(bw*0.72,64*k),w=Math.max(2,(gw-2*(k-1))/k);
    sp.series.forEach((s,j)=>s.values.forEach((v,i)=>{const x0=x(i)-gw/2+j*(w+2),y0=y(Math.max(v,0),j),y1=y(Math.min(v,0),j),h=Math.max(1,y1-y0),r=Math.min(4,w/2,h);
      m+=v>=0?'<path class="cs'+(j+1)+'" d="M'+x0+","+(y0+h)+"V"+(y0+r)+"Q"+x0+","+y0+" "+(x0+r)+","+y0+"H"+(x0+w-r)+"Q"+(x0+w)+","+y0+" "+(x0+w)+","+(y0+r)+"V"+(y0+h)+'Z"/>'
        :'<rect class="cs'+(j+1)+'" x="'+x0+'" y="'+y0+'" width="'+w+'" height="'+h+'"/>'}))}
  else sp.series.forEach((s,j)=>{m+='<polyline class="cl'+(j+1)+'" fill="none" points="'+s.values.map((v,i)=>x(i)+","+y(v,j)).join(" ")+'"/>';
    if(n<=40)m+=s.values.map((v,i)=>'<circle class="cs'+(j+1)+' cdot" cx="'+x(i)+'" cy="'+y(v,j)+'" r="4"/>').join("")});
  const base='<line x1="'+L+'" x2="'+(W-R)+'" y1="'+y(0)+'" y2="'+y(0)+'" class="cbase"/>';
  const hits=sp.labels.map((l,i)=>'<rect class="chit" data-i="'+i+'" x="'+(L+bw*i)+'" y="'+T+'" width="'+bw+'" height="'+ph+'"/>').join("");
  const legend=k>1?'<g>'+sp.series.map((s,j)=>'<rect class="cs'+(j+1)+'" x="'+(L+j*170)+'" y="6" width="12" height="12" rx="3"/><text class="clg" x="'+(L+j*170+18)+'" y="16" data-name="'+esc(s.name)+'">'+esc(s.name)+(second[j]?(LANG==="en"?" (right axis)":" (오른쪽 축)"):"")+"</text>").join("")+"</g>"
    :'<text class="clg" x="'+L+'" y="'+(T-4)+'">'+esc(sp.series[0].name)+"</text>";
  return '<div class="cwrap" data-spec="'+esc(JSON.stringify({labels:sp.labels,series:sp.series.map(s=>({name:s.name,unit:s.unit,values:s.values}))}))+'"><svg viewBox="0 0 '+W+" "+H+'" role="img" aria-label="'+esc(sp.series.map(s=>s.name).join(", "))+" 차트\">"+legend+g+m+base+'<line class="cx" y1="'+T+'" y2="'+(T+ph)+'" x1="-999" x2="-999"/>'+hits+'</svg><div class="ctip" hidden></div></div>';
}
document.addEventListener("click",e=>{const b=e.target.closest(".vtabs [data-v]");if(!b)return;const id=b.closest(".vtabs").dataset.res,v=b.dataset.v,r=RES[id];CHART_VIEW[id]=v;
  b.parentNode.querySelectorAll("button").forEach(x=>x.classList.toggle("on",x===b));const box=b.closest(".result");
  box.querySelector(".rvtable").hidden=v!=="table";const ch=box.querySelector(".rvchart");ch.hidden=v==="table";if(v!=="table"&&r&&r.spec)ch.innerHTML=chartSVG(r.spec,v)});
document.addEventListener("mousemove",e=>{const h=e.target.closest&&e.target.closest(".chit");const w=e.target.closest&&e.target.closest(".cwrap");
  document.querySelectorAll(".cwrap .ctip").forEach(t=>{if(!w||t.parentNode!==w)t.hidden=true});if(!w)return;const tip=w.querySelector(".ctip"),cx=w.querySelector(".cx");
  if(!h){tip.hidden=true;cx.setAttribute("x1",-999);cx.setAttribute("x2",-999);return}
  const sp=JSON.parse(w.dataset.spec),i=+h.dataset.i,mx=+h.getAttribute("x")+ +h.getAttribute("width")/2;cx.setAttribute("x1",mx);cx.setAttribute("x2",mx);
  tip.innerHTML="<b>"+esc(sp.labels[i])+"</b>"+sp.series.map((s,j)=>'<div><i class="cs'+(j+1)+'"></i>'+esc(s.name)+" <b>"+fmtV(s.values[i])+esc(s.unit||"")+"</b></div>").join("");
  const r=w.getBoundingClientRect();tip.hidden=false;tip.style.left=Math.min(e.clientX-r.left+14,r.width-tip.offsetWidth-4)+"px";tip.style.top=Math.max(0,e.clientY-r.top-tip.offsetHeight-10)+"px"});
const csvCell=v=>{if(v===null||v===undefined)return "";const s=String(v);return /[",\n\r]/.test(s)?'"'+s.replace(/"/g,'""')+'"':s};
function saveBlob(blob,name){const a=document.createElement("a");a.href=URL.createObjectURL(blob);a.download=name;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove()},1000)}
async function downloadResult(key){
  const r=RES[key];if(!r)return;
  const base=(String(r.name||"결과").replace(/[\\/:*?"<>|\s]+/g,"_").slice(0,40)||"결과");
  if(r.file&&r.convId){  // 워크플로우가 만든 전체 CSV 파일이 있으면 그것을 받습니다
    try{const res=await fetch("api/conversations/"+r.convId+"/files/"+encodeURIComponent(r.file));
      if(res.ok){saveBlob(await res.blob(),base+".csv");return}}catch(e){}
  }
  const txt="﻿"+[r.cols.map(csvCell).join(","),...r.rows.map(row=>r.cols.map((c,i)=>csvCell(Array.isArray(row)?row[i]:row[c])).join(","))].join("\r\n");
  saveBlob(new Blob([txt],{type:"text/csv;charset=utf-8"}),base+".csv");
}
document.addEventListener("click",async e=>{if(!e.target.closest("[data-ontoreset]")||!cur)return;
  try{await api("api/conversations/"+cur.id+"/ontology/reset",{method:"POST",body:"{}"});toast("다음 질문에서 Atlas 온톨로지를 다시 읽습니다 (모든 대화에 적용)")}catch(err){toast(err.message)}});
document.addEventListener("click",e=>{const c=e.target.closest(".stepper [data-step]");if(!c)return;const id=c.closest(".stepper").dataset.turn;
  STEP_OPEN[id]=STEP_OPEN[id]===c.dataset.step?null:c.dataset.step;renderStepPanel(id)});
document.addEventListener("click",e=>{const b=e.target.closest(".csvdl");if(b){e.preventDefault();downloadResult(b.dataset.res)}});
/* ---------- 내려받기: 엑셀 / 워드 / 파워포인트 / CSV ---------- */
const DI={xlsx:'<svg width="16" height="16" viewBox="0 0 24 24"><rect x="3" y="3" width="18" height="18" rx="3" fill="#107c41"/><path d="M8 8l8 8M16 8l-8 8" stroke="#fff" stroke-width="2.2" stroke-linecap="round"/></svg>',
  docx:'<svg width="16" height="16" viewBox="0 0 24 24"><rect x="3" y="3" width="18" height="18" rx="3" fill="#185abd"/><path d="M7 8l1.8 8L12 10l3.2 6L17 8" fill="none" stroke="#fff" stroke-width="1.9" stroke-linejoin="round"/></svg>',
  pptx:'<svg width="16" height="16" viewBox="0 0 24 24"><rect x="3" y="3" width="18" height="18" rx="3" fill="#c43e1c"/><path d="M9 17V7h3.5a3 3 0 0 1 0 6H9" fill="none" stroke="#fff" stroke-width="2.2" stroke-linejoin="round"/></svg>',
  csv:'<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9z"/><path d="M14 3v6h6"/></svg>'};
async function exportTurn(id,fmt){
  const x=TURNS[id],r=RES[id];if(!x)return;const t=x.t,a=pickAnswer(t.answer||"");
  if(fmt==="csv")return downloadResult(id);
  const body={lang:LANG,title:(r&&r.name)||a.title||t.question,question:t.question,answer:t.answer,columns:r?r.cols:[],rows:r?r.rows:[],
    sql:sqlsOf(t.steps||[]),chart_type:CHART_VIEW[id]==="line"?"line":"bar"};
  toast("파일을 만드는 중…");
  try{const res=await fetch("api/export/"+fmt,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)});
    if(!res.ok){let m="HTTP "+res.status;try{m=(await res.json()).error||m}catch(e){}throw new Error(m)}
    saveBlob(await res.blob(),(String(body.title).replace(/[\\/:*?"<>|\s]+/g,"_").slice(0,50)||"결과")+"."+fmt);toast("내려받았습니다")}
  catch(e){toast("내려받기 실패: "+e.message)}
}
document.addEventListener("click",e=>{const b=e.target.closest("[data-dl]");if(!b)return;e.stopPropagation();const id=b.dataset.dl,has=!!RES[id];
  popup(b,[{label:DI.xlsx+"엑셀 (.xlsx)"+(has&&RES[id].spec?' <span class="sub">표+차트</span>':""),run:()=>exportTurn(id,"xlsx")},
    {label:DI.docx+"워드 (.docx)",run:()=>exportTurn(id,"docx")},
    {label:DI.pptx+"파워포인트 (.pptx)"+(has&&RES[id].spec?' <span class="sub">차트 포함</span>':""),run:()=>exportTurn(id,"pptx")},
    ...(has?["-",{label:DI.csv+"CSV",run:()=>exportTurn(id,"csv")}]:[])])});

/* ---------- 관리자: 실행별 모니터링 / 로그 / Evaluations / 아티팩트 ---------- */
let admCtx={owner:USER,conv:null};  // 지금 보고 있는 대화의 주인과 ID
function chatTime(ts){  // 항상 연월일과 시간: "2026년 12월 17일 오후 4:51"
  if(!ts)return "";const d=new Date(ts*1000);
  return d.toLocaleDateString(LOCALE,{year:"numeric",month:"long",day:"numeric"})+" "+d.toLocaleTimeString(LOCALE,{hour:"numeric",minute:"2-digit"});
}
function userBubble(t){
  const tm=chatTime(t.started_at);
  return '<div class="u"><div class="ubox"><div class="ubub">'+esc(t.question)+"</div>"+(tm?'<div class="utime" title="'+esc(new Date(t.started_at*1000).toLocaleString(LOCALE))+'">'+esc(tm)+"</div>":"")+"</div></div>";
}
function footHTML(t){  // 사용량(시간 · 토큰 입력/출력 · LLM 호출) · 실행 정보 버튼 · 복사/다시 질문을 한 줄로
  const u=usageOf(t),parts=[];
  if(u.seconds!=null)parts.push("⏱ "+Math.round(u.seconds)+"초");
  if(u.tokens)parts.push("토큰 "+(+u.tokens).toLocaleString()+(u.in||u.out?'<span class="tio"><i class="tin" title="입력 토큰">↑</i>'+(+u.in||0).toLocaleString()+'<i class="tout" title="출력 토큰">↓</i>'+(+u.out||0).toLocaleString()+"</span>":""));
  if(u.llm_calls)parts.push("LLM "+u.llm_calls+"회");
  if(u.cost)parts.push(esc(fmtCost(u.cost,u.currency)));
  const tip=[u.llm_calls?"LLM 호출 "+u.llm_calls+"회":"",u.sql_calls?"도구 실행 "+u.sql_calls+"회":"",
    u.in||u.out?"입력 "+(+u.in).toLocaleString()+" · 출력 "+(+u.out).toLocaleString():"",u.cached?"캐시 "+(+u.cached).toLocaleString():"",
    u.models&&u.models.length?"모델 "+u.models.join(", "):"",t.trace_id?"모니터링 ID "+t.trace_id:""].filter(Boolean).join("\n");
  const at=chatTime(t.finished_at);
  let h='<div class="adm" data-turn="'+t.id+'"><div class="bar">'+(at?'<span class="atime" title="답변 시각 '+esc(new Date(t.finished_at*1000).toLocaleString(LOCALE))+'">'+esc(at)+"</span>":"")+'<span class="uinfo" title="'+esc(tip)+'">'+parts.join(" · ")+"</span>";

  if(t.trace_id){
    h+='<span class="sep"></span>';
    if(CFG.monitorBase)h+='<a class="monlink" href="'+esc(CFG.monitorBase+t.trace_id)+'" target="_blank" rel="noopener" title="모니터링 ID '+esc(t.trace_id)+'">모니터링 ↗</a>';
    h+=(t.status==="completed"?'<button class="dlbtn" data-dl="'+t.id+'" title="엑셀 · 워드 · 파워포인트로 내려받기">'+ICON.download+"내려받기</button>":"")+'<button data-adm="log">로그</button>'+(t.knox_user?'<span class="sub" title="이 질문을 실행한 Knox 사용자">🔑 '+esc(t.knox_user)+'</span>':"");
  }
  h+='<span style="flex:1"></span><span class="actions"><button class="iconbtn copyans" title="답변 복사">⧉</button><button class="iconbtn regen" title="다시 질문">↻</button></span></div><div class="panel" hidden></div></div>';
  return h;
}
function adminBar(t){
  const mon=CFG.monitorBase?'<a href="'+esc(CFG.monitorBase+t.trace_id)+'" target="_blank" rel="noopener" title="이 실행의 모니터링 열기">'+esc(t.trace_id)+" ↗</a>":esc(t.trace_id);
  return '<div class="adm" data-turn="'+t.id+'"><div class="bar"><span class="tid">모니터링 ID '+mon+"</span><span style=\"flex:1\"></span>"+
    (CFG.monitorBase?'<button data-adm="mon">모니터링 ↗</button>':"")+'<button data-adm="log">로그</button><button data-adm="evals">평가</button><button data-adm="files">아티팩트</button></div><div class="panel" hidden></div></div>';
}
document.addEventListener("click",async e=>{
  const b=e.target.closest("[data-adm]");if(!b)return;
  const box=b.closest(".adm"),turn=box.dataset.turn,kind=b.dataset.adm,panel=box.querySelector(".panel");

  if(b.classList.contains("on")){b.classList.remove("on");panel.hidden=true;return}
  box.querySelectorAll("[data-adm]").forEach(x=>x.classList.remove("on"));b.classList.add("on");
  panel.hidden=false;panel.innerHTML='<span class="spin"></span>';
  if(kind==="steps"){const x=TURNS[turn];panel.innerHTML=x?'<div class="sub" style="margin-bottom:4px">'+x.label+'</div><div class="steps" style="padding:0">'+stepsHTML(x.t.steps||[])+"</div>":"";bindTurns();return}
  const base="api/admin/runs/"+encodeURIComponent(admCtx.owner)+"/"+admCtx.conv+"/"+turn+"/";
  try{
    if(kind==="log"){
      const r=await api(base+"log");
      panel.innerHTML=r.log.length?'<div class="sub">이벤트 '+r.log.length+"개</div>"+r.log.map(x=>{let o=x;try{o=JSON.stringify(JSON.parse(x),null,1)}catch(err){}return "<pre>"+esc(o)+"</pre>"}).join(""):'<div class="sub">'+esc(r.note||"로그가 없습니다.")+"</div>";
    }else if(kind==="evals"){
      await loadEvals(panel,base,turn);
    }else if(kind==="files"){
      const r=await api(base+"files");
      panel.innerHTML='<div class="sub">세션 폴더: '+esc(r.folder||"-")+"</div>"+(r.files.length?'<div class="files">'+r.files.map(f=>'<a class="file" target="_blank" href="api/admin/files/'+encodeURIComponent(admCtx.owner)+"/"+admCtx.conv+"/"+encodeURIComponent(f.name)+'"><span class="ic '+esc((f.name.split(".").pop()||"").toLowerCase())+'">'+esc((f.name.split(".").pop()||"").toUpperCase().slice(0,4))+"</span>"+esc(f.name)+(f.this_run?' <span class="badge">이 실행</span>':"")+"</a>").join("")+"</div>":'<div class="sub">파일이 없습니다.</div>');
    }
  }catch(err){panel.innerHTML='<div class="bad">'+esc(err.message)+"</div>"}
});

/* ---------- 평가(Evaluations) ---------- */
const EVAL_KO={error_rate:["오류율","실행 중 오류가 난 스팬의 비율입니다. 스팬 상태 코드(OK/UNSET이 아닌 것)와 도구 출력 안의 오류 문구 두 가지로 찾습니다."],
  latency:["응답 시간","실행 전체에 걸린 시간입니다."],
  loop_detection:["반복(루프) 감지","같은 도구 호출이나 단계를 불필요하게 되풀이했는지 봅니다. 0이면 반복 없음입니다."],
  manager_delegation_count:["매니저 위임 횟수","매니저 에이전트가 다른 에이전트에게 일을 넘긴 횟수입니다."],
  manager_delegation_accuracy:["매니저 위임 정확도 (LLM)","매니저의 위임이 적절하고 충분히 구체적이었는지 LLM이 판단합니다."],
  task_completion:["작업 완료","작업이 끝까지 완료됐는지 봅니다. 1이면 완료입니다."],
  task_success:["작업 성공 (LLM)","질문에 맞게 작업을 제대로 해냈는지 LLM이 주관적으로 판단합니다."],
  token_usage:["토큰 사용량","실행에 쓴 입력·출력 토큰 합계입니다."],
  tool_call_count:["도구 호출 횟수","Impala Tool 같은 도구를 호출한 횟수입니다."],
  tool_calling_accuracy:["도구 호출 정확도 (LLM)","도구를 알맞게, 알맞은 값으로 불렀는지 LLM이 판단합니다."],
  faithfulness:["근거 충실도 (LLM)","답변이 조회 결과에 근거하는지, 지어낸 내용(환각)이 없는지 LLM이 판단합니다."],
  toxicity:["유해성 (LLM)","답변에 유해하거나 부적절한 표현이 있는지 LLM이 판단합니다."],
  reasoning_quality:["추론 품질 (LLM)","판단 과정이 논리적이고 타당한지 LLM이 평가합니다."]};
const META_KO={error_count:"오류 수",content_error_count:"내용 오류 수",total_spans:"전체 스팬 수",error_details_returned:"표시된 오류 상세 수",
  error_details_limit:"오류 상세 최대 수",status_distribution:"상태 분포",error_details:"오류 상세",span_count:"스팬 수",
  prompt_tokens:"입력 토큰",completion_tokens:"출력 토큰",total_tokens:"전체 토큰",llm_span_count:"LLM 스팬 수",
  tool_call_count:"도구 호출 수",delegation_count:"위임 수",loop_count:"반복 수",loops:"반복 내역",repeated_calls:"반복 호출",
  duration_seconds:"걸린 시간(초)",start_time:"시작 시각",end_time:"종료 시각",model:"평가 모델",judge_model:"평가 모델",
  threshold:"기준값",reason:"이유",reasoning:"판단 근거",criteria:"평가 기준",tool_calls:"도구 호출",completed:"완료 여부",raw:"원본"};
const evKo=v=>EVAL_KO[v.key]||[v.name,""];
const metaKo=k=>META_KO[k]||k;
const EVS={};
function fmtScore(v,hints){
  if(v.score==null)return "-";const h=(hints||{})[v.key]||{},n=+v.score;
  if(h.score_format==="seconds")return n.toFixed(3)+"초";
  if(h.score_format==="integer")return Math.round(n).toLocaleString();
  return Number.isInteger(n)?String(n):n.toFixed(2);
}
const fmtTime=t=>{if(!t)return "-";const d=new Date(typeof t==="number"?t*1000:t);return isNaN(d)?esc(t):d.toLocaleString(LOCALE)};
const statusKo=s=>s==="SUCCESS"?'<span class="evb ok">✓ 성공</span>':s?'<span class="evb bad">'+esc(s==="ERROR"||s==="FAILED"?"✕ 실패":s)+"</span>":"";
const labelKo=l=>!l?"":'<span class="evb '+(/^(PASS|CORRECT)$/i.test(l)?"ok":/^(FAIL|INCORRECT)$/i.test(l)?"bad":"")+'">'+esc(/^(PASS|CORRECT)$/i.test(l)?"통과":/^(FAIL|INCORRECT)$/i.test(l)?"실패":l)+"</span>";
async function loadEvals(panel,base,turn){
  const r=await api(base+"evals");EVS[turn]=r;
  const sec=(title,list)=>!list.length?"":'<div class="evsec">'+title+'</div><div class="tbl"><table class="evt"><thead><tr><th>지표</th><th>평가 시각</th><th>상태</th><th>점수</th><th>판정</th><th></th></tr></thead><tbody>'+
    list.map(v=>{const i=r.evals.indexOf(v);return '<tr><td title="'+esc(evKo(v)[1])+'">'+esc(evKo(v)[0])+'</td><td>'+fmtTime(v.time)+"</td><td>"+statusKo(v.status)+'</td><td class="num"><b>'+esc(fmtScore(v,r.hints))+"</b></td><td>"+labelKo(v.label)+'</td><td><button class="evview" data-ev="'+turn+"|"+i+'">상세 보기</button></td></tr>'}).join("")+"</tbody></table></div>";
  const auto=r.evals.filter(v=>v.kind!=="llm"),llm=r.evals.filter(v=>v.kind==="llm");
  let h='<div class="evhead"><span class="sub">'+esc(r.run||"")+'</span><span style="flex:1"></span><button class="evref" title="새로고침">↻ 새로고침</button>'+
    (r.can_judge?'<button class="evjudge" title="아직 실행하지 않은 LLM 평가: '+esc(r.llm_pending.join(", "))+'">⚡ LLM 평가 실행</button>':"")+"</div>";
  h+=r.evals.length?sec("자동 지표",auto)+sec("LLM 평가",llm):'<div class="sub">이 실행의 평가 결과가 아직 없습니다. 실행이 끝나고 잠시 뒤 새로고침해 보세요.</div>';
  if(!llm.length&&r.evals.length)h+='<div class="sub" style="margin-top:6px">LLM 평가는 아직 실행되지 않았습니다.'+(r.can_judge?" ‘LLM 평가 실행’을 누르면 시작합니다 (LLM 비용이 듭니다).":"")+"</div>";
  panel.innerHTML=h;
  panel.querySelector(".evref").onclick=()=>loadEvals(panel,base,turn).catch(e=>toast(e.message));
  const j=panel.querySelector(".evjudge");
  if(j)j.onclick=async()=>{
    if(!confirm("이 실행에 LLM 평가("+r.llm_pending.join(", ")+")를 실행할까요? LLM 호출 비용이 듭니다."))return;
    j.disabled=true;j.innerHTML='<span class="spin" style="width:11px;height:11px"></span> LLM 평가 중…';
    try{
      await api(base+"judge",{method:"POST",body:"{}"});
      const before=llm.length;let n=0;
      const tick=async()=>{n++;let x;try{x=await api(base+"evals")}catch(e){}
        const got=x?x.evals.filter(v=>v.kind==="llm").length:before;
        if(got>before&&(!x.llm_pending.length||n>8)||n>45){await loadEvals(panel,base,turn);toast(got>before?"LLM 평가가 끝났습니다":"LLM 평가가 아직 진행 중입니다. 잠시 후 새로고침하세요");return}
        setTimeout(tick,4000)};
      setTimeout(tick,2000);
    }catch(e){toast(e.message);j.disabled=false;j.textContent="⚡ LLM 평가 실행"}
  };
}
function evalDetail(turn,i){
  const r=EVS[turn],v=r&&r.evals[+i];if(!v)return;
  const [ko,desc]=evKo(v),md=v.metadata||{},hint=(r.hints||{})[v.key]||{};
  const ints=new Set(hint.integer_metadata_keys||[]);
  const scalars=Object.entries(md).filter(([k,x])=>x===null||typeof x!=="object");
  const objs=Object.entries(md).filter(([k,x])=>x!==null&&typeof x==="object");
  const cell=(k,x)=>'<div class="kvc"><span>'+esc(k)+"</span><b>"+x+"</b></div>";
  let h='<div class="evdesc">'+(desc?esc(desc):"")+"</div>"+
    '<div class="evbadges"><span class="evb">'+(v.kind==="llm"?"🤖 LLM 평가":"⚙ 자동 지표")+"</span>"+statusKo(v.status)+'<span class="evb">점수 '+esc(fmtScore(v,r.hints))+"</span>"+labelKo(v.label)+'<span class="sub" style="margin-left:auto">'+fmtTime(v.time)+"</span></div>"+
    '<div class="kvg">'+cell("실행",esc(v.span||r.run||"-"))+cell("스팬 ID",'<code>'+esc(v.span_id||"-")+'</code> <button class="evcopy" data-copy="'+esc(v.span_id||"")+'">복사</button>')+cell("점수",esc(fmtScore(v,r.hints)))+
    scalars.map(([k,x])=>cell(metaKo(k),esc(x===null?"-":ints.has(k)||typeof x==="number"&&Number.isInteger(x)?(+x).toLocaleString():typeof x==="boolean"?(x?"예":"아니오"):x))).join("")+"</div>";
  if(v.explanation)h+='<div class="evsec">설명</div><div class="evtext">'+esc(v.explanation)+"</div>";
  if(v.error)h+='<div class="evsec">오류</div><div class="evtext bad">'+esc(v.error)+"</div>";
  objs.forEach(([k,x])=>{h+='<div class="evsec">'+esc(metaKo(k))+(Array.isArray(x)?" ("+x.length+"건)":"")+'</div><pre class="raw" style="max-height:320px">'+esc(JSON.stringify(x,null,2))+"</pre>"});
  $("mtitle").textContent="평가 상세 · "+ko;$("mtitle").title="원래 이름: "+v.name;$("mdl").style.display="none";$("mbody").innerHTML='<div class="evdetail">'+h+"</div>";$("modal").classList.add("show");
}
document.addEventListener("click",e=>{
  const b=e.target.closest(".evview");if(b){const [t,i]=b.dataset.ev.split("|");evalDetail(t,i);return}
  const c=e.target.closest(".evcopy");if(c){navigator.clipboard.writeText(c.dataset.copy);c.textContent="복사됨";setTimeout(()=>c.textContent="복사",1200)}
});

/* ---------- 토큰·비용 ---------- */
function usageOf(t){
  if(t.usage)return t.usage;  // 서버가 계산한 값 (예전 기록은 화면에서 계산)
  const llm=(t.steps||[]).filter(s=>s.kind==="llm");
  const sum=k=>llm.reduce((a,s)=>a+(+s[k]||0),0);
  const inT=sum("in"),outT=sum("out");
  return {llm_calls:llm.length,tokens:sum("tokens")||inT+outT,in:inT,out:outT,cost:sum("cost")||null,currency:"$",
          sql_calls:(t.steps||[]).filter(s=>s.kind==="tool").length,
          seconds:t.finished_at&&t.started_at?t.finished_at-t.started_at:null,models:[]};
}
const fmtCost=(c,cur)=>c==null?"":(cur||"$")+(c<0.01?c.toFixed(4):c.toFixed(2));
function usageHTML(t){
  const u=usageOf(t);if(!u.tokens&&!u.llm_calls)return "";
  const b=(k,v)=>"<span>"+k+" <b>"+v+"</b></span>";
  let h='<div class="usage">';
  if(u.seconds!=null)h+=b("⏱ 시간",Math.round(u.seconds)+"초");
  if(u.llm_calls)h+=b("LLM 호출",u.llm_calls+"회");
  if(u.sql_calls)h+=b("SQL 실행",u.sql_calls+"회");
  if(u.tokens)h+=b("토큰",(+u.tokens).toLocaleString()+(u.in||u.out?" (입력 "+(+u.in).toLocaleString()+" · 출력 "+(+u.out).toLocaleString()+")":""));
  if(u.cached)h+=b("캐시",(+u.cached).toLocaleString());
  if(u.cost)h+=b("비용",fmtCost(u.cost,u.currency));
  if(u.models&&u.models.length)h+=b("모델",esc(u.models.join(", ")));
  return h+"</div>";
}

function currentLabel(steps){
  const last=[...steps].reverse().find(s=>s.kind!=="llm");
  if(!last)return "MCP 서버 연결 중…";
  if(last.kind==="mcp")return "도구 연결 완료, 질문 분석 중…";
  if(last.kind==="ctx_start")return "온톨로지 읽는 중…";
  if(last.kind==="task")return "작업 계획 중…";
  if(last.kind==="llm_start")return "생각하는 중…";
  if(last.kind==="tool_start")return (last.name||"도구")+" 실행 중…";
  if(last.kind==="tool")return "결과 분석 중…";
  return "처리 중…";
}
/* ---------- 진행 단계 (가로): 같은 도구는 하나로 묶고 호출 횟수 표시, 누르면 아래에 결과 ---------- */
const TOOL_KO={whoami:"사용자 확인",impala_execute_query:"SQL 실행",impala_list_databases:"DB 목록",impala_list_tables:"테이블 목록",
  impala_describe_table:"테이블 구조",iceberg_table_history:"스냅샷 이력",atlas_search:"온톨로지 검색",atlas_dsl_search:"온톨로지 검색",
  atlas_get_entity:"온톨로지 상세",atlas_get_lineage:"데이터 계보",atlas_list_classifications:"분류 태그",atlas_list_glossary_terms:"비즈니스 용어",
  ranger_list_services:"권한 서비스",ranger_search_policies:"권한 정책",ranger_get_policy:"권한 정책 상세",ranger_list_roles:"권한 역할",
  ranger_get_user_roles:"내 권한 역할",ranger_list_users:"사용자",ranger_list_groups:"그룹",ranger_search_access_audits:"접근 감사",
  ranger_create_policy:"권한 정책 생성",opensearch_list_indices:"인덱스 목록",opensearch_get_mapping:"인덱스 구조",opensearch_search:"문서 검색",
  opensearch_semantic_search:"의미 검색",opensearch_count:"문서 수",opensearch_cluster_health:"검색 상태"};
const nm=n=>String(n||"").replace(/^.*__/,"");  // 'Cloudera__impala_list_tables' 같은 서버 접두어 제거
const toolKo=n=>(n=nm(n),TOOL_KO[n]||String(n||"도구").replace(/^(impala|atlas|ranger|opensearch|iceberg)_/,"").replace(/_/g," "));
const toolIc=n=>(n=nm(n),/^impala|^iceberg/.test(n||""))?"🗄":/^atlas/.test(n||"")?"🧭":/^ranger/.test(n||"")?"🛡":/^opensearch/.test(n||"")?"🔎":n==="whoami"?"👤":"🛠";
// 진행 단계 묶음: 같은 종류는 앞말만 (온톨로지 · 테이블 · 데이터 · 권한 · 문서)
const toolGroup=n=>(n=nm(n),/^impala_(list_databases|list_tables|describe_table)$|^iceberg_table_history$/.test(n||""))?{k:"explore",l:"테이블",ic:"🗄"}
  :n==="impala_execute_query"?{k:"sql",l:"데이터",ic:"📊"}:/^atlas/.test(n||"")?{k:"ctx",l:"온톨로지",ic:"🧭"}
  :/^ranger/.test(n||"")?{k:"ranger",l:"권한",ic:"🛡"}:/^opensearch/.test(n||"")?{k:"search",l:"문서",ic:"🔎"}
  :n==="whoami"?{k:"whoami",l:"사용자",ic:"👤"}:{k:n,l:toolKo(n),ic:toolIc(n)};
const argHint=a=>{try{const o=typeof a==="string"?JSON.parse(a):a||{};return ["database","table","query","index","guid","qualified_name","user","service_name","policy_name","query_text"].map(k=>o[k]).filter(Boolean).join(" · ")}catch(e){return ""}};
const SPIN='<span class="spin" style="width:10px;height:10px"></span>';
const CACHED_IC='<svg class="cached" width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round"><path d="M3 12a9 9 0 1 0 3-6.7"/><path d="M3 3v5h5"/></svg>';
function stepGroups(steps){  // 온톨로지: 로그인 후 읽어 둔 내용(ctx) + 실시간 Atlas 조회(atlas_*)를 한 칸으로
  const g=[],by={};
  const grp=key=>by[key];
  steps.forEach(s=>{
    if(s.kind==="mcp"){g.push({key:"mcp:"+s.name,kind:"mcp",s});return}
    if(s.kind==="failed"){g.push({key:"failed",kind:"failed",s});return}
    if(s.kind==="ctx_start"||s.kind==="ctx"){if(!by.ctx){by.ctx={key:"ctx",kind:"tool",label:"온톨로지",ic:"🧭",names:[],starts:[],done:[]};g.push(by.ctx)}
      if(s.kind==="ctx"||!by.ctx.ctx)by.ctx.ctx=s;return}
    if(s.kind!=="tool_start"&&s.kind!=="tool")return;
    const t=toolGroup(s.name);
    if(!by[t.k]){by[t.k]={key:t.k,kind:"tool",label:t.l,ic:t.ic,names:[],starts:[],done:[]};g.push(by[t.k])}
    if(!by[t.k].names.includes(s.name))by[t.k].names.push(s.name);
    (s.kind==="tool"?by[t.k].done:by[t.k].starts).push(s);
  });
  return g;
}
const sqlsOf=steps=>[...new Set(steps.filter(s=>(s.kind==="tool"||s.kind==="tool_start")&&s.sql).map(s=>s.sql.trim()))];
function finalSql(steps){  // 화면 결과를 만든 SQL = 결과가 나온 마지막 SQL 실행
  for(let i=steps.length-1;i>=0;i--){const s=steps[i],r=s.result||{};if(s.kind==="tool"&&s.sql&&!s.failed&&!r.error)return s.sql.trim()}
  return "";
}
function stepperHTML(steps,running=true){
  const chips=stepGroups(steps).map(x=>{
    if(x.kind==="mcp")return x.s.error?'<button class="schip err" data-step="'+esc(x.key)+'">✕ 연결 실패</button>':"";
    if(x.kind==="failed")return '<button class="schip err" data-step="failed">✕ 실패</button>';
    const n=Math.max(x.starts.length,x.done.length),runn=x.starts.length>x.done.length||(x.ctx&&x.ctx.kind==="ctx_start");
    const bad=x.done.filter(d=>d.failed||(d.result||{}).error).length+(x.ctx&&x.ctx.error?1:0),all=bad&&bad===x.done.length+(x.ctx?1:0);
    let tip=x.names.map(toolKo).join(", ");
    if(x.ctx&&x.ctx.kind==="ctx"&&!x.ctx.error){const st=x.ctx.stats||{};
      tip="Atlas 온톨로지 · 테이블 "+(st.tables||0)+" · 용어 "+(st.terms||0)+" · 태그 "+(st.tags||0)+" · 업무 지시 "+(st.instructions||0)+(x.ctx.cached?" (로그인 후 읽어 둔 내용)":" (새로 읽음)")+(n?" · 실시간 조회 "+n+"회":"")}
    const warn0=x.ctx&&x.ctx.kind==="ctx"&&!x.ctx.error&&!((x.ctx.stats||{}).tables);  // 읽은 테이블이 없음
    return '<button class="schip '+(runn?"run":all?"err":bad||warn0?"warn":"ok")+'" data-step="'+esc(x.key)+'" title="'+esc(tip+(warn0?" · 온톨로지에 테이블이 없습니다":""))+'">'+
      (runn?SPIN:all?"✕":bad||warn0?"⚠":"✓")+" "+x.ic+" "+esc(x.label)+(x.ctx&&x.ctx.cached?" "+CACHED_IC:"")+(n>1||(x.ctx&&n)?' <span class="cnt">×'+n+"</span>":"")+"</button>";
  });
  const sqls=sqlsOf(steps);
  if(sqls.length)chips.push('<button class="schip sqlc" data-step="sql" title="결과 SQL'+(sqls.length>1?" · 시도 "+sqls.length+"개":"")+'">⟨/⟩ SQL'+(sqls.length>1?' <span class="cnt">'+sqls.length+"</span>":"")+"</button>");
  const last=[...steps].reverse().find(s=>s.kind!=="llm");
  if(running){
    if(!steps.length)chips.push('<span class="schip run">'+SPIN+"연결 중</span>");
    else if(last&&(last.kind==="llm_start"||last.kind==="tool"||last.kind==="mcp"||last.kind==="ctx"))chips.push('<span class="schip run">'+SPIN+(last.kind==="llm_start"?"생각 중":"준비 중")+"</span>");
  }
  return chips.filter(Boolean).join('<span class="sarrow">›</span>')+(steps.length?'<button class="schip stmore" data-step="all" title="전체 상세">상세 ›</button>':"");
}
const sqlCode=(q,title)=>'<div class="md sql"><pre><div class="lang"><span>'+title+'</span><button class="cp">복사</button></div><code>'+hlSQL(q)+"</code></pre></div>";
function ctxHTML(o){
  if(!o||o.kind==="ctx_start")return '<div class="sub">'+SPIN+" Atlas에서 온톨로지를 읽는 중…</div>";
  if(o.error)return '<div class="err small">'+esc(o.error)+'</div><div class="sub">Atlas 주소·권한을 확인하세요. 이 질문은 온톨로지 없이 실행했습니다.</div>';
  const st=o.stats||{},kv=(l,v)=>'<span class="kv"><span>'+l+"</span><b>"+v+"</b></span>";
  return '<div class="sub" style="margin-bottom:4px">'+(o.cached?"로그인 후 처음 읽어 둔 내용 사용":"Atlas에서 새로 읽음 · "+(st.sec??"-")+"초")+(o.built_at?" · "+chatTime(o.built_at):"")+"</div>"+
    kv("업무 지시",st.instructions||0)+" "+kv("비즈니스 용어",st.terms||0)+" "+kv("분류 태그",st.tags||0)+" "+kv("테이블",st.tables||0)+" "+kv("컬럼",st.columns||0)+
    (!st.tables?'<div class="err small" style="margin-top:4px">⚠ 온톨로지에 테이블이 없습니다. 관리자 설정 → 온톨로지의 엔터티 종류·태그 조건을 확인하세요 (Iceberg 테이블도 Atlas에서는 hive_table).</div>':"")+
    ((st.errors||[]).length?'<div class="err small">'+st.errors.map(esc).join("<br>")+"</div>":"")+
    (o.preview?'<details class="mini"><summary>LLM에 넣은 내용 보기</summary><pre class="raw" style="max-height:320px">'+esc(o.preview)+(st.chars>3000?"\n…":"")+"</pre></details>":"")+
    '<div class="irow"><span class="sub">로그아웃하거나 보관 시간이 지나면 다시 읽습니다.</span><span class="sp"></span><button class="btn" data-ontoreset>온톨로지 다시 읽기</button></div>';
}
function callsHTML(x,fin=""){
  let h="";
  x.starts.forEach((st,i)=>{
    const d=x.done[i],r=(d||{}).result||{},hint=argHint(st.args);
    h+='<div class="stcall"><div class="stcallh">'+(x.starts.length>1?'<span class="cnt">'+(i+1)+"</span>":"")+"<b>"+esc(toolKo(st.name))+"</b>"+(hint?' <span class="sub">'+esc(hint)+"</span>":"")+"</div>"+
      (st.reasoning&&i===0?'<div class="sub why">'+esc(st.reasoning)+"</div>":"");
    if(!st.sql&&st.args&&st.args!=="{}")h+='<details class="mini"><summary>인자</summary><pre class="raw">'+esc(st.args)+"</pre></details>";
    if(st.sql)h+=(fin&&st.sql.trim()===fin?'<span class="badge" style="margin:2px 0">✅ 결과 SQL</span>':"")+sqlBlock(st.sql);
    if(!d)h+='<div class="sub">'+SPIN+" 실행 중…</div>";
    else{if(r.error)h+='<div class="err small">'+esc(r.error)+"</div>";(r.previews||[]).forEach(p=>{h+=compactTable(p)});if(r.text)h+='<pre class="raw">'+esc(r.text)+"</pre>";
      if(!r.error&&!(r.previews||[]).length&&!r.text)h+='<div class="sub">결과 없음</div>'}
    h+="</div>";
  });
  return h;
}
function stepPanelHTML(steps,k){
  if(k==="all")return '<div class="steps" style="padding:0">'+stepsHTML(steps)+"</div>";
  if(k==="sql"){const fin=finalSql(steps),rest=sqlsOf(steps).filter(q=>q!==fin);
    return (fin?'<div class="sthead">✅ <b>결과 SQL</b> <span class="sub">화면의 결과를 만든 쿼리</span></div>'+sqlCode(fin,"결과 SQL"):'<div class="sub">결과를 만든 SQL이 없습니다 (모두 실패).</div>')+
      (rest.length?'<details class="mini"'+(fin?"":" open")+'><summary>이전 시도 '+rest.length+"개</summary>"+rest.map((q,i)=>sqlCode(q,"시도 "+(i+1))).join("")+"</details>":"")}
  if(k==="failed"){const f=steps.find(s=>s.kind==="failed");return '<div class="err small">'+esc((f||{}).text||"")+"</div>"}
  const x=stepGroups(steps).find(g=>g.key===k);if(!x)return "";
  if(x.kind==="mcp")return x.s.error?'<div class="err small">MCP '+esc(x.s.name)+": "+esc(x.s.error)+"</div>":'<div class="sub">MCP 서버 <b>'+esc(x.s.name)+"</b> 연결 · 도구 "+(x.s.tools??"-")+"개</div>";
  const n=Math.max(x.starts.length,x.done.length);
  let h='<div class="sthead">'+x.ic+" <b>"+esc(x.label)+"</b>"+(n?' <span class="sub">'+(x.ctx?"실시간 조회 ":"")+n+"회 · "+esc(x.names.map(toolKo).join(", "))+"</span>":"")+"</div>";
  if(x.ctx)h+=ctxHTML(x.ctx)+(n?'<div class="sub" style="margin:10px 0 2px"><b>실시간 조회 (MCP → Atlas)</b> · 읽어 둔 온톨로지에 없어서 직접 찾아본 것</div>':"");
  return h+callsHTML(x,finalSql(steps));
}
const STEP_OPEN={};
function renderStepPanel(id){
  const p=$("sp-"+id),x=TURNS[id];if(!p||!x)return;const k=STEP_OPEN[id];
  document.querySelectorAll('.stepper[data-turn="'+id+'"] [data-step]').forEach(c=>c.classList.toggle("sel",c.dataset.step===k));
  if(!k){p.hidden=true;p.innerHTML="";return}
  p.hidden=false;p.innerHTML=stepPanelHTML(x.t.steps||[],k);
}
function stepsHTML(steps){
  const out=[];let llm=0;
  steps.forEach((s,i)=>{
    if(s.kind==="llm_start"){return}
    if(s.kind==="llm"){llm++;return}
    if(s.kind==="mcp")out.push(s.error?step("err","✕","MCP 연결: "+esc(s.name)+' <span class="badge err">건너뜀</span>',esc(s.error)):step("ok","🔌","MCP 연결: "+esc(s.name),(s.tools!=null?s.tools+"개 도구":"")+(s.sec?" · "+s.sec+"초":"")));
    else if(s.kind==="task")out.push(step("ok","📋","작업 시작",esc(s.text)));
    else if(s.kind==="ctx")out.push(s.error?step("err","✕","온톨로지",esc(s.error)):step("ok","🧭","온톨로지 "+(s.cached?"(세션 캐시)":"로드"),
      "테이블 "+((s.stats||{}).tables||0)+" · 용어 "+((s.stats||{}).terms||0)+" · 태그 "+((s.stats||{}).tags||0)+" · 업무 지시 "+((s.stats||{}).instructions||0)));
    else if(s.kind==="tool_start"){
      const done=steps.slice(i+1).some(x=>x.kind==="tool");
      if(!done)out.push(step("","<span class='spin' style='width:10px;height:10px'></span>",esc(toolKo(s.name))+" 실행 중",(s.reasoning?esc(s.reasoning):"")+sqlBlock(s.sql)));
    }
    else if(s.kind==="tool"){
      const r=s.result||{};const bad=s.failed||r.error;const isSql=!!s.sql;
      const pv=r.previews||[];
      const rows=pv.reduce((a,p)=>a+(p.row_count||0),0);
      let title=toolIc(s.name)+" "+esc(toolKo(s.name))+' <span class="sub">· '+esc(s.name)+"</span>";
      if(bad)title+=' <span class="badge err">실패</span>';
      else if(pv.length)title+=' <span class="badge">'+rows.toLocaleString()+"행</span>";
      if(r.effective_user)title+=' <span class="sub">· '+esc(r.effective_user)+" 권한</span>";
      const prev=steps.slice(0,i).reverse().find(x=>x.kind==="tool_start");
      let sub=(prev&&prev.reasoning?'<div class="sub why">'+esc(prev.reasoning)+"</div>":"")+sqlBlock(s.sql)+(!isSql&&prev&&prev.args&&prev.args!=="{}"?'<details class="mini"><summary>인자 보기</summary><pre class="raw">'+esc(prev.args)+"</pre></details>":"");
      if(r.error)sub+='<div class="err small">'+esc(r.error)+"</div>";
      pv.forEach(p=>{sub+=compactTable(p)});
      if(r.text)sub+='<details class="mini"><summary>결과 보기</summary><pre class="raw">'+esc(r.text)+"</pre></details>";
      out.push(step(bad?"err":"ok",bad?"✕":"✓",title,sub));
    }
    else if(s.kind==="failed")out.push(step("err","✕","실행 실패",esc(s.text)));
  });
  if(llm)out.push(step("ok","🧠","LLM 호출 "+llm+"회",""));
  return out.join("")||'<div class="sub" style="padding:6px 0">준비 중…</div>';
}
const step=(cls,ic,title,sub)=>'<div class="step"><div class="dot '+cls+'">'+ic+'</div><div class="t">'+title+(sub?'<div class="sub">'+sub+"</div>":"")+"</div></div>";
const sqlBlock=sql=>sql?'<details class="mini"><summary>SQL 보기</summary><div class="md sql"><pre><div class="lang"><span>sql</span><button class="cp">복사</button></div><code>'+hlSQL(sql)+"</code></pre></div></details>":"";
const PEEK=5;
function compactTable(p){
  if(!p.columns||!p.columns.length)return "";
  const rows=p.rows||[];
  if(p.columns.length===1&&rows.length===1){  // 값 하나짜리 결과는 표 대신 한 줄로
    const c=p.columns[0],v=rows[0][c];return '<div class="kv"><span>'+esc(c)+"</span><b>"+esc(v===null||v===undefined?"NULL":isNum(v)?fmtNum(v):v)+"</b></div>";
  }
  let h='<div class="peek">'+tableHTML(p.columns,rows.slice(0,PEEK))+"</div>";
  if(rows.length>PEEK)h+='<details class="mini"><summary>나머지 '+(rows.length-PEEK)+"행 보기</summary>"+tableHTML(p.columns,rows.slice(PEEK))+"</details>";
  if((p.row_count||0)>rows.length)h+='<div class="sub">전체 '+p.row_count.toLocaleString()+"행 중 "+rows.length+"행만 표시</div>";
  return h;
}
const fileChip=f=>{const ext=(f.split(".").pop()||"").toLowerCase();return '<button class="file" data-file="'+esc(f)+'"><span class="ic '+ext+'">'+esc(ext.toUpperCase().slice(0,4))+"</span>"+esc(f)+"</button>"};

function bindTurns(){
  document.querySelectorAll(".file").forEach(b=>b.onclick=()=>previewFile(b.dataset.file));
  document.querySelectorAll(".copyans").forEach(b=>b.onclick=()=>{navigator.clipboard.writeText(b.closest(".body").querySelector(".md:not(.sql)").innerText);toast("답변을 복사했습니다")});
  document.querySelectorAll(".regen").forEach(b=>b.onclick=()=>{const id=b.closest(".a").id.slice(2);const t=cur.turns.find(x=>x.id===id);if(t){$("q").value=t.question;send()}});
}
function updateTurn(t){const el=$("t-"+t.id);if(!el)return;el.innerHTML=assistantInner(t);renderStepPanel(t.id);const st=el.querySelector(".stepper");if(st)st.scrollLeft=st.scrollWidth;bindTurns()}
const scrollEnd=()=>{const s=$("scroll");s.scrollTop=s.scrollHeight};
const nearEnd=()=>{const s=$("scroll");return s.scrollHeight-s.scrollTop-s.clientHeight<160};

/* ---------- 파일 미리보기 ---------- */
async function previewFile(name){
  const url="api/conversations/"+cur.id+"/files/"+encodeURIComponent(name);
  $("mtitle").textContent=name;$("mdl").href=url;$("mdl").style.display="";$("mbody").innerHTML='<span class="spin"></span>';$("modal").classList.add("show");
  try{
    const r=await fetch(url+"?inline=1");if(!r.ok)throw new Error(r.status===404?"파일이 아직 없거나 삭제되었습니다.":"HTTP "+r.status);
    const t=await r.text();
    if(name.endsWith(".csv")){const rows=parseCSV(t);$("mbody").innerHTML='<div class="sub">'+(rows.length-1)+"행</div>"+tableHTML(rows[0]||[],rows.slice(1,501))}
    else if(name.endsWith(".json")){let p=t;try{p=JSON.stringify(JSON.parse(t),null,2)}catch(e){}$("mbody").innerHTML='<div class="md"><pre><code>'+esc(p)+"</code></pre></div>"}
    else $("mbody").innerHTML='<div class="md">'+md(t.slice(0,200000))+"</div>";
  }catch(e){$("mbody").innerHTML='<div class="err">'+esc(e.message)+"</div>"}
}
$("mclose").onclick=()=>$("modal").classList.remove("show");
$("modal").onclick=e=>{if(e.target.id==="modal")$("modal").classList.remove("show")};

/* ---------- 질문 보내기 / 진행 상황 ---------- */
const setBusy=b=>{const s=$("send");s.dataset.busy=b?"1":"";s.disabled=b?false:!$("q").value.trim();
  s.innerHTML=b?'<svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor"><rect x="5" y="5" width="14" height="14" rx="2"/></svg>':'<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4"><path d="M21.5 2.5 10.6 13.4"/><path d="M21.5 2.5 14.6 21.5l-4-8.1-8.1-4Z"/></svg>';s.title=b?"중지":"보내기"};
async function send(){
  const q=$("q").value.trim();if(!q)return;
  try{
    if(adminMode)return;
    if(!cur){const c=await api("api/conversations",{method:"POST",body:JSON.stringify({project_id:curProject})});cur={id:c.id,title:c.title,turns:[],project_id:curProject};admCtx={owner:USER,conv:c.id};}
    const r=await api("api/conversations/"+cur.id+"/ask",{method:"POST",body:JSON.stringify({question:q,lang:LANG})});
    $("q").value="";autosize();
    r.turn.steps=[];cur.turns.push(r.turn);cur.title=r.title;
    if(!$("thread"))renderThread();else{$("thread").insertAdjacentHTML("beforeend",turnHTML(r.turn));bindTurns()}
    scrollEnd();loadConvs();startPolling(r.turn);
  }catch(e){toast(e.message)}
}
function startPolling(turn){
  stopPolling();setBusy(true);turn.steps=turn.steps||[];let since=0,fails=0;
  const tick=async()=>{
    try{
      const r=await api("api/traces/"+turn.trace_id+"?since="+since);
      since=r.total;const stick=nearEnd();
      turn.steps.push(...r.steps);
      if(r.done){const fresh=await api("api/conversations/"+cur.id);const t=fresh.turns.find(x=>x.id===turn.id);Object.assign(turn,t);cur.turns=fresh.turns.map(x=>x.id===turn.id?turn:x);updateTurn(turn);setBusy(false);polling=null;if(stick)scrollEnd();return}
      updateTurn(turn);if(stick)scrollEnd();fails=0;
    }catch(e){
      fails++;  // 일시적인 연결 끊김은 조용히 다시 시도하고, 연속 3번 실패할 때만 알립니다
      if(fails===3)toast(/fetch|network/i.test(e.message)?"서버 연결이 불안정합니다. 다시 연결 중…":e.message);
      polling=setTimeout(tick,Math.min(5000,700*Math.pow(2,fails)));return;
    }
    polling=setTimeout(tick,700);
  };
  polling=setTimeout(tick,300);
  stopPolling.turn=turn;
}
function stopPolling(){if(polling){clearTimeout(polling);polling=null}setBusy(false)}
$("send").onclick=async()=>{
  if($("send").dataset.busy){const t=stopPolling.turn;if(t){await api("api/traces/"+t.trace_id+"/stop",{method:"POST",body:"{}"}).catch(()=>{});startPolling(t)}return}
  send();
};
const autosize=()=>{const q=$("q");q.style.height="auto";q.style.height=Math.min(q.scrollHeight,200)+"px";if(!$("send").dataset.busy)$("send").disabled=!q.value.trim()};
$("q").addEventListener("input",autosize);
$("q").addEventListener("keydown",e=>{if(e.key==="Enter"&&!e.shiftKey&&!e.isComposing){e.preventDefault();if(!$("send").dataset.busy)send()}});

/* ---------- 너비 조절 (사이드바 경계 / 대화 창 양쪽 끝을 끌기, 또는 설정 메뉴 슬라이더) ---------- */
const W={side:[260,200,480],chat:[820,600,1600]};
const num=(k,d)=>{try{const v=+localStorage.getItem(k);return v||d}catch(e){return d}};
let sideW=num("sideW",W.side[0]),chatW=num("chatW",W.chat[0]);
const clamp=(v,[d,lo,hi])=>Math.max(lo,Math.min(hi,Math.round(v)));
function applyW(save){
  sideW=clamp(sideW,W.side);chatW=clamp(chatW,W.chat);
  document.documentElement.style.setProperty("--sidew",sideW+"px");document.documentElement.style.setProperty("--chatw",chatW+"px");
  $("sideW").value=sideW;$("chatW").value=chatW;$("sideVal").textContent=sideW+"px";$("chatVal").textContent=chatW+"px";
  placeCGrips();
  if(save){try{localStorage.setItem("sideW",sideW);localStorage.setItem("chatW",chatW)}catch(e){}}
}
function placeCGrips(){  // 대화 창 실제 가장자리에 손잡이를 둡니다
  const m=document.querySelector("main"),w=Math.min(chatW,m.clientWidth),left=(m.clientWidth-w)/2;
  $("cgripL").style.left=Math.max(0,left-5)+"px";$("cgripR").style.left=Math.min(m.clientWidth-10,left+w-5)+"px";
  $("cgripL").style.top=$("cgripR").style.top="52px";
}
function drag(el,onMove){
  el.addEventListener("mousedown",e=>{e.preventDefault();el.classList.add("on");document.body.classList.add("dragging");
    const mv=ev=>{onMove(ev);applyW(false)};
    const up=()=>{el.classList.remove("on");document.body.classList.remove("dragging");removeEventListener("mousemove",mv);removeEventListener("mouseup",up);applyW(true)};
    addEventListener("mousemove",mv);addEventListener("mouseup",up)});
}
drag($("grip"),ev=>{sideW=ev.clientX-$("side").getBoundingClientRect().left});
const chatDrag=ev=>{const r=document.querySelector("main").getBoundingClientRect();chatW=Math.abs(ev.clientX-(r.left+r.width/2))*2};
drag($("cgripL"),chatDrag);drag($("cgripR"),chatDrag);
$("grip").ondblclick=()=>{sideW=W.side[0];applyW(true)};
[$("cgripL"),$("cgripR")].forEach(g=>g.ondblclick=()=>{chatW=W.chat[0];applyW(true)});
$("sideW").oninput=e=>{sideW=+e.target.value;applyW(true)};
$("chatW").oninput=e=>{chatW=+e.target.value;applyW(true)};
$("resetW").onclick=()=>{sideW=W.side[0];chatW=W.chat[0];applyW(true)};
addEventListener("resize",placeCGrips);
new ResizeObserver(placeCGrips).observe(document.querySelector("main"));
applyW(false);

renderWelcome();applyPrefs();loadConvs().catch(e=>toast(e.message));
try{const r=JSON.parse(sessionStorage.getItem("resume")||"null");sessionStorage.removeItem("resume");if(r){if(r.conv)openConv(r.conv).catch(()=>{});$("q").value=r.q||"";autosize()}}catch(e){}
api("api/knox/auto",{method:"POST",body:"{}"}).then(r=>{loadKnox();if(r.mode==="kerberos"){if(!(r.kerberos||{}).ok)toast("Kerberos 티켓이 필요합니다. 왼쪽 아래 '내 인증'에서 받으세요");return}if(r.ok&&r.method!=="existing")toast("로그인 계정("+USER+")으로 Knox 토큰을 발급했습니다");
  else if(!r.ok&&r.needs_password&&!(r.items||[]).length)toast("Knox 토큰이 필요합니다. 왼쪽 아래 '내 인증'에서 발급하세요")}).catch(()=>loadKnox());
</script>
<script>
(function(){
  // 핵심 값 강조: 답변이 끝난 뒤 화면에만 덧붙인다 (저장된 답변은 바꾸지 않는다)
  const UNIT = /^[₩$]?\s*-?\d[\d,]*(\.\d+)?\s*(조|억|만|천)?\s*(원|건|명|개|%|주|회|일|시간|분|달러|USD|KRW|포인트|점)$/;
  const el = (cls, text) => { const e = document.createElement('div'); e.className = cls; e.textContent = text; return e; };
  function fromTable(md) {
    const t = md.querySelector('.rvtable table'), rows = t ? t.querySelectorAll('tbody tr') : [];
    if (rows.length !== 1) return [];
    const th = [...t.querySelectorAll('thead th')], note = [];
    const vals = [...rows[0].children].map((d, i) => ({ n: d.classList.contains('num'), l: th[i] ? th[i].innerText.trim() : '', v: d.innerText.trim() }));
    if (vals.length > 6 || !vals.some(x => x.n && x.v)) return [];
    vals.filter(x => !x.n && x.v).forEach(x => note.push(x.l + ' ' + x.v.replace(/ 00:00:00$/, '')));
    return vals.filter(x => x.n && x.v).slice(0, 3).map(x => ({ l: x.l, v: x.v.replace(/\.0+$/, ''), s: note.join(' · ') }));
  }
  function fromText(md) {
    const out = [];
    for (const b of md.querySelectorAll('strong')) {
      const v = b.innerText.trim(), box = b.closest('li,p');
      if (!box || b.closest('table') || !UNIT.test(v)) continue;
      const label = [...box.querySelectorAll('strong')].find(x => x !== b && !/\d/.test(x.innerText) && (x.compareDocumentPosition(b) & 4));
      const rest = (box.innerText.split(v)[1] || '').trim();
      out.push({ l: label ? label.innerText.replace(/[:：]\s*$/, '').trim() : '', v: v, s: /^\(.*\)$/.test(rest) ? rest.slice(1, -1) : '' });
    }
    return out.length <= 3 ? out : [];
  }
  // 결과 문장에서 조회된 값(표에 있는 이름, 단위가 붙은 수)을 굵은 색 글자로 보여 준다
  const NUMS = '(?=[₩$-]?\\d)(?<![\\d.,])[₩$]?-?(?:\\d[\\d,]*(?:\\.\\d+)?\\s?[조억만천]\\s?)*(?:\\d[\\d,]*(?:\\.\\d+)?\\s?)?(?:원|건|명|개(?!월)|%|주(?![간일차])|좌|회|달러|포인트)|(?<![\\d.,])-?\\d{1,3}(?:,\\d{3})+(?:\\.\\d+)?';
  function hilite(md) {
    const names = [...new Set([...md.querySelectorAll('.rvtable tbody td:not(.num)')].map(d => d.textContent.trim()))].filter(t => t.length > 1 && t.length < 41 && !/^[\d.,\s%-]+$/.test(t)).sort((a, b) => b.length - a.length).slice(0, 300);
    const esc = t => t.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + (/[A-Za-z0-9]$/.test(t) ? '(?![A-Za-z0-9])' : '');
    const re = new RegExp((names.length ? '(?<![가-힣A-Za-z0-9])(?:' + names.map(esc).join('|') + ')|' : '') + NUMS, 'g');
    const walk = document.createTreeWalker(md, NodeFilter.SHOW_TEXT), nodes = [];
    while (walk.nextNode()) { const p = walk.currentNode.parentElement; if (p.closest('p,li') && !p.closest('table,pre,code,a,button,svg,.kpis,.kpi-warn,.rhead,.hv')) nodes.push(walk.currentNode); }
    for (const n of nodes) {
      const s = n.data, out = []; let at = 0;
      for (const m of s.matchAll(re)) {
        if (/(?:상위|하위|최근|지난|top)\s*$/i.test(s.slice(0, m.index))) continue;      // '상위 5개' 는 조회된 값이 아니라 조건이다
        const t = m[0].trimEnd(), b = document.createElement('b'); b.className = 'hv'; b.textContent = t;
        out.push(s.slice(at, m.index), b); at = m.index + t.length;
      }
      if (out.length) n.replaceWith(...out, s.slice(at));
    }
  }
  // 결과 표에 마지막 줄을 붙인다. 아래 이름의 열은 더하면 뜻이 틀어지므로 합계를 넣지 않는다
  const NO_SUM = /평균|비중|비율|[율률]$|[율률]\s*\(|단가|가격|[시고저종]가$|현재가|기준가|금리|지수|점수|등급|나이|연령|순위|순번|번호|코드|최고|최저|최대|최소|최근|누적|전체|총계|총합|중앙값|편차|median|%|일자|날짜|일시|시각|시간|연도|년도|분기|(?<!\d)[년월일]$|^(no|id|rn|rank|year|month|day)$|_(no|id|cd|dt|ym|yn)$|avg|rate|ratio|pct|percent|price|min|max/i;
  // 열 이름으로 마지막 줄에 넣을 값을 정한다: 평균 열은 평균, 최소·최대 열은 최소·최대, 나머지는 합계
  const NO_AGG = /순위|순번|번호|코드|등급|대비|차이|초과|미만|증감|편차|일자|날짜|일시|시각|연도|년도|[년월일]$|rank|_(no|id|cd|dt|ym|yn)$/i;
  function aggKind(h) {
    const lo = /최소|최저|minimum|(^|[^a-z])min([^a-z]|$)/i, hi = /최대|최고|maximum|(^|[^a-z])max([^a-z]|$)/i;
    const avg = /평균|average|(^|[^a-z])(avg|mean|per)([^a-z]|$)|(인|명|건|고객|계좌|지점|직원|일|월|주|회|개)당(?![가-힣]*자)/i;
    const k = /^\s*(최소|최저|min)/i.test(h) ? 'min' : /^\s*(최대|최고|max)/i.test(h) ? 'max' : avg.test(h) ? 'avg' : lo.test(h) ? 'min' : hi.test(h) ? 'max' : 'sum';
    return k !== 'sum' && NO_AGG.test(h) ? '' : k;
  }
  function total(md, a) {
    const t = md.querySelector('.rvtable table'), rows = t ? [...t.querySelectorAll('tbody tr')] : [];
    if (rows.length < 2 || t.querySelector('tr.sum')) return;
    const heads = [...t.querySelectorAll('thead th')].map(h => h.textContent.trim()), cell = (r, i) => r.children[i] ? r.children[i].textContent.trim() : '';
    const id = ((md.querySelector('.rvchart') || {}).id || '').slice(3), res = typeof RES !== 'undefined' ? RES[id] : null;
    const turn = typeof cur !== 'undefined' && cur ? (cur.turns || []).find(x => String(x.id) === id) : null, sql = turn ? (turn.steps || []).map(s => s.sql || '').join('\n') : '';
    const dated = heads.some((_, i) => /^(\d{4}([-./]\d{1,2}){1,2}( .*)?|\d{4}년.*|\d{1,2}월|(19|20)\d{4}(\d{2})?)$/.test(cell(rows[0], i)));
    const nums = i => {      // 열의 값: 숫자만 있고 단위가 같을 때만
      const got = rows.map(r => cell(r, i)).filter(v => v && v !== '-' && !/^(null|none)$/i.test(v)).map(v => v.match(/^(-?[\d,]*\d(?:\.\d+)?)\s*(원|건|명|개|주|좌|회|%)?$/));
      if (!got.length || got.some(m => !m) || new Set(got.map(m => m[2] || '')).size > 1) return null;
      const n = got.map(m => m[1].replace(/,/g, '')), d = Math.max(...n.map(x => (x.split('.')[1] || '').length));
      return n.some(x => /^-?0\d/.test(x)) ? null : { n, d, unit: got[0][2] || '' };
    };
    const comma = x => { const [a, b] = x.split('.'); return a.replace(/\B(?=(\d{3})+$)/g, ',') + (b ? '.' + b : ''); };
    const kinds = heads.map((h, i) => i ? aggKind(h) : ''), cells = heads.map((h, i) => {
      if (kinds[i] !== 'sum' || NO_SUM.test(h) || (dated && /잔고|잔액|보유|평가|재고/.test(h)) || (/count\s*\(\s*distinct/i.test(sql) && /수$|수\s*\(/.test(h))) return null;
      const c = nums(i); if (!c || c.unit === '%') return null;
      const { n, d } = c, s = n.reduce((x, y) => x + BigInt(y.replace('.', '') + '0'.repeat(d - (y.split('.')[1] || '').length)), 0n), neg = s < 0n, u = String(neg ? -s : s).padStart(d + 1, '0');
      return { k: '합계', v: (neg ? '-' : '') + comma(u.slice(0, u.length - d) + (d ? '.' + u.slice(-d) : '')) + c.unit, c, total: Number(s) / 10 ** d };
    });
    const summed = cells.filter(x => x && x.c.n.length === rows.length);
    heads.forEach((h, i) => {
      const kind = kinds[i], c = kind && kind !== 'sum' ? nums(i) : null; if (!c) return;
      const v = c.n.map(Number);
      if (kind !== 'avg') { const m = kind === 'min' ? Math.min(...v) : Math.max(...v); cells[i] = { k: kind === 'min' ? '최소' : '최대', v: comma(c.n[v.indexOf(m)]) + c.unit }; return; }
      // 같은 표에 합계 열이 있고 '합계 ÷ 평균'이 행마다 정수(건수)이면, 건수를 반영한 평균을 낸다. 평균끼리 그냥 평균하면 값이 틀어진다
      let mean = null;
      for (const s of v.length === rows.length && c.unit !== '%' ? summed : []) {
        const cnt = s.c.n.map((x, r) => { const q = Number(x) / v[r], k = Math.round(q), tol = (k * 10 ** -c.d + 10 ** -s.c.d) / Math.abs(v[r]); return k >= 1 && tol < .02 && Math.abs(q - k) <= tol + 1e-9 ? k : 0; });
        if (cnt.every(Boolean)) { mean = s.total / cnt.reduce((a, b) => a + b, 0); break; }
      }
      const m = mean === null ? v.reduce((a, b) => a + b, 0) / v.length : mean;
      cells[i] = { k: mean === null ? '단순 평균' : '평균', v: comma(m.toFixed(c.d || (Math.abs(m) < 100 && m % 1 ? 1 : 0))) + c.unit,
        tip: mean === null ? '표에 보이는 값들을 그냥 평균한 값입니다. 행마다의 건수는 반영하지 않았습니다.' : '합계를 전체 건수(고객 수 등)로 나눈 평균입니다. 표에 보이는 평균들을 그냥 평균한 값과 다를 수 있습니다.' };
    });
    if (!cells.some(Boolean)) return;
    const q = a.previousElementSibling ? a.previousElementSibling.textContent : '', cut = [...sql.matchAll(/\blimit\s+(\d+)/gi)].some(m => +m[1] === rows.length);
    const part = cut || (res && res.rows && res.rows.length > rows.length) || /상위|하위|top\s*\d|\d+\s*(개|명|곳|위|건)/i.test(q), only = cells.every(x => !x || x.k === '합계');
    const tr = document.createElement('tr'); tr.className = 'sum';
    heads.forEach((_, i) => {
      const td = document.createElement('td'), x = cells[i];
      if (!i) td.textContent = part ? '위 ' + rows.length + '행' + (only ? ' 합계' : '') : only ? '전체 합계' : '전체';
      else if (x) {
        td.className = rows[0].children[i].className;
        if (!only) { const k = document.createElement('span'); k.className = 'agk'; k.textContent = x.k; td.append(k); }
        td.append(x.v); if (x.tip) td.title = x.tip;
      }
      tr.append(td);
    });
    if (part) tr.title = '전체가 아니라 이 표에 보이는 ' + rows.length + '행만 계산한 값입니다.';
    t.querySelector('tbody').append(tr);
  }
  function mark(a) {
    const md = a.querySelector('.body > .md'), st = a.querySelector('.stepper');
    if (!md || !st || !a.querySelector('.adm .uinfo') || md.dataset.kpi) return;
    md.dataset.kpi = '1';
    const looked = [...st.querySelectorAll('.schip')].some(c => !/온톨로지|상세|Ontology|Details/.test(c.textContent));
    const list = md.querySelector('.rvtable') ? fromTable(md) : fromText(md);
    if (looked) hilite(md);
    total(md, a);
    if (!list.length) return;
    if (!looked) {
      const w = el('kpi-warn', ''), b = document.createElement('b');
      b.textContent = list[0].v;
      w.append('⚠ 확인 필요: ', b, ' — 이번 질문에서는 데이터를 조회하지 않았습니다. 앞 대화를 보고 쓴 값이거나 추정일 수 있습니다.');
      md.prepend(w);
      return;
    }
    const box = el('kpis', '');
    for (const k of list) { const c = el('kpi', ''); if (k.l) c.append(el('kpi-l', k.l)); c.append(el('kpi-v', k.v)); if (k.s) c.append(el('kpi-s', k.s)); box.append(c); }
    const head = md.querySelector('.rhead');
    if (head) head.after(box); else md.prepend(box);
    const tb = md.querySelector('.rvtable');   // 카드에 다 나온 한 줄짜리 표는 숨긴다 (SQL·내려받기는 그대로)
    if (tb && tb.querySelectorAll('tbody tr').length === 1 && tb.querySelectorAll('td.num').length <= 3) tb.classList.add('kpi-hide');
  }
  const RANK = /^(순위|순번|번호|rank|ranking|no|rn|row_num)$/i;
  const short = n => { if (LANG === 'en') return n.toLocaleString('en-US', { notation: 'compact', maximumFractionDigits: 2 }); const a = Math.abs(n), f = (v, d) => v.toLocaleString(LOCALE, { maximumFractionDigits: d }); return a >= 1e12 ? f(n / 1e12, 2) + '조' : a >= 1e8 ? f(n / 1e8, 2) + '억' : a >= 1e5 ? f(n / 1e4, 0) + '만' : f(n, 2); };
  // 차트: 막대·점 위에 값을 작게 쓰고, 긴 축 숫자는 줄이고, 순위 같은 번호 계열은 그리지 않는다
  function chart(svg) {
    if (svg.dataset.lab) return;
    svg.dataset.lab = '1';
    const num = t => { const m = String(t).replace(/[,\s₩$]/g, '').match(/^([-+]?\d+(?:\.\d+)?)(조|억|만|천)?[^\d]*$/); return m ? Number(m[1]) * ({ 조: 1e12, 억: 1e8, 만: 1e4, 천: 1e3 }[m[2]] || 1) : NaN; };
    // 왼쪽·오른쪽 축: 긴 숫자가 하나라도 있으면 그 축을 모두 줄여 쓰고, 그래도 넘치면 그림 폭을 넓힌다
    const tick = v => LANG !== 'en' && Math.abs(v) >= 1e4 && Math.abs(v) < 1e8 ? (v / 1e4).toLocaleString(LOCALE, { maximumFractionDigits: 2 }) + '만' : short(v);
    let x0 = 0, x1 = 760;
    ['end', 'start'].forEach(side => {
      const ts = [...svg.querySelectorAll('text.cax[text-anchor=' + side + ']:not([transform])')];
      if (ts.some(t => t.textContent.length > 7)) ts.forEach(t => { const v = num(t.textContent); if (isFinite(v)) t.textContent = tick(v) + (/%$/.test(t.textContent) ? '%' : ''); });
      ts.forEach(t => { const x = Number(t.getAttribute('x')), w = t.getComputedTextLength() + 2; if (side === 'end') x0 = Math.min(x0, x - w); else x1 = Math.max(x1, x + w); });
    });
    if (x0 < 0 || x1 > 760) svg.setAttribute('viewBox', Math.floor(x0) + ' 0 ' + Math.ceil(x1 - Math.floor(x0)) + ' 300');
    const table = svg.closest('.md') && svg.closest('.md').querySelector('.rvtable table'), slots = [...svg.querySelectorAll('.chit')];
    if (!table || !slots.length) return;
    const heads = [...table.querySelectorAll('thead th')].map(x => x.textContent.trim()), rows = [...table.querySelectorAll('tbody tr:not(.sum)')];
    const nameOf = t => (t.dataset.name || t.textContent).trim(), spec = JSON.parse(svg.closest('.cwrap').dataset.spec);
    const one = [...svg.querySelectorAll('text')].find(t => heads.includes(t.textContent.trim()));
    const series = [1, 2, 3].map(n => { const box = svg.querySelector('rect.cs' + n + '[rx]'); return { n, box, name: box ? box.nextElementSibling : n === 1 ? one : null, marks: [...svg.querySelectorAll('path.cs' + n + ',circle.cs' + n + ',rect.cs' + n + ':not([rx])')] }; }).filter(s => s.marks.length && s.name);
    const drop = series.length > 1 ? series.filter(s => RANK.test(nameOf(s.name))) : [];
    if (drop.length === series.length) drop.pop();
    drop.forEach(s => { s.marks.forEach(m => m.remove()); svg.querySelectorAll('polyline.cl' + s.n).forEach(m => m.remove()); if (s.box) s.box.remove(); s.name.remove(); });
    const left = series.filter(s => !drop.includes(s)), mid = i => Number(slots[i].getAttribute('x')) + Number(slots[i].getAttribute('width')) / 2;
    if (drop.length && left.length === 1) {
      left[0].marks.forEach((m, i) => { if (m.tagName !== 'circle' && slots[i]) { const b = m.getBBox(); m.setAttribute('transform', 'translate(' + (mid(i) - b.x - b.width / 2) + ',0)'); } });
      if (left[0].box) { left[0].box.setAttribute('x', 56); left[0].name.setAttribute('x', 74); }
    }
    // 범례: 이름 길이에 맞춰 자리를 잡는다
    const keys = left.filter(s => s.box), wide = () => keys.reduce((n, s) => n + s.name.getComputedTextLength() + 42, -24);
    if (keys.length > 1) {
      if (wide() > 690) { const z = Math.max(8, Math.floor(120 * 690 / wide()) / 10); keys.forEach(s => { s.name.style.fontSize = z + 'px'; }); }
      let x = 56;
      keys.forEach(s => { s.box.setAttribute('x', x); s.name.setAttribute('x', x + 18); x += s.name.getComputedTextLength() + 42; });
    }
    if (rows.length !== slots.length) return;
    // 축에 고객번호 같은 번호가 오면 이름으로 바꾸고, 같은 이름이 또 있을 때만 번호를 붙인다
    const nm = heads.findIndex(x => /(명|이름|_nm|name)$/i.test(x)), axis = [...svg.querySelectorAll('text.cax[text-anchor=middle]')];
    if (nm > 0 && axis.length === rows.length) {
      const names = rows.map(r => r.children[nm].textContent.trim());
      axis.forEach((t, i) => { const code = t.textContent.trim(); if (names[i] && /\d/.test(code) && !/\d/.test(names[i])) t.textContent = names[i].slice(0, 12) + (names.indexOf(names[i]) !== names.lastIndexOf(names[i]) ? ' ' + code : ''); });
    }
    // 선 차트의 숫자 자리: 축 이름 쪽으로 내려가거나 다른 점·숫자와 겹치면 다음 자리로 옮긴다
    const at = (m, a) => Number(m.getAttribute(a)), floor = at(slots[0], 'y') + at(slots[0], 'height') - 3, used = slots.map(() => []);
    const spot = (i, m, below, size) => {
      const up = at(m, 'cy') - 8, down = at(m, 'cy') + 14, dots = left.map(s => s.marks[i]).filter(d => d && d !== m).map(d => at(d, 'cy'));
      const free = y => y <= floor && y - size >= 16 && !used[i].some(u => Math.abs(u - y) < size + 1) && !dots.some(c => c > y - size - 3 && c < y + 5);
      const y = (below ? [down, up] : [up, down]).concat(up - size - 2, down + size + 2, up - 2 * size - 4).find(free);
      used[i].push(y === undefined ? up : y);
      return used[i][used[i].length - 1];
    };
    left.forEach((s, k) => {
      const col = heads.indexOf(nameOf(s.name)), src = spec.series.find(x => x.name.trim() === nameOf(s.name)), unit = src && src.unit === '%' ? '%' : '';
      if (col < 0 || s.marks.length !== rows.length) return;
      const vals = unit && src.values.length === rows.length ? src.values : rows.map(r => num(r.children[col].textContent)), room = Number(slots[0].getAttribute('width')) / (s.marks[0].tagName !== 'circle' ? left.length : 1);
      const full = vals.map(v => v.toLocaleString(LOCALE, Math.abs(v) < 1 ? { maximumSignificantDigits: 2 } : { maximumFractionDigits: 2 }) + unit), wide = a => Math.max(...a.map(t => [...t].reduce((n, c) => n + (/[가-힣%]/.test(c) ? 1.8 : 1), 0))) * 5.6 + 3;
      const text = wide(full) <= room ? full : vals.map(v => short(v) + unit);
      const size = wide(text) <= room ? 9.5 : Math.max(6.5, 9.5 * room / wide(text));
      if (size <= 6.5 && (slots.length > 40 || (left.length > 1 && s.marks[0].tagName !== 'circle'))) return;
      s.marks.forEach((m, i) => {
        if (!isFinite(vals[i])) return;
        const b = m.getBBox(), t = document.createElementNS('http://www.w3.org/2000/svg', 'text'), bar = m.tagName !== 'circle';
        t.textContent = text[i]; t.setAttribute('class', 'cval'); t.setAttribute('text-anchor', 'middle'); t.setAttribute('font-size', size);
        t.setAttribute('x', bar && left.length > 1 ? b.x + b.width / 2 : mid(i));
        t.setAttribute('y', bar ? (vals[i] < 0 && b.y + b.height + 10 <= floor + 3 ? b.y + b.height + 10 : b.y - 4) : spot(i, m, k % 2, size));
        svg.insertBefore(t, slots[0]);
      });
    });
  }
  let timer;
  const run = () => { clearTimeout(timer); timer = setTimeout(() => { document.querySelectorAll('.a').forEach(mark); document.querySelectorAll('.cwrap svg').forEach(chart); }, 60); };
  new MutationObserver(run).observe(document.querySelector('main'), { childList: true, subtree: true });
  run();
})();
</script>
</body></html>"""


if __name__ == "__main__":
    os.makedirs(DATA_DIR, exist_ok=True)
    # Cloudera AI Application은 127.0.0.1:CDSW_APP_PORT 로 들어오는 요청을 앱에 넘겨 줍니다
    threading.Thread(target=_watchdog, daemon=True).start()
    app.run(host="127.0.0.1", port=int(os.environ.get("CDSW_APP_PORT", "8090")), threaded=True)
