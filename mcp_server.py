"""
CDP 통합 MCP 서버 (Cloudera AI Application 또는 stdio)

Impala(Iceberg), Ranger, Atlas, OpenSearch 도구를 하나의 MCP 서버로 묶습니다.
모든 호출은 '요청한 사용자의 Knox 토큰' 또는 Kerberos 티켓으로 인증하므로, 결과는 그 사용자의 Ranger 권한 안에서만 나옵니다.

참고한 서버
  - https://github.com/cloudera/iceberg-mcp-server          (Impala 조회)
  - https://github.com/frothkoetter/ranger-mcp-server       (Ranger REST)
  - https://github.com/frothkoetter/data-contract-mcp-server (Atlas REST)
  - https://github.com/opensearch-project/opensearch-mcp-server-py (OpenSearch)

Knox 토큰을 받는 순서
  1) HTTP 모드: 요청 헤더 X-Knox-Token (KNOX_TOKEN_HEADER로 이름 변경 가능)
  2) stdio 모드: 환경변수 KNOX_TOKEN (챗봇 앱이 질문마다 사용자 토큰을 넣어 실행합니다)

Kerberos로 연결할 때 (Knox를 거치지 않고 서비스에 바로 연결, stdio 전용)
  CDP_AUTH=kerberos    KRB5CCNAME의 티켓을 씁니다 (챗봇 앱이 질문한 사용자의 티켓을 넣어 실행합니다)
  IMPALA_PORT 기본 21050, IMPALA_KRB_SERVICE 기본 impala, IMPALA_KRB_HOST (선택, 로드밸런서를 거칠 때 principal의 호스트)

환경변수
  MCP_TRANSPORT        stdio | http | sse (CAI 앱으로 띄우면 기본 http, 주소는 https://<앱주소>/mcp)
  KNOX_TOKEN_HEADER    (선택) 토큰 헤더 이름, 기본 X-Knox-Token
  KNOX_AUTH_MODE       (선택) REST 호출에 토큰을 보내는 방법: cookie(hadoop-jwt, 기본) | bearer | basic(passcode)
  KNOX_COOKIE_NAME     (선택) 기본 hadoop-jwt
  VERIFY_SSL           (선택) 기본 true. CA_BUNDLE로 인증서 파일 지정 가능
  HTTP_TIMEOUT_SECONDS (선택) 기본 30
  MAX_ROWS             (선택) SQL 결과 최대 행, 기본 200
  ENABLE_WRITE_TOOLS   (선택) Ranger 정책 생성 같은 쓰기 도구 사용, 기본 false

  # 서비스별 주소 (비우면 그 서비스 도구는 등록하지 않음)
  IMPALA_HOST, IMPALA_PORT(443), IMPALA_HTTP_PATH(cliservice), IMPALA_DATABASE(default), IMPALA_USE_SSL(true)
  IMPALA_AUTH          jwt(기본, Knox 토큰을 Bearer로) | passcode(Knox passcode basic) | ldap(IMPALA_USER/IMPALA_PASSWORD)
  RANGER_URL           예: https://<knox>/<dl>/cdp-proxy-api/ranger   (/service 는 자동으로 붙임)
  ATLAS_URL            예: https://<knox>/<dl>/cdp-proxy-api/atlas/api/atlas
  OPENSEARCH_URL       예: https://<knox>/<dh>/cdp-proxy-api/opensearch  또는 https://<host>:9200
  OPENSEARCH_MODEL_ID  (선택) neural(semantic) 검색에 쓸 임베딩 모델 ID
  <SVC>_AUTH_MODE      (선택) 서비스별 인증 방식 (RANGER_AUTH_MODE 등). 값은 KNOX_AUTH_MODE와 같음
  <SVC>_USER/<SVC>_PASSWORD (선택) Knox 토큰이 없을 때 쓸 서비스 계정 (데모용)
"""

import base64
import functools
import json
import os
import re
import subprocess
import time
from urllib.parse import urlsplit

import requests
from fastmcp import FastMCP


def _flag(name, default="false"):
    return os.environ.get(name, default).strip().lower() in ("1", "true", "yes", "on")


KNOX_TOKEN_HEADER = os.environ.get("KNOX_TOKEN_HEADER", "X-Knox-Token")
KNOX_AUTH_MODE = os.environ.get("KNOX_AUTH_MODE", "cookie").lower()
KNOX_COOKIE_NAME = os.environ.get("KNOX_COOKIE_NAME", "hadoop-jwt")
VERIFY = os.environ.get("CA_BUNDLE") or _flag("VERIFY_SSL", "true")
TIMEOUT = int(os.environ.get("HTTP_TIMEOUT_SECONDS", "30"))
MAX_ROWS = int(os.environ.get("MAX_ROWS", "200"))
MAX_OUT = int(os.environ.get("MAX_OUTPUT_CHARS", "60000"))
WRITE = _flag("ENABLE_WRITE_TOOLS")
KERBEROS = os.environ.get("CDP_AUTH", "knox").strip().lower() == "kerberos"

URLS = {
    "ranger": os.environ.get("RANGER_URL", "").rstrip("/"),
    "atlas": os.environ.get("ATLAS_URL", "").rstrip("/"),
    "opensearch": os.environ.get("OPENSEARCH_URL", "").rstrip("/"),
}
if URLS["ranger"] and not URLS["ranger"].endswith("/service"):
    URLS["ranger"] += "/service"
IMPALA_HOST = os.environ.get("IMPALA_HOST", "").strip()

mcp = FastMCP(name="CDP MCP (Iceberg · Ranger · Atlas · OpenSearch)")


# ---------------------------------------------------------------------------
# Knox 토큰
# ---------------------------------------------------------------------------

def knox_token() -> str:
    """HTTP 요청 헤더 → 환경변수 순서로 Knox 토큰을 찾습니다."""
    try:
        from fastmcp.server.dependencies import get_http_headers
        headers = {k.lower(): v for k, v in (get_http_headers(include_all=True) or {}).items()}
        tok = headers.get(KNOX_TOKEN_HEADER.lower(), "").strip()
        if tok:
            return tok
    except Exception:
        pass
    return os.environ.get("KNOX_TOKEN", "").strip()


def knox_passcode() -> str:
    """토큰과 함께 발급된 Knox passcode (BASIC만 받는 cdp-proxy-api용)."""
    try:
        from fastmcp.server.dependencies import get_http_headers
        h = {k.lower(): v for k, v in (get_http_headers(include_all=True) or {}).items()}
        if h.get("x-knox-passcode"):
            return h["x-knox-passcode"].strip()
    except Exception:
        pass
    return os.environ.get("KNOX_PASSCODE", "").strip()


def jwt_claims(tok: str) -> dict:
    """서명 검증 없이 JWT 본문만 읽습니다 (표시용). 검증은 Knox/각 서비스가 합니다."""
    try:
        part = tok.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    except Exception:
        return {}


def krb_principal() -> str:
    """KRB5CCNAME 티켓의 주인 (없으면 빈 값)."""
    try:
        p = subprocess.run(["klist"], capture_output=True, text=True, timeout=10, env=dict(os.environ, LC_ALL="C"))
        m = re.search(r"(?:Default principal|Principal):\s*(\S+)", p.stdout)
        return m.group(1) if m else ""
    except Exception:  # noqa: BLE001
        return ""


def krb_negotiate(host: str) -> str:
    """내 티켓으로 SPNEGO 헤더를 만듭니다. 한 번만 쓸 수 있어 요청마다 새로 만듭니다."""
    try:
        import kerberos
    except ImportError:
        raise ServiceError("kerberos 패키지가 없습니다. 앱 로그의 [launch] 메시지를 확인하세요.")
    try:
        _, ctx = kerberos.authGSSClientInit(f"HTTP@{host}")
        kerberos.authGSSClientStep(ctx, "")
        return "Negotiate " + kerberos.authGSSClientResponse(ctx)
    except kerberos.GSSError as e:
        raise ServiceError(f"Kerberos 인증 실패 (HTTP/{host}): {_gss_msg(e)}. 티켓이 없거나 만료됐으면 '내 인증'에서 다시 받으세요.")


def _gss_msg(e) -> str:
    return "; ".join(str(a[0] if isinstance(a, tuple) else a) for a in e.args)[:300]


def _out(obj) -> str:
    s = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False, default=str)
    return s if len(s) <= MAX_OUT else s[:MAX_OUT] + "…(잘림)"


# ---------------------------------------------------------------------------
# REST 공통 (Ranger / Atlas / OpenSearch)
# ---------------------------------------------------------------------------

class ServiceError(Exception):
    pass


_GOOD_MODE: dict = {}  # 서비스별로 성공한 인증 방식을 기억합니다


def _auth_kwargs(mode, tok):
    if mode == "bearer":
        return {"headers": {"Authorization": f"Bearer {tok}"}}
    if mode == "basic":
        return {"auth": ("passcode", tok)}  # Knox passcode(토큰) 기본 인증
    return {"cookies": {KNOX_COOKIE_NAME: tok}}


def _send(method, url, params, body, extra):
    headers = {"Accept": "application/json", **extra.get("headers", {})}
    for attempt in range(3):
        if extra.get("negotiate"):
            headers["Authorization"] = krb_negotiate(extra["negotiate"])
        try:
            r = requests.request(method, url, params=params, json=body, headers=headers, cookies=extra.get("cookies"),
                                 auth=extra.get("auth"), verify=VERIFY, timeout=TIMEOUT, allow_redirects=False)
        except requests.RequestException as e:
            if attempt == 2:
                raise ServiceError(f"연결 실패: {e}")
            time.sleep(1.5 * (attempt + 1))
            continue
        if r.status_code in (502, 503, 504) and attempt < 2:
            time.sleep(1.5 * (attempt + 1))
            continue
        return r


def rest(svc: str, method: str, path: str, params=None, body=None):
    base = URLS.get(svc)
    if not base:
        raise ServiceError(f"{svc} 주소가 설정되지 않았습니다 ({svc.upper()}_URL).")
    tok = "" if KERBEROS else knox_token()
    if KERBEROS:
        attempts = [("kerberos", {"negotiate": urlsplit(base).hostname})]
    elif tok:
        first = _GOOD_MODE.get(svc) or os.environ.get(f"{svc.upper()}_AUTH_MODE", KNOX_AUTH_MODE).lower()
        modes = [first] + [m for m in ("passcode", "bearer", "cookie", "basic") if m != first]
        pc = knox_passcode()
        attempts = [(m, {"auth": ("passcode", pc)} if m == "passcode" else _auth_kwargs(m, tok))
                    for m in modes if m != "passcode" or pc]
    elif os.environ.get(f"{svc.upper()}_USER"):
        attempts = [("user", {"auth": (os.environ[f"{svc.upper()}_USER"], os.environ.get(f"{svc.upper()}_PASSWORD", ""))})]
    else:
        raise ServiceError("Knox 토큰이 없습니다. 챗봇 화면에서 Knox 토큰을 등록하세요.")
    for mode, extra in attempts:  # Knox 토폴로지마다 받는 방식이 달라 401이면 다음 방식으로 다시 시도합니다
        r = _send(method, base + path, params, body, extra)
        if r.status_code not in (301, 302, 303, 307, 401):
            _GOOD_MODE[svc] = mode
            break
    if r.status_code in (301, 302, 303, 307, 401):  # Knox는 인증 실패 시 로그인 페이지로 넘기기도 합니다
        if KERBEROS:
            raise ServiceError(f"{svc} 인증 실패(HTTP {r.status_code}): 이 주소가 Kerberos(SPNEGO)를 받는 서비스 직접 주소인지, "
                               f"사용자({krb_principal() or '티켓 없음'})가 등록돼 있는지 확인하세요.")
        raise ServiceError(f"{svc} 인증 실패(HTTP {r.status_code}): Knox 토큰이 만료됐거나 이 경로에서 허용되지 않습니다.")
    if r.status_code == 403:
        body = re.sub(r"<[^>]+>", " ", r.text or "")
        body = re.sub(r"\s+", " ", body).strip()[:300]
        raise ServiceError(f"{svc} 권한 없음(HTTP 403, 인증 방식 {mode}): {body or '이 사용자에게 허용되지 않은 요청입니다.'}")
    if r.status_code >= 400:
        raise ServiceError(f"{svc} 오류 HTTP {r.status_code}: {r.text[:800]}")
    if not r.content:
        return {}
    try:
        return r.json()
    except ValueError:
        return {"text": r.text[:MAX_OUT]}


def tool(enabled=True):
    """도구 등록 + 예외를 JSON 오류로 바꿔 LLM이 읽을 수 있게 합니다."""
    def deco(fn):
        @functools.wraps(fn)
        def wrap(*a, **kw):
            try:
                return _out(fn(*a, **kw))
            except ServiceError as e:
                return _out({"error": str(e)})
            except Exception as e:  # noqa: BLE001
                return _out({"error": f"{type(e).__name__}: {e}"})
        return mcp.tool()(wrap) if enabled else wrap
    return deco


@tool()
def whoami() -> str:
    """현재 요청의 인증 사용자(Knox 토큰 또는 Kerberos 티켓), 만료 시각, 사용 가능한 서비스 목록을 돌려줍니다."""
    services = {"impala": bool(IMPALA_HOST), **{k: bool(v) for k, v in URLS.items()}}
    if KERBEROS:
        p = krb_principal()
        return {"knox_user": p.split("@")[0].split("/")[0] or None, "auth": "kerberos", "principal": p or None,
                "has_token": bool(p), "services": services}
    tok = knox_token()
    c = jwt_claims(tok) if tok else {}
    return {"knox_user": c.get("sub"), "issuer": c.get("iss"),
            "expires_at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(c["exp"])) if c.get("exp") else None,
            "has_token": bool(tok), "services": services}


# ---------------------------------------------------------------------------
# Impala / Iceberg
# ---------------------------------------------------------------------------

_READONLY = ("select", "show", "describe", "with", "explain", "values")
_IDENT = re.compile(r"^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)?$")


def _impala():
    """연결 + 세션 열기까지 해 보고, 실패하면 다음 인증 방식으로 (impyla는 세션을 열 때 실제로 인증합니다)."""
    from impala.dbapi import connect
    if KERBEROS:
        return _impala_kerberos(connect)
    kw = dict(host=IMPALA_HOST, port=int(os.environ.get("IMPALA_PORT", "443")),
              database=os.environ.get("IMPALA_DATABASE", "default"),
              use_http_transport=_flag("IMPALA_USE_HTTP_TRANSPORT", "true"),
              http_path=os.environ.get("IMPALA_HTTP_PATH", "cliservice"),
              use_ssl=_flag("IMPALA_USE_SSL", "true"), timeout=int(os.environ.get("IMPALA_TIMEOUT", "300")))
    if os.environ.get("CA_BUNDLE"):  # 사설 CA (예: CDP Base 클러스터 CA)
        kw["ca_cert"] = os.environ["CA_BUNDLE"]
    mode = os.environ.get("IMPALA_AUTH", "jwt").lower()
    tok, pc = knox_token(), knox_passcode()
    if mode == "ldap" or (not tok and os.environ.get("IMPALA_USER")):
        attempts = [dict(auth_mechanism="LDAP", user=os.environ.get("IMPALA_USER"), password=os.environ.get("IMPALA_PASSWORD"))]
    elif not tok:
        raise ServiceError("Knox 토큰이 없습니다. 챗봇 화면에서 Knox 토큰을 등록하세요.")
    else:
        # cookie: KnoxSSO 쿠키를 받는 cdp-proxy 토폴로지용 (impyla에 hadoop-jwt 쿠키 헤더를 직접 넣음)
        cookie = [dict(auth_mechanism="NOSASL", get_user_custom_headers_func=lambda: [("Cookie", f"{KNOX_COOKIE_NAME}={tok}")])]
        attempts = (cookie if mode == "cookie" else []) + \
                   ([dict(auth_mechanism="LDAP", user="passcode", password=pc)] if pc else []) + \
                   [dict(auth_mechanism="JWT", jwt=tok), dict(auth_mechanism="LDAP", user="passcode", password=tok)] + \
                   ([] if mode == "cookie" else cookie)
    errors = []
    for a in attempts:
        conn = None
        try:
            conn = connect(**kw, **a)
            conn.cursor().close()
            return conn
        except Exception as e:  # noqa: BLE001
            errors.append(f"{a.get('auth_mechanism')}{'(passcode)' if a.get('user') == 'passcode' else ''}: {type(e).__name__}")
            try:
                conn and conn.close()
            except Exception:  # noqa: BLE001
                pass
    raise ServiceError(f"Impala 연결 실패 [{', '.join(errors)}]. 상태 확인: {_impala_http_status()}")


def _impala_kerberos(connect):
    """Impala에 Kerberos로 바로 연결합니다 (기본: HS2 바이너리 21050. IMPALA_USE_HTTP_TRANSPORT=true면 HTTP)."""
    http = _flag("IMPALA_USE_HTTP_TRANSPORT", "false")
    kw = dict(host=IMPALA_HOST, port=int(os.environ.get("IMPALA_PORT") or 21050), auth_mechanism="GSSAPI",
              kerberos_service_name=os.environ.get("IMPALA_KRB_SERVICE") or "impala",
              database=os.environ.get("IMPALA_DATABASE") or "default", use_ssl=_flag("IMPALA_USE_SSL", "true"),
              timeout=int(os.environ.get("IMPALA_TIMEOUT", "300")))
    if os.environ.get("IMPALA_KRB_HOST"):
        kw["krb_host"] = os.environ["IMPALA_KRB_HOST"]
    if http:
        kw.update(use_http_transport=True, http_path=os.environ.get("IMPALA_HTTP_PATH") or "cliservice")
    if os.environ.get("CA_BUNDLE"):
        kw["ca_cert"] = os.environ["CA_BUNDLE"]
    conn = None
    try:
        conn = connect(**kw)
        conn.cursor().close()
        return conn
    except Exception as e:  # noqa: BLE001
        try:
            conn and conn.close()
        except Exception:  # noqa: BLE001
            pass
        raise ServiceError(f"Impala Kerberos 연결 실패 ({kw['host']}:{kw['port']}, 사용자 {krb_principal() or '티켓 없음'}): "
                           f"{type(e).__name__}: {str(e)[:300]}")


def _impala_http_status() -> str:
    """impyla가 실제 원인을 가릴 때(재시도 중 'NoneType'.close 오류 등), Knox/Impala HTTP 경로를 직접 불러 상태를 알려 줍니다."""
    tok, pc = knox_token(), knox_passcode()
    url = f"https://{IMPALA_HOST}:{os.environ.get('IMPALA_PORT', '443')}/{os.environ.get('IMPALA_HTTP_PATH', 'cliservice').lstrip('/')}"
    try:
        r = requests.post(url, data=b"", timeout=20, verify=VERIFY, allow_redirects=False,
                          auth=("passcode", pc) if pc else None,
                          headers={"Content-Type": "application/x-thrift", **({"Authorization": f"Bearer {tok}"} if tok and not pc else {})})
        hint = {401: "Knox 인증 실패(토큰 만료/무효)", 403: "권한 없음", 404: "Knox에 impala 경로가 없음",
                500: "Knox가 Impala에 연결하지 못함(Impala HS2 HTTP 포트·Knox 서비스 설정 확인)",
                502: "Knox가 Impala에 연결하지 못함", 503: "Impala 서비스가 응답하지 않음"}.get(r.status_code, "")
        body = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", r.text or "")).strip()[:300]
        return f"{url} → HTTP {r.status_code} {hint} {body}".strip()
    except Exception as e:  # noqa: BLE001
        return f"{url} → 연결 실패: {e}"


def run_sql(sql: str, max_rows: int = MAX_ROWS) -> dict:
    try:
        conn = _impala()
    except ServiceError:
        raise
    except Exception as e:  # noqa: BLE001
        raise ServiceError(f"Impala 연결 실패 ({type(e).__name__}: {str(e)[:200]}). 상태 확인: {_impala_http_status()}")
    try:
        cur = conn.cursor()
        cur.execute(sql)
        if not cur.description:
            return {"columns": [], "rows": [], "row_count": 0, "message": "실행 완료"}
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(max_rows + 1)
        truncated = len(rows) > max_rows
        rows = rows[:max_rows]
        return {"columns": cols, "rows": [dict(zip(cols, [None if v is None else str(v) for v in r])) for r in rows],
                "row_count": len(rows), "truncated": truncated,
                "effective_user": krb_principal() if KERBEROS else jwt_claims(knox_token()).get("sub") or os.environ.get("IMPALA_USER")}
    finally:
        conn.close()


@tool(bool(IMPALA_HOST))
def impala_execute_query(sql: str, max_rows: int = 200) -> str:
    """Impala에서 읽기 전용 SQL(SELECT/SHOW/DESCRIBE/WITH/EXPLAIN)을 실행하고 결과 표를 JSON으로 돌려줍니다.
    Iceberg 테이블도 일반 테이블처럼 조회합니다. 결과는 로그인한 Knox 사용자의 Ranger 권한으로 제한됩니다."""
    body = re.sub(r"^\s*((--[^\n]*\n)|(/\*.*?\*/))*\s*", "", sql.strip(), flags=re.S)
    first = (body.split() or [""])[0].lower()
    if first not in _READONLY:
        return {"error": "읽기 전용 쿼리(SELECT/SHOW/DESCRIBE/WITH/EXPLAIN)만 실행할 수 있습니다."}
    if ";" in sql.strip().rstrip(";"):
        return {"error": "한 번에 하나의 문장만 실행할 수 있습니다."}
    return run_sql(sql.strip().rstrip(";"), max(1, min(int(max_rows or MAX_ROWS), 1000)))


@tool(bool(IMPALA_HOST))
def impala_list_databases() -> str:
    """접근 가능한 데이터베이스 목록."""
    return run_sql("SHOW DATABASES")


@tool(bool(IMPALA_HOST))
def impala_list_tables(database: str = "") -> str:
    """데이터베이스의 테이블 목록 (database를 비우면 기본 DB)."""
    if database and not _IDENT.match(database):
        return {"error": "잘못된 데이터베이스 이름"}
    return run_sql(f"SHOW TABLES IN {database}" if database else "SHOW TABLES")


@tool(bool(IMPALA_HOST))
def impala_describe_table(table: str) -> str:
    """테이블 컬럼 이름·타입·코멘트 (table은 db.table 형식 권장)."""
    if not _IDENT.match(table):
        return {"error": "잘못된 테이블 이름"}
    return run_sql(f"DESCRIBE {table}")


@tool(bool(IMPALA_HOST))
def iceberg_table_history(table: str) -> str:
    """Iceberg 테이블의 스냅샷 이력 (DESCRIBE HISTORY). 시점 조회(time travel) 전에 확인용."""
    if not _IDENT.match(table):
        return {"error": "잘못된 테이블 이름"}
    return run_sql(f"DESCRIBE HISTORY {table}")


# ---------------------------------------------------------------------------
# Ranger
# ---------------------------------------------------------------------------

def _policy_brief(p: dict) -> dict:
    def items(key):
        return [{"users": i.get("users"), "groups": i.get("groups"), "roles": i.get("roles"),
                 "accesses": [a.get("type") for a in i.get("accesses") or [] if a.get("isAllowed", True)]}
                for i in p.get(key) or []]
    return {"id": p.get("id"), "name": p.get("name"), "service": p.get("service"), "enabled": p.get("isEnabled"),
            "type": {0: "access", 1: "masking", 2: "row_filter"}.get(p.get("policyType"), p.get("policyType")),
            "resources": {k: v.get("values") for k, v in (p.get("resources") or {}).items()},
            "allow": items("policyItems"), "deny": items("denyPolicyItems"),
            "masking": [{"users": i.get("users"), "groups": i.get("groups"),
                         "type": (i.get("dataMaskInfo") or {}).get("dataMaskType")}
                        for i in p.get("dataMaskPolicyItems") or []],
            "row_filter": [{"users": i.get("users"), "groups": i.get("groups"),
                            "filter": (i.get("rowFilterInfo") or {}).get("filterExpr")}
                           for i in p.get("rowFilterPolicyItems") or []],
            "description": p.get("description")}


R = bool(URLS["ranger"])


@tool(R)
def ranger_list_services() -> str:
    """Ranger 서비스(hive, hdfs, kafka, tag 등) 목록."""
    return [{"id": s.get("id"), "name": s.get("name"), "type": s.get("type"), "enabled": s.get("isEnabled")}
            for s in rest("ranger", "GET", "/public/v2/api/service")]


@tool(R)
def ranger_search_policies(service_name: str = "", policy_name: str = "", user: str = "", group: str = "",
                           database: str = "", table: str = "", limit: int = 50) -> str:
    """Ranger 정책 검색. 사용자/그룹/DB/테이블 기준으로 '누가 무엇에 접근 가능한지' 확인할 때 씁니다."""
    params = {k: v for k, v in {"serviceName": service_name, "policyName": policy_name, "user": user,
                                "group": group, "resource:database": database, "resource:table": table,
                                "pageSize": max(1, min(limit, 200))}.items() if v}
    return [_policy_brief(p) for p in rest("ranger", "GET", "/public/v2/api/policy", params=params)][:limit]


@tool(R)
def ranger_get_policy(policy_id: int) -> str:
    """Ranger 정책 하나의 상세."""
    return _policy_brief(rest("ranger", "GET", f"/public/v2/api/policy/{int(policy_id)}"))


@tool(R)
def ranger_list_roles() -> str:
    """Ranger 역할 목록과 구성원."""
    return [{"id": r.get("id"), "name": r.get("name"), "users": [u.get("name") for u in r.get("users") or []],
             "groups": [g.get("name") for g in r.get("groups") or []]}
            for r in rest("ranger", "GET", "/public/v2/api/roles")]


@tool(R)
def ranger_get_user_roles(user: str) -> str:
    """특정 사용자에게 부여된 Ranger 역할."""
    return rest("ranger", "GET", f"/public/v2/api/roles/user/{requests.utils.quote(user)}")


@tool(R)
def ranger_list_users(name: str = "", limit: int = 50) -> str:
    """Ranger 사용자 검색 (이름 일부)."""
    d = rest("ranger", "GET", "/xusers/users", params={"name": name, "pageSize": limit} if name else {"pageSize": limit})
    return [{"name": u.get("name"), "groups": u.get("groupNameList"), "source": u.get("userSource")}
            for u in d.get("vXUsers") or []]


@tool(R)
def ranger_list_groups(name: str = "", limit: int = 50) -> str:
    """Ranger 그룹 검색 (이름 일부)."""
    d = rest("ranger", "GET", "/xusers/groups", params={"name": name, "pageSize": limit} if name else {"pageSize": limit})
    return [{"name": g.get("name"), "description": g.get("description")} for g in d.get("vXGroups") or []]


@tool(R)
def ranger_search_access_audits(user: str = "", resource: str = "", service: str = "", result: str = "",
                                start_date: str = "", end_date: str = "", limit: int = 25) -> str:
    """Ranger 접근 감사 로그. result는 allowed|denied, 날짜는 MM/DD/YYYY."""
    params = {"requestUser": user, "resourcePath": resource, "repoName": service, "startDate": start_date,
              "endDate": end_date, "pageSize": max(1, min(limit, 200)), "sortBy": "eventTime", "sortType": "desc",
              "accessResult": {"allowed": "1", "denied": "0"}.get(result.lower(), "")}
    d = rest("ranger", "GET", "/assets/accessAudit", params={k: v for k, v in params.items() if v})
    return [{"time": a.get("eventTime"), "user": a.get("requestUser"), "service": a.get("repoName"),
             "resource": a.get("resourcePath"), "access": a.get("accessType"), "action": a.get("action"),
             "result": "allowed" if a.get("accessResult") == 1 else "denied", "policy_id": a.get("policyId"),
             "client_ip": a.get("clientIP")} for a in d.get("vXAccessAudits") or []]


@tool(R and WRITE)
def ranger_create_policy(policy_json: str) -> str:
    """(쓰기) Ranger 정책 생성. policy_json은 Ranger public v2 정책 JSON."""
    return _policy_brief(rest("ranger", "POST", "/public/v2/api/policy", body=json.loads(policy_json)))


# ---------------------------------------------------------------------------
# Atlas
# ---------------------------------------------------------------------------

def _entity_brief(e: dict) -> dict:
    a = e.get("attributes") or {}
    return {"guid": e.get("guid"), "type": e.get("typeName"), "name": a.get("name") or e.get("displayText"),
            "qualifiedName": a.get("qualifiedName"), "owner": a.get("owner"), "description": a.get("description") or a.get("comment"),
            "classifications": e.get("classificationNames") or [c.get("typeName") for c in e.get("classifications") or []],
            "labels": e.get("labels"), "status": e.get("status")}


A = bool(URLS["atlas"])


@tool(A)
def atlas_search(query: str = "*", type_name: str = "", classification: str = "", limit: int = 25) -> str:
    """Atlas 기본 검색. type_name 예: hive_table, hive_column, hive_db, kafka_topic. classification으로 태그(PII 등) 필터."""
    body = {"query": query or "*", "limit": max(1, min(limit, 100)), "excludeDeletedEntities": True,
            "attributes": ["qualifiedName", "name", "owner", "description", "comment"]}
    if type_name:
        body["typeName"] = type_name
        if type_name in ("hive_table", "hive_column") and _has_iceberg_type():  # Iceberg 테이블·컬럼도 함께 찾습니다
            body["typeName"] = f"{type_name.replace('hive', 'iceberg')},{type_name}"
    if classification:
        body["classification"] = classification
    d = rest("atlas", "POST", "/v2/search/basic", body=body)
    if not d.get("entities") and re.search(r"[가-힣]", query or "") and "*" not in query:  # 한글 설명은 앞뒤에 *가 있어야 찾아집니다
        d = rest("atlas", "POST", "/v2/search/basic", body={**body, "query": " ".join(f"*{w}*" for w in query.split())})
    return {"approximateCount": d.get("approximateCount"), "entities": [_entity_brief(e) for e in d.get("entities") or []]}


@tool(A)
def atlas_dsl_search(query: str, limit: int = 25) -> str:
    """Atlas DSL 검색. 예: hive_table where name like 'cust*'"""
    d = rest("atlas", "GET", "/v2/search/dsl", params={"query": query, "limit": max(1, min(limit, 100))})
    return {"entities": [_entity_brief(e) for e in d.get("entities") or []]}


@tool(A)
def atlas_get_entity(guid: str = "", type_name: str = "", qualified_name: str = "") -> str:
    """Atlas 엔터티 상세. guid로, 또는 type_name+qualified_name(예: hive_table, db.tbl@cm)으로 찾습니다.
    테이블이면 컬럼 이름도 함께 돌려줍니다."""
    if guid:
        d = rest("atlas", "GET", f"/v2/entity/guid/{guid}", params={"minExtInfo": "true"})
    elif type_name and qualified_name:
        d = rest("atlas", "GET", f"/v2/entity/uniqueAttribute/type/{type_name}",
                 params={"attr:qualifiedName": qualified_name, "minExtInfo": "true"})
    else:
        return {"error": "guid 또는 type_name+qualified_name을 주세요."}
    e = d.get("entity") or {}
    out = _entity_brief(e)
    a, rel = e.get("attributes") or {}, e.get("relationshipAttributes") or {}
    cols = rel.get("columns") or a.get("columns") or []
    out["columns"] = [c.get("displayText") or (c.get("uniqueAttributes") or {}).get("qualifiedName") for c in cols][:300]
    out["meanings"] = [m.get("displayText") for m in rel.get("meanings") or []]
    for k in ("createTime", "lastAccessTime", "tableType", "comment", "type", "position"):
        if a.get(k) is not None:
            out[k] = a[k]
    if isinstance(a.get("parameters"), dict):  # 테이블 속성 (Iceberg: table_type=ICEBERG 등)
        out["parameters"] = {k: v for k, v in a["parameters"].items() if len(str(v)) < 300}
    return out


@tool(A)
def atlas_get_lineage(guid: str, direction: str = "BOTH", depth: int = 3) -> str:
    """Atlas 계보(lineage). direction은 INPUT(상류)|OUTPUT(하류)|BOTH."""
    d = rest("atlas", "GET", f"/v2/lineage/{guid}",
             params={"direction": direction.upper(), "depth": max(1, min(depth, 6))})
    names = {g: {"type": e.get("typeName"),
                 "name": (e.get("attributes") or {}).get("qualifiedName") or e.get("displayText")}
             for g, e in (d.get("guidEntityMap") or {}).items()}
    return {"base": names.get(guid), "nodes": names,
            "edges": [{"from": names.get(r["fromEntityId"], {}).get("name"), "to": names.get(r["toEntityId"], {}).get("name")}
                      for r in d.get("relations") or []]}


@tool(A)
def atlas_list_classifications() -> str:
    """Atlas 분류(태그) 정의 목록 (PII, SENSITIVE 등)."""
    d = rest("atlas", "GET", "/v2/types/typedefs", params={"type": "classification"})
    return [{"name": c.get("name"), "description": c.get("description")} for c in d.get("classificationDefs") or []]


@tool(A)
def atlas_list_glossary_terms(limit: int = 100) -> str:
    """Atlas 비즈니스 용어집과 용어 목록."""
    return [{"glossary": g.get("name"), "guid": g.get("guid"),
             "terms": [t.get("displayText") for t in g.get("terms") or []][:limit]}
            for g in rest("atlas", "GET", "/v2/glossary", params={"limit": 50}) or []]


@tool(A)
def atlas_build_context(entity_types: str = "hive_table", classification: str = "_ALL_CLASSIFICATION_TYPES",
                        max_tables: int = 100, detail_tables: int = 40, include_glossary: bool = True,
                        max_terms: int = 300) -> str:
    """(챗봇 내부용) 세션 시작 시 온톨로지를 한 번에 읽습니다: 분류(태그) 정의, 용어집 용어, 태그가 붙은 테이블과 컬럼.
    classification을 비우면 태그와 상관없이 entity_types의 엔터티를 max_tables개까지 읽습니다."""
    out = {"classifications": [], "glossaries": [], "tables": [], "errors": []}
    try:
        d = rest("atlas", "GET", "/v2/types/typedefs", params={"type": "classification"})
        out["classifications"] = [{"name": c.get("name"), "description": c.get("description"),
                                   "attributes": [a.get("name") for a in c.get("attributeDefs") or []],
                                   "supers": c.get("superTypes") or []} for c in d.get("classificationDefs") or []]
    except ServiceError as e:
        out["errors"].append(f"classifications: {e}")
    if include_glossary:
        try:
            for g in rest("atlas", "GET", "/v2/glossary", params={"limit": 50}) or []:
                try:
                    terms = rest("atlas", "GET", f"/v2/glossary/{g['guid']}/terms", params={"limit": max(1, min(max_terms, 1000))}) or []
                except ServiceError as e:
                    out["errors"].append(f"glossary {g.get('name')}: {e}")
                    terms = []
                out["glossaries"].append({
                    "name": g.get("name"), "description": g.get("shortDescription") or g.get("longDescription"),
                    "terms": [{"name": t.get("name"), "short": t.get("shortDescription"), "long": (t.get("longDescription") or "")[:600],
                               "abbr": t.get("abbreviation"), "examples": (t.get("examples") or [])[:3],
                               "assigned": [(e.get("displayText") or e.get("guid")) for e in t.get("assignedEntities") or []][:20]}
                              for t in terms if isinstance(t, dict)]})
        except ServiceError as e:
            out["errors"].append(f"glossary: {e}")
    names = [x.strip() for x in (entity_types or "hive_table").split(",") if x.strip()]
    if "hive_table" in names and "iceberg_table" not in names and _has_iceberg_type():
        names.insert(0, "iceberg_table")
    for tn in names:
        # 예전 CDP Atlas는 Iceberg도 hive_table(parameters.table_type=ICEBERG)이고, 최신 Atlas는 iceberg_table 종류가 따로 있습니다
        iceberg_only = tn.lower() in ("iceberg_table", "iceberg") and not _has_iceberg_type()
        qtype = "hive_table" if iceberg_only else "iceberg_table" if tn.lower() == "iceberg" else tn
        body = {"typeName": qtype, "limit": max(1, min(max_tables * (4 if iceberg_only else 1), 500)), "excludeDeletedEntities": True,
                "attributes": ["qualifiedName", "description", "comment", "owner", "parameters", "tableType"],
                "includeClassificationAttributes": True}
        if classification:
            body["classification"] = classification
        try:
            d = rest("atlas", "POST", "/v2/search/basic", body=body)
        except ServiceError as e:
            out["errors"].append(f"search {tn}: {e}")
            continue
        ents = d.get("entities") or []
        if iceberg_only:  # 검색 결과엔 parameters가 없어 50개씩 묶어 엔터티를 조회해 Iceberg인지 확인
            keep = set()
            guids = [e.get("guid") for e in ents if e.get("guid")]
            for i in range(0, len(guids), 50):
                try:
                    bulk = rest("atlas", "GET", "/v2/entity/bulk",
                                params={"guid": guids[i:i + 50], "minExtInfo": "true", "ignoreRelationships": "true"})
                except ServiceError as e:
                    out["errors"].append(f"iceberg check: {e}")
                    break
                for be in bulk.get("entities") or []:
                    pr = (be.get("attributes") or {}).get("parameters") or {}
                    if str(pr.get("table_type", "")).upper() == "ICEBERG" or "iceberg" in str(pr.get("storage_handler", "")).lower():
                        keep.add(be.get("guid"))
                if len(keep) >= max_tables:
                    break
            ents = [e for e in ents if e.get("guid") in keep][:max_tables]
        for e in ents:
            a = e.get("attributes") or {}
            out["tables"].append({"guid": e.get("guid"), "type": tn, "qualifiedName": a.get("qualifiedName"),
                                  "name": a.get("name") or e.get("displayText"), "description": a.get("description") or a.get("comment"),
                                  "classifications": [{"name": c.get("typeName"), "attributes": c.get("attributes") or {}}
                                                      for c in e.get("classifications") or []] or
                                                     [{"name": n} for n in e.get("classificationNames") or []]})
    for t in out["tables"][:max(0, detail_tables)]:  # 컬럼까지 (테이블 구조 조회 없이 SQL을 쓰도록)
        try:
            d = rest("atlas", "GET", f"/v2/entity/guid/{t['guid']}", params={"minExtInfo": "false"})
        except ServiceError as e:
            out["errors"].append(f"entity {t.get('qualifiedName')}: {e}")
            continue
        ent, ref = d.get("entity") or {}, d.get("referredEntities") or {}
        rel = ent.get("relationshipAttributes") or {}
        cols = []
        for c in rel.get("columns") or (ent.get("attributes") or {}).get("columns") or []:
            ce = ref.get(c.get("guid")) or {}
            ca = ce.get("attributes") or {}
            cols.append({"pos": ca.get("position") if isinstance(ca.get("position"), int) else 9999,
                         "name": ca.get("name") or c.get("displayText"), "type": ca.get("type"),
                         "comment": ca.get("comment") or ca.get("description"),
                         "tags": [x.get("typeName") for x in ce.get("classifications") or []] or ce.get("classificationNames") or []})
        cols.sort(key=lambda x: (x.pop("pos"), x.get("name") or ""))  # 테이블의 원래 컬럼 순서
        t["columns"] = cols[:200]
        t["meanings"] = [m.get("displayText") for m in rel.get("meanings") or []]
        if not t.get("description"):
            t["description"] = (ent.get("attributes") or {}).get("comment")
    return _fit(out)


_ATLAS_ICE: dict = {}


def _has_iceberg_type() -> bool:
    """최신 CDP Atlas는 Iceberg 테이블을 hive_table이 아니라 iceberg_table 종류로 등록합니다. 있는지 한 번만 확인합니다."""
    if "has" not in _ATLAS_ICE:
        try:
            rest("atlas", "GET", "/v2/types/entitydef/name/iceberg_table")
            _ATLAS_ICE["has"] = True
        except ServiceError as e:
            if "HTTP 404" not in str(e):
                return False  # 인증 오류 등은 기억하지 않고 다음에 다시 확인합니다
            _ATLAS_ICE["has"] = False
    return _ATLAS_ICE["has"]


_JOSA = re.compile(r"(으로부터|에서는|에서의|에서|으로|에게|까지|부터|보다|마다|별로|이상인|이하인|이상|이하|이랑|은|는|이|가|을|를|의|에|로|과|와|랑|도|만|별)$")
_NOISE = set("알려 알려줘 보여 보여줘 찾아 찾아줘 찾아줘봐 조회 조회해줘 조회해서 해줘 얼마 얼마야 무엇 언제 어디 누구 전체 전부 모든 합계 총합 총액 금액 정보 건수 개수 평균 최고 최저 "
             "최신 최근 가장 높은 낮은 많은 적은 순서 순으 상위 하위 기준 이번 지난 오늘 어제 이번달 지난달 올해 작년 테이블 디비 데이터 데이터베이스 컬럼 결과 그리고 있는 없는 대한 대해 관련 요약 목록 비교 분석".split())


# 질문과 컬럼 설명에서 서로 다르게 쓰는 말
_SIMILAR = {"예금": ("예수금",), "잔액": ("잔고",), "약정": ("체결",), "매출": ("판매",), "손님": ("고객",), "사원": ("직원",), "대출": ("융자",), "주식": ("종목",)}


def _question_words(text: str) -> list:
    """질문에서 찾을 낱말. 긴 합성어는 두 글자씩도 찾습니다 (체결금액 → 체결금액, 체결)."""
    out = []
    for w in re.findall(r"[가-힣]{2,}", text or ""):
        w = _JOSA.sub("", w) if len(w) > 2 else w
        parts = [w] + ([w[:2], w[-2:]] if len(w) >= 4 else [])
        parts += [x for p in parts for x in _SIMILAR.get(p, ())]
        out += [p for p in parts if len(p) >= 2 and p not in _NOISE and not re.search(r"(해줘|려줘|여줘|하는|인가|나요|까요)$", p)]
    return list(dict.fromkeys(out))[:12]


def _fit(out: dict) -> dict:
    """출력 한도(MAX_OUT)를 넘으면 JSON이 잘려 통째로 못 쓰게 되므로, 뒤쪽 테이블의 컬럼부터 덜어 냅니다."""
    while out["tables"] and len(json.dumps(out, ensure_ascii=False, default=str)) > MAX_OUT - 200:
        t = next((t for t in reversed(out["tables"]) if t.get("columns")), None)
        if t:
            t["columns"] = []
        else:
            out["tables"].pop()
    return out


def _db_table(qn) -> tuple:
    p = str(qn or "").split("@")[0].lower().split(".")
    return (p[0], p[1]) if len(p) >= 2 else ("", "")


@tool(A)
def atlas_table_metadata(database: str = "", table: str = "", question: str = "", max_tables: int = 30) -> str:
    """SQL을 쓰기 전에 테이블과 컬럼의 설명(description/comment)·타입·태그·업무 용어를 Atlas에서 읽습니다.
    database(와 table)를 알면 그것으로, 모르면 question에 업무 낱말(예: '체결금액 고객')을 넣어 설명이 맞는 테이블을 찾습니다."""
    types = (["iceberg_table"] if _has_iceberg_type() else []) + ["hive_table"]
    allt = ",".join(types + [t.replace("_table", "_column") for t in types])
    errors, found = [], {}

    def search(body):
        try:
            d = rest("atlas", "POST", "/v2/search/basic", body={"excludeDeletedEntities": True, "limit": 100,
                                                                "attributes": ["qualifiedName", "comment"], **body})
            return d.get("entities") or []
        except ServiceError as e:
            errors.append(str(e)[:200])
            return []

    def tables_of(db, tb=""):
        ents = [e for t in types for e in search({"typeName": t, "entityFilters": {"condition": "AND", "criterion": [
            {"attributeName": "qualifiedName", "operator": "startsWith", "attributeValue": f"{db}.{tb}@" if tb else f"{db}."}]}})]
        for e in ents:
            k = _db_table((e.get("attributes") or {}).get("qualifiedName"))
            if k[0] == db and (not tb or k[1] == tb) and not re.match(r"stg_\d{14}_", k[1]):
                found.setdefault(k, e["guid"])

    database, table = database.strip().strip("`").lower(), table.strip().strip("`").lower()
    if "." in table:
        database, table = table.split(".", 1)
    named = [(database, table)] if database else []
    if not named:  # 질문에 적힌 db.table 또는 DB 이름
        named = [tuple(m.lower().split(".")) for m in re.findall(r"(?<![A-Za-z0-9_.])([A-Za-z][A-Za-z0-9_]+\.[A-Za-z][A-Za-z0-9_]+)", question)]
        named += [(w.lower(), "") for w in re.findall(r"[A-Za-z][A-Za-z0-9_]{3,}", question) if w.lower() not in {x for n in named for x in n}]
        named = list(dict.fromkeys(named))[:4]
    for db, tb in named:
        tables_of(db)  # 조인에 쓰도록 같은 DB의 테이블을 함께 읽습니다
    by_name, hits = bool(found), {}
    if not found:
        for w in _question_words(question):
            for e in search({"typeName": allt, "query": f"*{w}*"}):
                a = e.get("attributes") or {}
                k = _db_table(a.get("qualifiedName"))
                if k[0] and w in f"{a.get('comment') or ''}":
                    hits.setdefault(k[0], {}).setdefault(w, set()).add(k[1])
        # 여러 낱말이 맞는 DB 하나를 고릅니다. 긴 낱말일수록 더 믿을 만합니다
        best = sorted(hits, key=lambda d: (-sum(len(w) for w in hits[d]), -len(set().union(*hits[d].values())), d))[:1]
        for db in best:
            tables_of(db)
    wanted = {t for db, t in named if t} | {t for d in hits for s in hits[d].values() for t in s}
    keys = sorted(found, key=lambda k: (k[1] not in wanted, k))[:max(1, min(max_tables, 60))]
    out = []
    for i in range(0, len(keys), 20):
        try:
            d = rest("atlas", "GET", "/v2/entity/bulk", params={"guid": [found[k] for k in keys[i:i + 20]]})
        except ServiceError as e:
            errors.append(str(e)[:200])
            continue
        ref = d.get("referredEntities") or {}
        for ent in d.get("entities") or []:
            a, rel = ent.get("attributes") or {}, ent.get("relationshipAttributes") or {}
            cols = []
            for c in (rel.get("columns") or a.get("columns") or []) + (rel.get("partitionKeys") or []):
                ce = ref.get(c.get("guid")) or {}
                ca = ce.get("attributes") or {}
                if ce.get("status", "ACTIVE") != "ACTIVE" or c.get("relationshipStatus", "ACTIVE") != "ACTIVE":
                    continue
                cols.append({"pos": ca["position"] if isinstance(ca.get("position"), int) else 9999,
                             "name": ca.get("name") or c.get("displayText"), "type": ca.get("type"),
                             "comment": ca.get("userDescription") or ca.get("comment") or ca.get("description"),
                             "tags": [x.get("typeName") for x in ce.get("classifications") or []],
                             "meanings": [m.get("displayText") for m in (ce.get("relationshipAttributes") or {}).get("meanings") or []]})
            cols.sort(key=lambda x: (x.pop("pos"), x.get("name") or ""))
            params = a.get("parameters") if isinstance(a.get("parameters"), dict) else {}
            out.append({"qualifiedName": a.get("qualifiedName"), "type": ent.get("typeName"),
                        "description": a.get("userDescription") or a.get("comment") or a.get("description") or params.get("comment"),
                        "classifications": [{"name": x.get("typeName")} for x in ent.get("classifications") or []],
                        "meanings": [m.get("displayText") for m in rel.get("meanings") or []], "columns": cols[:200]})
    order = {k: i for i, k in enumerate(keys)}
    out.sort(key=lambda t: order.get(_db_table(t["qualifiedName"]), 999))
    return _fit({"tables": out, "by_name": by_name, "more": max(0, len(found) - len(keys)), "errors": errors[:5]})


# ---------------------------------------------------------------------------
# OpenSearch (벡터 DB)
# ---------------------------------------------------------------------------

def _q(v):
    if isinstance(v, str):
        v = v.strip()
        return json.loads(v) if v else {}
    return v or {}


def _hits(d: dict, size: int) -> dict:
    hits = d.get("hits") or {}
    total = hits.get("total")
    out = {"total": total.get("value") if isinstance(total, dict) else total, "took_ms": d.get("took"), "hits": []}
    for h in (hits.get("hits") or [])[:size]:
        src = {k: v for k, v in (h.get("_source") or {}).items()  # 벡터 필드는 결과에서 뺍니다
               if not (isinstance(v, list) and len(v) > 32 and all(isinstance(x, (int, float)) for x in v[:32]))}
        out["hits"].append({"_id": h.get("_id"), "_index": h.get("_index"), "_score": h.get("_score"), **src})
    if d.get("aggregations"):
        out["aggregations"] = d["aggregations"]
    return out


O = bool(URLS["opensearch"])


@tool(O)
def opensearch_list_indices(pattern: str = "*") -> str:
    """OpenSearch 인덱스 목록 (문서 수, 크기, 상태). 시스템 인덱스(.으로 시작)는 뺍니다."""
    d = rest("opensearch", "GET", f"/_cat/indices/{requests.utils.quote(pattern or '*')}", params={"format": "json"})
    return [{"index": i.get("index"), "docs": i.get("docs.count"), "size": i.get("store.size"), "health": i.get("health")}
            for i in d if not str(i.get("index", "")).startswith(".")]


@tool(O)
def opensearch_get_mapping(index: str) -> str:
    """인덱스 필드 매핑 (knn_vector 필드와 차원 확인용)."""
    return rest("opensearch", "GET", f"/{requests.utils.quote(index)}/_mapping")


@tool(O)
def opensearch_search(index: str, query_dsl: str = "", size: int = 10) -> str:
    """OpenSearch Query DSL 검색. query_dsl은 JSON 문자열 (예: {"query":{"match":{"title":"계좌"}}}). 비우면 match_all."""
    body = _q(query_dsl) or {"query": {"match_all": {}}}
    body.setdefault("size", max(1, min(size, 100)))
    return _hits(rest("opensearch", "POST", f"/{requests.utils.quote(index)}/_search", body=body), body["size"])


@tool(O)
def opensearch_semantic_search(index: str, query_text: str, vector_field: str, k: int = 5, model_id: str = "") -> str:
    """벡터(semantic) 검색. 인덱스에 등록된 임베딩 모델(model_id)로 query_text를 벡터로 바꿔 neural 쿼리를 실행합니다."""
    mid = model_id or os.environ.get("OPENSEARCH_MODEL_ID", "")
    if not mid:
        return {"error": "임베딩 모델 ID가 없습니다 (model_id 인자 또는 OPENSEARCH_MODEL_ID)."}
    k = max(1, min(k, 50))
    body = {"size": k, "query": {"neural": {vector_field: {"query_text": query_text, "model_id": mid, "k": k}}}}
    return _hits(rest("opensearch", "POST", f"/{requests.utils.quote(index)}/_search", body=body), k)


@tool(O)
def opensearch_count(index: str, query_dsl: str = "") -> str:
    """조건에 맞는 문서 수."""
    body = _q(query_dsl)
    return rest("opensearch", "POST", f"/{requests.utils.quote(index)}/_count",
                body={"query": body["query"]} if body.get("query") else None)


@tool(O)
def opensearch_cluster_health() -> str:
    """OpenSearch 클러스터 상태."""
    return rest("opensearch", "GET", "/_cluster/health")


# ---------------------------------------------------------------------------
# 실행
# ---------------------------------------------------------------------------

try:
    from starlette.responses import JSONResponse

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_request):
        return JSONResponse({"ok": True, "mcp_path": "/mcp",
                             "services": {"impala": bool(IMPALA_HOST), **{k: bool(v) for k, v in URLS.items()}}})
except Exception:  # noqa: BLE001
    pass


def main():
    transport = os.environ.get("MCP_TRANSPORT") or ("http" if os.environ.get("CDSW_APP_PORT") else "stdio")
    if KERBEROS and transport != "stdio":  # HTTP로 띄우면 모든 요청이 서버를 띄운 사람의 티켓으로 실행됩니다
        raise SystemExit("CDP_AUTH=kerberos는 stdio에서만 쓸 수 있습니다.")
    if transport == "stdio":
        try:
            mcp.run(show_banner=False)
        except TypeError:
            mcp.run()
        return
    # Cloudera AI Application은 127.0.0.1:CDSW_APP_PORT 로 들어오는 요청을 앱에 넘겨 줍니다
    host = "127.0.0.1" if os.environ.get("CDSW_APP_PORT") else os.environ.get("MCP_HOST", "127.0.0.1")
    port = int(os.environ.get("CDSW_APP_PORT") or os.environ.get("MCP_PORT", "3030"))
    kw = dict(transport=transport, host=host, port=port)
    if transport == "http":
        kw["path"] = "/mcp"
    try:  # 프록시 뒤에서도 잘 동작하도록 세션 없이(stateless) 응답합니다
        mcp.run(**kw, stateless_http=True, show_banner=False)
    except TypeError:
        mcp.run(**kw)


if __name__ == "__main__":
    main()
