"""통합 MCP를 HTTP(CAI 앱 모드)로 띄우고, 가짜 Ranger/Atlas/OpenSearch REST로 Knox 토큰 전달을 확인합니다.
실행: uv run python tests/http_mcp_test.py
"""
import asyncio, base64, json, os, subprocess, sys, threading, time
from flask import Flask, request, jsonify

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
GOT = []
rest = Flask("fake_rest")


@rest.route("/<path:p>", methods=["GET", "POST"])
def any_(p):
    GOT.append({"path": "/" + p, "cookie": request.cookies.get("hadoop-jwt", "")[:10], "auth": request.headers.get("Authorization", "")[:12]})
    if not request.cookies.get("hadoop-jwt") and not request.headers.get("Authorization"):
        return "no auth", 401
    if p.endswith("public/v2/api/service"):
        return jsonify([{"id": 1, "name": "cm_hive", "type": "hive", "isEnabled": True}])
    if p.endswith("v2/search/basic"):
        return jsonify({"approximateCount": 1, "entities": [{"guid": "g1", "typeName": "hive_table", "classificationNames": ["PII"],
                                                             "attributes": {"name": "customers", "qualifiedName": "sales.customers@cm"}}]})
    if p.endswith("_search"):
        return jsonify({"took": 3, "hits": {"total": {"value": 1}, "hits": [{"_id": "d1", "_score": 1.2, "_source": {"title": "환불 정책", "vec": [0.1] * 64}}]}})
    return jsonify({})


def fake_jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600})}.c2lnbmF0dXJlX3Rlc3Q"


async def main():
    threading.Thread(target=lambda: rest.run(port=18002), daemon=True).start()
    env = dict(os.environ, CDSW_APP_PORT="18003", RANGER_URL="http://127.0.0.1:18002/gw/cdp-proxy-api/ranger",
               ATLAS_URL="http://127.0.0.1:18002/gw/cdp-proxy-api/atlas/api/atlas", OPENSEARCH_URL="http://127.0.0.1:18002/os",
               OPENSEARCH_AUTH_MODE="bearer")
    p = subprocess.Popen([sys.executable, os.path.join(ROOT, "mcp_server.py")], env=env, stderr=subprocess.DEVNULL)
    try:
        import requests
        for _ in range(50):
            try:
                print("health:", requests.get("http://127.0.0.1:18003/health", timeout=1).json()); break
            except Exception:
                time.sleep(0.3)
        os.environ.setdefault("DATA_DIR", "/tmp/_unused")
        import app as chat  # 챗봇 앱의 MCP 클라이언트 코드를 그대로 사용
        srv = {"name": "cdp_http", "transport": "http", "url": "http://127.0.0.1:18003/mcp", "headers": {"Authorization": "Bearer ${NOPE}"}}
        tools = await chat.mcp_list_tools(srv, fake_jwt("analyst_kim"))
        print("tools:", [t["name"] for t in tools])
        from contextlib import AsyncExitStack
        async with AsyncExitStack() as st:
            s = await chat.mcp_open(st, srv, fake_jwt("analyst_kim"))
            for name, args in [("whoami", {}), ("ranger_list_services", {}), ("atlas_search", {"query": "*", "classification": "PII"}),
                               ("opensearch_search", {"index": "docs", "query_dsl": '{"query":{"match":{"title":"환불"}}}'})]:
                r = await s.call_tool(name, args)
                parsed = chat._parse_tool_output(r.content[0].text)
                print(f"- {name}:", json.dumps(parsed, ensure_ascii=False)[:220])
        async with AsyncExitStack() as st:  # 토큰 없이 → 오류 메시지
            s = await chat.mcp_open(st, srv, "")
            print("- no token:", (await s.call_tool("ranger_list_services", {})).content[0].text)
        print("REST received:", GOT)
        assert all(g["cookie"] or g["auth"].startswith("Bearer eyJ") for g in GOT)
        assert any(g["path"].startswith("/os") and g["auth"].startswith("Bearer") for g in GOT)
        assert any(g["path"].startswith("/gw") and g["cookie"].startswith("eyJ") for g in GOT)
        print("\nOK - HTTP MCP 테스트 통과")
    finally:
        p.terminate()

asyncio.run(main())
