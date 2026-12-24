"""붙여 넣은 MCP 설정 스크립트 읽기. 실행: uv run python tests/mcp_script_test.py"""
import json, os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ["DATA_DIR"] = tempfile.mkdtemp()
import app

P = app.mcp_parse
# 표준 mcpServers, 코드 블록·주석·끝 쉼표·주소 안의 //
s = P('''```json
{
  // 설명
  "mcpServers": {
    "fs": {"command": "npx", "args": ["-y", "server", "https://a.b/c"], "env": {"A": 1, "B": true,},},
    "web": {"type": "streamable-http", "url": "https://x.y/mcp", /* 메모 */ "headers": {"Authorization": "Bearer ${K}"}, "disabled": true},
  }
}
```''')
assert [(x["name"], x["transport"], x["enabled"], x["auth"]) for x in s] == [("fs", "stdio", True, "none"), ("web", "http", False, "none")], s
assert s[0]["env"] == {"A": "1", "B": "true"} and s[0]["args"][2] == "https://a.b/c"
# 바깥 중괄호 없는 조각, 서버 하나만, 이름→서버, 예전 목록
assert P('"mcpServers": {"a": {"command": "x"}}')[0]["name"] == "a"
assert P('{"a": {"command": "x"}}')[0]["command"] == "x"
assert P('{"name": "a", "url": "https://h/mcp"}')[0]["transport"] == "http"
old = P([{"name": "cdp", "transport": "stdio", "command": "python", "args": ["/s/mcp_server.py"], "env": {}, "enabled": True, "require_knox": True},
         {"name": "o", "transport": "http", "url": "https://h/mcp", "require_knox": False, "allowed_tools": ["t"]}])
assert [x["auth"] for x in old] == ["knox", "knox_optional"] and old[1]["allowed_tools"] == ["t"]
# 저장 → 보여 주기 → 다시 읽기가 같은 결과
for lst in (s, old):
    assert P(app.mcp_script(lst)) == lst, app.mcp_script(lst)
# 통합 MCP 자동 판정
assert P('{"c": {"command": "python", "args": ["/s/mcp_server.py"]}}')[0]["auth"] == "knox"
assert P('{"c": {"command": "python", "args": ["/s/mcp_server.py"], "env": {"CDP_AUTH": "kerberos"}}}')[0]["auth"] == "kerberos"
# 잘못된 입력은 이유를 알려 줌
for bad, why in [('{"mcpServers": {"a": {"command": "x"}', "JSON 형식 오류"), ('{"a": {"args": []}}', "url이 필요"), ('{"a": 1}', "형식을 알 수 없"),
                 ('{"a": {"url": "https://h", "auth": "kerberos"}}', "stdio"), ('{"a": {"command": "x", "env": {"H": "<host>"}}}', "<host>"),
                 ('{"a b": {"command": "x"}, "a_b": {"command": "y"}}', "같은 이름"), ('{"a": {"command": "x", "auth": "foo"}}', "auth는")]:
    try:
        P(bad)
    except ValueError as e:
        assert why in str(e), (bad, str(e))
    else:
        raise AssertionError(bad)
t = app.mcp_templates()
assert json.loads(t["kerberos"])["mcpServers"]["cdp_kerberos"]["auth"] == "kerberos"
P(t["knox"])
print("OK - MCP 스크립트 테스트 통과")
