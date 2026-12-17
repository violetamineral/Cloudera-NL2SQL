"""테스트용 OpenAI 호환 LLM: 첫 호출에서 whoami 도구를 부르고, 도구 결과를 받으면 답합니다."""
import json, os
from flask import Flask, request, jsonify
app = Flask(__name__)
SEEN = []

@app.post("/v1/chat/completions")
def chat():
    b = request.get_json()
    SEEN.append({"auth": request.headers.get("Authorization"), "tools": [t["function"]["name"] for t in b.get("tools") or []]})
    tool_msgs = [m for m in b["messages"] if m["role"] == "tool"]
    usage = {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}
    if b.get("tools") and not tool_msgs:
        name = next(t["function"]["name"] for t in b["tools"] if t["function"]["name"].endswith("whoami"))
        msg = {"role": "assistant", "content": "", "tool_calls": [
            {"id": "call_1", "type": "function", "function": {"name": name, "arguments": "{}"}}]}
    else:
        who = json.loads(tool_msgs[-1]["content"]).get("knox_user") if tool_msgs else None
        msg = {"role": "assistant", "content": f"## 확인 결과\n현재 Knox 사용자는 **{who}** 입니다."}
    return jsonify({"model": b["model"], "choices": [{"message": msg, "finish_reason": "stop"}], "usage": usage})

# ---- 가짜 Knox: KnoxSSO 로그인과 knoxtoken ----
import base64, time
def _jwt(sub):
    enc = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"{enc({'alg': 'none'})}.{enc({'sub': sub, 'exp': int(time.time()) + 3600, 'iss': 'KNOXSSO'})}.c2lnbmF0dXJlX3Rlc3Q"

@app.post("/gateway/knoxsso/api/v1/websso")
def websso():
    a = request.authorization
    if not a or a.password != "pw-" + a.username:
        return "bad", 401
    r = app.make_response(("", 307)); r.headers["Location"] = request.args.get("originalUrl", "/")
    r.set_cookie("hadoop-jwt", _jwt(a.username)); return r

@app.get("/gateway/homepage/knoxtoken/api/v1/token")
def knoxtoken():
    ck = request.cookies.get("hadoop-jwt")
    if not ck:
        return "", 302
    sub = json.loads(base64.urlsafe_b64decode(ck.split(".")[1] + "==")).get("sub")
    do_as = request.args.get("doAs")
    if do_as and sub != "svc_knox":
        return "no impersonation", 403
    return jsonify({"access_token": _jwt(do_as or sub), "token_type": "Bearer", "expires_in": int(time.time() * 1000) + 3600000})

@app.get("/seen")
def seen():
    return jsonify(SEEN)

if __name__ == "__main__":
    app.run(port=int(os.environ.get("PORT", "18001")))
