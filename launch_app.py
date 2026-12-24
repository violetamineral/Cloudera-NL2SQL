"""CAI Application 시작 스크립트.

Application의 Script를 이 파일(src/launch_app.py)로 지정하면,
필요한 패키지가 없을 때 requirements.txt로 설치한 뒤 챗봇(app.py)을 실행합니다.
환경변수 APP_ENTRY=mcp_server.py 로 바꾸면 통합 MCP 서버를 앱으로 띄웁니다.
"""
import importlib.util
import os
import runpy
import subprocess
import sys

SRC = os.environ.get("APP_SRC_DIR") or next(
    (d for d in (os.path.dirname(os.path.abspath(globals().get("__file__") or "")), os.getcwd(), os.path.join(os.getcwd(), "src"),
                 "/home/cdsw", "/home/cdsw/src") if d and os.path.isfile(os.path.join(d, "app.py"))), "/home/cdsw")  # AMP: 프로젝트 루트

missing = [m for m in ("flask", "mcp", "fastmcp", "impala", "openpyxl", "docx", "pptx") if importlib.util.find_spec(m) is None]
if missing:
    print(f"[launch] 패키지 설치: {missing}", flush=True)
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "-r", os.path.join(SRC, "requirements.txt")])

# Kerberos로 연결할 때만 쓰는 패키지입니다. 컴파일이 필요해서, 설치하지 못해도 앱은 Knox 방식으로 뜹니다.
if importlib.util.find_spec("kerberos") is None:
    r = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "kerberos>=1.3.0"], capture_output=True, text=True)
    print("[launch] kerberos 패키지 설치 " + ("완료" if r.returncode == 0 else "실패 (Kerberos 연결만 쓸 수 없음): " + r.stderr[-300:]), flush=True)

# CAI는 앱 스크립트를 Jupyter 커널(ipykernel) 안에서 실행합니다. 여러 스레드가 커널의 stdout/stderr에
# 동시에 쓰면 ipykernel 내부에서 멈추고, logging 잠금을 쥔 채라 앱 전체가 응답하지 않게 됩니다.
# 그래서 원래 프로세스의 stdout/stderr(CAI 앱 로그로 감)로 되돌립니다.
if type(sys.stdout).__module__.startswith("ipykernel") and sys.__stdout__ is not None:
    sys.stdout, sys.stderr = sys.__stdout__, sys.__stderr__
    print("[launch] ipykernel 출력 스트림 대신 프로세스 stdout/stderr 사용", flush=True)

sys.path.insert(0, SRC)
entry = os.path.join(SRC, os.environ.get("APP_ENTRY", "app.py"))
print(f"[launch] 실행: {entry}", flush=True)
runpy.run_path(entry, run_name="__main__")
