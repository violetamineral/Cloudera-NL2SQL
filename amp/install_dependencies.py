"""AMP 1단계: requirements.txt 패키지를 프로젝트(~/.local)에 설치합니다.
앱(launch_app.py)도 패키지가 없으면 스스로 설치하므로, 이 단계가 실패해도 앱 시작 때 다시 시도합니다."""
import os
import subprocess
import sys

ROOT = next(d for d in (os.getcwd(), "/home/cdsw") if os.path.isfile(os.path.join(d, "requirements.txt")))
print(f"[install] {ROOT}/requirements.txt", flush=True)
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--upgrade", "pip"])
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "-r", os.path.join(ROOT, "requirements.txt")])
print("[install] 완료", flush=True)
