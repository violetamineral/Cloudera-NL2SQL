# Cloudera NL2SQL Chatbot (Cloudera AMP)

**언어를 눌러 펼치세요 · Click a language to open it**

<details>
<summary><b>🇰🇷 한국어</b></summary>

<br>

Cloudera AI Inference의 LLM이 **MCP 도구**(Impala/Iceberg · Atlas · Ranger · OpenSearch)로 데이터를 찾아 답합니다. 조회는 **로그인 사용자의 Knox 권한** 안에서만 이루어집니다.

```
브라우저 ─(CAI SSO)─▶ launch_app.py → app.py (Flask, CAI Application)
                         ├─ LLM: AI Inference (KServe /openai/v1, CDP 토큰 자동 갱신)
                         ├─ MCP: mcp_server.py (질문마다 stdio로 실행, 사용자 Knox 토큰 전달)
                         │        └─ Knox ─▶ Impala(Iceberg) · Atlas · Ranger · OpenSearch
                         ├─ 온톨로지: 로그인 후 첫 질문에서 Atlas 태그·용어집·테이블을 한 번 읽어 로그아웃할 때까지 사용
                         └─ 이력: 로컬 JSON + Iceberg 테이블 (turns / conversations / instructions)
```

## 채팅 화면
![채팅 화면](docs/images/v1-chat-ko.png)

진행 단계가 답변 위에 항상 보이는 화면입니다. 답변을 먼저 보여 주고 근거와 참조를 함께 표시하는 새 화면은 **[Cloudera-NL2SQL-V2](https://github.com/violetamineral/Cloudera-NL2SQL-V2)** 에 있습니다. 두 버전은 따로 배포해 함께 쓸 수 있습니다.

## 화면 언어: 한국어 · English
기본값은 **자동 · Auto**로, **브라우저의 기본 언어**를 따릅니다. 한국어면 한국어, 그 밖에는 영어입니다. 오른쪽 위 **톱니바퀴 > 언어 · Language**에서 한국어나 English를 고르면 그 브라우저에서 고정되고, **자동 · Auto**를 고르면 다시 브라우저 언어를 따릅니다. 메뉴와 설정, 답변, 내려받는 파일의 제목이 함께 바뀝니다. 데이터 값과 Atlas 용어 이름, 이미 받은 답변은 번역하지 않습니다.

<img src="docs/images/v1-language-ko.png" width="330" alt="언어 설정"> <img src="docs/images/v1-language-en.png" width="330" alt="영어로 바꾼 화면">

영어 문구는 `i18n_en.tsv`에 있습니다.

## 주요 기능
- **온톨로지 우선 해석**: Atlas 분류(태그)·용어집·태그된 테이블/컬럼과 "업무 지시"를 LLM 지시에 넣습니다. 온톨로지에 있는 테이블이면 DB/테이블 목록 조회 없이 바로 SQL을 씁니다.
- **Kerberos로 직접 연결(선택)**: Knox를 거치지 않고 로그인한 사용자 본인의 Kerberos 티켓으로 Impala·Atlas·Ranger에 연결할 수 있습니다(`auth: kerberos`).
- **Knox 사용자 인증**: 로그인 계정으로 Knox 토큰을 자동 발급합니다(SSO 쿠키 → 서비스 계정 doAs → 비밀번호). 다른 사용자 토큰으로 바꿔 권한을 시험할 수 있습니다.
- **컬럼 설명으로 SQL 작성**: 질문과 관련된 테이블·컬럼의 Atlas 설명(description)을 태그가 없어도 질문마다 읽습니다. 출력 컬럼에는 컬럼 설명 → 업무 지시·비즈니스 용어·태그 순으로 한글 별칭을 붙입니다.
- **조회한 값만 답변**: 숫자는 이번 질문에서 조회한 것만 씁니다. 조회 없이 쓴 숫자는 다시 조회하게 하고, 조회한 총액이 답변에서 빠지면 한 번 다시 쓰게 합니다.
- **진행 단계**: `🧭 온톨로지 › 🗄 테이블 ×3 › 📊 데이터 › ⟨/⟩ SQL › 상세`처럼 보이고, 각 단계를 누르면 결과가 펼쳐집니다. SQL 칸에서는 결과를 만든 쿼리를 따로 보여 줍니다.
- **결과**: 한 건짜리 값은 카드로 크게, 문장 속 조회된 값은 굵은 색으로 보여 줍니다. 표에는 합계 줄을 붙입니다(평균·비율·단가처럼 더하면 안 되는 열은 제외, 일부만 뽑은 표는 "위 N행 합계"). 표 / 막대 / 선 차트를 전환하며 차트에 값을 표시합니다. 엑셀(차트 포함) · 워드 · 파워포인트(편집 가능한 차트) · CSV로 내려받을 수 있습니다.
- **관리자 설정**: 프로젝트 owner와 admin만 볼 수 있습니다. 모델, MCP, 서비스 주소, 온톨로지, Knox, Iceberg, 업무 지시문, 전체 채팅 기록을 관리합니다. 대부분 **재시작 없이** 바로 반영됩니다.

## AMP로 배포 (git)
1. 이 폴더를 git 저장소(사내 GitLab/GitHub 등)에 push합니다.
2. CAI Workbench → **AMPs** → (카탈로그에 없으면) **New Project → AMPs 탭 → Git URL** 입력.
3. 환경변수 입력란이 나옵니다. 비워 둬도 되고, 나중에 관리자 설정에서 넣어도 됩니다(→ [docs/CONFIGURATION.md](docs/CONFIGURATION.md)).
4. AMP가 두 단계를 실행합니다: ① 패키지 설치 세션 ② `자연어 분석 챗봇` 앱 시작 (Python 3.12 런타임).
5. 사설 CA를 쓰는 클러스터라면 CA 파일을 프로젝트에 올리고(예: `certs/cluster_ca.pem`), 프로젝트 환경변수 `CA_BUNDLE`에 경로를 넣은 뒤 앱을 재시작합니다.
6. [배포 후 확인 순서](docs/CONFIGURATION.md#6-배포-후-확인-순서)대로 점검합니다.

> 앱 서브도메인은 `data-assistant`입니다. 같은 워크스페이스에 이미 있으면 `.project-metadata.yaml`의 `subdomain`을 바꾸세요.

## 파일
| 파일 | 내용 |
|---|---|
| `.project-metadata.yaml` | AMP 정의 (런타임, 환경변수, 설치·앱 작업) |
| `amp/install_dependencies.py` | AMP 1단계: 패키지 설치 |
| `launch_app.py` | 앱 시작. 필요하면 패키지를 설치하고, CAI 커널의 출력 스트림 문제를 피해 `app.py`를 실행합니다 |
| `app.py` | 챗봇 (UI + agent loop + MCP client + 온톨로지 + Iceberg 이력 + 내보내기) |
| `i18n_en.tsv` | 화면 영어 문구 |
| `mcp_server.py` | 통합 MCP 서버 (Impala/Iceberg · Atlas · Ranger · OpenSearch, Knox 인증) ( 설명→ [docs/CLOUDERA_MCP.md](docs/CLOUDERA_MCP.md))|
| `docs/CONFIGURATION.md` | **환경변수 · 관리자 설정 · 사용자 입력 정리** |
| `deploy/deploy_cai.py` | (선택) AMP 없이 CAI API로 기존 프로젝트의 `src/`에 올리고 앱을 배포·재시작 |
| `docs/screenshots.py` | 이 README의 화면을 가짜 데이터로 찍는 스크립트 |
| `tests/` | 로컬 테스트 (가짜 LLM·Knox·Atlas) |

## 로컬 개발 (`uv`)
```bash
uv sync
for t in unit_test smoke_test knox_issue_test http_mcp_test iceberg_sql_test ontology_test; do uv run python tests/$t.py; done
LOCAL_DEV_USER=me ADMIN_USERS=me DATA_DIR=./.mcp_chats uv run python app.py   # http://127.0.0.1:8090
```

## 알려진 제약
- AI Inference 인증은 장기 JWT 토큰이 기본입니다. 장기 토큰이 없으면 관리자 설정의 인증 방식에서 **CDP Access Key**를 고르세요. 1시간짜리 토큰을 자동으로 발급·갱신합니다.
- Knox `cdp-proxy-token`은 사용자가 ACL에 없으면 403입니다. 지금 OpenSearch가 이 상태라 Knox 관리자의 조치가 필요합니다.
- 온톨로지는 태그가 붙은 테이블만 읽는 것이 기본입니다. 단, 질문과 관련된 테이블의 설명은 태그가 없어도 읽습니다. Iceberg 테이블은 Atlas 버전에 따라 `iceberg_table` 또는 `hive_table`로 등록되며 둘 다 찾습니다.
- 엑셀·워드·파워포인트로 내려받은 파일에는 합계 줄이 들어가지 않습니다.
- 영어 화면에서도 드물게 나오는 일부 오류 메시지는 한국어로 보입니다.

</details>

<details>
<summary><b>🇺🇸 English</b></summary>

<br>

An LLM on Cloudera AI Inference finds and answers from your data with **MCP tools** (Impala/Iceberg · Atlas · Ranger · OpenSearch). Queries run only within the **signed-in user's Knox permissions**.

```
Browser ─(CAI SSO)─▶ launch_app.py → app.py (Flask, CAI Application)
                         ├─ LLM: AI Inference (KServe /openai/v1, CDP token renewed automatically)
                         ├─ MCP: mcp_server.py (started over stdio for each question, with the user's Knox token)
                         │        └─ Knox ─▶ Impala(Iceberg) · Atlas · Ranger · OpenSearch
                         ├─ Ontology: Atlas tags, glossaries and tables, read at the first question and kept until log out
                         └─ History: local JSON + Iceberg tables (turns / conversations / instructions)
```

## Chat screen
![Chat screen](docs/images/v1-chat-en.png)

This version always shows the steps above the answer. A new screen that puts the answer first and shows its evidence and sources is in **[Cloudera-NL2SQL-V2](https://github.com/violetamineral/Cloudera-NL2SQL-V2)**. You can deploy both versions side by side.

## Display language: Korean · English
The default is **자동 · Auto**, which follows the **browser's default language**: Korean for Korean, English for anything else. Pick 한국어 or English under **gear icon > 언어 · Language** at the top right to fix the language in that browser, or pick **자동 · Auto** to follow the browser again. Menus, settings, answers and headings in downloaded files all change. Data values, Atlas term names and answers you already have are not translated.

<img src="docs/images/v1-language-en.png" width="330" alt="Language setting"> <img src="docs/images/v1-language-ko.png" width="330" alt="Screen switched to Korean">

The English texts are in `i18n_en.tsv`.

## Features
- **Ontology first**: Atlas classifications (tags), glossaries, tagged tables and columns, and business instructions are part of the LLM's instructions. For tables in the ontology it writes SQL without listing databases first.
- **Direct Kerberos connection (optional)**: connect to Impala, Atlas and Ranger with the signed-in user's own Kerberos ticket instead of Knox (`auth: kerberos`).
- **Knox user authentication**: issues a Knox token for the signed-in account (SSO cookie → service account doAs → password). You can switch to another user's token to test permissions.
- **SQL from column descriptions**: reads Atlas descriptions of the tables and columns related to each question, even without tags, and uses them for column aliases.
- **Only queried values**: numbers come only from queries run for this question. A number written without a query is checked again, and a queried total missing from the answer is added once.
- **Steps**: shown as `🧭 Ontology › 🗄 Table ×3 › 📊 Data › ⟨/⟩ SQL › Details`. Click a step to open its result; the SQL chip shows the query behind the result.
- **Results**: single values are shown as large cards, and queried values are highlighted in the text. Tables get a total row, except for columns that must not be added up (averages, ratios, unit prices); partial tables show "Total of N rows above". Switch between table, bar and line, and download Excel (with chart), Word, PowerPoint (editable chart) or CSV.
- **Admin settings**: visible only to the project's owner and admins. Manage the model, MCP, service addresses, ontology, Knox, Iceberg, business instructions and all chats. Most changes apply **without a restart**.

## Deploy as an AMP (git)
1. Push this folder to a git repository (internal GitLab, GitHub and so on).
2. CAI Workbench → **AMPs** → (if it isn't in the catalog) **New Project → AMPs tab → Git URL**.
3. Fill in the environment variables, or leave them empty and enter them later in Admin settings (→ [docs/CONFIGURATION.md](docs/CONFIGURATION.md), Korean).
4. The AMP runs two steps: ① a session that installs packages ② the chatbot application (Python 3.12 runtime).
5. If your cluster uses a private CA, upload the CA file to the project (e.g. `certs/cluster_ca.pem`), set the project environment variable `CA_BUNDLE` to its path and restart the app.
6. Follow the [checks after deployment](docs/CONFIGURATION.md#6-배포-후-확인-순서) (Korean).

> The app's subdomain is `data-assistant`. If your workspace already uses it, change `subdomain` in `.project-metadata.yaml`.

## Files
| File | Contents |
|---|---|
| `.project-metadata.yaml` | AMP definition (runtime, environment variables, install and app tasks) |
| `amp/install_dependencies.py` | AMP step 1: install packages |
| `launch_app.py` | Starts the app: installs packages if needed, works around the CAI kernel's output streams and runs `app.py` |
| `app.py` | Chatbot (UI, agent loop, MCP client, ontology, Iceberg history, export) |
| `i18n_en.tsv` | English texts of the screen |
| `mcp_server.py` | Built-in MCP server (Impala/Iceberg · Atlas · Ranger · OpenSearch, Knox authentication) → [docs/CLOUDERA_MCP.md](docs/CLOUDERA_MCP.md) (Korean) |
| `docs/CONFIGURATION.md` | **Environment variables, admin settings and user input** (Korean) |
| `docs/screenshots.py` | Takes the screenshots in this README with fake data |
| `deploy/deploy_cai.py` | (optional) Upload to an existing project's `src/` and deploy or restart the app with the CAI API, without an AMP |
| `tests/` | Local tests (fake LLM, Knox and Atlas) |

## Local development (`uv`)
```bash
uv sync
for t in unit_test smoke_test knox_issue_test http_mcp_test iceberg_sql_test ontology_test; do uv run python tests/$t.py; done
LOCAL_DEV_USER=me ADMIN_USERS=me DATA_DIR=./.mcp_chats uv run python app.py   # http://127.0.0.1:8090
```

## Known limits
- AI Inference uses a long-lived JWT token by default. Without one, choose **CDP Access Key** as the authentication in Admin settings; one-hour tokens are then issued and renewed automatically.
- Knox `cdp-proxy-token` returns 403 when the user is not in its ACL. OpenSearch goes through it, so a Knox administrator has to allow the user.
- By default only tagged tables are read into the ontology, but descriptions of tables related to the question are read even without tags. Iceberg tables are registered as `iceberg_table` or `hive_table` depending on the Atlas version, and both are found.
- Downloaded Excel, Word and PowerPoint files do not include the total row.
- Some rare error messages are shown in Korean on the English screen.

</details>
