# 설정 가이드

챗봇의 설정이 들어가는 곳은 세 군데입니다.

| 어디서 | 무엇을 | 반영 시점 |
|---|---|---|
| **환경변수** (AMP 생성 시 입력, 또는 Application → Settings) | 앱이 처음 뜰 때의 기본값 | 앱 재시작 |
| **관리자 설정 화면** (이름 메뉴 → 관리자 설정) | LLM·MCP·서비스 주소·온톨로지·Knox·Iceberg·업무 지시문 | **저장 즉시** (다음 질문부터) |
| **사용자 화면** | 내 인증(Knox 토큰 또는 Kerberos 티켓) | 즉시 |

관리자 설정 화면에서 저장한 값은 `DATA_DIR/_settings.json`(권한 600)에 저장됩니다. 환경변수보다 이 값이 우선합니다. 그래서 대부분의 주소는 환경변수를 비워 두고 화면에서 넣어도 됩니다.

---

## 1. 앱을 띄울 때 넣는 환경변수

### 1-1. 꼭 필요한 것

| 항목 | 값 | 이유 |
|---|---|---|
| **런타임** | Python **3.12** · PBJ Workbench · Standard | 3.13은 X.509 검증이 엄격해서, AKI 확장이 없는 PvC 사설 인증서를 거부합니다 |
| **CA_BUNDLE** | 사설 CA 파일 경로 (예: `/home/cdsw/certs/cluster_ca.pem`) | Knox가 서버 인증서만 보내고 중간·루트 CA를 보내지 않는 클러스터에서 필요합니다. 없으면 Atlas, Ranger, Impala 연결이 인증서 오류로 실패합니다 |

CA 파일은 프로젝트에 직접 올립니다(아래 4장). 클러스터 CA를 신뢰하는 Mac이라면 키체인에서 이렇게 내보낼 수 있습니다.
```bash
security find-certificate -a -c "<CA 이름 일부>" -p /Library/Keychains/System.keychain > cluster_ca.pem
```

### 1-2. 처음부터 넣어 두면 편한 것 (화면에서도 바꿀 수 있음)

| 변수 | 예시 | 설명 |
|---|---|---|
| `LLM_BASE_URL` | `https://<inference-service>.<domain>/namespaces/serving-default/endpoints/<endpoint>/openai/v1` | AI Inference(KServe)는 OpenAI API가 **`/openai/v1`** 아래에 있습니다 |
| `LLM_MODEL` | `google/gemma-4-31B-it` | `/v1/models`의 `id`. 관리자 설정 → "모델 목록 불러오기"로도 찾을 수 있습니다 |
| `CDP_ENDPOINT_URL` | `https://console-cdp.apps.<domain>` | LLM 토큰을 CDP Access Key로 자동 갱신할 때 씁니다 |
| `KNOX_GATEWAY_URL` | `https://<knox-host>:8443/gateway` | 로그인 사용자의 Knox 토큰 자동 발급(KnoxSSO → knoxtoken)에 씁니다 |
| `ATLAS_URL` | `https://<knox-host>:8443/gateway/cdp-proxy/atlas/api/atlas` | |
| `RANGER_URL` | `https://<knox-host>:8443/gateway/cdp-proxy/ranger` | 끝의 `/service`는 앱이 자동으로 붙입니다 |
| `OPENSEARCH_URL` | `https://<knox-host>:8443/gateway/cdp-proxy-token/opensearch` | CSS(비정형) |
| `IMPALA_HOST` / `IMPALA_PORT` / `IMPALA_HTTP_PATH` | `<knox-host>` / `8443` / `gateway/cdp-proxy/impala` | Knox를 거치는 Base Impala |
| `IMPALA_AUTH` | `cookie` | `cookie`(Knox SSO 쿠키) \| `jwt` \| `passcode` \| `ldap` |
| `KNOX_AUTH_MODE` | `cookie` | REST에 먼저 쓸 인증 방식. 실패하면 나머지 방식도 시도합니다 |

> **Knox 토폴로지 선택 (경험상)**
> - `cdp-proxy-api`: LDAP 아이디/비밀번호(BASIC)만 받고 Knox 토큰은 받지 않습니다(401).
> - `cdp-proxy-token`: 토큰은 받지만, 사용자가 ACL에 없으면 Knox 게이트웨이가 403을 돌려줍니다.
> - `cdp-proxy`: KnoxSSO 쿠키(`hadoop-jwt`)로 Knox 토큰을 보내면 Atlas, Ranger, Impala가 동작했습니다. OpenSearch는 이 토폴로지에 없었습니다.
>
> 서비스마다 경로를 바꿔 보려면 관리자 설정 → 서비스 주소에서 고치고 "연결 점검"을 누르세요. 앱을 재시작할 필요는 없습니다.

Atlas(31443)나 Ranger(6182) 같은 서비스 직접 주소는 Kerberos(Negotiate) 전용이라 Knox 토큰으로는 쓸 수 없습니다. 이 주소는 `auth: kerberos` 서버의 `env`에 넣으세요(2-1).

### 1-3. 선택

| 변수 | 기본값 | 설명 |
|---|---|---|
| `ADMIN_USERS` | (없음) | 추가 관리자. **기본 관리자는 이 CAI 프로젝트의 owner와 admin 권한 collaborator**입니다(5분마다 다시 확인) |
| `APP_TITLE` | `자연어 분석` | 화면 제목 |
| `TZ` | `Asia/Seoul` | 채팅·이력 시각의 시간대 |
| `KNOX_TOKEN_PERSIST` | `true` | 사용자 Knox 토큰을 재시작 후에도 유지합니다(`DATA_DIR/_knox`, 권한 600) |
| `DATA_DIR` | `/home/cdsw/.mcp_chats` | 대화, 설정, 토큰, 로그(`_app.log`, `_mcp_stderr.log`)를 두는 폴더 |
| `RUN_TIMEOUT_SECONDS` | `300` | 질문 하나의 최대 실행 시간 |
| `HISTORY_TURNS` | `6` | LLM에 함께 넘길 이전 대화 수 |
| `SUGGESTIONS_JSON` | 코드 기본값 | 첫 화면 예제 질문 목록(JSON 배열). 화면에는 무작위로 3개가 나옵니다 |
| `TEST_USERS` | `test_user` | 관리자의 "일반 사용자로 보기"에 쓰는 계정 이름 |
| `OPENSEARCH_MODEL_ID` | (없음) | OpenSearch 의미 검색(neural)에 쓸 임베딩 모델 ID |
| `KRB_REALM` | krb5.conf의 기본 realm | Kerberos realm |
| `KRB_CACHE_DIR` | `/tmp/_chat_krb_<uid>` | 사용자 티켓을 두는 폴더 |
| `ENABLE_WRITE_TOOLS` | `false` | Ranger 정책 생성 같은 쓰기 도구를 켭니다 |
| `MCP_SERVERS_JSON` | 같은 폴더의 `mcp_server.py`를 stdio로 실행 | MCP 서버 목록 초기값 |
| `PRICE_INPUT_PER_1M` / `PRICE_OUTPUT_PER_1M` | `0` | 토큰 비용 표시 |

### 1-4. CAI가 자동으로 넣는 값 (설정할 필요 없음)
`CDSW_APP_PORT`(앱 포트), `CDSW_APIV2_KEY`·`CDSW_PROJECT_ID`·`CDSW_DOMAIN`(관리자 판정을 위한 프로젝트 권한 조회), `HADOOP_USER_NAME`

---

## 2. 관리자 설정 화면 (이름 메뉴 → 관리자 설정)

관리자에게만 보입니다. 탭별로 저장하며, 저장하면 다음 질문부터 바로 적용됩니다.

| 탭 | 입력 항목 | 메모 |
|---|---|---|
| **⚙ 모델 엔드포인트** | 엔드포인트 주소, 모델 ID, **인증 방식**(선택: JWT 토큰(기본) \| CDP Access Key), JWT 토큰(비우면 저장된 CDP Access Key로 자동 발급), CDP 콘솔 주소, CDP Access Key ID / Private Key, Workload 이름(`DE`), temperature, max_tokens, 최대 도구 호출 라운드, 도구 결과 최대 글자, SSL 확인, 시스템 프롬프트 | CDP Access Key를 고르면 앱이 1시간짜리 토큰을 만료 5분 전에 자동으로 다시 받습니다. "CDP 토큰 발급 테스트", "모델 목록 불러오기", "연결 테스트" 버튼이 있습니다 |
| **🔌 MCP 서버** | 설정 스크립트(`mcpServers` JSON) **전체를 붙여 넣는 칸 하나** | Claude Desktop·Cursor 등에서 쓰는 형식을 그대로 받습니다(주석·끝 쉼표·코드 블록 표시도 읽음). 예시 넣기(Knox · Kerberos · 외부 HTTP), 전체 복사, 연결 테스트, 도구 실행 테스트가 있습니다. 자세한 내용은 아래 2-1 |
| **🌐 서비스 주소** (Knox용 기본값) | Atlas, Ranger, OpenSearch, OpenSearch 모델 ID, Impala 호스트·포트·HTTP path·DB·인증, REST 인증 방식, CA 파일, SSL 확인 | stdio MCP를 질문마다 새로 띄우면서 이 값을 넘깁니다. **재시작이 필요 없습니다.** "연결 점검", "MCP 도구 확인" |
| **🧭 온톨로지** | 사용 여부, **보관 범위**(`login`=로그아웃할 때까지 \| `conversation`), 최대 보관 시간, 엔터티 종류(`hive_table`, `iceberg_table`=hive_table 중 Iceberg만), 태그 조건(`_ALL_CLASSIFICATION_TYPES`=태그된 것만), 최대 테이블 수, 컬럼까지 읽을 테이블 수, 용어집 포함, 업무 지시 표지어, 최대 글자 수, 탐색 도구 숨기기 | "내 권한으로 미리 읽어 보기"로 LLM에 들어갈 내용을 확인할 수 있습니다 |
| **🔑 Knox 토큰 발급** | Knox Gateway 주소, SSO 로그인 경로, 토큰 발급 경로, 유효기간, 브라우저 SSO 쿠키 사용, 서비스 계정(doAs)과 비밀번호, SSL·CA | "연결 점검"은 앱 컨테이너에서 각 서비스 주소로 실제 접속되는지(TLS 포함) 확인합니다 |
| **🧊 Iceberg 이력** | 사용, Impala 호스트·포트·HTTP path, 인증(`knox_user`=지정한 앱 사용자의 Knox 토큰 \| `ldap` \| `jwt` \| `knox_passcode`), 사용자·비밀번호, DB, 테이블 접두어, 저장 주기 | "연결 확인·테이블 만들기"를 누르면 `<db>.<접두어>turns / conversations / instructions`(Iceberg v2)가 만들어집니다 |
| **📄 업무 지시문** | 모든 질문에 넣을 공통 지시(md) | 저장할 때마다 Iceberg에 버전이 쌓이고, "버전 이력"에서 복원할 수 있습니다 |
| **💬 채팅 기록** | 모든 사용자의 대화(읽기 전용) | |

### 2-1. MCP 설정 스크립트

```json
{
  "mcpServers": {
    "cdp": {
      "command": "python",
      "args": ["/home/cdsw/mcp_server.py"],
      "auth": "knox"
    },
    "cdp_kerberos": {
      "command": "python",
      "args": ["/home/cdsw/mcp_server.py"],
      "auth": "kerberos",
      "env": {
        "IMPALA_HOST": "<impala-coordinator-host>",
        "IMPALA_PORT": "21050",
        "ATLAS_URL": "https://<atlas-host>:31443/api/atlas",
        "RANGER_URL": "https://<ranger-host>:6182",
        "CA_BUNDLE": "/home/cdsw/certs/cluster_ca.pem"
      }
    }
  }
}
```

| 항목 | 설명 |
|---|---|
| `auth` | `knox`(사용자의 Knox 토큰) \| `kerberos`(사용자의 Kerberos 티켓, `command` 방식만) \| `none`(사용자 인증을 보내지 않음). 적지 않으면 통합 MCP(`mcp_server.py`)는 `knox`, 그 밖의 서버는 `none`입니다 |
| `env` | 여기 적은 주소가 "서비스 주소" 탭보다 먼저입니다. `kerberos` 서버는 "서비스 주소" 탭의 주소를 쓰지 않으므로 직접 주소를 모두 적어야 합니다 |
| `disabled` | `true`면 끕니다 |
| `allowed_tools`, `timeout`, `knox_header` | 선택. 쓸 도구 목록, 응답 대기(초), HTTP 서버에 토큰을 보낼 헤더 이름 |

Knox 서버와 Kerberos 서버를 함께 켜 두면 사용자가 **내 인증**에서 하나를 고르고, 고른 방식의 서버만 연결합니다.

**비밀값**(API 키, Private Key, 비밀번호)은 화면에서 `••••••••`로 가려집니다. 주소 필드도 👁를 눌러야 보입니다. 비밀값은 `${ENV_NAME}`으로 적어 두면 앱 환경변수에서 읽습니다.

---

## 3. 사용자가 직접 넣는 값

- **내 인증** (왼쪽 아래)에서 Knox 토큰과 Kerberos 중 하나를 고릅니다. Kerberos는 관리자가 `auth: kerberos` 서버를 등록했을 때만 보입니다.
- **Knox 토큰**
  - **자동 발급**: 브라우저의 KnoxSSO 쿠키나 서비스 계정 doAs로 받습니다. 화면을 열 때와, 만료 24시간 전에 다시 받습니다.
  - **비밀번호로 발급**: 자동 발급이 안 될 때 씁니다. 비밀번호는 저장하지 않습니다.
  - **직접 붙여 넣기**: 다른 사용자 권한으로 바꿔 보고 싶을 때 씁니다.
- **Kerberos 티켓**
  - **비밀번호로 받기**: 로그인한 사용자 본인의 principal로 `kinit` 합니다. 비밀번호는 저장하지 않습니다. 티켓은 파드의 `/tmp`에만 두고(권한 700) 갱신 가능한 기간에는 자동으로 연장합니다. 앱을 재시작하거나 로그아웃하면 지워집니다.
  - **CAI 티켓**: 앱을 띄운 사람은 User Settings → Hadoop Authentication의 티켓을 그대로 씁니다.
  - 앱 안의 기본 티켓은 앱을 띄운 사람의 것입니다. principal이 로그인 사용자와 다르면 쓰지 않으므로, 다른 사용자가 배포자 권한으로 조회하는 일은 없습니다.
  - 런타임에 `kinit`과 krb5 설정(`/etc/krb5.conf`)이 있어야 하고, `kerberos` 패키지는 앱이 시작할 때 설치합니다.
- **관리자의 "일반 사용자로 보기"**: 이름 메뉴에서 켭니다. 관리자의 Knox 토큰을 복사한 `test_user`로 일반 사용자 화면을 확인할 수 있습니다.

---

## 4. 파일

| 파일 | 위치 | 비고 |
|---|---|---|
| 사설 CA | 프로젝트에 올린 경로 (예: `certs/cluster_ca.pem`) → `CA_BUNDLE` | git에는 올리지 않습니다(환경마다 다름) |
| 로고 | `cloudera_logo.png` (프로젝트 루트) | `BRAND_LOGO_FILE`로 바꿀 수 있습니다 |
| 업무 지시문 | `DATA_DIR/_instructions.md` | 화면에서 편집 |

---

## 5. CSS(OpenSearch, 비정형) 테스트 전에 준비할 것
1. 문서를 인덱싱합니다. 의미 검색을 쓰려면 벡터 필드와 임베딩 모델을 등록하고, 그 모델 ID를 서비스 주소의 "OpenSearch 모델 ID"에 넣습니다.
2. **Knox 경로를 정합니다.** 지금 `cdp-proxy-token/opensearch`는 Knox ACL 때문에 403입니다. Knox 관리자에게 아래 둘 중 하나를 요청하세요.
   - `cdp-proxy-token`의 opensearch ACL에 사용자·그룹 추가
   - `cdp-proxy`에 opensearch 서비스 추가
3. 관리자 설정 → MCP 서버 → 도구 실행 테스트로 확인합니다.
   - `opensearch_list_indices`로 인덱스 목록이 나오는지
   - `opensearch_search` 또는 `opensearch_semantic_search`가 동작하는지
4. 진행 단계에는 `🔎 문서`로 표시됩니다.

## 6. 배포 후 확인 순서
1. 앱을 엽니다 → 이름 메뉴 → **관리자 설정**.
2. **🔑 Knox 토큰 발급 → 연결 점검**: 각 서비스가 401이나 302면 정상입니다(인증 전 응답). 인증서 오류가 나면 `CA_BUNDLE`을 확인하세요.
3. 왼쪽 아래 **내 인증 → 자동 발급**(안 되면 비밀번호로 발급) → "MCP 확인(whoami)"으로 Knox 사용자를 확인합니다.
4. **⚙ 모델 엔드포인트 → 모델 목록 불러오기 → 연결 테스트**.
5. **🔌 MCP 서버 → 도구 실행 테스트**: `impala_list_databases`, `atlas_search`, `ranger_list_services`.
6. **🧭 온톨로지 → 미리 읽어 보기**: 테이블이 0개면 엔터티 종류와 태그 조건을 확인하세요.
7. **🧊 Iceberg 이력 → 연결 확인·테이블 만들기 → 저장(사용 켜기)**.
