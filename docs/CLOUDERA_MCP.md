# CDP 통합 MCP 서버 (`mcp_server.py`)

Impala(Iceberg), Ranger, Atlas, OpenSearch 도구를 하나의 MCP(Model Context Protocol) 서버로 통합한 FastMCP 기반 서버입니다.  
모든 호출은 **요청한 사용자의 Knox 토큰**으로 인증하므로, 조회 결과는 해당 사용자의 **Ranger 권한 범위** 안에서만 반환됩니다.

## 참고한 오픈소스 서버
- [cloudera/iceberg-mcp-server](https://github.com/cloudera/iceberg-mcp-server) (Impala 조회)
- [frothkoetter/ranger-mcp-server](https://github.com/frothkoetter/ranger-mcp-server) (Ranger REST)
- [frothkoetter/data-contract-mcp-server](https://github.com/frothkoetter/data-contract-mcp-server) (Atlas REST)
- [opensearch-project/opensearch-mcp-server-py](https://github.com/opensearch-project/opensearch-mcp-server-py) (OpenSearch)

---

## 1. 서버 실행 및 접속 방법

실행 환경에 따라 `stdio`, `http`, `sse` 모드를 지원합니다. `MCP_TRANSPORT`를 지정하지 않으면 `CDSW_APP_PORT` 존재 여부에 따라 Cloudera AI(CAI) Application 환경은 `http`, 로컬은 `stdio`로 동작합니다.

### ① HTTP 모드 (Cloudera AI Application / 원격 서버)
- **실행:** `MCP_TRANSPORT=http python mcp_server.py`
- **기본 바인딩:** `127.0.0.1:3030` (CAI 앱에서는 `127.0.0.1:$CDSW_APP_PORT`)
- **MCP 엔드포인트:** `https://<앱주소>/mcp` (프록시 환경 호환을 위해 `stateless_http=True` 적용)
- **헬스체크:** `GET /health` → `{"ok": true, "mcp_path": "/mcp", "services": {...}}`
- **토큰 전달:** HTTP 요청 헤더에 `X-Knox-Token: <토큰>` 포함 (`KNOX_TOKEN_HEADER`로 변경 가능). passcode가 필요한 환경은 `X-Knox-Passcode: <패스코드>` 헤더를 함께 전달합니다.

### ② stdio 모드 (로컬 / 챗봇 연동)
- **실행:** `MCP_TRANSPORT=stdio python mcp_server.py`
- **토큰 전달:** 환경변수 `KNOX_TOKEN` (및 필요 시 `KNOX_PASSCODE`)에 사용자 토큰을 넣어 실행합니다.

---

## 2. Knox 인증 동작 방식

토큰은 **HTTP 요청 헤더 → 환경변수(`KNOX_TOKEN`)** 순서로 탐색합니다.  
REST 호출(Ranger, Atlas, OpenSearch) 시 Knox 토폴로지마다 허용 방식이 다를 수 있어, 기본 방식(`KNOX_AUTH_MODE`, 기본 `cookie`)으로 시도한 뒤 `301/302/303/307/401` 응답이 오면 `passcode`, `bearer`, `cookie`, `basic` 순으로 자동 재시도하고 성공한 방식을 서비스별로 캐싱(`_GOOD_MODE`)합니다.

---

### Kerberos로 직접 연결
`CDP_AUTH=kerberos`면 Knox 토큰 대신 `KRB5CCNAME`의 티켓을 씁니다. REST는 SPNEGO, Impala는 GSSAPI(기본 21050)로 서비스에 바로 연결합니다. HTTP로 띄우면 모든 요청이 서버를 띄운 사람의 티켓으로 실행되므로 **stdio에서만** 동작합니다. 챗봇은 질문한 사용자의 티켓을 넣어 실행합니다.
- `IMPALA_KRB_SERVICE`(기본 `impala`), `IMPALA_KRB_HOST`(로드밸런서를 거칠 때 principal의 호스트), `IMPALA_USE_HTTP_TRANSPORT`(Kerberos에서는 기본 `false`)

---

## 3. 환경변수 설정

### 공통 설정
| 환경변수 | 기본값 | 설명 |
|---|---|---|
| `MCP_TRANSPORT` | 자동 | `stdio` \| `http` \| `sse` |
| `MCP_HOST` / `MCP_PORT` | `127.0.0.1` / `3030` | HTTP 모드 바인딩 주소 및 포트 (CAI 앱은 `CDSW_APP_PORT` 우선) |
| `KNOX_TOKEN` | - | stdio 모드용 Knox JWT 토큰 |
| `KNOX_PASSCODE` | - | Knox passcode (BASIC 인증이 필요한 `cdp-proxy-api`용) |
| `KNOX_TOKEN_HEADER` | `X-Knox-Token` | HTTP 모드에서 토큰을 읽을 헤더 이름 |
| `KNOX_AUTH_MODE` | `cookie` | REST 기본 인증 방식 (`cookie` \| `bearer` \| `basic`) |
| `KNOX_COOKIE_NAME` | `hadoop-jwt` | `cookie` 모드 사용 시 쿠키 이름 |
| `VERIFY_SSL` | `true` | SSL 인증서 검증 여부 |
| `CA_BUNDLE` | - | 사설 CA 인증서 파일 경로 |
| `HTTP_TIMEOUT_SECONDS` | `30` | REST 요청 타임아웃(초) |
| `MAX_ROWS` | `200` | Impala SQL 결과 최대 행 수 |
| `MAX_OUTPUT_CHARS` | `60000` | 도구 응답 최대 문자열 길이 (초과 시 잘림) |
| `ENABLE_WRITE_TOOLS` | `false` | 쓰기 도구(`ranger_create_policy`) 활성화 여부 |

### 서비스별 설정 (주소를 비워두면 해당 서비스 도구는 등록되지 않음)
- **Impala (Iceberg):** `IMPALA_HOST`, `IMPALA_PORT`(443), `IMPALA_HTTP_PATH`(cliservice), `IMPALA_DATABASE`(default), `IMPALA_USE_SSL`(true), `IMPALA_USE_HTTP_TRANSPORT`(true), `IMPALA_TIMEOUT`(300), `IMPALA_AUTH`(`jwt` \| `passcode` \| `ldap` \| `cookie`)
- **Ranger:** `RANGER_URL` (예: `https://<knox>/<dl>/cdp-proxy-api/ranger`, `/service`는 자동 추가)
- **Atlas:** `ATLAS_URL` (예: `https://<knox>/<dl>/cdp-proxy-api/atlas/api/atlas`)
- **OpenSearch:** `OPENSEARCH_URL` (예: `https://<knox>/<dh>/cdp-proxy-api/opensearch`), `OPENSEARCH_MODEL_ID` (semantic 검색용 임베딩 모델 ID)
- **서비스별 인증/계정 예외:** `<SVC>_AUTH_MODE` (예: `RANGER_AUTH_MODE`), Knox 토큰이 없을 때 사용할 데모용 서비스 계정 `<SVC>_USER` / `<SVC>_PASSWORD` (`IMPALA_USER`, `IMPALA_PASSWORD` 포함)

---

## 4. 제공 도구(함수) 목록

모든 도구는 JSON 문자열을 반환하며, 오류 발생 시 `{"error": "..."}` 형태로 반환합니다.

### 공통
| 함수명 | 파라미터 | 설명 |
|---|---|---|
| `whoami` | 없음 | 현재 요청의 Knox 토큰 사용자(`sub`), 발급자(`iss`), 만료 시각, 토큰 존재 여부 및 활성화된 서비스 목록 반환 |

### Impala / Iceberg (`IMPALA_HOST` 설정 시 활성화)
| 함수명 | 파라미터 | 설명 |
|---|---|---|
| `impala_execute_query` | `sql`, `max_rows=200` | 읽기 전용 SQL(`SELECT`, `SHOW`, `DESCRIBE`, `WITH`, `EXPLAIN`, `VALUES`) 단건 실행 (최대 1,000행) |
| `impala_list_databases` | 없음 | 접근 가능한 데이터베이스 목록 조회 (`SHOW DATABASES`) |
| `impala_list_tables` | `database=""` | 데이터베이스 내 테이블 목록 조회 (비우면 기본 DB) |
| `impala_describe_table` | `table` | 테이블 컬럼 이름·타입·코멘트 조회 (`db.table` 권장) |
| `iceberg_table_history` | `table` | Iceberg 테이블의 스냅샷 이력 조회 (`DESCRIBE HISTORY`) |

### Ranger (`RANGER_URL` 설정 시 활성화)
| 함수명 | 파라미터 | 설명 |
|---|---|---|
| `ranger_list_services` | 없음 | Ranger 서비스(hive, hdfs, kafka, tag 등) 목록 조회 |
| `ranger_search_policies` | `service_name=""`, `policy_name=""`, `user=""`, `group=""`, `database=""`, `table=""`, `limit=50` | 사용자/그룹/DB/테이블 기준 Ranger 정책 검색 |
| `ranger_get_policy` | `policy_id` | 특정 Ranger 정책 상세 조회 |
| `ranger_list_roles` | 없음 | Ranger 역할 목록 및 구성원 조회 |
| `ranger_get_user_roles` | `user` | 특정 사용자에게 부여된 Ranger 역할 조회 |
| `ranger_list_users` | `name=""`, `limit=50` | Ranger 사용자 검색 |
| `ranger_list_groups` | `name=""`, `limit=50` | Ranger 그룹 검색 |
| `ranger_search_access_audits` | `user=""`, `resource=""`, `service=""`, `result=""`, `start_date=""`, `end_date=""`, `limit=25` | 접근 감사 로그 조회 (`result`: `allowed`\|`denied`, 날짜: `MM/DD/YYYY`) |
| `ranger_create_policy` | `policy_json` | **(쓰기, `ENABLE_WRITE_TOOLS=true` 시 활성)** Ranger public v2 정책 생성 |

### Atlas (`ATLAS_URL` 설정 시 활성화)
| 함수명 | 파라미터 | 설명 |
|---|---|---|
| `atlas_search` | `query="*"`, `type_name=""`, `classification=""`, `limit=25` | Atlas 기본 검색 (`hive_table`, `hive_column` 등 타입 및 PII 등 태그 필터링) |
| `atlas_dsl_search` | `query`, `limit=25` | Atlas DSL 검색 (예: `hive_table where name like 'cust*'`) |
| `atlas_get_entity` | `guid=""`, `type_name=""`, `qualified_name=""` | 엔터티 상세 정보(컬럼, 의미, 테이블 속성 등) 조회 |
| `atlas_get_lineage` | `guid`, `direction="BOTH"`, `depth=3` | 데이터 계보(lineage) 조회 (`INPUT`\|`OUTPUT`\|`BOTH`, 최대 depth 6) |
| `atlas_list_classifications` | 없음 | Atlas 분류(태그) 정의 목록 조회 |
| `atlas_list_glossary_terms` | `limit=100` | 비즈니스 용어집 및 용어 목록 조회 |
| `atlas_build_context` | `entity_types="hive_table"`, `classification="_ALL_CLASSIFICATION_TYPES"`, `max_tables=100`, `detail_tables=40`, `include_glossary=True`, `max_terms=300` | (챗봇 내부용) 세션 시작 시 분류, 용어집, 태그된 테이블과 컬럼 온톨로지 일괄 조회 (`iceberg_table` 지정 시 Iceberg 테이블만 필터링) |

### OpenSearch (`OPENSEARCH_URL` 설정 시 활성화)
| 함수명 | 파라미터 | 설명 |
|---|---|---|
| `opensearch_list_indices` | `pattern="*"` | 시스템 인덱스(`.`)를 제외한 인덱스 목록(문서 수, 크기, 상태) 조회 |
| `opensearch_get_mapping` | `index` | 인덱스 필드 매핑(`knn_vector` 필드 및 차원 확인용) 조회 |
| `opensearch_search` | `index`, `query_dsl=""`, `size=10` | Query DSL(JSON 문자열) 기반 검색 (비우면 `match_all`, 벡터 필드는 결과에서 제외) |
| `opensearch_semantic_search` | `index`, `query_text`, `vector_field`, `k=5`, `model_id=""` | 임베딩 모델(`model_id` 또는 `OPENSEARCH_MODEL_ID`) 기반 `neural` 벡터 검색 |
| `opensearch_count` | `index`, `query_dsl=""` | 조건에 맞는 문서 수 반환 |
| `opensearch_cluster_health` | 없음 | OpenSearch 클러스터 상태 조회 |