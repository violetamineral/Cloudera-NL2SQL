# Cloudera NL2SQL Chatbot (Cloudera AMP)

[한국어](README.md) | **English**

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

This version always shows the steps above the answer. A new screen that puts the answer first and shows its evidence and sources is in **[Cloudera-NL2SQL-V2](https://github.com/violetamineral/Cloudera-NL2SQL-V2/blob/main/README.en.md)**. You can deploy both versions side by side.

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
- **Results**: single values are shown as large cards, and queried values are highlighted in the text. The last table row shows a total, average, min or max to match each column name, except where that would mislead (ratios, unit prices); partial tables show "N rows above". Averages are weighted by count when the table totals reveal the counts, otherwise they are marked "Simple average". Switch between table, bar and line, and download Excel (with chart), Word, PowerPoint (editable chart) or CSV.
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
