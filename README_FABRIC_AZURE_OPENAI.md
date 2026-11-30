# ProcureSpendIQ (Procure2Pay) — Microsoft Fabric + Azure OpenAI

Backend for the ProcureSpendIQ React app, running on Microsoft Fabric with
Azure OpenAI. It is a functional port of the Snowflake reference application:
same API routes, request/response contracts, workflows, prompts and business
rules. The React bundle in `static/` is unchanged.

## Architecture

| Concern | Snowflake reference | This application |
|---|---|---|
| Analytical data | `PROCURE2PAY.INFORMATION_MART` views | Fabric Warehouse, `FABRIC_SCHEMA` views (same names/columns) |
| App tables | Snowflake tables, AUTOINCREMENT / DEFAULT | Warehouse tables (T-SQL) or Lakehouse Delta tables (OneLake writes); app supplies ids/timestamps |
| Stored procedures | `CALL P_PROCESS_INVOICE_PAYMENT(..)`, `CALL P_LOAD_FULL_DATA_PIPELINE()` | `EXEC` of the same procedures in Fabric |
| One-shot LLM | `SNOWFLAKE.CORTEX.COMPLETE` | Azure OpenAI chat completion |
| Copilot free text | Cortex Analyst + semantic model | Azure OpenAI text-to-SQL over the curated views (validated, read-only, row-capped, one self-correction retry) |
| Live agents | Cortex Agents `:run` with SP_TOOL_* | Azure OpenAI tool-calling agent; 13 tools that query Fabric |
| Policy search | Cortex Search `POLICY_SEARCH_SVC` | Ranked keyword search over `POLICY_KB` |
| Auth to data | Snowflake user/password | Microsoft Entra token (managed identity / service principal) |

Code map: `app/db.py` (connection, dialect translation, name resolution),
`app/services/p2p_service.py` (domain queries), `app/services/ai_service.py`
(Copilot + Agent Console), `app/services/agent_runtime.py` (Azure OpenAI
transport), `app/services/app_state.py` (app-table persistence),
`app/services/text_to_sql.py` + `schema_catalog.py` (analyst),
`app/services/onelake_writer.py` (Delta writes).

## Fabric prerequisites

1. **Information-mart views** in `FABRIC_SCHEMA` (same definitions as Snowflake):
   `INVOICE_360_VW`, `INVOICE_EXCEPTION_WORKLIST_VW`, `THREE_WAY_MATCH_EXCEPTION_VW`,
   `DISCOUNT_CAPTURE_WORKLIST_VW`, `PAYMENT_RUN_WORKLIST_VW`, `CASH_COMMITMENT_SCHEDULE_VW`,
   `DUPLICATE_INVOICE_RISK_VW`, `GRIR_RECONCILIATION_WORKLIST_VW`, `VENDOR_RISK_PROFILE_VW`,
   `VENDOR_SPEND_CONCENTRATION_VW`, `SPEND_COMPLIANCE_WORKLIST_VW`, `INVOICE_STATUS_HISTORY_VW`,
   `WEIGHTED_DAYS_PAYABLE_OUTSTANDING_VW`, `PO_RECEIPT_PERFORMANCE_VW`.
2. **Stored procedures** in `FABRIC_SCHEMA`: `P_PROCESS_INVOICE_PAYMENT(@invoice_number,
   @company_code, @fiscal_year)` and `P_LOAD_FULL_DATA_PIPELINE`. Each should end
   with a `SELECT` returning one message column (as the Snowflake procedures
   return a message); a message starting with `ERROR` is reported as failure.
   These must be ported from the Snowflake SQL layer, which is not part of this
   repository.
3. **Missing worklist views**: if `00_check_required_objects.sql` reports
   `GRIR_RECONCILIATION_WORKLIST_VW` or `CASH_COMMITMENT_SCHEDULE_VW` missing,
   run `sql/fabric/03_missing_worklist_views.sql` (built on existing views).
4. **App tables and POLICY_KB**: run `sql/fabric/01_app_tables_warehouse.sql`
   (Warehouse) or `sql/fabric/02_app_tables_lakehouse.sql` (Lakehouse, plus the
   `ONELAKE_*_PATH` settings). Load the policy clauses from Snowflake into
   `POLICY_KB`.
5. **Permissions** for the app identity: read on the views, write on the app
   tables, execute on the procedures; workspace Contributor if OneLake writes
   are used; a role allowing inference on the Azure OpenAI deployment.

If `POLICY_KB` lives in another item of the same workspace (for example
`P2P_AGENT.policy_kb` in a Lakehouse), set `FABRIC_AGENT_DATABASE` to that
item's name; the app reads it with a three-part name and matches its column
names in any case.

Object names are matched case-insensitively against `INFORMATION_SCHEMA`, so
`FABRIC_SCHEMA=Information_mart` and `INFORMATION_MART` both work.

## Configuration

See `.env.example`. Required: `FABRIC_SQL_SERVER`, `FABRIC_DATABASE`,
`FABRIC_SCHEMA`, `AZURE_OPENAI_ENDPOINT`, `AZURE_OPENAI_DEPLOYMENT`,
`P2P_AUTH_SECRET`. The agent switches `P2P_AGENTS_ENABLED`,
`P2P_CONSOLE_USE_COMPLETE` and `P2P_AGENT_TIMEOUT_SEC` behave as in the
Snowflake reference.

## Run

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

Production: use the `Dockerfile` (installs ODBC Driver 18) or Azure App Service
with `startup.sh`. Check `/health` and `/health/fabric` after deployment.

## Behavioural notes

* Recommendation source labels read “Azure OpenAI, facts pre-loaded” and
  “Azure OpenAI Agent (Fabric tools)” (the unchanged UI displays the value).
* If the action-log or policy table is missing, the Agent Console and policy
  endpoints return empty lists (logged) rather than failing.
* App-supplied ids use `MAX(id)+1`; concurrent writers from many instances can
  collide. Use a `BIGINT IDENTITY` column in the Warehouse to avoid this — it is
  detected and left to the engine automatically.

## Security

Credentials found in an earlier uploaded `.env` were removed; rotate them in
Azure. Do not commit `.env`. Keep `DEMO_AUTH_ENABLED=true` only where the demo
login is acceptable.
