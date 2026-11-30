# Snowflake → Fabric parity audit

Reference: `deploy_7.zip` (Snowflake, unchanged). Target: this repository.
`static/` and `app/routers/*.py` are byte-identical in both, so the reference
API contracts are what the UI consumes.

## Gaps found and fixed

| Area | Problem in the previous Fabric build | Fix |
|---|---|---|
| Writes | pyodbc has no autocommit and `fetchall()` raises after INSERT/EXEC → notes, watchlist, payments, pipeline refresh, insights never persisted | `autocommit=True`; result-set walking (`_fetch_rows`) |
| Invoice/vendor search | `%s`→`?` replaced inside `LIKE '%steel%'` | placeholders translated only when parameters are bound |
| Cash schedule | `DATEDIFF(week, ..)` is Sunday-based → next Monday on Sundays | Monday-anchored day arithmetic |
| KPIs | `AVG(int/bit)` truncates in T-SQL (on-time %, days-to-pay, touchless %) | `CAST(.. AS FLOAT)` / `CAST(.. AS INT)` |
| Sorting | `ASC NULLS LAST` dropped (due date, vendor, delivery) | explicit null-ordering expression |
| Object names | mixed-case names on a case-sensitive Warehouse | catalog-based case-insensitive resolution |
| Quick analyses | 4 O2C-style tiles, no `subtitle`, no curated SQL/charts | 8 reference analyses, SQL, charts, finalisation |
| Frequent questions | list instead of `{mine, everyone}` | reference shape; per-user and global |
| Question history | append-only, wrong TYPE | upsert (UPDATE → INSERT) / append+aggregate on Delta |
| Saved insights | wrong fields/filters (persona vs owner), errors on non-owner delete | reference fields, owner filter, reference delete semantics |
| Agent action log | wrong table/columns (`REVIEW_ID`, `CREATED_AT`), not cached/cleared | reference contract; adapts to either schema |
| Live agent | `use_live_agent` ignored | Azure OpenAI tool-calling agent with Fabric tools |
| Copilot chat | O2C prompt, keyword sample rows | analyst → finalise pipeline as reference |
| Policy search | `LIKE` on the full question (rarely matches), wrong columns | ranked search, reference columns, domain fallback |
| Policy catalog | only with `FABRIC_POLICY_TABLE` | `POLICY_KB` in agent schema (override kept) |
| Duplicate queue | no caching | cached as reference |
| Static serving | relative path only, no `/` route | reference static-dir resolution and route |
| Errors | missing objects shown as 503 connection errors | reference-equivalent messages (missing object, read-only endpoint, capacity) |
| Dead code | O2C fulfillment/inventory/forecast queues on non-existent views | removed |

## Verification

* Both applications were driven through all 62 API calls against an identical
  fake database. Status codes and response shapes match for every call (only
  harness artefacts and two extra `/health` fields differ).
* Every SQL statement emitted by the Fabric app (175) parses as T-SQL; no
  Snowflake tokens remain.
* Lakehouse/OneLake writes, the legacy `AGENT_REVIEW_LOG` schema and
  lower-case object names were exercised separately.

Not verifiable offline: live Fabric object definitions, the two stored
procedures (source not in the reference zip), permissions, and model output.
