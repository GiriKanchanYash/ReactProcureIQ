"""
Natural-language -> SQL -> execution pipeline for the Copilot.

Flow: generate_sql() asks the LLM for a single T-SQL SELECT statement
grounded in the whitelisted schema catalog (schema_catalog.py) -> validate_sql()
defensively checks it before anything touches the database -> execute_sql()
runs it with a bounded row cap and query timeout.

SECURITY MODEL: the LLM's output is untrusted input, same as if a user typed
it directly into a query box. validate_sql() is the actual security boundary,
not the prompt wording - never rely on "the prompt told it not to" alone.
- Single statement only (rejects any ';' before the final one).
- Must start with SELECT or WITH (CTE) after stripping whitespace/comments.
- Hard rejects a keyword blocklist covering all DDL/DML, SELECT..INTO,
  linked-server/OS-shell escapes, and system stored procedures.
- Every FROM/JOIN target must resolve (after stripping schema/db/bracket/quote
  qualifiers) to a table in schema_catalog's whitelist, OR to a CTE name
  defined earlier in the same statement.
- Must contain an explicit row cap (TOP n / OFFSET..FETCH). If the cap
  exceeds MAX_ROWS it's clamped down; if there's no cap at all, generation
  is rejected rather than guessing where to inject one into arbitrary CTE
  structures.
"""
from __future__ import annotations

import logging
import re

import pyodbc

from app import db
from app.db import FabricConnectionError, get_connection
from app.services import schema_catalog

logger = logging.getLogger("procure2pay.text_to_sql")

MAX_ROWS = 500
DEFAULT_ROWS = 200
QUERY_TIMEOUT_SECONDS = 20

_BLOCKED_KEYWORDS = [
    "insert", "update", "delete", "merge", "drop", "alter", "create",
    "truncate", "exec", "execute", "grant", "revoke", "deny", "into",
    "openrowset", "openquery", "opendatasource", "bulk", "shutdown",
    "dbcc", "backup", "restore", "xp_cmdshell", "sp_executesql",
]
_BLOCKED_RE = re.compile(
    r"\b(" + "|".join(re.escape(k) for k in _BLOCKED_KEYWORDS) + r")\b",
    re.IGNORECASE,
)
_SP_XP_RE = re.compile(r"\b(sp_|xp_)\w+", re.IGNORECASE)
_COMMENT_RE = re.compile(r"--|/\*|\*/")
_CTE_NAME_RE = re.compile(r"(?:with|,)\s+(\w+)\s+as\s*\(", re.IGNORECASE)
_TABLE_REF_RE = re.compile(
    r"\b(?:from|join)\s+((?:\[[^\]]+\]|\"[^\"]+\"|\w+)(?:\s*\.\s*(?:\[[^\]]+\]|\"[^\"]+\"|\w+))*)",
    re.IGNORECASE,
)
_TOP_RE = re.compile(r"\btop\s*\(?\s*(\d+)\s*\)?", re.IGNORECASE)
_FETCH_RE = re.compile(r"\bfetch\s+next\s+(\d+)\s+rows\s+only\b", re.IGNORECASE)
_MAX_SQL_CHARS = 6000


class SqlGenerationError(RuntimeError):
    """The LLM failed to produce usable SQL (couldn't call the model, or
    empty/unparseable response)."""


class SqlValidationError(RuntimeError):
    """Generated SQL failed a safety check and was never sent to Fabric."""


class QuestionNotAnswerable(SqlGenerationError):
    """The model judged that the curated views do not hold the data the
    question needs. ``reason`` says what is missing, for the user."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class SqlExecutionError(RuntimeError):
    """Generated SQL passed validation but failed in Fabric on every attempt."""


def _strip_code_fence(text: str) -> str:
    t = text.strip()
    if t.startswith("```"):
        t = re.sub(r"^```[a-zA-Z]*\n?", "", t)
        t = re.sub(r"```\s*$", "", t)
    return t.strip()


def _last_identifier(qualified: str) -> str:
    """'React_OrderLens.orders_header_summary' / '[x].[y]' / '"x"."y"' -> 'y' (lowercase)."""
    parts = [p.strip() for p in qualified.split(".")]
    last = parts[-1]
    last = last.strip().strip("[]").strip('"').strip()
    return last.lower()


def generate_sql(question: str, llm_complete, feedback: str = "") -> str:
    """llm_complete is injected so this module has no dependency on the AI
    runtime (avoids a circular import). ``feedback`` carries the previous
    attempt's validation / execution error for one self-correction pass."""
    schema_text = schema_catalog.schema_prompt_text(db.SCHEMA)
    retry = (
        f"\nYour previous SQL was rejected with this error - fix it:\n{feedback}\n"
        if feedback else ""
    )
    prompt = f"""You are a T-SQL (Microsoft Fabric Warehouse) query generator.

{schema_text}

Rules (all mandatory):
- Output ONLY a single T-SQL SELECT statement. No markdown fences, no prose, no explanation.
- Only reference the tables and columns listed above, schema-qualified exactly as shown.
- Never use INSERT/UPDATE/DELETE/MERGE/DROP/ALTER/CREATE/TRUNCATE/EXEC/SELECT..INTO or any DDL/DML.
- Exactly one statement. No semicolons except optionally one at the very end.
- Always include an explicit row cap: either "TOP (n)" right after SELECT, or an
  ORDER BY followed by "OFFSET 0 ROWS FETCH NEXT n ROWS ONLY". Use n <= {MAX_ROWS}.
- T-SQL dialect: no LIMIT, QUALIFY, ILIKE, NULLS LAST or '::' casts. Use GETDATE(),
  DATEADD/DATEDIFF, CONVERT(char(7), d, 126) for YYYY-MM, and repeat expressions in
  GROUP BY (no ordinal GROUP BY 1).
- 0/1 flag and integer columns: use AVG(CAST(col AS FLOAT)) for averages / rates.
- Prefer aggregated answers (GROUP BY with SUM/COUNT) and order by the main measure DESC.
- If the views above do not hold the data the question needs, do not guess and do not
  answer a different question. Output exactly one line:
  NO_QUERY: <one short sentence naming the data that is missing>
{retry}
Question: {question}

SQL:"""
    try:
        raw = llm_complete(prompt)
    except Exception as exc:
        raise SqlGenerationError(f"LLM call failed: {exc}") from exc

    sql = _strip_code_fence(raw or "")
    if not sql:
        raise SqlGenerationError("The model returned an empty response.")
    if sql.lstrip().upper().startswith("NO_QUERY"):
        reason = sql.strip()[len("NO_QUERY"):].lstrip(" :-").strip()
        raise QuestionNotAnswerable(reason or "The available data does not cover this question.")
    return sql


def validate_sql(sql: str, require_row_cap: bool = True) -> str:
    """``require_row_cap=False`` is only used for verified queries from the
    semantic model (curated aggregates); execute_sql still caps the rows."""
    s = sql.strip().rstrip(";").strip()

    if not s:
        raise SqlValidationError("Empty SQL.")
    if len(s) > _MAX_SQL_CHARS:
        raise SqlValidationError("Generated SQL is unexpectedly long - rejected as a precaution.")
    if ";" in s:
        raise SqlValidationError("Multiple statements are not allowed.")
    if _COMMENT_RE.search(s):
        raise SqlValidationError("SQL comments are not allowed in generated queries.")
    if not re.match(r"^(select|with)\b", s, re.IGNORECASE):
        raise SqlValidationError("Only SELECT (or WITH ... SELECT) statements are allowed.")
    if _BLOCKED_RE.search(s):
        raise SqlValidationError("Generated SQL contains a disallowed keyword.")
    if _SP_XP_RE.search(s):
        raise SqlValidationError("Generated SQL references a system procedure - rejected.")

    cte_names = {m.group(1).lower() for m in _CTE_NAME_RE.finditer(s)}
    allowed = schema_catalog.allowed_tables()
    referenced = [_last_identifier(m.group(1)) for m in _TABLE_REF_RE.finditer(s)]
    if not referenced:
        raise SqlValidationError("No FROM/JOIN target found in generated SQL.")
    for name in referenced:
        if name not in allowed and name not in cte_names:
            raise SqlValidationError(f"Generated SQL references an unrecognized table: '{name}'.")

    top_match = _TOP_RE.search(s)
    fetch_match = _FETCH_RE.search(s)
    if require_row_cap and not top_match and not fetch_match:
        raise SqlValidationError(
            "Generated SQL has no row cap (TOP n / OFFSET..FETCH NEXT n ROWS ONLY)."
        )
    if top_match and int(top_match.group(1)) > MAX_ROWS:
        s = s[:top_match.start(1)] + str(MAX_ROWS) + s[top_match.end(1):]
    if fetch_match and int(fetch_match.group(1)) > MAX_ROWS:
        # Recompute in case the TOP substitution above shifted offsets.
        fetch_match = _FETCH_RE.search(s)
        s = s[:fetch_match.start(1)] + str(MAX_ROWS) + s[fetch_match.end(1):]

    return s


def execute_sql(sql: str) -> list[dict]:
    with get_connection() as conn:
        try:
            conn.timeout = QUERY_TIMEOUT_SECONDS
        except (AttributeError, pyodbc.Error):
            pass
        cur = conn.cursor()
        cur.execute(sql)
        while cur.description is None and cur.nextset():
            pass
        cols = [c[0] for c in cur.description] if cur.description else []
        if not cols:
            return []
        rows = cur.fetchmany(MAX_ROWS)
        return [{str(k).lower(): v for k, v in zip(cols, r)} for r in rows]


def run_text_to_sql(question: str, llm_complete) -> dict:
    """Returns {"sql": str, "rows": list[dict]} on success. Raises
    SqlGenerationError or SqlValidationError/FabricConnectionError on
    failure - the caller (ai_service.copilot_chat) is expected to catch
    these and fall back to the existing keyword-based path."""
    # A question matching a verified query is answered with that query, as
    # Cortex Analyst does; it is still validated (read-only, allowed views).
    verified = schema_catalog.verified_query_for(question)
    if verified:
        validated = validate_sql(verified, require_row_cap=False)
        return {"sql": validated, "rows": execute_sql(validated), "verified": True}

    feedback = ""
    last_exc: Exception | None = None
    for attempt in range(2):
        sql = generate_sql(question, llm_complete, feedback)
        try:
            validated = validate_sql(sql)
        except SqlValidationError as exc:
            last_exc, feedback = exc, f"{exc}\nSQL was:\n{sql}"
            logger.warning("Text-to-SQL validation failed (attempt %d): %s", attempt + 1, exc)
            continue
        try:
            rows = execute_sql(validated)
        except FabricConnectionError as exc:
            # Connection-level problems are not fixable by rewriting SQL, but a
            # bad column/object name surfaces the same way - retry once.
            last_exc, feedback = exc, f"{exc}\nSQL was:\n{validated}"
            logger.warning("Text-to-SQL execution failed (attempt %d): %s", attempt + 1, exc)
            continue
        except Exception as exc:
            last_exc, feedback = exc, f"{exc}\nSQL was:\n{validated}"
            logger.warning("Text-to-SQL execution failed (attempt %d): %s", attempt + 1, exc)
            continue
        return {"sql": validated, "rows": rows}
    assert last_exc is not None
    # Keep the last SQL tried so the caller can show the user what failed.
    last_sql = feedback.split("SQL was:\n", 1)[-1] if "SQL was:" in feedback else ""
    if isinstance(last_exc, SqlValidationError):
        last_exc.sql = last_sql  # type: ignore[attr-defined]
        raise last_exc
    err = SqlExecutionError(str(last_exc))
    err.sql = last_sql  # type: ignore[attr-defined]
    raise err from last_exc