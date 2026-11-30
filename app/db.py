"""Microsoft Fabric access for the Procure2Pay API.

Functional counterpart of the Snowflake reference ``app/db.py``: one connection
per query (no pool), the same ``IM`` / ``AGENT`` names, ``run_query`` /
``run_query_on_conn`` / ``run_execute`` / ``run_scalar`` / ``esc`` and the same
in-process TTL cache.

Fabric-specific behaviour that the Snowflake connector gave us for free and
that is implemented explicitly here:

* **Autocommit.** The Snowflake connector autocommits; pyodbc does not. Every
  connection is opened with ``autocommit=True`` so INSERT / DELETE / EXEC of a
  stored procedure are persisted exactly as they are in the reference app.
* **Statements without a result set.** ``run_query`` is used for INSERT and
  stored-procedure calls in the reference code. pyodbc raises on ``fetchall()``
  when there is no result set, and a procedure that does DML first returns
  row-count "results" before its SELECT. ``_fetch_rows`` walks to the first real
  result set (or returns ``[]``).
* **Identifier case.** A Fabric Warehouse uses a case-sensitive (BIN2)
  collation, so ``INFORMATION_MART.invoice_360_vw`` and ``INVOICE_360_VW`` are
  different names. Objects are referenced through ``obj()`` which resolves the
  real name once from ``INFORMATION_SCHEMA.TABLES`` (case-insensitively) and
  caches it.
* **Snowflake SQL dialect.** ``_normalize_fabric_sql`` translates the few
  Snowflake constructs that remain in shared query text (``LIMIT``/``OFFSET``,
  ``'x'::DATE``, ``NULLS LAST``) to T-SQL.

Only these connection settings are read: FABRIC_SQL_SERVER, FABRIC_DATABASE,
FABRIC_SCHEMA, AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET (the
AZURE_* values are consumed by DefaultAzureCredential).
"""
from __future__ import annotations

import logging
import os
import re
import struct
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable

import pyodbc
from azure.core.exceptions import ClientAuthenticationError
from azure.identity import DefaultAzureCredential
from dotenv import load_dotenv

logger = logging.getLogger("procure2pay.db")

# SQL_COPT_SS_ACCESS_TOKEN - the ODBC connection attribute msodbcsql uses to
# accept a raw Microsoft Entra access token instead of a UID/PWD pair.
_SQL_COPT_SS_ACCESS_TOKEN = 1256
_FABRIC_TOKEN_SCOPE = "https://database.windows.net/.default"

# Fabric's SQL endpoint is unreliable with in-connection-string
# "Authentication=ActiveDirectoryServicePrincipal" over ODBC Driver 18 (it
# tends to fail with a generic HYT00 login timeout). Acquiring the token with
# azure-identity and passing it as SQL_COPT_SS_ACCESS_TOKEN is the pattern
# Microsoft recommends for Fabric.
_token_lock = threading.Lock()
_cached_credential: DefaultAzureCredential | None = None
_cached_token: str | None = None
_cached_token_expires_at: float = 0.0

_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"

_SQLSTATE_HINTS: dict[str, str] = {
    "IM002": (
        "ODBC Driver 18 for SQL Server is not installed (or not registered) on this "
        "machine. Install it: "
        "https://learn.microsoft.com/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server"
    ),
    "IM003": (
        "The ODBC driver could not be loaded. Re-install 'ODBC Driver 18 for SQL Server' "
        "for this OS/architecture."
    ),
    "08001": (
        "Could not reach the Fabric SQL endpoint (network/firewall/DNS). Confirm "
        "FABRIC_SQL_SERVER is correct, the Fabric Warehouse SQL endpoint is enabled, "
        "and this machine's network is allowed."
    ),
    "HYT00": (
        "Connection to the Fabric SQL endpoint timed out. Usually a network/firewall "
        "issue rather than bad credentials."
    ),
    "28000": (
        "Fabric rejected the login. The identity (managed identity or AZURE_CLIENT_ID/"
        "AZURE_CLIENT_SECRET/AZURE_TENANT_ID) is invalid, the secret has expired, or it "
        "has not been granted access to this Warehouse in the Fabric workspace."
    ),
    "42000": (
        "Fabric denied the statement (permissions, invalid object name, or a write "
        "against a read-only Lakehouse SQL analytics endpoint). Confirm the identity "
        "has Read/Write on this Warehouse and that FABRIC_SCHEMA / object names match."
    ),
}


class FabricConnectionError(RuntimeError):
    """Raised when we can't open or use a connection to the Fabric SQL endpoint,
    with a human-actionable hint attached (instead of a raw pyodbc traceback)."""


def _hint_for(exc: pyodbc.Error) -> str:
    sqlstate = str(exc.args[0]) if exc.args else ""
    for prefix, hint in _SQLSTATE_HINTS.items():
        if sqlstate.startswith(prefix):
            return hint
    msg = str(exc).lower()
    if "login failed" in msg or "cannot open server" in msg:
        return _SQLSTATE_HINTS["28000"]
    if "denied on the requested resource" in msg or "external policy action" in msg:
        return _SQLSTATE_HINTS["42000"]
    return "Unrecognized Fabric/ODBC error - see the underlying message for details."


def _load_conn_params() -> dict[str, str]:
    # Local .env fills gaps only - Azure App Settings / process env always win
    # (same precedence as the Snowflake reference).
    load_dotenv(_ENV_PATH, override=False)
    return {
        "server": os.getenv("FABRIC_SQL_SERVER", "").strip(),
        "database": os.getenv("FABRIC_DATABASE", "").strip(),
        "schema": os.getenv("FABRIC_SCHEMA", "").strip(),
    }


_P = _load_conn_params()

DB = _P["database"]
SCHEMA = _P["schema"] or "INFORMATION_MART"
#: Information mart schema - analytical views, app tables, stored procedures.
IM = SCHEMA
#: Agent schema - policy knowledge base (POLICY_KB). Mirrors P2P_AGENT_SCHEMA.
AGENT_SCHEMA = (
    os.getenv("FABRIC_AGENT_SCHEMA", "").strip()
    or os.getenv("P2P_AGENT_SCHEMA", "").strip()
    or "P2P_AGENT"
)
AGENT = AGENT_SCHEMA
#: Optional separate home for app-state tables (e.g. a Lakehouse SQL endpoint
#: in the same workspace). Defaults to the Warehouse / information mart.
APP_STATE_DATABASE = os.getenv("FABRIC_APP_STATE_DATABASE", "").strip()
APP_STATE_SCHEMA = os.getenv("FABRIC_APP_STATE_SCHEMA", "").strip() or SCHEMA
#: Optional item (e.g. the Lakehouse) holding the P2P_AGENT schema / POLICY_KB,
#: when it is not in FABRIC_DATABASE. Cross-item reads use three-part names,
#: which Fabric supports within the same workspace.
AGENT_DATABASE = os.getenv("FABRIC_AGENT_DATABASE", "").strip()

# Backwards-compatible alias used by older Fabric modules.
Database = DB


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

def _build_conn_string(p: dict[str, str]) -> str:
    missing = [k for k in ("server", "database") if not p.get(k)]
    if missing:
        raise RuntimeError(
            "Fabric connection details missing from environment: "
            + ", ".join(f"FABRIC_{m.upper()}" if m != "server" else "FABRIC_SQL_SERVER" for m in missing)
        )
    server = p["server"]
    if "," not in server:
        server = f"{server},1433"
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{server};"
        f"Database={p['database']};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )


def _get_access_token_struct() -> bytes:
    """SQL_COPT_SS_ACCESS_TOKEN struct, refreshing the Entra token near expiry."""
    global _cached_credential, _cached_token, _cached_token_expires_at
    with _token_lock:
        now = time.time()
        if _cached_token and now < _cached_token_expires_at - 120:
            token = _cached_token
        else:
            if _cached_credential is None:
                _cached_credential = DefaultAzureCredential(
                    exclude_interactive_browser_credential=True
                )
            try:
                aad_token = _cached_credential.get_token(_FABRIC_TOKEN_SCOPE)
            except ClientAuthenticationError as exc:
                logger.error("Microsoft Entra token acquisition failed: %s", exc)
                raise FabricConnectionError(
                    "Azure identity could not acquire a Fabric SQL token. Use a managed "
                    "identity in Azure or set AZURE_TENANT_ID / AZURE_CLIENT_ID / "
                    f"AZURE_CLIENT_SECRET locally. (raw: {exc})"
                ) from exc
            token = aad_token.token
            _cached_token = token
            _cached_token_expires_at = float(aad_token.expires_on)

    token_bytes = token.encode("utf-16-le")
    return struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)


@contextmanager
def get_connection():
    p = _load_conn_params()
    global DB, SCHEMA, IM, Database
    DB = p["database"] or DB
    Database = DB
    SCHEMA = p["schema"] or SCHEMA
    IM = SCHEMA
    conn_str = _build_conn_string(p)
    token_struct = _get_access_token_struct()
    try:
        conn = pyodbc.connect(
            conn_str,
            attrs_before={_SQL_COPT_SS_ACCESS_TOKEN: token_struct},
            timeout=30,
            autocommit=True,
        )
    except pyodbc.Error as exc:
        hint = _hint_for(exc)
        logger.error(
            "Fabric connection failed (server=%s db=%s): %s | hint: %s",
            p.get("server"), p.get("database"), exc, hint,
        )
        raise FabricConnectionError(f"{hint} (raw: {exc})") from exc
    try:
        yield conn
    except pyodbc.Error as exc:
        hint = _hint_for(exc)
        logger.error("Fabric statement failed: %s | hint: %s", exc, hint)
        raise FabricConnectionError(f"{hint} (raw: {exc})") from exc
    finally:
        try:
            conn.close()
        except pyodbc.Error:
            pass


# ---------------------------------------------------------------------------
# SQL dialect normalisation (Snowflake -> T-SQL)
# ---------------------------------------------------------------------------

def _top_level_order_by_before(sql: str, end: int) -> bool:
    """True when an ORDER BY exists at paren depth 0 before position ``end``.
    ORDER BY inside OVER(...) or a sub-query does not count."""
    depth = 0
    i = 0
    in_str = False
    upper = sql.upper()
    while i < end:
        ch = sql[i]
        if in_str:
            if ch == "'":
                in_str = False
        elif ch == "'":
            in_str = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and upper.startswith("ORDER", i):
            if re.match(r"ORDER\s+BY\b", upper[i:]) and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_")):
                return True
        i += 1
    return False


def _last_top_level_select(sql: str, end: int) -> int | None:
    """Index just after the last SELECT keyword at paren depth 0 before ``end``."""
    depth = 0
    in_str = False
    found: int | None = None
    upper = sql.upper()
    for i in range(end):
        ch = sql[i]
        if in_str:
            if ch == "'":
                in_str = False
            continue
        if ch == "'":
            in_str = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and upper.startswith("SELECT", i):
            before_ok = i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_")
            after = i + 6
            after_ok = after >= len(sql) or not (sql[after].isalnum() or sql[after] == "_")
            if before_ok and after_ok:
                found = after
    if found is None:
        return None
    # Skip DISTINCT so TOP lands after it (SELECT DISTINCT TOP (n) ...).
    m = re.match(r"\s+DISTINCT\b", sql[found:end], flags=re.I)
    return found + m.end() if m else found


def _normalize_fabric_sql(sql: str) -> str:
    s = sql
    s = re.sub(r"('[^']*')::DATE\b", r"CAST(\1 AS date)", s, flags=re.I)
    # T-SQL DESC already sorts NULLs last, which is what every remaining
    # "DESC NULLS LAST" asks for. ASC NULLS LAST is rewritten explicitly by
    # callers (see p2p_service._asc_nulls_last).
    s = re.sub(r"\s+NULLS\s+LAST\b", "", s, flags=re.I)

    s = re.sub(
        r"\bLIMIT\s+(\d+)\s+OFFSET\s+(\d+)\b",
        lambda m: f"OFFSET {m.group(2)} ROWS FETCH NEXT {m.group(1)} ROWS ONLY",
        s, flags=re.I,
    )
    while True:
        m = re.search(r"\bLIMIT\s+(\d+)\b", s, flags=re.I)
        if not m:
            break
        n = m.group(1)
        if _top_level_order_by_before(s, m.start()):
            s = s[:m.start()] + f"OFFSET 0 ROWS FETCH NEXT {n} ROWS ONLY" + s[m.end():]
            continue
        pos = _last_top_level_select(s, m.start())
        if pos is None:
            s = s[:m.start()] + s[m.end():]
            continue
        s = s[:pos] + f" TOP ({n})" + s[pos:m.start()] + s[m.end():]
    return s


def _prepare(sql: str, params: Iterable[Any] | None) -> tuple[str, tuple]:
    params = tuple(params or ())
    # Only translate DB-API "%s" placeholders when parameters are bound.
    # Without parameters "%s" can legitimately appear inside a literal, e.g.
    # LIKE '%steel%' in the Invoice Desk search.
    if params:
        sql = sql.replace("%s", "?")
    return _normalize_fabric_sql(sql), params


def _normalize_row(row: dict) -> dict:
    return {str(k).lower(): v for k, v in row.items()}


def _fetch_rows(cur) -> list[dict]:
    """Return rows of the first result set, skipping DML row-count results."""
    while cur.description is None:
        try:
            if not cur.nextset():
                return []
        except pyodbc.Error:
            return []
    cols = [c[0] for c in cur.description]
    return [_normalize_row(dict(zip(cols, r))) for r in cur.fetchall()]


def run_query_on_conn(conn, sql: str, params: tuple | None = None) -> list[dict]:
    sql, params = _prepare(sql, params)
    cur = conn.cursor()
    cur.execute(sql, params)
    return _fetch_rows(cur)


def run_query(sql: str, params: tuple | None = None) -> list[dict]:
    with get_connection() as conn:
        return run_query_on_conn(conn, sql, params)


def run_execute(sql: str, params: tuple | None = None) -> int:
    """Execute a statement; returns the affected row count (-1 if unknown)."""
    sql, params = _prepare(sql, params)
    with get_connection() as conn:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.rowcount


def run_scalar(sql: str, params: tuple | None = None, default: Any = None) -> Any:
    rows = run_query(sql, params)
    if not rows:
        return default
    values = list(rows[0].values())
    return values[0] if values else default


def esc(value: object) -> str:
    """Escape a string literal for inline SQL. Prefer bind params where possible."""
    return str(value).replace("'", "''")


def quote_ident(name: str) -> str:
    return "[" + str(name).replace("]", "]]") + "]"


# ---------------------------------------------------------------------------
# Object-name resolution (case-sensitive Warehouse collation)
# ---------------------------------------------------------------------------

_CATALOG_LOCK = threading.Lock()
# database ("" = current) -> {(schema_lower, name_lower): (schema, name)}
_TABLE_CATALOG: dict[str, dict[tuple[str, str], tuple[str, str]]] = {}
_TABLE_CATALOG_FAILED_AT: dict[str, float] = {}
# fully-qualified table -> {column_lower: Column}
_COLUMN_CATALOG: dict[str, dict[str, str]] = {}
_IDENTITY_CATALOG: dict[str, set[str]] = {}


def _catalog_for(database: str) -> dict[tuple[str, str], tuple[str, str]] | None:
    with _CATALOG_LOCK:
        if database in _TABLE_CATALOG:
            return _TABLE_CATALOG[database]
        failed = _TABLE_CATALOG_FAILED_AT.get(database)
        if failed and time.time() - failed < 60:
            return None
    prefix = f"{quote_ident(database)}." if database else ""
    try:
        rows = run_query(f"SELECT TABLE_SCHEMA, TABLE_NAME FROM {prefix}INFORMATION_SCHEMA.TABLES")
    except Exception as exc:  # unreachable DB, permissions - fall back to literal names
        logger.warning("Could not read INFORMATION_SCHEMA.TABLES (%s): %s", database or "current", exc)
        with _CATALOG_LOCK:
            _TABLE_CATALOG_FAILED_AT[database] = time.time()
        return None
    try:
        rows += [
            {"table_schema": r["routine_schema"], "table_name": r["routine_name"]}
            for r in run_query(
                f"SELECT ROUTINE_SCHEMA, ROUTINE_NAME FROM {prefix}INFORMATION_SCHEMA.ROUTINES"
            )
        ]
    except Exception:  # routines are optional for name resolution
        pass
    cat = {
        (str(r["table_schema"]).lower(), str(r["table_name"]).lower()): (str(r["table_schema"]), str(r["table_name"]))
        for r in rows
    }
    with _CATALOG_LOCK:
        _TABLE_CATALOG[database] = cat
    return cat


def find_object(names: Iterable[str], schemas: Iterable[str], database: str = "") -> tuple[str, str] | None:
    """(schema, name) of the first candidate that exists, matched case-insensitively."""
    cat = _catalog_for(database)
    if not cat:
        return None
    for schema in schemas:
        for name in names:
            hit = cat.get((schema.lower(), name.lower()))
            if hit:
                return hit
    return None


def qualify(schema: str, name: str, database: str = "") -> str:
    parts = ([quote_ident(database)] if database else []) + [quote_ident(schema), quote_ident(name)]
    return ".".join(parts)


def obj(name: str, schema: str | None = None, database: str = "") -> str:
    """Fully-qualified, correctly-cased reference to a table or view."""
    schema = schema or SCHEMA
    hit = find_object([name], [schema], database)
    if hit:
        return qualify(hit[0], hit[1], database)
    return qualify(schema, name, database)


class LazyObject:
    """Defers name resolution until the object is first used inside an f-string,
    so module-level constants (``INVOICE_VW = LazyObject("INVOICE_360_VW")``) do
    not hit the database at import time."""

    def __init__(self, name: str, schema: str | None = None):
        self.name = name
        self.schema = schema

    def __str__(self) -> str:
        return obj(self.name, self.schema)

    def __format__(self, spec: str) -> str:
        return format(str(self), spec)


def table_columns(qualified: str, database: str = "") -> dict[str, str]:
    """{column_lower: ActualColumnName} for a qualified [schema].[name] object."""
    with _CATALOG_LOCK:
        if qualified in _COLUMN_CATALOG:
            return _COLUMN_CATALOG[qualified]
    parts = [p.strip("[]").replace("]]", "]") for p in re.findall(r"\[(?:[^\]]|\]\])+\]", qualified)]
    if len(parts) < 2:
        return {}
    schema, name = parts[-2], parts[-1]
    prefix = f"{quote_ident(parts[0])}." if len(parts) == 3 else (f"{quote_ident(database)}." if database else "")
    rows = run_query(
        f"""SELECT COLUMN_NAME FROM {prefix}INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION""",
        (schema, name),
    )
    cols = {str(r["column_name"]).lower(): str(r["column_name"]) for r in rows}
    if cols:
        with _CATALOG_LOCK:
            _COLUMN_CATALOG[qualified] = cols
    return cols


def identity_columns(qualified: str) -> set[str]:
    """Lower-cased identity column names (empty if none / not determinable)."""
    with _CATALOG_LOCK:
        if qualified in _IDENTITY_CATALOG:
            return _IDENTITY_CATALOG[qualified]
    ident: set[str] = set()
    try:
        parts = [p.strip("[]") for p in re.findall(r"\[(?:[^\]]|\]\])+\]", qualified)]
        if len(parts) == 2:  # sys catalog views are database-local
            rows = run_query(
                """SELECT c.name AS column_name
                   FROM sys.identity_columns c
                   JOIN sys.objects o ON o.object_id = c.object_id
                   JOIN sys.schemas s ON s.schema_id = o.schema_id
                   WHERE s.name = ? AND o.name = ?""",
                (parts[0], parts[1]),
            )
            ident = {str(r["column_name"]).lower() for r in rows}
    except Exception:
        ident = set()
    with _CATALOG_LOCK:
        _IDENTITY_CATALOG[qualified] = ident
    return ident


def clear_catalog_cache() -> None:
    with _CATALOG_LOCK:
        _TABLE_CATALOG.clear()
        _TABLE_CATALOG_FAILED_AT.clear()
        _COLUMN_CATALOG.clear()
        _IDENTITY_CATALOG.clear()


def qview(name: str) -> str:
    """Backwards-compatible helper: correctly-cased reference in FABRIC_SCHEMA."""
    return obj(name.strip().strip('"'))


def qcol(name: str, view: str | None = None) -> str:
    """Backwards-compatible helper kept for older call sites."""
    return name.strip().strip('"')


# ---------------------------------------------------------------------------
# Small in-process TTL cache (same semantics as the reference).
# ---------------------------------------------------------------------------
_CACHE: dict[str, tuple[float, Any]] = {}
_CACHE_LOCK = threading.Lock()
CACHE_TTL_SECONDS = int(os.getenv("P2P_CACHE_TTL_SECONDS", "300"))


def cache_get(key: str) -> Any:
    if CACHE_TTL_SECONDS <= 0:
        return None
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
    if not hit:
        return None
    stored_at, value = hit
    if time.time() - stored_at > CACHE_TTL_SECONDS:
        with _CACHE_LOCK:
            _CACHE.pop(key, None)
        return None
    return value


def cache_set(key: str, value: Any) -> Any:
    if CACHE_TTL_SECONDS > 0:
        with _CACHE_LOCK:
            _CACHE[key] = (time.time(), value)
    return value


def cache_clear() -> int:
    with _CACHE_LOCK:
        n = len(_CACHE)
        _CACHE.clear()
    return n
