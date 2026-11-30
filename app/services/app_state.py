"""Read/write access to the Procure2Pay application tables on Fabric.

The Snowflake reference writes its application tables with plain DML and lets
Snowflake fill AUTOINCREMENT ids and DEFAULT timestamps. On Fabric:

* A **Warehouse** table accepts T-SQL DML but has no DEFAULT constraints, so
  ids and timestamps are supplied by the app (identity columns are detected
  and left to the engine).
* A **Lakehouse** table is exposed through a read-only SQL analytics endpoint
  (DML fails with error 24559). When ``ONELAKE_<TABLE>_PATH`` is configured,
  writes go straight to the Delta table in OneLake instead.

Column names are resolved from INFORMATION_SCHEMA so the same code works with
the reference schema (e.g. AGENT_ACTION_LOG.ACTION_ID / ACTED_AT,
GENIE_QUESTION_HISTORY."USER") and with variants already deployed in Fabric
(AGENT_REVIEW_LOG.REVIEW_ID / CREATED_AT, GENIE_QUESTION_HISTORY.USER_NAME).
"""
from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from app import db

log = logging.getLogger("procure2pay.app_state")

_ID_LOCK = threading.Lock()


@dataclass(frozen=True)
class AppTable:
    key: str
    names: tuple[str, ...]
    onelake_envs: tuple[str, ...]
    id_columns: tuple[str, ...] = ()
    #: logical name -> candidate physical column names (first match wins)
    aliases: dict[str, tuple[str, ...]] = field(default_factory=dict)


SAVED_INSIGHTS = AppTable(
    "saved_insights",
    (os.getenv("FABRIC_SAVED_INSIGHTS_TABLE", "").strip() or "SAVED_INSIGHTS",),
    ("ONELAKE_SAVED_INSIGHTS_PATH",),
    ("INSIGHT_ID",),
)
QUESTION_HISTORY = AppTable(
    "question_history",
    (os.getenv("FABRIC_QUESTION_HISTORY_TABLE", "").strip() or "GENIE_QUESTION_HISTORY",),
    ("ONELAKE_GENIE_QUESTION_HISTORY_PATH",),
    (),
    {"USER": ("USER", "USER_NAME", "USERNAME")},
)
AGENT_ACTION_LOG = AppTable(
    "agent_action_log",
    tuple(
        n for n in (
            os.getenv("FABRIC_AGENT_ACTION_LOG_TABLE", "").strip(),
            "AGENT_ACTION_LOG",
            "AGENT_REVIEW_LOG",
        ) if n
    ),
    ("ONELAKE_AGENT_ACTION_LOG_PATH", "ONELAKE_AGENT_REVIEW_LOG_PATH"),
    ("ACTION_ID", "REVIEW_ID"),
    {
        "ACTION_ID": ("ACTION_ID", "REVIEW_ID"),
        "ACTED_AT": ("ACTED_AT", "CREATED_AT", "REVIEWED_AT"),
        "ACTED_BY": ("ACTED_BY", "REVIEWED_BY"),
    },
)
INVOICE_EXCEPTION_NOTE = AppTable(
    "invoice_exception_note",
    ("INVOICE_EXCEPTION_NOTE",),
    ("ONELAKE_INVOICE_EXCEPTION_NOTE_PATH",),
    ("NOTE_ID",),
)
VENDOR_WATCHLIST = AppTable(
    "vendor_watchlist",
    ("VENDOR_WATCHLIST",),
    ("ONELAKE_VENDOR_WATCHLIST_PATH",),
    ("WATCH_ID",),
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _schemas() -> list[str]:
    out = [db.APP_STATE_SCHEMA, db.SCHEMA, "dbo"]
    return list(dict.fromkeys(s for s in out if s))


def ref(table: AppTable) -> str:
    """Qualified, correctly-cased reference to the physical table."""
    hit = db.find_object(table.names, _schemas(), db.APP_STATE_DATABASE)
    if hit:
        return db.qualify(hit[0], hit[1], db.APP_STATE_DATABASE)
    return db.qualify(db.APP_STATE_SCHEMA, table.names[0], db.APP_STATE_DATABASE)


def columns(table: AppTable) -> dict[str, str]:
    try:
        return db.table_columns(ref(table), db.APP_STATE_DATABASE)
    except Exception:
        log.warning("Could not read columns of %s", table.key, exc_info=True)
        return {}


def col(table: AppTable, logical: str) -> str | None:
    """Physical column for a logical (reference) column name, or None."""
    cols = columns(table)
    for candidate in table.aliases.get(logical, (logical,)):
        hit = cols.get(candidate.lower())
        if hit:
            return hit
    return None


def sel(table: AppTable, logical: str, alias: str) -> str:
    """``[Physical] AS alias`` or ``NULL AS alias`` if the column is absent."""
    physical = col(table, logical)
    return f"{db.quote_ident(physical)} AS {alias}" if physical else f"NULL AS {alias}"


def _onelake_path_env(table: AppTable) -> str | None:
    for env in table.onelake_envs:
        if os.getenv(env, "").strip():
            return env
    return None


def _next_id(table: AppTable, id_col: str) -> int:
    # TRY_CAST: some deployed tables store ids as varchar, where MAX() would
    # compare text ("9" > "10") and hand out duplicate ids.
    q = db.quote_ident(id_col)
    value = db.run_scalar(f"SELECT MAX(TRY_CAST({q} AS BIGINT)) AS m FROM {ref(table)}")
    return int(value or 0) + 1


def insert(table: AppTable, values: dict[str, Any]) -> dict[str, Any]:
    """Insert one row. ``values`` uses reference (logical) column names.

    Missing id / timestamp columns are filled the way Snowflake's AUTOINCREMENT
    and DEFAULT CURRENT_TIMESTAMP() would. Returns the physical row written.
    """
    cols = columns(table)
    row: dict[str, Any] = {}
    for logical, value in values.items():
        physical = col(table, logical) if cols else logical
        if physical:
            row[physical] = value

    identity = db.identity_columns(ref(table)) if cols else set()
    id_col = next((cols[c.lower()] for c in table.id_columns if c.lower() in cols), None)
    onelake_env = _onelake_path_env(table)

    with _ID_LOCK:
        if id_col and id_col.lower() not in identity and row.get(id_col) is None:
            row[id_col] = _next_id(table, id_col)
        elif id_col and id_col.lower() in identity:
            row.pop(id_col, None)

        if onelake_env:
            from app.services import onelake_writer

            onelake_writer.append_rows(onelake_env, [row])
        else:
            names = list(row.keys())
            placeholders = ", ".join("?" for _ in names)
            db.run_execute(
                f"INSERT INTO {ref(table)} ({', '.join(db.quote_ident(n) for n in names)}) "
                f"VALUES ({placeholders})",
                tuple(_sql_value(row[n]) for n in names),
            )
    return row


def update(table: AppTable, set_values: dict[str, Any], where: dict[str, Any],
           increment: dict[str, int] | None = None) -> int:
    """UPDATE by equality predicates (Warehouse only). Returns rows affected."""
    if _onelake_path_env(table):
        return 0
    assignments: list[str] = []
    params: list[Any] = []
    for logical, amount in (increment or {}).items():
        physical = col(table, logical)
        if physical:
            q = db.quote_ident(physical)
            assignments.append(f"{q} = COALESCE({q}, 0) + ?")
            params.append(amount)
    for logical, value in set_values.items():
        physical = col(table, logical)
        if physical:
            assignments.append(f"{db.quote_ident(physical)} = ?")
            params.append(_sql_value(value))
    predicates: list[str] = []
    for logical, value in where.items():
        physical = col(table, logical)
        if not physical:
            return 0
        predicates.append(f"{db.quote_ident(physical)} = ?")
        params.append(_sql_value(value))
    if not assignments or not predicates:
        return 0
    return db.run_execute(
        f"UPDATE {ref(table)} SET {', '.join(assignments)} WHERE {' AND '.join(predicates)}",
        tuple(params),
    )


def delete(table: AppTable, where: dict[str, Any]) -> None:
    predicates: list[str] = []
    params: list[Any] = []
    delta_terms: list[str] = []
    for logical, value in where.items():
        physical = col(table, logical) or logical
        predicates.append(f"{db.quote_ident(physical)} = ?")
        params.append(_sql_value(value))
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            delta_terms.append(f"{physical} = {value}")
        else:
            delta_terms.append(f"{physical} = '{db.esc(value)}'")
    onelake_env = _onelake_path_env(table)
    if onelake_env:
        from app.services import onelake_writer

        onelake_writer.delete_rows(onelake_env, " AND ".join(delta_terms))
        return
    db.run_execute(f"DELETE FROM {ref(table)} WHERE {' AND '.join(predicates)}", tuple(params))


def writes_via_onelake(table: AppTable) -> bool:
    return _onelake_path_env(table) is not None


def _sql_value(value: Any) -> Any:
    # pyodbc binds tz-aware datetimes inconsistently across driver versions;
    # Fabric stores datetime2 without offset, so bind naive UTC.
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value
