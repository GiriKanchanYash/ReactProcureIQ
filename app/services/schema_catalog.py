"""Schema catalog for the Copilot's natural-language -> T-SQL path.

Fabric counterpart of the Cortex Analyst semantic model used by the Snowflake
reference: the model may only query the curated information-mart views below.
Column metadata comes from INFORMATION_SCHEMA so the prompt always matches what
is deployed, and object names keep their real case (the Warehouse collation is
case-sensitive).
"""
from __future__ import annotations

import threading
import time

from app import db
from app.db import run_query

_ALLOWED = frozenset({
    "invoice_360_vw",
    "invoice_exception_worklist_vw",
    "three_way_match_exception_vw",
    "discount_capture_worklist_vw",
    "payment_run_worklist_vw",
    "cash_commitment_schedule_vw",
    "duplicate_invoice_risk_vw",
    "grir_reconciliation_worklist_vw",
    "vendor_risk_profile_vw",
    "vendor_spend_concentration_vw",
    "spend_compliance_worklist_vw",
    "invoice_status_history_vw",
    "weighted_days_payable_outstanding_vw",
    "po_receipt_performance_vw",
})

#: Business meaning of each view - the part of the Cortex semantic model that
#: actually steers SQL generation.
_DESCRIPTIONS: dict[str, str] = {
    "invoice_360_vw": "One row per supplier invoice with vendor, PO, amounts, dates, status, aging, exception, discount and payment flags (IS_OPEN, IS_PAID, IS_DISPUTED, IS_CANCELLED are 0/1). Primary fact for spend, exposure and payment KPIs.",
    "invoice_exception_worklist_vw": "Open invoices with an exception (EXCEPTION_CODE <> 'NONE') and a PRIORITY_BAND (ACT_NOW/PLAN/MONITOR).",
    "three_way_match_exception_vw": "PO vs goods receipt vs invoice comparison per invoice, with MATCH_STATUS and MATCH_FINDING.",
    "discount_capture_worklist_vw": "Invoices with early-payment discount terms, DISCOUNT_VALUE, deadline, ANNUALISED_RETURN_PCT and DISCOUNT_WINDOW_STATUS.",
    "payment_run_worklist_vw": "Open invoices proposed for payment with RECOMMENDED_ACTION, TARGET_PAYMENT_DATE and FORECAST_BUCKET.",
    "cash_commitment_schedule_vw": "Weekly cash commitment schedule (WEEK_START) with committed, blocked and discount-capturable amounts.",
    "duplicate_invoice_risk_vw": "Pairs of potentially duplicate invoices with RISK_SCORE, RISK_BAND, RISK_REASON and EXPOSURE_AMOUNT.",
    "grir_reconciliation_worklist_vw": "Open GR/IR balances per PO line with GRIR_BALANCE, GRIR_EXPOSURE, AGE_BUCKET and IMBALANCE_TYPE.",
    "vendor_risk_profile_vw": "One row per vendor: spend, exposure, disputes, delivery accuracy, duplicate payments, RISK_SCORE and RISK_BAND.",
    "vendor_spend_concentration_vw": "Vendor spend ranking with SPEND_SHARE_PCT and CUMULATIVE_SHARE_PCT.",
    "spend_compliance_worklist_vw": "Invoices with a compliance finding (non-PO, price variance, off-contract) by purchasing org.",
    "invoice_status_history_vw": "Status change events per invoice (SEQUENCE_NBR, STATUS, EFFECTIVE_DATE).",
    "weighted_days_payable_outstanding_vw": "Monthly weighted DPO (YEAR, MONTH, WEIGHTED_DPO, TOTAL_PAYABLES).",
    "po_receipt_performance_vw": "PO line delivery performance: scheduled vs first goods-receipt date, DELIVERY_DELAY_DAYS, DELIVERED_ON_TIME.",
}

_lock = threading.Lock()
_catalog: dict | None = None
_failed_at = 0.0


class SchemaCatalogError(RuntimeError):
    pass


def _load() -> dict:
    global _catalog, _failed_at
    with _lock:
        if _catalog is not None:
            return _catalog
        if _failed_at and time.time() - _failed_at < 60:
            raise SchemaCatalogError("Schema catalog unavailable (retrying shortly).")
        placeholders = ",".join("?" for _ in _ALLOWED)
        try:
            rows = run_query(
                f"""SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE
                    FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE LOWER(TABLE_SCHEMA) = LOWER(?) AND LOWER(TABLE_NAME) IN ({placeholders})
                    ORDER BY TABLE_NAME, ORDINAL_POSITION""",
                (db.SCHEMA, *sorted(_ALLOWED)),
            )
        except Exception as exc:
            _failed_at = time.time()
            raise SchemaCatalogError(f"Could not read the information-mart schema: {exc}") from exc
        tables: dict[str, dict] = {}
        for r in rows:
            key = str(r["table_name"]).lower()
            meta = tables.setdefault(key, {
                "description": _DESCRIPTIONS.get(key, "Curated P2P analytical view."),
                "qualified": db.qualify(str(r["table_schema"]), str(r["table_name"])),
                "columns": [],
            })
            meta["columns"].append({"name": str(r["column_name"]), "data_type": r.get("data_type") or ""})
        if not tables:
            _failed_at = time.time()
            raise SchemaCatalogError("No curated P2P analytical views were found in Fabric.")
        _catalog = {
            "tables": tables,
            "allowed_tables": frozenset(tables),
            "allowed_columns": {t: frozenset(c["name"].lower() for c in m["columns"]) for t, m in tables.items()},
        }
        return _catalog


def allowed_tables() -> frozenset[str]:
    return _load()["allowed_tables"]


def allowed_columns(table: str) -> frozenset[str]:
    return _load()["allowed_columns"].get(table.strip().lower(), frozenset())


def table_meta(table: str) -> dict | None:
    return _load()["tables"].get(table.strip().lower())


def schema_prompt_text(schema_prefix: str | None = None) -> str:
    cat = _load()
    lines = [
        "You are generating Microsoft Fabric Warehouse T-SQL.",
        "Only query these curated views (names are case-sensitive; use them exactly as shown):",
    ]
    for key in sorted(cat["tables"]):
        meta = cat["tables"][key]
        lines.append(f"TABLE {meta['qualified']} -- {meta['description']}")
        for c in meta["columns"]:
            lines.append(f"  - {c['name']} ({c['data_type']})")
    return "\n".join(lines)
