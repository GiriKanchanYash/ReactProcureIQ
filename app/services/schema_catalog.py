"""Schema catalog for the Copilot's natural-language -> T-SQL path.

Fabric counterpart of the Cortex Analyst semantic model used by the Snowflake
reference. The catalog is driven by the semantic model YAML
(``app/semantic/p2p_semantic_model.yaml`` or ``P2P_SEMANTIC_MODEL_PATH``):
tables, column descriptions, synonyms, sample values, metrics, filters,
relationships, verified queries and custom instructions all come from it.

The YAML is always reconciled with INFORMATION_SCHEMA, so the model only ever
sees views and columns that really exist in Fabric, with their real
(case-sensitive) names. If the YAML is missing or unreadable the catalog falls
back to the built-in list of curated views with column names only.
"""
from __future__ import annotations

import logging
import os
import re
import threading
import time
from pathlib import Path

from app import db
from app.db import run_query

log = logging.getLogger("procure2pay.schema_catalog")

_DEFAULT_MODEL_PATH = Path(__file__).resolve().parent.parent / "semantic" / "p2p_semantic_model.yaml"

#: Fallback allow-list when no semantic model is available.
_FALLBACK_ALLOWED = frozenset({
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
_COLUMN_SECTIONS = ("dimensions", "time_dimensions", "facts")

_lock = threading.Lock()
_catalog: dict | None = None
_failed_at = 0.0


class SchemaCatalogError(RuntimeError):
    pass


def model_path() -> Path:
    raw = os.getenv("P2P_SEMANTIC_MODEL_PATH", "").strip()
    return Path(raw) if raw else _DEFAULT_MODEL_PATH


def _read_model() -> dict | None:
    path = model_path()
    if not path.is_file():
        log.warning("Semantic model not found at %s; using the built-in view list", path)
        return None
    try:
        import yaml
    except ImportError:
        log.warning("PyYAML is not installed (pip install pyyaml); semantic model at %s ignored", path)
        return None
    try:
        with path.open(encoding="utf-8") as fh:
            model = yaml.safe_load(fh) or {}
    except Exception:
        log.exception("Could not parse semantic model %s; using the built-in view list", path)
        return None
    if not isinstance(model.get("tables"), list) or not model["tables"]:
        log.warning("Semantic model %s has no tables; using the built-in view list", path)
        return None
    return model


def _physical_columns(names: set[str]) -> dict[str, dict]:
    """{view_lower: {"schema", "table", "columns": {col_lower: (Column, type)}}}"""
    placeholders = ",".join("?" for _ in names)
    rows = run_query(
        f"""SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE LOWER(TABLE_SCHEMA) = LOWER(?) AND LOWER(TABLE_NAME) IN ({placeholders})
            ORDER BY TABLE_NAME, ORDINAL_POSITION""",
        (db.SCHEMA, *sorted(names)),
    )
    out: dict[str, dict] = {}
    for r in rows:
        key = str(r["table_name"]).lower()
        meta = out.setdefault(key, {"schema": str(r["table_schema"]), "table": str(r["table_name"]), "columns": {}})
        meta["columns"][str(r["column_name"]).lower()] = (str(r["column_name"]), r.get("data_type") or "")
    return out


def _build_from_model(model: dict) -> dict:
    wanted = {
        str(t.get("base_table", {}).get("table", "")).lower(): t
        for t in model["tables"]
        if t.get("base_table", {}).get("table")
    }
    physical = _physical_columns(set(wanted))
    tables: dict[str, dict] = {}
    logical_to_physical: dict[str, str] = {}
    for key, spec in wanted.items():
        phys = physical.get(key)
        if not phys:
            log.warning("Semantic model view %s not found in %s; skipped", key.upper(), db.SCHEMA)
            continue
        columns = []
        for section in _COLUMN_SECTIONS:
            for c in spec.get(section) or []:
                expr = str(c.get("expr") or c.get("name") or "")
                hit = phys["columns"].get(expr.lower())
                if not hit:
                    continue  # column in YAML but not in Fabric: never show it to the model
                columns.append({
                    "name": hit[0],
                    "data_type": hit[1] or c.get("data_type", ""),
                    "kind": section,
                    "description": str(c.get("description") or "").strip(),
                    "synonyms": [str(s) for s in c.get("synonyms") or []],
                    "sample_values": [str(s) for s in c.get("sample_values") or []],
                })
        if not columns:
            continue
        tables[key] = {
            "logical": spec.get("name") or key,
            "qualified": db.qualify(phys["schema"], phys["table"]),
            "display": f"{phys['schema']}.{phys['table']}",
            "description": " ".join(str(spec.get("description") or "").split()),
            "synonyms": [str(s) for s in spec.get("synonyms") or []],
            "primary_key": (spec.get("primary_key") or {}).get("columns") or [],
            "columns": columns,
            "metrics": spec.get("metrics") or [],
            "filters": spec.get("filters") or [],
        }
        logical_to_physical[str(spec.get("name") or key)] = key
    relationships = []
    for r in model.get("relationships") or []:
        left = logical_to_physical.get(r.get("left_table"))
        right = logical_to_physical.get(r.get("right_table"))
        if left in tables and right in tables:
            relationships.append((left, right, r.get("relationship_columns") or [], r.get("relationship_type", "")))
    verified = [
        {"question": str(v.get("question") or "").strip(), "sql": str(v.get("sql") or "").strip()}
        for v in model.get("verified_queries") or []
        if v.get("question") and v.get("sql")
    ]
    return {
        "source": str(model_path()),
        "tables": tables,
        "relationships": relationships,
        "verified": verified,
        "instructions": str(model.get("custom_instructions") or "").strip(),
    }


def _build_fallback() -> dict:
    physical = _physical_columns(set(_FALLBACK_ALLOWED))
    tables = {
        key: {
            "logical": key,
            "qualified": db.qualify(p["schema"], p["table"]),
            "display": f"{p['schema']}.{p['table']}",
            "description": "Curated P2P analytical view.",
            "synonyms": [], "primary_key": [], "metrics": [], "filters": [],
            "columns": [{"name": n, "data_type": t, "kind": "", "description": "", "synonyms": [], "sample_values": []}
                        for n, t in p["columns"].values()],
        }
        for key, p in physical.items()
    }
    return {"source": "built-in", "tables": tables, "relationships": [], "verified": [], "instructions": ""}


def _load() -> dict:
    global _catalog, _failed_at
    with _lock:
        if _catalog is not None:
            return _catalog
        if _failed_at and time.time() - _failed_at < 60:
            raise SchemaCatalogError("Schema catalog unavailable (retrying shortly).")
        try:
            model = _read_model()
            cat = _build_from_model(model) if model else _build_fallback()
        except SchemaCatalogError:
            raise
        except Exception as exc:
            _failed_at = time.time()
            raise SchemaCatalogError(f"Could not read the information-mart schema: {exc}") from exc
        if not cat["tables"]:
            _failed_at = time.time()
            raise SchemaCatalogError("None of the semantic-model views were found in Fabric.")
        cat["allowed_tables"] = frozenset(cat["tables"])
        cat["allowed_columns"] = {
            t: frozenset(c["name"].lower() for c in m["columns"]) for t, m in cat["tables"].items()
        }
        log.info("Copilot schema catalog: %d views from %s", len(cat["tables"]), cat["source"])
        _catalog = cat
        return cat


def reload() -> None:
    """Drop the cached catalog (e.g. after editing the YAML or adding views)."""
    global _catalog, _failed_at
    with _lock:
        _catalog = None
        _failed_at = 0.0


def allowed_tables() -> frozenset[str]:
    return _load()["allowed_tables"]


def allowed_columns(table: str) -> frozenset[str]:
    return _load()["allowed_columns"].get(table.strip().lower(), frozenset())


def table_meta(table: str) -> dict | None:
    return _load()["tables"].get(table.strip().lower())


def _normalize_question(text: str) -> str:
    return " ".join(re.sub(r"[^a-z0-9 ]+", " ", (text or "").lower()).split())


def verified_query_for(question: str) -> str | None:
    """SQL of a verified query whose question matches exactly (ignoring case and
    punctuation) - the equivalent of Cortex Analyst answering from a verified query."""
    target = _normalize_question(question)
    if not target:
        return None
    for v in _load()["verified"]:
        if _normalize_question(v["question"]) == target:
            return v["sql"]
    return None


def _clip(text: str, limit: int = 160) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


def schema_prompt_text(schema_prefix: str | None = None) -> str:
    """Prompt section describing what the model may query."""
    cat = _load()
    lines = [
        "You are generating Microsoft Fabric Warehouse T-SQL for a procure-to-pay (accounts payable) mart.",
        "Only query these views. Names are case-sensitive: use them exactly as shown.",
        "",
        "VIEWS AND COLUMNS",
    ]
    described: set[str] = set()
    for key, meta in cat["tables"].items():
        head = f"VIEW {meta['display']}"
        if meta["description"]:
            head += f" -- {meta['description']}"
        lines.append(head)
        if meta["synonyms"]:
            lines.append(f"  also called: {', '.join(meta['synonyms'])}")
        if meta["primary_key"]:
            lines.append(f"  one row per: {', '.join(meta['primary_key'])}")
        for c in meta["columns"]:
            line = f"  - {c['name']} ({c['data_type']})"
            notes = []
            # Describe a column once; later views repeat only name and type.
            sig = f"{c['name']}|{c['description']}"
            if c["description"] and sig not in described:
                notes.append(_clip(c["description"]))
                described.add(sig)
            if c["sample_values"]:
                notes.append("values: " + ", ".join(c["sample_values"]))
            if c["synonyms"]:
                notes.append("aka " + ", ".join(c["synonyms"]))
            if notes:
                line += ": " + "; ".join(notes)
            lines.append(line)
        lines.append("")

    metric_lines = []
    for meta in cat["tables"].values():
        for m in meta["metrics"]:
            metric_lines.append(f"  - {m.get('name')} on {meta['display']} = {m.get('expr')}"
                                + (f"  -- {m['description']}" if m.get("description") else ""))
        for f in meta["filters"]:
            metric_lines.append(f"  - filter {f.get('name')} on {meta['display']}: WHERE {f.get('expr')}")
    if metric_lines:
        lines.append("STANDARD METRICS AND FILTERS (use these exact formulas)")
        lines.extend(metric_lines)
        lines.append("")

    if cat["relationships"]:
        lines.append("JOIN KEYS")
        for left, right, cols, rtype in cat["relationships"]:
            on = " AND ".join(f"{cat['tables'][left]['display']}.{c.get('left_column')} = "
                              f"{cat['tables'][right]['display']}.{c.get('right_column')}" for c in cols)
            lines.append(f"  - {on}" + (f"  ({rtype})" if rtype else ""))
        lines.append("")

    if cat["verified"]:
        lines.append("VERIFIED EXAMPLES (question -> SQL)")
        for v in cat["verified"]:
            lines.append(f"Q: {v['question']}")
            lines.append(v["sql"])
            lines.append("")

    if cat["instructions"]:
        lines.append("RULES")
        lines.extend(f"  {line}" for line in cat["instructions"].splitlines() if line.strip())
    return "\n".join(lines).rstrip()