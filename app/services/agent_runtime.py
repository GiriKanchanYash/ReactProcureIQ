"""Azure OpenAI + Fabric transport for Procure2Pay.

Fabric counterpart of the Snowflake reference ``agent_runtime.py``. The same
four entry points are provided with the same signatures and return shapes:

=======================  ==============================  ===========================================
Reference (Snowflake)    Fabric implementation           Used by
=======================  ==============================  ===========================================
``run_complete``         Azure OpenAI chat completion    Agent Console fast path, Copilot rewrite
``run_p2p_agent``        Azure OpenAI tool-calling agent Agent Console when ``use_live_agent`` is set
                         whose tools query Fabric        (or the fast path fails)
``call_analyst``         Azure OpenAI text-to-SQL over   Copilot free-text chat
                         the curated mart views
``search_policy``        Ranked keyword search over      Agent prompts, ``/api/ai/policy/search``
                         POLICY_KB in Fabric
=======================  ==============================  ===========================================

Every fact still comes from Fabric; the model only reasons over rows the
backend (or a tool executed by the backend) has read.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable

from app import db
from app.db import run_query

log = logging.getLogger("procure2pay.agent_runtime")


def _flag(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes")


_ENDPOINT = os.getenv("AZURE_OPENAI_ENDPOINT", "").strip()
_DEPLOYMENT = os.getenv("AZURE_OPENAI_DEPLOYMENT", "").strip()
_API_VERSION = os.getenv("AZURE_OPENAI_API_VERSION", "2025-04-01-preview").strip()
_TOKEN_SCOPE = (
    os.getenv("AZURE_OPENAI_TOKEN_SCOPE", "").strip()
    or "https://cognitiveservices.azure.com/.default"
)

#: Reference: P2P_COMPLETE_MODEL. Deployment used for one-shot completions.
COMPLETE_MODEL = os.getenv("P2P_COMPLETE_DEPLOYMENT", "").strip() or _DEPLOYMENT
#: Deployment used by the tool-calling agent (defaults to the same one).
AGENT_MODEL = os.getenv("P2P_AGENT_DEPLOYMENT", "").strip() or _DEPLOYMENT

AGENTS_ENABLED = _flag("P2P_AGENTS_ENABLED", "true")
#: When true the Agent Console uses a single completion with pre-loaded facts
#: instead of the tool-calling agent. Much faster; same as the reference.
CONSOLE_USE_COMPLETE = _flag("P2P_CONSOLE_USE_COMPLETE", "true")
AGENT_TIMEOUT_SEC = float(os.getenv("P2P_AGENT_TIMEOUT_SEC", "90"))
AGENT_MAX_TOOL_ROUNDS = int(os.getenv("P2P_AGENT_MAX_TOOL_ROUNDS", "6"))

#: Source labels shown by the unchanged UI next to a recommendation.
SOURCE_COMPLETE = "Azure OpenAI, facts pre-loaded"
SOURCE_AGENT = "Azure OpenAI Agent (Fabric tools)"

#: agent_key -> agent display / object name (reference: Snowflake agent objects)
AGENT_OBJECTS: dict[str, str] = {
    "copilot": "P2P_COPILOT_AGENT",
    "invoice_exception": "P2P_INVOICE_EXCEPTION_AGENT",
    "payment_optimization": "P2P_PAYMENT_OPTIMIZATION_AGENT",
    "duplicate_fraud": "P2P_FRAUD_DUPLICATE_AGENT",
    "grir_reconciliation": "P2P_GRIR_RECONCILIATION_AGENT",
    "vendor_performance": "P2P_VENDOR_PERFORMANCE_AGENT",
}

#: agent_key -> POLICY_KB domain filter
AGENT_POLICY_DOMAIN: dict[str, str] = {
    "invoice_exception": "INVOICE",
    "payment_optimization": "PAYMENT",
    "duplicate_fraud": "DUPLICATE",
    "grir_reconciliation": "GRIR",
    "vendor_performance": "VENDOR",
}

CONSOLE_DIRECTIVE = (
    "WORKBENCH MODE - answer in one pass and do NOT call any tool. "
    "All facts you need are in this message.\n"
)


# ---------------------------------------------------------------------------
# Response parsing
# ---------------------------------------------------------------------------

_DESC_RE = re.compile(r"\*\*\s*descriptive\s*:?\s*\*\*", re.IGNORECASE)
_PRESC_RE = re.compile(r"\*\*\s*prescriptive\s*:?\s*\*\*", re.IGNORECASE)


def split_sections(text: str) -> tuple[str, str]:
    """Split a Descriptive / Prescriptive answer into its two halves."""
    if not text:
        return "", ""
    presc_match = _PRESC_RE.search(text)
    if not presc_match:
        return _DESC_RE.sub("", text).strip(), ""
    head = text[: presc_match.start()]
    tail = text[presc_match.end():]
    return _DESC_RE.sub("", head).strip(), tail.strip()


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    return str(value)


# ---------------------------------------------------------------------------
# Azure OpenAI client
# ---------------------------------------------------------------------------

_client_lock = threading.Lock()
_client: Any = None


def _client_get():
    global _client
    with _client_lock:
        if _client is not None:
            return _client
        if not _ENDPOINT or not (_DEPLOYMENT or COMPLETE_MODEL):
            raise RuntimeError(
                "Azure OpenAI is not configured (set AZURE_OPENAI_ENDPOINT and "
                "AZURE_OPENAI_DEPLOYMENT)."
            )
        from openai import AzureOpenAI, OpenAI

        key = os.getenv("AZURE_OPENAI_API_KEY", "").strip()
        if key:
            _client = AzureOpenAI(
                azure_endpoint=_ENDPOINT, api_key=key, api_version=_API_VERSION
            )
        else:
            from azure.identity import DefaultAzureCredential, get_bearer_token_provider

            provider = get_bearer_token_provider(
                DefaultAzureCredential(exclude_interactive_browser_credential=True),
                _TOKEN_SCOPE,
            )
            _client = AzureOpenAI(
                azure_endpoint=_ENDPOINT,
                azure_ad_token_provider=provider,
                api_version=_API_VERSION,
            )
        return _client


def _chat(messages: list[dict], *, model: str | None = None, max_tokens: int = 1400,
          tools: list[dict] | None = None, temperature: float = 0.2):
    """chat.completions.create with a fallback for reasoning-model deployments
    that reject ``max_tokens`` / ``temperature``."""
    client = _client_get()
    kwargs: dict[str, Any] = {
        "model": (model or COMPLETE_MODEL).strip(),
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
        "timeout": AGENT_TIMEOUT_SEC,
    }
    if tools:
        kwargs["tools"] = tools
        kwargs["tool_choice"] = "auto"
    try:
        return client.chat.completions.create(**kwargs)
    except Exception as exc:
        msg = str(exc).lower()
        if "max_tokens" in msg or "temperature" in msg or "unsupported" in msg:
            kwargs.pop("temperature", None)
            kwargs["max_completion_tokens"] = kwargs.pop("max_tokens") * 4
            return client.chat.completions.create(**kwargs)
        raise


def run_complete(prompt: str, *, model: str | None = None) -> str:
    """One-shot completion. Fast path when context is already in the prompt.
    Reference: SNOWFLAKE.CORTEX.COMPLETE(model, prompt)."""
    response = _chat([{"role": "user", "content": prompt}], model=model)
    text = (response.choices[0].message.content or "").strip() if response.choices else ""
    if not text:
        raise RuntimeError("Azure OpenAI completion returned empty text")
    return text


# ---------------------------------------------------------------------------
# Analyst (natural language -> SQL over the curated mart)
# ---------------------------------------------------------------------------

def call_analyst(question: str, instruction: str = "") -> dict[str, Any]:
    """Answer a question with SQL over the P2P mart.
    Reference: Cortex Analyst against P2P_SEMANTIC_MODEL.yaml.

    Like Cortex Analyst this returns the generated SQL and its rows; the
    narrative is produced downstream by ``ai_service._finalize_copilot``.
    """
    from app.services import text_to_sql

    result = text_to_sql.run_text_to_sql(question, lambda p: run_complete(p))
    rows = result.get("rows") or []
    text = "" if rows else "No rows in the information mart matched this question."
    descriptive, prescriptive = split_sections(text)
    return {
        "text": text,
        "descriptive": descriptive,
        "prescriptive": prescriptive,
        "sql": result.get("sql") or "",
        "rows": rows,
        "source": "fabric_text_to_sql",
    }


# ---------------------------------------------------------------------------
# Policy knowledge base (reference: POLICY_SEARCH_SVC Cortex Search + POLICY_KB)
# ---------------------------------------------------------------------------

_POLICY_LOCK = threading.Lock()
_POLICY_CACHE: tuple[float, list[dict]] | None = None
_POLICY_TTL = float(os.getenv("P2P_POLICY_CACHE_TTL_SECONDS", "600"))
_STOPWORDS = frozenset(
    "a an and are as at be by for from has in is it of on or that the this to was "
    "were will with you your we our agent".split()
)


def policy_table_ref() -> str | None:
    """Qualified reference to POLICY_KB, or None when it is not deployed.

    Searches FABRIC_AGENT_DATABASE first when set (e.g. the Lakehouse that
    holds P2P_AGENT.policy_kb), then FABRIC_DATABASE. In each, schemas are
    tried in the order FABRIC_AGENT_SCHEMA (reference P2P_AGENT), FABRIC_SCHEMA,
    dbo. Names match case-insensitively. ``FABRIC_POLICY_TABLE`` may override
    the table name.
    """
    names = [n for n in (os.getenv("FABRIC_POLICY_TABLE", "").strip(), "POLICY_KB") if n]
    for name in names:
        if not name.replace("_", "").isalnum():
            raise ValueError("FABRIC_POLICY_TABLE contains invalid characters")
    schemas = [db.AGENT_SCHEMA, db.SCHEMA, "dbo"]
    for database in dict.fromkeys(d for d in (db.AGENT_DATABASE, "") if d is not None):
        hit = db.find_object(names, schemas, database)
        if hit:
            return db.qualify(hit[0], hit[1], database)
    return None


_POLICY_COLUMNS = ("CLAUSE_ID", "POLICY_DOMAIN", "CLAUSE_TITLE", "CLAUSE_TEXT",
                   "THRESHOLD_VALUE", "OWNER_ROLE")


def policy_clauses() -> list[dict]:
    """All POLICY_KB clauses (cached).

    Column names are matched case-insensitively, so a Spark-created Lakehouse
    table (clause_id, ...) and a Warehouse table (CLAUSE_ID, ...) both work on
    the case-sensitive SQL endpoint. Missing optional columns come back NULL.
    """
    global _POLICY_CACHE
    with _POLICY_LOCK:
        if _POLICY_CACHE and time.time() - _POLICY_CACHE[0] < _POLICY_TTL:
            return _POLICY_CACHE[1]
    table = policy_table_ref()
    if not table:
        log.warning(
            "POLICY_KB not found (searched %s schemas %s, %s, dbo)",
            " and ".join(filter(None, [db.AGENT_DATABASE, db.DB])) or "current database",
            db.AGENT_SCHEMA, db.SCHEMA,
        )
        return []
    try:
        cols = db.table_columns(table)
    except Exception:
        log.warning("Could not read POLICY_KB columns; assuming reference names", exc_info=True)
        cols = {}

    def pick(logical: str) -> str:
        physical = cols.get(logical.lower()) if cols else logical
        return f"{db.quote_ident(physical)} AS {logical.lower()}" if physical else f"NULL AS {logical.lower()}"

    for required in ("CLAUSE_ID", "CLAUSE_TEXT"):
        if cols and required.lower() not in cols:
            log.warning("POLICY_KB at %s has no %s column; columns: %s", table, required, list(cols.values()))
            return []
    rows = run_query(
        f"""
        SELECT {", ".join(pick(c) for c in _POLICY_COLUMNS)}
        FROM {table}
        ORDER BY policy_domain, clause_id
        """
    )
    with _POLICY_LOCK:
        _POLICY_CACHE = (time.time(), rows)
    return rows


def _tokens(text: str) -> list[str]:
    return [t for t in re.findall(r"[a-z0-9/%]+", (text or "").lower()) if t not in _STOPWORDS and len(t) > 1]


def search_policy(query: str, domain: str | None = None, limit: int = 5) -> list[dict]:
    """Relevance-ranked policy clauses for ``query`` (optionally one domain).

    Output columns match the reference: chunk, source_file, policy_domain,
    chunk_id. Clauses are ranked by query-term overlap (title terms weighted
    higher); when nothing overlaps the domain's clauses are returned in order,
    exactly as the reference's POLICY_KB fallback does.
    """
    try:
        clauses = policy_clauses()
    except Exception:
        log.warning("Policy knowledge base unavailable", exc_info=True)
        return []
    if domain:
        clauses = [c for c in clauses if str(c.get("policy_domain") or "").upper() == domain.upper()]
    q_tokens = set(_tokens(query))
    scored: list[tuple[float, int, dict]] = []
    for idx, c in enumerate(clauses):
        title = set(_tokens(str(c.get("clause_title") or "")))
        body = _tokens(str(c.get("clause_text") or ""))
        score = 2.0 * len(q_tokens & title) + sum(1.0 for t in body if t in q_tokens) / (1 + len(body) ** 0.5)
        scored.append((score, idx, c))
    if any(s for s, _, _ in scored):
        scored.sort(key=lambda item: (-item[0], item[1]))
    out = []
    for _, _, c in scored[: max(1, int(limit))]:
        out.append({
            "chunk_id": c.get("clause_id"),
            "source_file": "POLICY_KB",
            "policy_domain": c.get("policy_domain"),
            "chunk": f"{c.get('clause_id')} - {c.get('clause_title')}: {c.get('clause_text')}",
        })
    return out


# ---------------------------------------------------------------------------
# Tool-calling agent (reference: Snowflake Cortex Agent :run with SP_TOOL_*)
# ---------------------------------------------------------------------------

def _tool_invoice_exception_queue(limit: int = 15, exception_code: str | None = None,
                                  priority_band: str | None = None, vendor_id: str | None = None,
                                  company: str | None = None) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_invoices(company=company, vendor_id=vendor_id, exception_code=exception_code,
                            priority_band=priority_band, open_only=True, limit=min(int(limit), 50))["rows"]


def _tool_invoice_context(invoice_number: str, company_code: str | None = None) -> Any:
    from app.services import p2p_service as p2p
    d = p2p.get_invoice_detail(invoice_number, company_code)
    return {"invoice": d.get("header"), "status_history": (d.get("status_history") or [])[-8:],
            "notes": d.get("notes"), "duplicate_candidates": d.get("duplicates")}


def _tool_three_way_match(invoice_number: str, company_code: str | None = None) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_invoice_detail(invoice_number, company_code).get("match")


def _tool_policy_search(query: str, domain: str | None = None, limit: int = 4) -> Any:
    return search_policy(query, domain, min(int(limit), 8))


def _tool_discount_capture_queue(window_status: str | None = None, company: str | None = None,
                                 limit: int = 15) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_discount_worklist(company=company, window_status=window_status, limit=min(int(limit), 50))


def _tool_payment_run_proposal(horizon_days: int = 14, company: str | None = None) -> Any:
    from app.services import p2p_service as p2p
    cash = p2p.get_cash_overview(company=company, horizon_days=int(horizon_days))
    return {"actions": cash.get("actions"), "payment_run": (cash.get("payment_run") or [])[:25]}


def _tool_cash_commitment(company: str | None = None, weeks: int = 13) -> Any:
    from app.services import p2p_service as p2p
    cash = p2p.get_cash_overview(company=company, weeks=int(weeks))
    return {"commitment": cash.get("commitment"), "buckets": cash.get("buckets"),
            "discount_summary": cash.get("discount_summary")}


def _tool_dpo_flux() -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_cash_overview().get("dpo_trend")


def _tool_duplicate_risk_queue(min_score: int = 60, vendor_id: str | None = None, limit: int = 15) -> Any:
    from app.services import ai_service
    return ai_service.agent_queue("duplicate_fraud", limit=min(int(limit), 50),
                                  min_score=min_score, vendor_id=vendor_id)


def _tool_vendor_risk_profile(vendor_id: str) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_vendor_detail(vendor_id).get("profile")


def _tool_vendor_scorecard(vendor_id: str) -> Any:
    from app.services import p2p_service as p2p
    d = p2p.get_vendor_detail(vendor_id)
    return {k: (v[:10] if isinstance(v, list) else v) for k, v in d.items()}


def _tool_grir_queue(vendor_id: str | None = None, age_bucket: str | None = None,
                     min_age_days: int = 0, limit: int = 15) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_grir_worklist(vendor_id=vendor_id, age_bucket=age_bucket,
                                 min_age_days=int(min_age_days or 0), limit=min(int(limit), 50))


def _tool_spend_compliance_queue(company: str | None = None, finding: str | None = None,
                                 limit: int = 15) -> Any:
    from app.services import p2p_service as p2p
    return p2p.get_compliance_worklist(company=company, finding=finding, limit=min(int(limit), 50))


def _s(desc: str) -> dict:
    return {"type": "string", "description": desc}


def _i(desc: str) -> dict:
    return {"type": "integer", "description": desc}


_TOOLS: dict[str, tuple[Callable[..., Any], str, dict, list[str]]] = {
    "invoice_exception_queue": (_tool_invoice_exception_queue,
        "Open invoice exceptions ordered by priority.",
        {"limit": _i("rows"), "exception_code": _s("filter"), "priority_band": _s("ACT_NOW/PLAN/MONITOR"),
         "vendor_id": _s("filter"), "company": _s("company code")}, []),
    "invoice_context": (_tool_invoice_context,
        "Full invoice header, status history, notes and duplicate candidates.",
        {"invoice_number": _s("invoice number"), "company_code": _s("company code")}, ["invoice_number"]),
    "three_way_match": (_tool_three_way_match,
        "PO vs goods receipt vs invoice comparison for one invoice.",
        {"invoice_number": _s("invoice number"), "company_code": _s("company code")}, ["invoice_number"]),
    "policy_search": (_tool_policy_search,
        "Search the P2P policy knowledge base for clauses and thresholds.",
        {"query": _s("search text"), "domain": _s("INVOICE/PAYMENT/DUPLICATE/GRIR/VENDOR"), "limit": _i("rows")},
        ["query"]),
    "discount_capture_queue": (_tool_discount_capture_queue,
        "Invoices with early-payment discount windows.",
        {"window_status": _s("filter"), "company": _s("company code"), "limit": _i("rows")}, []),
    "payment_run_proposal": (_tool_payment_run_proposal,
        "Proposed payment run within a horizon, by recommended action.",
        {"horizon_days": _i("days ahead"), "company": _s("company code")}, []),
    "cash_commitment": (_tool_cash_commitment,
        "Weekly cash commitment schedule and discount summary.",
        {"company": _s("company code"), "weeks": _i("weeks ahead")}, []),
    "dpo_flux": (_tool_dpo_flux, "Monthly weighted DPO trend with month-over-month change.", {}, []),
    "duplicate_risk_queue": (_tool_duplicate_risk_queue,
        "Duplicate-invoice candidate pairs at or above a risk score.",
        {"min_score": _i("minimum risk score"), "vendor_id": _s("filter"), "limit": _i("rows")}, []),
    "vendor_risk_profile": (_tool_vendor_risk_profile, "Risk profile for one vendor.",
        {"vendor_id": _s("vendor id")}, ["vendor_id"]),
    "vendor_scorecard": (_tool_vendor_scorecard,
        "Vendor 360: profile, spend trend, open invoices, GR/IR, compliance, duplicates, delivery, watchlist.",
        {"vendor_id": _s("vendor id")}, ["vendor_id"]),
    "grir_queue": (_tool_grir_queue, "Open GR/IR reconciliation items.",
        {"vendor_id": _s("filter"), "age_bucket": _s("filter"), "min_age_days": _i("minimum age"),
         "limit": _i("rows")}, []),
    "spend_compliance_queue": (_tool_spend_compliance_queue, "Spend-compliance findings.",
        {"company": _s("company code"), "finding": _s("compliance finding"), "limit": _i("rows")}, []),
}

#: Tools each agent may call - mirrors the "tools" list in the agent catalog.
AGENT_TOOLS: dict[str, list[str]] = {
    "invoice_exception": ["invoice_exception_queue", "invoice_context", "three_way_match", "policy_search"],
    "payment_optimization": ["discount_capture_queue", "payment_run_proposal", "cash_commitment",
                             "dpo_flux", "policy_search"],
    "duplicate_fraud": ["duplicate_risk_queue", "vendor_risk_profile", "invoice_context", "policy_search"],
    "grir_reconciliation": ["grir_queue", "three_way_match", "vendor_risk_profile", "policy_search"],
    "vendor_performance": ["vendor_scorecard", "vendor_risk_profile", "spend_compliance_queue", "policy_search"],
    "copilot": list(_TOOLS),
}


def _tool_specs(agent_key: str) -> list[dict]:
    specs = []
    for name in AGENT_TOOLS.get(agent_key, []):
        _fn, desc, props, required = _TOOLS[name]
        specs.append({
            "type": "function",
            "function": {
                "name": name,
                "description": desc,
                "parameters": {"type": "object", "properties": props, "required": required},
            },
        })
    return specs


def _run_tool(agent_key: str, name: str, raw_args: str) -> tuple[str, list[dict]]:
    if name not in AGENT_TOOLS.get(agent_key, []):
        return json.dumps({"error": f"tool {name} is not available to this agent"}), []
    fn = _TOOLS[name][0]
    try:
        args = json.loads(raw_args or "{}")
        if not isinstance(args, dict):
            args = {}
        allowed = set(_TOOLS[name][2])
        args = {k: v for k, v in args.items() if k in allowed and v not in (None, "")}
        result = fn(**args)
    except Exception as exc:  # tool errors go back to the model, not the user
        log.warning("Agent tool %s failed", name, exc_info=True)
        return json.dumps({"error": str(exc)}), []
    rows: list[dict] = []
    if isinstance(result, list):
        rows = [r for r in result if isinstance(r, dict)]
    payload = json.dumps(result, default=_json_default, ensure_ascii=False)
    if len(payload) > 14000:
        payload = payload[:14000] + "...(truncated)"
    return payload, rows


def _agent_parts(agent_key: str) -> str:
    name = AGENT_OBJECTS.get(agent_key)
    if not name:
        raise ValueError(f"Unknown agent key: {agent_key}")
    return f"{db.DB}.{db.SCHEMA}.{name}" if db.DB else name


def run_p2p_agent(agent_key: str, user_message: str) -> dict[str, Any]:
    """Invoke the agent: Azure OpenAI chooses and calls Fabric-backed tools."""
    if not AGENTS_ENABLED:
        raise RuntimeError("P2P agents are disabled (P2P_AGENTS_ENABLED=false)")
    fqn = _agent_parts(agent_key)
    tools = _tool_specs(agent_key)
    messages: list[dict] = [
        {
            "role": "system",
            "content": (
                f"You are {fqn}, a Procure-to-Pay agent running on Microsoft Fabric data. "
                "Use the tools to fetch any fact you need; never invent ids, amounts or policy "
                "clauses. Follow the output format the user asks for exactly."
            ),
        },
        {"role": "user", "content": user_message},
    ]
    rows: list[dict] = []
    tool_calls_made: list[str] = []
    for _ in range(max(1, AGENT_MAX_TOOL_ROUNDS)):
        response = _chat(messages, model=AGENT_MODEL, tools=tools or None)
        choice = response.choices[0].message
        calls = getattr(choice, "tool_calls", None) or []
        if not calls:
            text = (choice.content or "").strip()
            descriptive, prescriptive = split_sections(text)
            return {
                "text": text,
                "descriptive": descriptive,
                "prescriptive": prescriptive,
                "rows": rows,
                "sql": "",
                "agent_used": True,
                "agent_name": fqn,
                "tools_called": tool_calls_made,
            }
        messages.append({
            "role": "assistant",
            "content": choice.content or "",
            "tool_calls": [
                {"id": c.id, "type": "function",
                 "function": {"name": c.function.name, "arguments": c.function.arguments}}
                for c in calls
            ],
        })
        for c in calls:
            payload, tool_rows = _run_tool(agent_key, c.function.name, c.function.arguments)
            tool_calls_made.append(c.function.name)
            if tool_rows:
                rows = tool_rows
            messages.append({"role": "tool", "tool_call_id": c.id, "content": payload})
    raise RuntimeError(f"Agent {fqn} did not finish within {AGENT_MAX_TOOL_ROUNDS} tool rounds")


def run_p2p_agent_with_timeout(
    agent_key: str, user_message: str, timeout: float | None = None
) -> dict[str, Any]:
    limit = AGENT_TIMEOUT_SEC if timeout is None else max(5.0, float(timeout))
    pool = ThreadPoolExecutor(max_workers=1)
    future = pool.submit(run_p2p_agent, agent_key, user_message)
    try:
        return future.result(timeout=limit)
    except FuturesTimeout as exc:
        raise TimeoutError(f"P2P agent timed out after {limit:.0f}s") from exc
    finally:
        pool.shutdown(wait=False)


def agent_text_or_raise(result: dict[str, Any]) -> str:
    text = (result.get("text") or result.get("descriptive") or "").strip()
    if not text:
        raise RuntimeError("Agent returned no text content")
    return text
