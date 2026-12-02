​"""Copilot and Agent Console logic for Procure2Pay (Microsoft Fabric).

Functional port of the Snowflake reference ``ai_service.py``: same quick
analyses, prompts, heuristics, agent catalog, dispositions and response
shapes. Only the data access and the model transport differ:

* **Copilot** - curated quick analyses run plain T-SQL on the Fabric mart and
  then ask Azure OpenAI for a prescriptive read; free-text questions go to the
  Fabric text-to-SQL analyst (Cortex Analyst equivalent).
* **Agent Console** - five domain agents. The backend loads the queue rows and
  the relevant policy clauses itself, then asks Azure OpenAI for a
  disposition, or (``use_live_agent``) runs a tool-calling agent whose tools
  read Fabric.
* **App state** - question history, saved insights and the agent action log
  are Fabric Warehouse tables or Lakehouse Delta tables (see app_state.py).
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from app.db import LazyObject, cache_get, cache_set, esc, quote_ident, run_query
from app.services import app_state
from app.services import p2p_service as p2p
from app.services.agent_runtime import (
    AGENT_POLICY_DOMAIN,
    CONSOLE_DIRECTIVE,
    CONSOLE_USE_COMPLETE,
    SOURCE_AGENT,
    SOURCE_COMPLETE,
    agent_text_or_raise,
    call_analyst,
    policy_clauses,
    run_complete,
    run_p2p_agent_with_timeout,
    search_policy,
    split_sections,
)

log = logging.getLogger("procure2pay.ai_service")

# Information-mart views (resolved to their real, case-sensitive names lazily).
INVOICE_VW = LazyObject("INVOICE_360_VW")
EXCEPTION_VW = LazyObject("INVOICE_EXCEPTION_WORKLIST_VW")
DISCOUNT_VW = LazyObject("DISCOUNT_CAPTURE_WORKLIST_VW")
PAYRUN_VW = LazyObject("PAYMENT_RUN_WORKLIST_VW")
DUP_VW = LazyObject("DUPLICATE_INVOICE_RISK_VW")
GRIR_VW = LazyObject("GRIR_RECONCILIATION_WORKLIST_VW")
VENDOR_VW = LazyObject("VENDOR_RISK_PROFILE_VW")
CONCENTRATION_VW = LazyObject("VENDOR_SPEND_CONCENTRATION_VW")
COMPLIANCE_VW = LazyObject("SPEND_COMPLIANCE_WORKLIST_VW")
DPO_VW = LazyObject("WEIGHTED_DAYS_PAYABLE_OUTSTANDING_VW")

_MONTH_LABEL = "CONCAT(YEAR, '-', RIGHT('0' + CAST(MONTH AS varchar(2)), 2))"


# ---------------------------------------------------------------------------
# Prompt fragments
# ---------------------------------------------------------------------------

COPILOT_DIRECTIVE = (
    "You are ProcureSpendIQ Copilot for AP, treasury and procurement.\n"
    "Ignore any 'interpretation of your question' or 'verified query' phrasing.\n"
    "Write a real analysis from the Facts JSON only.\n"
    "The first sentence must answer the user's exact question. If the facts do not answer it, "
    "say so plainly instead of analysing something else.\n"
    "Format the answer with EXACTLY these two markdown sections and nothing before them:\n"
    "**Descriptive:** 2-4 sentences. Name the biggest categories, vendors or exceptions, "
    "include amounts and shares, and say what the pattern means. "
    "Do not mention semantic models, verified queries, or how you interpreted the question.\n"
    "**Prescriptive:** exactly 4-5 bullets, each as "
    "'- **Topic:** finding. **Action:** specific next step with an owner role. "
    "**Why it matters:** dollar or process impact.'\n"
    "Never invent a metric that is not in the facts. Start directly with **Descriptive:**.\n"
)

AGENT_OUTPUT_DIRECTIVE = (
    "Respond with EXACTLY these four markdown headings, in this order, and nothing else:\n\n"
    "### ASSESSMENT\n"
    "2-3 sentences stating the problem with concrete facts from the JSON - ids, vendor, "
    "amounts, ages, variance percentages. Never leave this empty. If the facts are not enough "
    "to decide, say exactly which fact is missing and pick the most cautious allowed disposition. "
    "Never invent ids, amounts, dates or clauses.\n\n"
    "### RECOMMENDATION\n"
    "One line starting with an ALL-CAPS disposition, then a colon, then the justification. "
    "Use one of the dispositions listed for this agent.\n\n"
    "### ACTIONS\n"
    "Exactly 3 numbered lines. Each starts with an ALL-CAPS action name, a colon, the detail, "
    "then 'Owner:' and the accountable role.\n\n"
    "### POLICY BASIS\n"
    "1-2 bullets citing the clause id and the threshold it sets. Only cite clauses present in "
    "the policy excerpts supplied.\n"
)


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _facts(payload: Any, limit: int = 20) -> str:
    if isinstance(payload, list):
        payload = payload[:limit]
    return json.dumps(payload, default=_json_default, ensure_ascii=False)


def _policy_block(domain: str | None, query: str, limit: int = 4) -> str:
    try:
        chunks = search_policy(query, domain, limit)
    except Exception:
        return ""
    lines = []
    for c in chunks:
        text = str(c.get("chunk") or "").strip().replace("\n", " ")
        if text:
            lines.append(f"- {text[:700]}")
    return "\n".join(lines)


_LABEL_PREF = (
    "spend_category",
    "category",
    "vendor_name",
    "company_name",
    "company_code",
    "exception_code",
    "purchasing_org",
    "plant_name",
    "priority_band",
    "window_status",
    "imbalance_type",
    "age_bucket",
    "compliance_finding",
    "risk_band",
    "invoice_status",
    "payment_terms",
    "recommended_action",
)
_VALUE_PREF = (
    "amount",
    "total_spend",
    "invoice_amount",
    "invoice_amount_local",
    "open_exposure",
    "overdue_exposure",
    "discount_value",
    "grir_exposure",
    "exposure_amount",
    "exposure",
    "spend",
    "committed_amount",
    "po_amount",
)


def _num(row: dict, *keys: str) -> float:
    if not row:
        return 0.0
    lower = {str(k).lower(): v for k, v in row.items()}
    search = keys or tuple(row.keys())
    for key in search:
        val = row.get(key)
        if val is None:
            val = lower.get(str(key).lower())
        if val is None or val == "":
            continue
        try:
            return float(str(val).replace(",", "").replace("$", ""))
        except (TypeError, ValueError):
            continue
    return 0.0


def _str_val(row: dict, *keys: str) -> str:
    lower = {str(k).lower(): v for k, v in row.items()}
    for key in keys:
        val = row.get(key)
        if val is None:
            val = lower.get(str(key).lower())
        if val is None:
            continue
        text = str(val).strip()
        if text and text.lower() != "none":
            return text
    return ""


def _money(value: float) -> str:
    magnitude = abs(value)
    if magnitude >= 1_000_000:
        return f"${value / 1_000_000:,.2f}M"
    if magnitude >= 1_000:
        return f"${value / 1_000:,.1f}K"
    return f"${value:,.0f}"


def _pick_keys(rows: list[dict]) -> tuple[str | None, str | None]:
    if not rows:
        return None, None
    keys = list(rows[0].keys())
    lower_map = {str(k).lower(): k for k in keys}
    label = next((lower_map[k] for k in _LABEL_PREF if k in lower_map), None)
    value = next((lower_map[k] for k in _VALUE_PREF if k in lower_map), None)
    if not label:
        label = next((k for k in keys if isinstance(rows[0].get(k), str)), None)
    if not value:
        skip = ("pct", "percent", "count", "id", "rank", "days", "score")
        value = next(
            (
                k
                for k in keys
                if isinstance(rows[0].get(k), (int, float))
                and not any(token in str(k).lower() for token in skip)
            ),
            None,
        )
        if not value:
            value = next(
                (k for k in keys if isinstance(rows[0].get(k), (int, float))),
                None,
            )
    return label, value


def _ranked(
    rows: list[dict], label_key: str, value_key: str, limit: int = 8
) -> tuple[list[tuple[str, float]], float]:
    buckets: dict[str, float] = {}
    for row in rows:
        label = _str_val(row, label_key) or "Unknown"
        buckets[label] = buckets.get(label, 0.0) + _num(row, value_key)
    ranked = sorted(buckets.items(), key=lambda item: item[1], reverse=True)
    return ranked[:limit], sum(buckets.values())


def _looks_like_agent_narrative(desc: str) -> bool:
    """True when Analyst returned interpretation text instead of an analysis."""
    text = (desc or "").strip()
    if not text:
        return True
    low = text.lower()
    if any(
        marker in low
        for marker in (
            "this is our interpretation",
            "interpretation of your question",
            "verified query",
            "semantic model",
            "semantic_model",
            "let me query",
        )
    ):
        return True
    if len(text) < 120 and not re.search(r"\d", text):
        return True
    return False


def _has_action_why(text: str) -> bool:
    body = text or ""
    return "**Action:**" in body and "**Why it matters:**" in body


def _strip_section_headers(text: str) -> str:
    cleaned = (text or "").strip()
    cleaned = re.sub(r"^\*\*Descriptive:\*\*\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"^#+\s*Descriptive\s*[—:-]*\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"^\*\*Prescriptive:\*\*\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"^Here are the bullet points[^\n]*\n+", "", cleaned, flags=re.I)
    return cleaned.strip()


def _build_descriptive_from_rows(rows: list[dict], question: str) -> str:
    if not rows:
        return ""
    label, value = _pick_keys(rows)
    n = len(rows)
    parts: list[str] = []
    if label and value:
        ranked, total = _ranked(rows, label, value)
        entity = label.replace("_", " ")
        parts.append(
            f"The result covers **{n}** rows totalling **{_money(total)}** "
            f"of {value.replace('_', ' ')}."
        )
        if ranked:
            top_name, top_amt = ranked[0]
            share = (100.0 * top_amt / total) if total else 0.0
            parts.append(
                f"**{top_name}** is the largest {entity} at **{_money(top_amt)}** "
                f"({share:.0f}% of the sample)."
            )
            if len(ranked) > 1:
                rest = ", ".join(
                    f"**{name}** ({_money(amt)})" for name, amt in ranked[1:5]
                )
                parts.append(f"Next: {rest}.")
            if len(ranked) >= 3 and total:
                top3_share = 100.0 * sum(amt for _, amt in ranked[:3]) / total
                if top3_share >= 70:
                    parts.append(
                        f"The top three {entity}s hold **{top3_share:.0f}%** of the value, "
                        "so negotiation leverage is concentrated."
                    )
                elif top3_share <= 50:
                    parts.append(
                        f"Value is spread across {entity}s (top three are only "
                        f"{top3_share:.0f}%), so savings will come from process, terms "
                        "and supplier mix rather than a single cut."
                    )
    else:
        sample = ", ".join(f"{k}={v}" for k, v in list(rows[0].items())[:4])
        parts.append(f"The query returned **{n}** rows. Sample: {sample}.")
    msg = (question or "").lower()
    if any(word in msg for word in ("cost", "reduc", "sav", "procur")):
        parts.append(
            "Those figures are the baseline for a cost-reduction plan: start where "
            "the dollars sit, then tighten terms, overlap and off-contract leakage."
        )
    return " ".join(parts)


def _default_prescriptive_from_rows(rows: list[dict], question: str) -> str:
    msg = (question or "").lower()
    label, value = _pick_keys(rows)
    top_name, top_amt = "the largest item", 0.0
    if rows and label and value:
        ranked, _total = _ranked(rows, label, value, 5)
        if ranked:
            top_name, top_amt = ranked[0]

    if any(word in msg for word in ("cost", "reduc", "sav", "spend", "procur")):
        bullets = [
            f"- **Negotiate {top_name}:** it leads the sample at **{_money(top_amt)}**. "
            "**Action:** Sourcing opens a should-cost review and volume-leverage RFP this cycle. "
            "**Why it matters:** The largest pocket of spend is the fastest measurable takeout.",
            "- **Consolidate overlapping suppliers:** rank vendors inside the top categories by unit price and OTIF. "
            "**Action:** Procurement publishes a preferred-vendor shortlist within 30 days. "
            "**Why it matters:** Duplicate supply bases leak price and weaken rebate leverage.",
            "- **Capture early-pay discounts:** cross-check this spend with live discount windows on Cash. "
            "**Action:** Treasury funds ACT_NOW discounts before the deadline. "
            "**Why it matters:** Missed 2/10-style terms are high-IRR leakage already sitting in AP.",
            "- **Close off-contract / non-PO spend:** open the Compliance worklist for invoices without a PO. "
            "**Action:** AP Ops routes non-PO invoices over policy threshold back to the buyer. "
            "**Why it matters:** Maverick spend bypasses negotiated rates.",
            "- **Track the savings pipeline:** turn the top three categories into a monthly tracker. "
            "**Action:** Finance records this extract as the baseline and reviews variance at month-end. "
            "**Why it matters:** Without a baseline, cost-reduction claims cannot be proven.",
        ]
    elif any(word in msg for word in ("overdue", "past due", "late pay")):
        bullets = [
            f"- **Work {top_name} first:** highest overdue exposure in this extract is **{_money(top_amt)}**. "
            "**Action:** AP Ops calls the vendor owner today and agrees a pay-or-dispute date. "
            "**Why it matters:** Concentrated overdue balances drive DPO noise and supplier friction.",
            "- **Clear blocked invoices:** exceptions sitting past due cannot be paid. "
            "**Action:** Invoice Desk clears ACT_NOW three-way-match breaks this week. "
            "**Why it matters:** Unblocking cash is cheaper than paying late fees.",
            "- **Reset payment terms:** chronic late payers may have unworkable net days. "
            "**Action:** Treasury reviews terms on the top five overdue vendors. "
            "**Why it matters:** Terms that AP cannot meet create avoidable past-due.",
            "- **Monitor the overdue trend:** compare this week with last. "
            "**Action:** Add overdue exposure to the weekly AP standup. "
            "**Why it matters:** Early drift detection prevents a month-end spike.",
        ]
    elif any(word in msg for word in ("discount", "early pay", "2/10")):
        bullets = [
            f"- **Fund {top_name} while the window is open:** **{_money(top_amt)}** is in play. "
            "**Action:** Treasury includes these invoices in the next pay run. "
            "**Why it matters:** Annualised return on early-pay discounts usually beats short-term yield.",
            "- **Prioritise ACT_NOW windows:** pay the nearest deadlines first. "
            "**Action:** Cash page filter on OPEN / CLOSING_SOON and release today. "
            "**Why it matters:** Once the deadline passes the yield is gone.",
            "- **Standardise terms capture:** missing discount days on invoices hide yield. "
            "**Action:** AP Ops audits payment terms on new vendors this month. "
            "**Why it matters:** Terms that never hit the invoice cannot be captured.",
            "- **Track captured vs missed:** compare discount_available with discount_missed. "
            "**Action:** Finance reports capture rate at month-end. "
            "**Why it matters:** Makes the leakage visible to treasury leadership.",
        ]
    else:
        bullets = [
            f"- **Act on {top_name} first:** it is the highest-impact row at **{_money(top_amt)}**. "
            "**Action:** The process owner reviews it today and logs a disposition in Agent Console. "
            "**Why it matters:** Concentration means a few items move the KPI.",
            "- **Validate the extract:** spot-check the top rows against the source invoice. "
            "**Action:** AP Ops confirms amounts, vendors and dates on the top three lines. "
            "**Why it matters:** Actions have to sit on trusted data.",
            "- **Assign owners:** every remaining high-impact row needs a named next step. "
            "**Action:** Route the next five items to Invoice Desk, Treasury or Procurement. "
            "**Why it matters:** Unowned queues do not shrink.",
            "- **Review on a cadence:** compare this result with last week / last month. "
            "**Action:** Add the question to the weekly standup. "
            "**Why it matters:** Drift is cheaper to catch early than after month-end.",
        ]
    return "\n\n".join(bullets[:5])


def _rewrite_with_complete(question: str, rows: list[dict]) -> tuple[str, str] | None:
    if not rows:
        return None
    try:
        text = run_complete(
            f"{COPILOT_DIRECTIVE}\nQuestion: {question}\n"
            f"Facts (JSON): {_facts(rows, 15)}\n"
        )
    except Exception:
        log.warning("Azure OpenAI rewrite failed", exc_info=True)
        return None
    descriptive, prescriptive = split_sections(text)
    descriptive = _strip_section_headers(descriptive or text)
    prescriptive = _strip_section_headers(prescriptive)
    if _looks_like_agent_narrative(descriptive) and not prescriptive:
        return None
    return descriptive, prescriptive


def _finalize_copilot(result: dict, question: str) -> dict:
    """Analyst often returns an interpretation line and no recommendations.

    Rebuild a numbers-based Descriptive and a 4-5 bullet Prescriptive from the
    rows (Azure OpenAI first, SQL/heuristic fallback second) the same way
    Order Lens and Order-to-Cash do.
    """
    out = dict(result)
    rows = list(out.get("rows") or [])
    text = str(out.get("text") or "")
    desc = _strip_section_headers(str(out.get("descriptive") or ""))
    presc = _strip_section_headers(str(out.get("prescriptive") or ""))

    if desc and not presc:
        split_desc, split_presc = split_sections(
            desc if re.search(r"prescriptive", desc, re.I) else text
        )
        if split_presc:
            desc, presc = _strip_section_headers(split_desc or desc), _strip_section_headers(
                split_presc
            )
    elif not desc and text:
        split_desc, split_presc = split_sections(text)
        desc = _strip_section_headers(split_desc or text)
        presc = _strip_section_headers(split_presc or presc)

    thin_desc = _looks_like_agent_narrative(desc)
    thin_presc = not _has_action_why(presc)

    if rows and (thin_desc or thin_presc):
        rewritten = _rewrite_with_complete(question, rows)
        if rewritten:
            rewrite_desc, rewrite_presc = rewritten
            if rewrite_desc and not _looks_like_agent_narrative(rewrite_desc):
                desc = rewrite_desc
                thin_desc = False
            if rewrite_presc and ( _has_action_why(rewrite_presc) or len(rewrite_presc) > 80):
                presc = rewrite_presc
                thin_presc = not _has_action_why(presc)

    if thin_desc and rows:
        built = _build_descriptive_from_rows(rows, question)
        if built:
            desc = built

    if (thin_presc or not presc) and rows:
        presc = _default_prescriptive_from_rows(rows, question)

    out["descriptive"] = desc
    out["prescriptive"] = presc
    out["rows"] = rows[:50]
    if desc or presc:
        out["text"] = f"**Descriptive:**\n{desc}\n\n**Prescriptive:**\n{presc}"
    return out


def _copilot_cache_key(question: str, short_memory: str | None, long_memory: str | None) -> str:
    blob = f"{question.strip()}\n---\n{(short_memory or '').strip()}\n---\n{(long_memory or '').strip()}"
    return "copilot:" + hashlib.sha256(blob.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Copilot - quick analyses
# ---------------------------------------------------------------------------

QUICK_ANALYSES: list[dict[str, str]] = [
    {
        "key": "exception_hotspots",
        "title": "Where is AP stuck?",
        "subtitle": "Open exceptions by type, with the exposure behind each",
        "persona": "AP_OPS",
    },
    {
        "key": "discount_at_risk",
        "title": "What discount are we about to lose?",
        "subtitle": "Live discount windows, annualised return and value at risk",
        "persona": "TREASURY",
    },
    {
        "key": "duplicate_exposure",
        "title": "Are we about to pay twice?",
        "subtitle": "Highest-scoring duplicate candidates and confirmed double clearings",
        "persona": "AP_OPS",
    },
    {
        "key": "grir_aging",
        "title": "What is sitting in GR/IR?",
        "subtitle": "Unreconciled goods receipts and invoices by age band",
        "persona": "AP_OPS",
    },
    {
        "key": "vendor_concentration",
        "title": "How concentrated is our spend?",
        "subtitle": "Top suppliers, cumulative share and the 15% policy limit",
        "persona": "PROCUREMENT",
    },
    {
        "key": "payment_timing",
        "title": "What should we pay this week?",
        "subtitle": "Payment run composition by recommended action",
        "persona": "TREASURY",
    },
    {
        "key": "dpo_trend",
        "title": "Is DPO drifting?",
        "subtitle": "Weighted days payable outstanding against the 30-45 day band",
        "persona": "TREASURY",
    },
    {
        "key": "compliance_gap",
        "title": "Where is spend going off-contract?",
        "subtitle": "Non-PO spend and price variance by purchasing organisation",
        "persona": "PROCUREMENT",
    },
]


def quick_analyses() -> list[dict]:
    return QUICK_ANALYSES


def _analysis_sql(key: str) -> tuple[str, dict[str, str]]:
    """Return (sql, chart spec) for a curated analysis."""
    if key == "exception_hotspots":
        return (
            f"""
            SELECT EXCEPTION_CODE AS exception_code,
                   PRIORITY_BAND  AS priority_band,
                   COUNT(*)       AS invoice_count,
                   ROUND(SUM(COALESCE(INVOICE_AMOUNT_LOCAL, 0)), 2) AS exposure,
                   ROUND(AVG(CAST(CASE WHEN DAYS_UNTIL_DUE < 0 THEN -1 * DAYS_UNTIL_DUE ELSE 0 END AS FLOAT)), 1)
                       AS avg_days_past_due
            FROM {EXCEPTION_VW}
            GROUP BY EXCEPTION_CODE, PRIORITY_BAND
            ORDER BY exposure DESC
            """,
            {"type": "bar", "x": "exception_code", "y": "exposure"},
        )
    if key == "discount_at_risk":
        return (
            f"""
            SELECT DISCOUNT_WINDOW_STATUS AS window_status,
                   COUNT(*) AS invoice_count,
                   ROUND(SUM(COALESCE(DISCOUNT_VALUE, 0)), 2) AS discount_value,
                   ROUND(SUM(COALESCE(INVOICE_AMOUNT_LOCAL, 0)), 2) AS invoice_amount,
                   ROUND(AVG(CAST(ANNUALISED_RETURN_PCT AS FLOAT)), 1) AS avg_annualised_return_pct
            FROM {DISCOUNT_VW}
            GROUP BY DISCOUNT_WINDOW_STATUS
            ORDER BY discount_value DESC
            """,
            {"type": "bar", "x": "window_status", "y": "discount_value"},
        )
    if key == "duplicate_exposure":
        return (
            f"""
            SELECT RISK_BAND AS risk_band,
                   COUNT(*) AS candidate_pairs,
                   ROUND(SUM(EXPOSURE_AMOUNT), 2) AS exposure,
                   SUM(CASE WHEN DUPLICATE_PAYMENT_AMOUNT > 0 THEN 1 ELSE 0 END) AS confirmed_double_clearings,
                   ROUND(AVG(CAST(POSTING_DATE_GAP_DAYS AS FLOAT)), 1) AS avg_date_gap_days
            FROM {DUP_VW}
            GROUP BY RISK_BAND
            ORDER BY exposure DESC
            """,
            {"type": "bar", "x": "risk_band", "y": "exposure"},
        )
    if key == "grir_aging":
        return (
            f"""
            SELECT AGE_BUCKET AS age_bucket,
                   IMBALANCE_TYPE AS imbalance_type,
                   COUNT(*) AS po_lines,
                   ROUND(SUM(GRIR_EXPOSURE), 2) AS exposure
            FROM {GRIR_VW}
            GROUP BY AGE_BUCKET, IMBALANCE_TYPE
            ORDER BY exposure DESC
            """,
            {"type": "bar", "x": "age_bucket", "y": "exposure"},
        )
    if key == "vendor_concentration":
        return (
            f"""
            SELECT VENDOR_NAME AS vendor_name,
                   ROUND(TOTAL_SPEND, 2) AS total_spend,
                   SPEND_SHARE_PCT AS share_pct,
                   CUMULATIVE_SHARE_PCT AS cumulative_share_pct,
                   INVOICE_COUNT AS invoice_count
            FROM {CONCENTRATION_VW}
            WHERE SPEND_RANK <= 15
            ORDER BY SPEND_RANK
            """,
            {"type": "bar", "x": "vendor_name", "y": "total_spend"},
        )
    if key == "payment_timing":
        return (
            f"""
            SELECT RECOMMENDED_ACTION AS recommended_action,
                   COUNT(*) AS invoice_count,
                   ROUND(SUM(COALESCE(INVOICE_AMOUNT_LOCAL, 0)), 2) AS amount,
                   ROUND(SUM(COALESCE(DISCOUNT_VALUE, 0)), 2) AS discount_value
            FROM {PAYRUN_VW}
            GROUP BY RECOMMENDED_ACTION
            ORDER BY amount DESC
            """,
            {"type": "bar", "x": "recommended_action", "y": "amount"},
        )
    if key == "dpo_trend":
        return (
            f"""
            SELECT month, weighted_dpo, total_payables
            FROM (
                SELECT TOP (12)
                       {_MONTH_LABEL} AS month,
                       ROUND(WEIGHTED_DPO, 1) AS weighted_dpo,
                       ROUND(TOTAL_PAYABLES, 2) AS total_payables
                FROM {DPO_VW}
                ORDER BY YEAR DESC, MONTH DESC
            ) last12
            ORDER BY month
            """,
            {"type": "line", "x": "month", "y": "weighted_dpo"},
        )
    if key == "compliance_gap":
        return (
            f"""
            SELECT TOP (25)
                   COALESCE(PURCHASING_ORG, 'UNASSIGNED') AS purchasing_org,
                   COMPLIANCE_FINDING AS compliance_finding,
                   COUNT(*) AS invoice_count,
                   ROUND(SUM(COALESCE(INVOICE_AMOUNT_LOCAL, 0)), 2) AS amount
            FROM {COMPLIANCE_VW}
            GROUP BY COALESCE(PURCHASING_ORG, 'UNASSIGNED'), COMPLIANCE_FINDING
            ORDER BY amount DESC
            """,
            {"type": "bar", "x": "purchasing_org", "y": "amount"},
        )
    raise ValueError(f"Unknown analysis key: {key}")


def run_analysis(key: str, persona: str = "ADMIN", user: str = "UNKNOWN") -> dict:
    meta = next((a for a in QUICK_ANALYSES if a["key"] == key), None)
    if meta is None:
        raise ValueError(f"Unknown analysis key: {key}")
    cache_key = f"analysis:{key}"
    cached = cache_get(cache_key)
    if isinstance(cached, dict) and cached.get("rows") is not None:
        save_question_history(meta["title"], persona, user)
        return cached
    sql, chart = _analysis_sql(key)
    rows = run_query(sql)
    save_question_history(meta["title"], persona, user)

    prescriptive = ""
    try:
        prompt = (
            f"{COPILOT_DIRECTIVE}\n"
            f"Question: {meta['title']}\n"
            f"Context: {meta['subtitle']}\n"
            f"Facts (JSON): {_facts(rows)}\n"
        )
        prescriptive = run_complete(prompt)
    except Exception:
        log.warning("Azure OpenAI unavailable for analysis %s", key, exc_info=True)

    descriptive, prescriptive_only = split_sections(prescriptive)
    result = _finalize_copilot(
        {
            "key": key,
            "title": meta["title"],
            "subtitle": meta["subtitle"],
            "rows": rows,
            "chart": chart,
            "sql": sql.strip(),
            "descriptive": descriptive,
            "prescriptive": prescriptive_only or prescriptive,
            "persona": persona,
            "text": prescriptive,
            "source": "curated_sql",
        },
        meta["title"],
    )
    return cache_set(cache_key, result)


# ---------------------------------------------------------------------------
# Copilot - free-text chat
# ---------------------------------------------------------------------------

COPILOT_SCOPE = (
    "ProcureSpendIQ answers questions about this company's procure-to-pay (accounts payable) data in "
    "Microsoft Fabric: supplier invoices, spend and spend categories, open/overdue payables, invoice "
    "exceptions and three-way match, payment runs and payment timing, early-payment discounts, cash "
    "commitment and cash-flow forecast, days payable outstanding (DPO), on-time/late/partial payments, "
    "payment cycle time, accruals, duplicate invoices and double payments, GR/IR reconciliation, purchase "
    "orders and deliveries, vendor risk, performance and concentration, spend compliance and non-PO spend, "
    "companies, plants and regions, and P2P policy."
)

_ROUTER_PROMPT = """You route questions for an accounts-payable analytics assistant.

Scope: {scope}

Recent conversation (may be empty; Assistant lines are earlier answers):
{history}

Latest user message: {question}

Classify the latest message and reply with ONE JSON object only, no markdown:
{{"intent": "data" | "out_of_scope" | "greeting" | "clarify",
  "standalone_question": "<the question rewritten to stand alone, or the original text>",
  "reason": "<one short sentence>",
  "clarifying_question": "<only when intent is clarify>"}}

Rules:
- "data": anything that could be answered from the procure-to-pay data in scope, including broad
  questions such as "how are we doing" or "what should I focus on". Prefer "data" when unsure.
- A follow-up ("now only for company 1000", "and last month?", "why?") is "data": rewrite it into a
  complete standalone question using the conversation. Do not copy earlier answers into it.
- If the message is already standalone, return it unchanged as standalone_question.
- "out_of_scope": general knowledge, weather, geography, news, people, coding, maths, jokes, personal
  advice, or business areas not in scope (for example sales orders, inventory, HR, payroll, marketing).
  reason: say briefly what the question is about.
- "greeting": hello, thanks, who are you, what can you do, help.
- "clarify": only when the message is too vague to act on even with the conversation
  (for example "what about that?" with no history). Ask one short clarifying_question.
"""

_GREETING_RE = re.compile(
    r"^\s*(hi|hello|hey|hii+|good (morning|afternoon|evening)|thanks?|thank you|ok(ay)?|cool|bye)[\s!.?]*$",
    re.IGNORECASE,
)

_SUGGESTED_QUESTIONS = (
    "Which vendors have the most overdue exposure?",
    "What discount are we about to lose?",
    "Where is AP stuck?",
    "How has monthly spend trended over the last 12 months?",
    "Are we paying too early? Compare DPO with the on-time payment rate.",
)


def _history_for_router(short_memory: str | None, question: str) -> str:
    """Last few turns, each clipped, without repeating the current question."""
    if not short_memory:
        return "(none)"
    lines = []
    for block in re.split(r"\n\s*\n", short_memory.strip()):
        block = " ".join(block.split())
        if not block or block.lower() == f"user: {question}".lower():
            continue
        lines.append(block[:400] + ("..." if len(block) > 400 else ""))
    return "\n".join(lines[-5:]) or "(none)"


def _route_question(question: str, short_memory: str | None) -> dict[str, str]:
    """Decide what kind of message this is before touching data."""
    if _GREETING_RE.match(question):
        return {"intent": "greeting", "standalone_question": question, "reason": ""}
    prompt = _ROUTER_PROMPT.format(
        scope=COPILOT_SCOPE, history=_history_for_router(short_memory, question), question=question
    )
    try:
        raw = run_complete(prompt)
        match = re.search(r"\{.*\}", raw, re.S)
        route = json.loads(match.group(0)) if match else {}
    except Exception:
        log.warning("Copilot question routing failed; treating as a data question", exc_info=True)
        route = {}
    intent = str(route.get("intent") or "data").strip().lower()
    if intent not in ("data", "out_of_scope", "greeting", "clarify"):
        intent = "data"
    return {
        "intent": intent,
        "standalone_question": str(route.get("standalone_question") or question).strip() or question,
        "reason": str(route.get("reason") or "").strip(),
        "clarifying_question": str(route.get("clarifying_question") or "").strip(),
    }


def _suggestions(header: str = "Questions I can answer") -> str:
    return f"**{header}:**\n\n" + "\n".join(f"- {q}" for q in _SUGGESTED_QUESTIONS)


def _message(source: str, descriptive: str, prescriptive: str = "", sql: str = "",
             rows: list | None = None, **extra: Any) -> dict:
    """A Copilot reply that is not a data analysis (same shape the UI renders)."""
    text = f"**Descriptive:**\n{descriptive}"
    if prescriptive:
        text += f"\n\n**Prescriptive:**\n{prescriptive}"
    return {"text": text, "descriptive": descriptive, "prescriptive": prescriptive,
            "sql": sql, "rows": rows or [], "source": source, **extra}


def _short_error(exc: BaseException, limit: int = 220) -> str:
    msg = str(exc)
    raw = re.search(r"\[SQL Server\](.+?)(\(\d+\))?\s*\(SQLExecDirectW\)", msg)
    if raw:
        msg = raw.group(1)
    msg = " ".join(msg.replace("(raw:", "").split())
    return msg if len(msg) <= limit else msg[: limit - 3] + "..."


def copilot_chat(
    question: str,
    persona: str = "ADMIN",
    user: str = "UNKNOWN",
    short_memory: str | None = None,
    long_memory: str | None = None,
) -> dict:
    """Answer a Copilot message like an assistant that knows its limits.

    1. Route: data question, follow-up (rewritten to stand alone), greeting,
       out of scope, or too vague.
    2. Data questions: verified query or Azure OpenAI text-to-SQL on Fabric.
    3. Say plainly when the data cannot answer, returns nothing, or the query
       or AI service fails - never substitute an unrelated analysis.
    """
    question = (question or "").strip()
    if not question:
        raise ValueError("Question is required")

    cache_key = _copilot_cache_key(question, short_memory, None)
    cached = cache_get(cache_key)
    if isinstance(cached, dict) and cached.get("rows"):
        return cached

    route = _route_question(question, short_memory)
    intent = route["intent"]

    if intent == "greeting":
        return _message(
            "help",
            "I'm ProcureSpendIQ Copilot. I answer questions about your procure-to-pay data in Fabric: "
            "invoices and spend, overdue payables, exceptions, payment runs, discounts, cash commitment, "
            "DPO, duplicates, GR/IR, purchase orders and vendor risk. Each answer shows the data and "
            "the SQL I ran.",
            _suggestions("Try asking"),
        )
    if intent == "out_of_scope":
        about = f" ({route['reason'].rstrip('.')})" if route["reason"] else ""
        return _message(
            "out_of_scope",
            f"That question is outside what I can answer{about}. I only answer questions about your "
            "procure-to-pay data in Fabric, such as invoices, payments, discounts, vendors, GR/IR and "
            "cash, so I haven't run any query for it.",
            _suggestions(),
        )
    if intent == "clarify":
        return _message(
            "clarification",
            route["clarifying_question"] or "Could you say a bit more about what you want to know?",
            _suggestions("For example"),
        )

    # Data question. A verified question is matched on the user's own words first.
    from app.services import schema_catalog, text_to_sql

    standalone = route["standalone_question"]
    try:
        ask = question if schema_catalog.verified_query_for(question) else standalone
    except Exception:
        ask = standalone
    restated = (
        f" I read your question as: \"{ask}\"." if ask.strip().lower() != question.strip().lower() else ""
    )

    try:
        result = call_analyst(ask, COPILOT_DIRECTIVE)
    except text_to_sql.QuestionNotAnswerable as exc:
        return _message(
            "not_answerable",
            f"I can't answer that from your Fabric data: {exc.reason.rstrip('.')}.{restated}",
            _suggestions("Related questions I can answer"),
        )
    except text_to_sql.SqlValidationError as exc:
        log.warning("Copilot SQL rejected for %r: %s", ask, exc)
        return _message(
            "query_rejected",
            "I couldn't build a safe query for this question, so nothing was run. "
            f"Reason: {_short_error(exc)}.{restated} Try rephrasing it, or name the measure and period "
            "you want (for example \"overdue amount by vendor this month\").",
            sql=getattr(exc, "sql", ""),
        )
    except text_to_sql.SqlExecutionError as exc:
        log.warning("Copilot SQL failed in Fabric for %r: %s", ask, exc)
        return _message(
            "query_failed",
            f"The query for this question failed in Fabric: {_short_error(exc)}.{restated} "
            "Try rephrasing it; if it keeps failing, the view it needs may have a data problem.",
            sql=getattr(exc, "sql", ""),
        )
    except schema_catalog.SchemaCatalogError as exc:
        return _message("schema_unavailable",
                        f"I can't reach the Fabric schema right now: {_short_error(exc)}. Please try again shortly.")
    except Exception as exc:  # Azure OpenAI or Fabric connection problems
        log.warning("Copilot could not answer %r", ask, exc_info=True)
        if "fabric" in type(exc).__name__.lower() or "Fabric" in str(exc)[:80]:
            detail = "the Fabric connection failed"
        else:
            detail = "the AI service (Azure OpenAI) is not responding"
        return _message(
            "service_unavailable",
            f"I couldn't answer right now because {detail}: {_short_error(exc)}. "
            "The dashboards and quick analyses still work; please try the question again shortly.",
        )

    rows = result.get("rows") or []
    if not rows:
        return _message(
            "no_data",
            "The query ran on Fabric but returned no rows, so there is nothing matching this question."
            f"{restated} The filters may be too narrow (period, vendor, company or status), or there "
            "is genuinely no such activity.",
            "- Widen the period or remove a filter and ask again.\n"
            "- Check the SQL below to see exactly what was searched.",
            sql=result.get("sql") or "",
        )

    save_question_history(ask, persona, user)
    result = _finalize_copilot(result, ask)
    if restated:
        result["descriptive"] = f"**Question read as:** {ask}\n\n{result.get('descriptive') or ''}"
        result["text"] = f"**Descriptive:**\n{result['descriptive']}\n\n**Prescriptive:**\n{result.get('prescriptive') or ''}"
    if result.get("descriptive") or result.get("prescriptive"):
        cache_set(cache_key, result)
    return result


# ---------------------------------------------------------------------------
# Copilot - history and saved insights
# ---------------------------------------------------------------------------

def save_question_history(question: str, persona: str, user: str) -> None:
    """Upsert (question, user) and bump FREQUENCY - reference used MERGE.

    Warehouse table: UPDATE ... then INSERT when no row matched (Fabric
    Warehouse has no DEFAULTs and MERGE support varies by capacity, so the
    two-step form is used). Lakehouse Delta table (ONELAKE path configured):
    append one row per ask; readers aggregate with SUM(FREQUENCY), giving the
    same counts the MERGE produces.
    """
    normalized = " ".join(question.lower().split())
    t = app_state.QUESTION_HISTORY
    now = app_state.utcnow()
    try:
        updated = 0
        if not app_state.writes_via_onelake(t) and app_state.col(t, "USER"):
            updated = app_state.update(
                t,
                {"LAST_ASKED_AT": now, "PERSONA": persona},
                {"NORMALIZED_QUERY": normalized, "USER": user},
                increment={"FREQUENCY": 1},
            )
        if not updated:
            app_state.insert(
                t,
                {
                    "NORMALIZED_QUERY": normalized,
                    "TYPE": "copilot",
                    "PERSONA": persona,
                    "USER": user,
                    "FREQUENCY": 1,
                    "LAST_ASKED_AT": now,
                },
            )
    except Exception:
        log.warning("Could not write question history", exc_info=True)


def frequent_questions(user: str | None = None, limit: int = 8) -> dict:
    t = app_state.QUESTION_HISTORY
    table = app_state.ref(t)
    q_col = quote_ident(app_state.col(t, "NORMALIZED_QUERY") or "NORMALIZED_QUERY")
    f_col = quote_ident(app_state.col(t, "FREQUENCY") or "FREQUENCY")
    ts_col = quote_ident(app_state.col(t, "LAST_ASKED_AT") or "LAST_ASKED_AT")
    user_col = app_state.col(t, "USER")
    mine: list[dict] = []
    if user and user_col:
        mine = run_query(
            f"""
            SELECT TOP ({int(limit)})
                   {q_col} AS question, SUM(COALESCE({f_col}, 1)) AS frequency,
                   MAX({ts_col}) AS last_asked_at
            FROM {table}
            WHERE {quote_ident(user_col)} = ?
            GROUP BY {q_col}
            ORDER BY frequency DESC, last_asked_at DESC
            """,
            (user,),
        )
    everyone = run_query(
        f"""
        SELECT TOP ({int(limit)})
               {q_col} AS question, SUM(COALESCE({f_col}, 1)) AS frequency,
               MAX({ts_col}) AS last_asked_at
        FROM {table}
        GROUP BY {q_col}
        ORDER BY frequency DESC, last_asked_at DESC
        """
    )
    return {"mine": mine, "everyone": everyone}


def saved_insights(user: str | None = None, limit: int = 25) -> list[dict]:
    t = app_state.SAVED_INSIGHTS
    created_by = quote_ident(app_state.col(t, "CREATED_BY") or "CREATED_BY")
    where = f"WHERE {created_by} = '{esc(user)}'" if user else ""
    return run_query(
        f"""
        SELECT TOP ({int(limit)})
               {app_state.sel(t, "INSIGHT_ID", "insight_id")},
               {app_state.sel(t, "CREATED_AT", "created_at")},
               {app_state.sel(t, "CREATED_BY", "created_by")},
               {app_state.sel(t, "PERSONA", "persona")},
               {app_state.sel(t, "PAGE", "page")},
               {app_state.sel(t, "TITLE", "title")},
               {app_state.sel(t, "QUESTION", "question")},
               {app_state.sel(t, "VERIFIED_QUERY_NAME", "verified_query_name")},
               {app_state.sel(t, "SQL_TEXT", "sql_text")}
        FROM {app_state.ref(t)}
        {where}
        ORDER BY created_at DESC
        """
    )


def save_insight(
    title: str,
    question: str,
    sql_text: str | None,
    persona: str,
    created_by: str,
    page: str = "copilot",
) -> dict:
    app_state.insert(
        app_state.SAVED_INSIGHTS,
        {
            "CREATED_AT": app_state.utcnow(),
            "CREATED_BY": created_by,
            "PERSONA": persona,
            "PAGE": page,
            "TITLE": title,
            "QUESTION": question,
            "SQL_TEXT": sql_text,
        },
    )
    return {"ok": True}


def delete_insight(insight_id: int, created_by: str, is_admin: bool = False) -> dict:
    where: dict[str, Any] = {"INSIGHT_ID": int(insight_id)}
    if not is_admin:
        where["CREATED_BY"] = created_by
    app_state.delete(app_state.SAVED_INSIGHTS, where)
    return {"ok": True}


# ---------------------------------------------------------------------------
# Agent Console
# ---------------------------------------------------------------------------

AGENT_CATALOG: list[dict[str, Any]] = [
    {
        "key": "invoice_exception",
        "name": "Invoice Exception Agent",
        "tagline": "Clears the exception queue against the three-way match policy",
        "entity_label": "Invoice",
        "queue_label": "Open exceptions",
        "roles": ["admin", "ap_ops"],
        "dispositions": ["RELEASE", "HOLD", "RETURN TO VENDOR", "REQUEST CREDIT", "ESCALATE"],
        "actions": ["RECOMMENDED", "RELEASED", "HELD", "RETURNED_TO_VENDOR", "ESCALATED", "DISMISSED"],
        "tools": ["invoice_exception_queue", "invoice_context", "three_way_match", "policy_search"],
    },
    {
        "key": "payment_optimization",
        "name": "Payment Optimization Agent",
        "tagline": "Composes the payment run and defends the discount and DPO targets",
        "entity_label": "Invoice",
        "queue_label": "Discount windows",
        "roles": ["admin", "treasury"],
        "dispositions": [
            "PAY IMMEDIATELY",
            "PAY EARLY FOR DISCOUNT",
            "PAY THIS WEEK",
            "SCHEDULE NEXT RUN",
            "HOLD FOR CASH",
        ],
        "actions": ["RECOMMENDED", "APPROVED", "SCHEDULED", "HELD", "DISMISSED"],
        "tools": ["discount_capture_queue", "payment_run_proposal", "cash_commitment", "dpo_flux", "policy_search"],
    },
    {
        "key": "duplicate_fraud",
        "name": "Duplicate & Fraud Agent",
        "tagline": "Blocks double payment and routes recovery on what already went out",
        "entity_label": "Invoice pair",
        "queue_label": "Duplicate candidates",
        "roles": ["admin", "ap_ops", "treasury"],
        "dispositions": ["CONFIRMED DUPLICATE", "LIKELY DUPLICATE", "LEGITIMATE"],
        "actions": ["RECOMMENDED", "BLOCKED", "RECOVERY_RAISED", "CLEARED", "DISMISSED"],
        "tools": ["duplicate_risk_queue", "vendor_risk_profile", "invoice_context", "policy_search"],
    },
    {
        "key": "grir_reconciliation",
        "name": "GR/IR Reconciliation Agent",
        "tagline": "Clears aged goods-receipt / invoice-receipt balances",
        "entity_label": "PO line",
        "queue_label": "Open GR/IR items",
        "roles": ["admin", "ap_ops", "procurement"],
        "dispositions": ["CHASE INVOICE", "POST RECEIPT", "CORRECT QUANTITY", "WRITE BACK", "ESCALATE"],
        "actions": ["RECOMMENDED", "CHASED", "CORRECTED", "ESCALATED", "DISMISSED"],
        "tools": ["grir_queue", "three_way_match", "vendor_risk_profile", "policy_search"],
    },
    {
        "key": "vendor_performance",
        "name": "Vendor Performance Agent",
        "tagline": "Scores suppliers and surfaces non-PO and off-contract spend",
        "entity_label": "Vendor",
        "queue_label": "Vendors at risk",
        "roles": ["admin", "procurement", "exec"],
        "dispositions": [
            "MEETS EXPECTATION",
            "PERFORMANCE REVIEW",
            "WATCHLIST",
            "CONSOLIDATE",
            "ESCALATE",
        ],
        "actions": ["RECOMMENDED", "WATCHLISTED", "REVIEW_SCHEDULED", "CLEARED", "DISMISSED"],
        "tools": ["vendor_scorecard", "vendor_risk_profile", "spend_compliance_queue", "policy_search"],
    },
]


def agent_catalog() -> list[dict]:
    return AGENT_CATALOG


def _catalog_entry(agent_key: str) -> dict:
    entry = next((a for a in AGENT_CATALOG if a["key"] == agent_key), None)
    if entry is None:
        raise ValueError(f"Unknown agent key: {agent_key}")
    return entry


def agent_queue(agent_key: str, limit: int = 25, **filters: Any) -> list[dict]:
    _catalog_entry(agent_key)
    if agent_key == "invoice_exception":
        return p2p.get_invoices(
            company=filters.get("company"),
            vendor_id=filters.get("vendor_id"),
            exception_code=filters.get("exception_code"),
            priority_band=filters.get("priority_band"),
            open_only=True,
            limit=limit,
        )["rows"]
    if agent_key == "payment_optimization":
        return p2p.get_discount_worklist(
            company=filters.get("company"),
            window_status=filters.get("window_status"),
            limit=limit,
        )
    if agent_key == "duplicate_fraud":
        min_score = int(filters.get("min_score") or 60)
        vendor_id = filters.get("vendor_id")
        cache_key = f"agent_queue:duplicate_fraud:{min_score}:{vendor_id}:{limit}"
        cached = cache_get(cache_key)
        if cached is not None:
            return cached
        vendor_f = (
            f" AND VENDOR_ID = '{esc(str(vendor_id))}'"
            if vendor_id
            else ""
        )
        rows = run_query(
            f"""
            SELECT TOP ({int(limit)})
                   INVOICE_NUMBER AS invoice_number,
                   MATCHED_INVOICE_NUMBER AS matched_invoice_number,
                   COMPANY_CODE AS company_code,
                   VENDOR_ID AS vendor_id,
                   VENDOR_NAME AS vendor_name,
                   INVOICE_AMOUNT_LOCAL AS invoice_amount,
                   MATCHED_AMOUNT AS matched_amount,
                   ROUND(AMOUNT_DELTA, 2) AS amount_delta,
                   POSTING_DATE AS posting_date,
                   MATCHED_POSTING_DATE AS matched_posting_date,
                   POSTING_DATE_GAP_DAYS AS posting_date_gap_days,
                   SAME_PO AS same_po,
                   INVOICE_STATUS AS invoice_status,
                   MATCHED_STATUS AS matched_status,
                   DUPLICATE_PAYMENT_AMOUNT AS duplicate_payment_amount,
                   RISK_SCORE AS risk_score,
                   RISK_BAND AS risk_band,
                   RISK_REASON AS risk_reason,
                   PRIORITY_BAND AS priority_band,
                   ROUND(EXPOSURE_AMOUNT, 2) AS exposure_amount
            FROM {DUP_VW}
            WHERE RISK_SCORE >= {min_score}{vendor_f}
            ORDER BY RISK_SCORE DESC, EXPOSURE_AMOUNT DESC
            """
        )
        return cache_set(cache_key, rows)
    if agent_key == "grir_reconciliation":
        return p2p.get_grir_worklist(
            vendor_id=filters.get("vendor_id"),
            age_bucket=filters.get("age_bucket"),
            min_age_days=int(filters.get("min_age_days") or 0),
            limit=limit,
        )
    if agent_key == "vendor_performance":
        return p2p.get_vendors(
            risk_band=filters.get("risk_band"),
            vendor_tier=filters.get("vendor_tier"),
            sort="risk",
            limit=limit,
        )["rows"]
    return []


def console_snapshot() -> dict:
    """Counts and exposure per agent, for the Agent Console header tiles."""
    cached = cache_get("agent_snapshot")
    if cached is not None:
        return cached
    rows = run_query(
        f"""
        SELECT 'invoice_exception' AS agent_key,
               COUNT(*) AS queue_size,
               ROUND(SUM(COALESCE(INVOICE_AMOUNT_LOCAL, 0)), 2) AS exposure,
               SUM(CASE WHEN PRIORITY_BAND = 'ACT_NOW' THEN 1 ELSE 0 END) AS act_now
        FROM {EXCEPTION_VW}
        UNION ALL
        SELECT 'payment_optimization',
               COUNT(*),
               ROUND(SUM(COALESCE(DISCOUNT_VALUE, 0)), 2),
               SUM(CASE WHEN PRIORITY_BAND = 'ACT_NOW' THEN 1 ELSE 0 END)
        FROM {DISCOUNT_VW}
        WHERE DISCOUNT_WINDOW_STATUS <> 'EXPIRED'
        UNION ALL
        SELECT 'duplicate_fraud',
               COUNT(*),
               ROUND(SUM(EXPOSURE_AMOUNT), 2),
               SUM(CASE WHEN PRIORITY_BAND = 'ACT_NOW' THEN 1 ELSE 0 END)
        FROM {DUP_VW}
        WHERE RISK_SCORE >= 60
        UNION ALL
        SELECT 'grir_reconciliation',
               COUNT(*),
               ROUND(SUM(GRIR_EXPOSURE), 2),
               SUM(CASE WHEN PRIORITY_BAND = 'ACT_NOW' THEN 1 ELSE 0 END)
        FROM {GRIR_VW}
        UNION ALL
        SELECT 'vendor_performance',
               COUNT(*),
               ROUND(SUM(OPEN_EXPOSURE), 2),
               SUM(CASE WHEN RISK_BAND = 'HIGH_RISK' THEN 1 ELSE 0 END)
        FROM {VENDOR_VW}
        WHERE RISK_BAND IN ('HIGH_RISK', 'ELEVATED')
        """
    )
    by_key = {r["agent_key"]: r for r in rows}
    out = {
        "agents": [
            {**entry, **by_key.get(entry["key"], {"queue_size": 0, "exposure": 0, "act_now": 0})}
            for entry in AGENT_CATALOG
        ],
        "recent_actions": recent_actions(limit=10),
    }
    return cache_set("agent_snapshot", out)


def _entity_facts(agent_key: str, entity_id: str, extra: dict | None = None) -> dict:
    """Load the facts the agent needs for one queue item."""
    extra = extra or {}
    if agent_key == "invoice_exception":
        detail = p2p.get_invoice_detail(entity_id, extra.get("company_code"))
        return {
            "invoice": detail.get("header"),
            "three_way_match": detail.get("match"),
            "status_history": (detail.get("status_history") or [])[-6:],
            "duplicate_candidates": detail.get("duplicates"),
        }
    if agent_key == "payment_optimization":
        rows = run_query(
            f"""
            SELECT TOP (1) d.*, p.RECOMMENDED_ACTION, p.TARGET_PAYMENT_DATE, p.FORECAST_BUCKET
            FROM {DISCOUNT_VW} d
            LEFT JOIN {PAYRUN_VW} p
                   ON p.INVOICE_NUMBER = d.INVOICE_NUMBER
                  AND p.COMPANY_CODE = d.COMPANY_CODE
            WHERE d.INVOICE_NUMBER = '{esc(entity_id)}'
            """
        )
        dpo = run_query(
            f"""
            SELECT TOP (3) {_MONTH_LABEL} AS month,
                   ROUND(WEIGHTED_DPO, 1) AS weighted_dpo
            FROM {DPO_VW}
            ORDER BY YEAR DESC, MONTH DESC
            """
        )
        return {"invoice": rows[0] if rows else None, "recent_dpo": dpo}
    if agent_key == "duplicate_fraud":
        pair = run_query(
            f"""
            SELECT TOP (1) * FROM {DUP_VW}
            WHERE INVOICE_NUMBER = '{esc(entity_id)}'
               OR MATCHED_INVOICE_NUMBER = '{esc(entity_id)}'
            ORDER BY RISK_SCORE DESC
            """
        )
        vendor = []
        if pair:
            vendor = run_query(
                f"""
                SELECT TOP (1) VENDOR_ID, VENDOR_NAME, INVOICE_COUNT, DUPLICATE_PAYMENT_INVOICES,
                       ROUND(DUPLICATE_PAYMENT_AMOUNT, 2) AS DUPLICATE_PAYMENT_AMOUNT,
                       TOTAL_DISPUTES, NON_PO_INVOICES, ROUND(RISK_SCORE, 1) AS RISK_SCORE, RISK_BAND
                FROM {VENDOR_VW}
                WHERE VENDOR_ID = '{esc(str(pair[0].get('vendor_id')))}'
                """
            )
        return {"pair": pair[0] if pair else None, "vendor": vendor[0] if vendor else None}
    if agent_key == "grir_reconciliation":
        po_item = extra.get("po_item")
        item_f = f" AND PO_ITEM = {int(po_item)}" if po_item not in (None, "") else ""
        rows = run_query(
            f"""
            SELECT TOP (5) * FROM {GRIR_VW}
            WHERE PURCHASE_ORDER_NUMBER = '{esc(entity_id)}'{item_f}
            ORDER BY PRIORITY_SCORE DESC
            """
        )
        return {"grir_items": rows}
    if agent_key == "vendor_performance":
        detail = p2p.get_vendor_detail(entity_id)
        return {
            "vendor": detail.get("profile"),
            "compliance": (detail.get("compliance") or [])[:8],
            "grir": (detail.get("grir") or [])[:8],
            "duplicates": (detail.get("duplicates") or [])[:5],
        }
    return {}


def _prompt_role(agent_key: str) -> str:
    return {
        "invoice_exception": (
            "You are an accounts payable exception analyst. You decide whether an invoice "
            "can be released for payment."
        ),
        "payment_optimization": (
            "You are a treasury analyst. You decide when an invoice should be paid to "
            "balance discount capture, late-payment risk and days payable outstanding."
        ),
        "duplicate_fraud": (
            "You are a payment controls analyst. You decide whether two invoices are a "
            "duplicate and how to stop or recover a double payment."
        ),
        "grir_reconciliation": (
            "You are a financial controller clearing the GR/IR account. You decide which "
            "side of the mismatch is wrong and who owns the fix."
        ),
        "vendor_performance": (
            "You are a category manager. You decide whether a supplier meets performance "
            "and compliance expectations and what procurement action follows."
        ),
    }.get(agent_key, "You are a Procure-to-Pay analyst.")


def agent_recommend(
    agent_key: str,
    entity_id: str,
    extra: dict | None = None,
    use_live_agent: bool | None = None,
) -> dict:
    entry = _catalog_entry(agent_key)
    facts = _entity_facts(agent_key, entity_id, extra)
    if not any(facts.values()):
        raise ValueError(f"No data found for {entry['entity_label']} {entity_id}")

    domain = AGENT_POLICY_DOMAIN.get(agent_key)
    policy = _policy_block(domain, f"{entry['name']} {entry['tagline']}", 4)

    prompt = (
        f"{CONSOLE_DIRECTIVE}"
        f"{_prompt_role(agent_key)}\n\n"
        f"Allowed dispositions: {', '.join(entry['dispositions'])}.\n\n"
        f"{entry['entity_label']} under review: {entity_id}\n"
        f"Facts (JSON):\n{_facts(facts)}\n\n"
        f"Policy excerpts:\n{policy or '- (no policy excerpts available)'}\n\n"
        f"{AGENT_OUTPUT_DIRECTIVE}"
    )

    prefer_complete = CONSOLE_USE_COMPLETE if use_live_agent is None else not use_live_agent
    text = ""
    source = ""
    errors: list[str] = []

    if prefer_complete:
        try:
            text = run_complete(prompt)
            source = SOURCE_COMPLETE
        except Exception as exc:
            errors.append(f"complete: {exc}")

    if not text:
        try:
            result = run_p2p_agent_with_timeout(agent_key, prompt)
            text = agent_text_or_raise(result)
            source = SOURCE_AGENT
        except Exception as exc:
            errors.append(f"agent: {exc}")

    if not text:
        raise RuntimeError("; ".join(errors) or "No recommendation could be generated")

    return {
        "agent_key": agent_key,
        "agent_name": entry["name"],
        "entity_id": entity_id,
        "entity_label": entry["entity_label"],
        "response": text,
        "sections": _parse_sections(text),
        "facts": facts,
        "policy": policy,
        "source": source,
        "agent_used": True,
        "notes": errors or None,
    }


_SECTION_ORDER = ("ASSESSMENT", "RECOMMENDATION", "ACTIONS", "POLICY BASIS")


def _parse_sections(text: str) -> dict[str, str]:
    """Split the '### HEADING' agent response into a dict the UI can render."""
    out: dict[str, str] = {}
    current: str | None = None
    buffer: list[str] = []
    for line in (text or "").splitlines():
        stripped = line.strip()
        if stripped.startswith("###"):
            if current:
                out[current] = "\n".join(buffer).strip()
            heading = stripped.lstrip("#").strip().upper()
            current = next((s for s in _SECTION_ORDER if s in heading), heading)
            buffer = []
        elif current:
            buffer.append(line)
    if current:
        out[current] = "\n".join(buffer).strip()
    return out


def log_agent_action(
    agent_key: str,
    entity_type: str,
    entity_id: str,
    action_taken: str,
    acted_by: str,
    company_code: str | None = None,
    exposure_amount: float | None = None,
    recommendation: str | None = None,
    notes: str | None = None,
    source: str | None = None,
) -> dict:
    app_state.insert(
        app_state.AGENT_ACTION_LOG,
        {
            "AGENT_KEY": agent_key,
            "ENTITY_TYPE": entity_type,
            "ENTITY_ID": entity_id,
            "COMPANY_CODE": company_code,
            "ACTION_TAKEN": action_taken,
            "EXPOSURE_AMOUNT": exposure_amount,
            "RECOMMENDATION": recommendation,
            "NOTES": notes,
            "SOURCE": source,
            "ACTED_BY": acted_by,
            "ACTED_AT": app_state.utcnow(),
        },
    )
    from app.db import cache_clear

    cache_clear()
    return {"ok": True}


def recent_actions(agent_key: str | None = None, limit: int = 25) -> list[dict]:
    cache_key = f"agent_actions:{agent_key or 'all'}:{limit}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached
    t = app_state.AGENT_ACTION_LOG
    agent_col = quote_ident(app_state.col(t, "AGENT_KEY") or "AGENT_KEY")
    where = f"WHERE {agent_col} = '{esc(agent_key)}'" if agent_key else ""
    try:
        rows = run_query(
            f"""
            SELECT TOP ({int(limit)})
                   {app_state.sel(t, "ACTION_ID", "action_id")},
                   {app_state.sel(t, "AGENT_KEY", "agent_key")},
                   {app_state.sel(t, "ENTITY_TYPE", "entity_type")},
                   {app_state.sel(t, "ENTITY_ID", "entity_id")},
                   {app_state.sel(t, "COMPANY_CODE", "company_code")},
                   {app_state.sel(t, "ACTION_TAKEN", "action_taken")},
                   {app_state.sel(t, "EXPOSURE_AMOUNT", "exposure_amount")},
                   {app_state.sel(t, "NOTES", "notes")},
                   {app_state.sel(t, "SOURCE", "source")},
                   {app_state.sel(t, "ACTED_BY", "acted_by")},
                   {app_state.sel(t, "ACTED_AT", "acted_at")}
            FROM {app_state.ref(t)}
            {where}
            ORDER BY acted_at DESC
            """
        )
    except Exception:
        # The console must stay usable before the action-log table exists.
        log.warning("Agent action log unavailable", exc_info=True)
        return []
    return cache_set(cache_key, rows)


def policy_lookup(query: str, domain: str | None = None, limit: int = 5) -> list[dict]:
    return search_policy(query, domain, limit)


def policy_catalog() -> list[dict]:
    cached = cache_get("policy_catalog")
    if cached is not None:
        return cached
    try:
        rows = policy_clauses()
    except Exception:
        log.warning("Policy knowledge base unavailable", exc_info=True)
        return []
    return cache_set("policy_catalog", rows) if rows else rows