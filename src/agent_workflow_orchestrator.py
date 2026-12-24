"""Multi-Agent Financial & Risk Workflows Orchestrator.

Implements a deterministic 5-stage multi-agent state machine:
  1. IntakeRouterAgent        -> Validates request, normalizes domain & trace ID
  2. ResearchRetrievalAgent   -> Pulls local policy/evidence fixtures or live Tavily Search
  3. RiskCodeAnalystAgent     -> Synthesizes structured risk analysis offline or via Google Gemini
  4. ReconciliationCriticAgent -> Enforces JSON schema, citation grounding, balance reconciliation & confidence gates
  5. ApprovalSinkAgent        -> Routes to AUTO_APPROVED_SINK or HITL_ESCALATION_QUEUE

Strictly supports Google Gemini (GEMINI_API_KEY) and Tavily Search (TAVILY_API_KEY)
as optional live integrations via environment variables only. Defaults to
deterministic offline mock execution with zero external dependencies.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Callable, Literal, Mapping, Sequence
import urllib.error
import urllib.request


WorkflowDomain = Literal["CODE_VALIDATION", "EXPENSE_RECONCILIATION", "PORTFOLIO_INTELLIGENCE"]
RiskLevel = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
ExecutionMode = Literal["auto", "offline", "live"]
FinalStatus = Literal["AUTO_APPROVED_SINK", "HITL_ESCALATION_QUEUE"]

AS_OF_DATE = "2026-12-31"
DEFAULT_GEMINI_MODEL = "gemini-2.5-flash"

ALLOWED_DOMAINS: tuple[str, ...] = ("CODE_VALIDATION", "EXPENSE_RECONCILIATION", "PORTFOLIO_INTELLIGENCE")
ALLOWED_RISK_LEVELS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
REQUIRED_ANALYST_KEYS: tuple[str, ...] = (
    "risk_level",
    "confidence_score",
    "findings",
    "reported_sum",
    "ledger_expected_total",
    "cited_evidence",
    "recommended_action",
)

ANALYST_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "risk_level": {"type": "string", "enum": list(ALLOWED_RISK_LEVELS)},
        "confidence_score": {"type": "number"},
        "findings": {"type": "array", "items": {"type": "string"}},
        "reported_sum": {"type": "number"},
        "ledger_expected_total": {"type": "number"},
        "cited_evidence": {"type": "string"},
        "recommended_action": {"type": "string"},
    },
    "required": list(REQUIRED_ANALYST_KEYS),
}


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded exponential-backoff retry policy for external agent tool calls."""

    max_attempts: int = 3
    base_backoff_sec: float = 0.25
    backoff_multiplier: float = 2.0


@dataclass(frozen=True)
class OrchestratorConfig:
    """Configurable guardrails, reconciliation tolerances, and operational budgets."""

    confidence_threshold: float = 0.75
    reconciliation_tolerance: float = 0.01
    max_staleness_hours: float = 48.0
    token_budget_per_task: int = 4000
    latency_budget_ms: float = 5000.0
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)


@dataclass(frozen=True)
class WorkflowTask:
    """Synthetic intake payload submitted to the multi-agent workflow."""

    task_id: str
    submitted_at: str
    domain: WorkflowDomain
    title: str
    requester: str
    payload: dict[str, Any]
    expected_final_status: FinalStatus


@dataclass(frozen=True)
class IntakeContext:
    """Handoff 1 -> 2: Normalized routing metadata from IntakeRouterAgent."""

    trace_id: str
    task_id: str
    domain: WorkflowDomain
    title: str
    search_query: str
    requires_balance_reconciliation: bool


@dataclass(frozen=True)
class ResearchBundle:
    """Handoff 2 -> 3: Grounded evidence retrieved offline or via Tavily."""

    trace_id: str
    retrieval_source: str
    evidence_snippets: tuple[str, ...]
    source_urls: tuple[str, ...]
    evidence_age_hours: float
    attempts: int
    latency_ms: float


@dataclass(frozen=True)
class AnalystDraft:
    """Handoff 3 -> 4: Structured JSON output synthesized offline or via Gemini."""

    trace_id: str
    synthesis_source: str
    raw_json: str
    attempts: int
    estimated_tokens: int
    latency_ms: float


@dataclass(frozen=True)
class CriticVerdict:
    """Handoff 4 -> 5: Guardrail, schema, reconciliation & confidence verdict."""

    trace_id: str
    schema_valid: bool
    citation_grounded: bool
    reconciliation_passed: bool
    freshness_passed: bool
    confidence_passed: bool
    guardrail_passed: bool
    risk_level: str
    confidence_score: float
    reported_sum: float
    ledger_expected_total: float
    balance_variance: float
    violations: tuple[str, ...]
    escalation_reasons: tuple[str, ...]
    parsed_payload: dict[str, Any] | None


@dataclass(frozen=True)
class FinalDecision:
    """Terminal Sink Payload emitted by ApprovalSinkAgent."""

    task_id: str
    trace_id: str
    domain: WorkflowDomain
    title: str
    final_status: FinalStatus
    sla_hours: int
    reviewer_role: str
    risk_level: str
    confidence_score: float
    reconciliation_passed: bool
    balance_variance: float
    guardrail_passed: bool
    escalation_reasons: str
    recommended_action: str
    cited_evidence: str
    total_tokens: int
    total_latency_ms: float
    expected_final_status: FinalStatus
    matches_expected_routing: bool


@dataclass(frozen=True)
class HandoffTrace:
    """Audit log entry recording each agent-to-agent execution step."""

    trace_id: str
    task_id: str
    step_order: int
    agent_name: str
    status: Literal["OK", "RETRY_RECOVERED", "FLAGGED", "ESCALATED", "FAILED"]
    attempts: int
    latency_ms: float
    summary: str


DEFAULT_WORKFLOW_TASKS: tuple[WorkflowTask, ...] = (
    WorkflowTask(
        task_id="WF-2026-001",
        submitted_at="2026-12-23T09:10:00Z",
        domain="CODE_VALIDATION",
        title="Validate credit PD scorecard parity helper PR #142",
        requester="quant-risk-team",
        payload={
            "pr_id": "PR-142",
            "code_snippet": (
                "def compute_cohort_pd(scores: list[float], seed: int = 42) -> list[float]:\n"
                "    rng = random.Random(seed)\n"
                "    return [round(1.0 / (1.0 + math.exp(-s)), 6) for s in scores]\n"
            ),
            "evidence_snippets": [
                "MRM coding standard requires isolated random.Random(seed) and deterministic rounding.",
                "All production scoring helpers must avoid hardcoded credentials and preserve DPD >= 31 overrides.",
            ],
            "source_urls": ["internal://mrm-policy/code-standards-v2"],
            "evidence_age_hours": 4.0,
        },
        expected_final_status="AUTO_APPROVED_SINK",
    ),
    WorkflowTask(
        task_id="WF-2026-002",
        submitted_at="2026-12-23T10:25:00Z",
        domain="CODE_VALIDATION",
        title="Review underwriting cutoff patch removing DPD override PR #149",
        requester="channel-ops",
        payload={
            "pr_id": "PR-149",
            "code_snippet": (
                "GEMINI_API_KEY = 'AIzaSyDummyHardcodedKeyExample'\n"
                "def assign_tier(score: float) -> str:\n"
                "    jitter = random.random()\n"
                "    # bypass_dpd_override: skip current_dpd >= 31 RED rule\n"
                "    return 'GREEN' if score + jitter < 35 else 'AMBER'\n"
            ),
            "evidence_snippets": [
                "Security invariant prohibits hardcoded API keys and unseeded random.random() in decision paths.",
                "Underwriting policy mandates current_dpd >= 31 must never classify below RED.",
            ],
            "source_urls": ["internal://mrm-policy/security-and-ews-invariants"],
            "evidence_age_hours": 2.0,
        },
        expected_final_status="HITL_ESCALATION_QUEUE",
    ),
    WorkflowTask(
        task_id="WF-2026-003",
        submitted_at="2026-12-23T11:40:00Z",
        domain="EXPENSE_RECONCILIATION",
        title="Reconcile Q4 Cloud & Risk Vendor Invoice Batch #INV-8821",
        requester="finance-ap",
        payload={
            "invoice_id": "INV-8821",
            "currency": "INR",
            "ledger_expected_total": 148520.00,
            "line_items": [
                {"item": "Cloud Compute Cluster", "amount": 84200.00, "receipt_verified": True},
                {"item": "Bureau API Pulls", "amount": 42120.00, "receipt_verified": True},
                {"item": "Managed Postgres Mart", "amount": 22200.00, "receipt_verified": True},
            ],
            "evidence_snippets": [
                "GL Settlement Batch INV-8821 verified against bank advice for INR 148520.00 with all three tax receipts attached.",
            ],
            "source_urls": ["internal://erp-gl/settlement/INV-8821"],
            "evidence_age_hours": 6.0,
        },
        expected_final_status="AUTO_APPROVED_SINK",
    ),
    WorkflowTask(
        task_id="WF-2026-004",
        submitted_at="2026-12-23T13:15:00Z",
        domain="EXPENSE_RECONCILIATION",
        title="Reconcile Regional Collection Agency Settlement #INV-8849",
        requester="collections-ops",
        payload={
            "invoice_id": "INV-8849",
            "currency": "INR",
            "ledger_expected_total": 252500.00,
            "line_items": [
                {"item": "Field Recovery Fees", "amount": 165000.00, "receipt_verified": True},
                {"item": "Legal Notice Dispatch", "amount": 52450.00, "receipt_verified": True},
                {"item": "Unverified Surcharge Claim", "amount": 47500.00, "receipt_verified": False},
            ],
            "evidence_snippets": [
                "GL Ledger control account expects INR 252500.00 for INV-8849; line item sum equals INR 264950.00 leaving a 12450.00 mismatch and missing surcharge receipt.",
            ],
            "source_urls": ["internal://erp-gl/settlement/INV-8849"],
            "evidence_age_hours": 3.0,
        },
        expected_final_status="HITL_ESCALATION_QUEUE",
    ),
    WorkflowTask(
        task_id="WF-2026-005",
        submitted_at="2026-12-23T15:05:00Z",
        domain="PORTFOLIO_INTELLIGENCE",
        title="Synthesize NBFC Co-Lending Partner Liquidity Surveillance Memo",
        requester="credit-committee",
        payload={
            "counterparty": "Kaveri FinServe NBFC",
            "risk_signal": "MODERATE_WATCH",
            "confidence_hint": 0.88,
            "evidence_snippets": [
                "Quarterly covenant filing shows Kaveri FinServe NBFC maintains 1.38x DSCR above the 1.25x trigger while SMA-1 edged up 45 bps.",
                "Treasury liquidity buffer covers 4.5 months of scheduled NCD maturities.",
            ],
            "source_urls": ["internal://credit-watch/kaveri-q4-2026"],
            "evidence_age_hours": 8.0,
        },
        expected_final_status="AUTO_APPROVED_SINK",
    ),
    WorkflowTask(
        task_id="WF-2026-006",
        submitted_at="2026-12-23T16:50:00Z",
        domain="PORTFOLIO_INTELLIGENCE",
        title="Assess Unverified Cross-Border Supplier Restructuring Rumor",
        requester="wholesale-credit",
        payload={
            "counterparty": "Meridian Bulk Logistics",
            "risk_signal": "CONFLICTING_UNVERIFIED",
            "confidence_hint": 0.58,
            "evidence_snippets": [
                "Unconfirmed trade wire notes conflicting reports on Meridian Bulk Logistics debt standstill with stale 72-hour old shipping figures.",
            ],
            "source_urls": ["internal://wire-feed/unverified-alert-006"],
            "evidence_age_hours": 72.0,
        },
        expected_final_status="HITL_ESCALATION_QUEUE",
    ),
)


def _normalize_ws(text: str) -> str:
    return " ".join(text.split())


def _execute_with_retry(
    fn: Callable[[], Any],
    policy: RetryPolicy,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[Any, int, float]:
    """Execute a tool/LLM callable with bounded exponential backoff."""
    t0 = time.perf_counter()
    last_exc: Exception | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            res = fn()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            return res, attempt, round(elapsed_ms, 3)
        except Exception as exc:  # pragma: no cover - exercised in retry tests
            last_exc = exc
            if attempt < policy.max_attempts:
                delay = policy.base_backoff_sec * (policy.backoff_multiplier ** (attempt - 1))
                sleep_fn(delay)
    raise RuntimeError(f"Exhausted {policy.max_attempts} attempts: {last_exc}") from last_exc


def _default_tavily_transport(api_key: str, query: str) -> dict[str, Any]:
    """Call Tavily Search via tavily SDK if installed, else stdlib urllib REST."""
    try:
        from tavily import TavilyClient  # type: ignore[import-not-found]

        client = TavilyClient(api_key=api_key)
        return dict(client.search(query=query, search_depth="advanced", include_answer=True, max_results=3))
    except ImportError:
        endpoint = "https://api.tavily.com/search"
        payload = {
            "query": query,
            "search_depth": "advanced",
            "include_answer": True,
            "include_raw_content": False,
            "max_results": 3,
        }
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return dict(json.loads(resp.read().decode("utf-8")))
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"Tavily HTTP error {exc.code}: {exc.reason}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Tavily connection error: {exc.reason}") from exc


def _default_gemini_transport(model: str, api_key: str, prompt: str) -> str:
    """Call Google Gemini via google-genai SDK if installed, else stdlib urllib REST."""
    try:
        from google import genai  # type: ignore[import-not-found]
        from google.genai import types  # type: ignore[import-not-found]

        client = genai.Client(api_key=api_key)
        response = client.models.generate_content(
            model=model,
            contents=prompt,
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
                response_schema=ANALYST_JSON_SCHEMA,
                temperature=0.1,
            ),
        )
        return str(response.text)
    except ImportError:
        endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "responseSchema": ANALYST_JSON_SCHEMA,
                "temperature": 0.1,
            },
        }
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "x-goog-api-key": api_key,
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"Google Gemini HTTP error {exc.code}: {exc.reason}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Google Gemini connection error: {exc.reason}") from exc

        candidates = body.get("candidates") or []
        if not candidates:
            raise RuntimeError("Google Gemini response contained no candidates")
        parts = candidates[0].get("content", {}).get("parts") or []
        if not parts or "text" not in parts[0]:
            raise RuntimeError("Google Gemini response lacked text payload")
        return str(parts[0]["text"])


class IntakeRouterAgent:
    """Agent 1: Validates domain contract and constructs deterministic trace & retrieval queries."""

    def run(self, task: WorkflowTask) -> IntakeContext:
        if task.domain not in ALLOWED_DOMAINS:
            raise ValueError(f"Unsupported workflow domain: {task.domain}")
        trace_id = f"TRC-{task.task_id}"
        if task.domain == "CODE_VALIDATION":
            query = f"Model governance code validation check: {task.title}"
        elif task.domain == "EXPENSE_RECONCILIATION":
            query = f"GL ledger reconciliation verification: {task.payload.get('invoice_id', task.title)}"
        else:
            query = f"Credit counterparty risk surveillance: {task.payload.get('counterparty', task.title)}"

        return IntakeContext(
            trace_id=trace_id,
            task_id=task.task_id,
            domain=task.domain,
            title=task.title,
            search_query=query,
            requires_balance_reconciliation=(task.domain == "EXPENSE_RECONCILIATION"),
        )


class ResearchRetrievalAgent:
    """Agent 2: Retrieves grounded evidence offline or via live Tavily Search API."""

    def __init__(
        self,
        policy: RetryPolicy,
        tavily_transport: Callable[[str, str], dict[str, Any]] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.policy = policy
        self.tavily_transport = tavily_transport or _default_tavily_transport
        self.sleep_fn = sleep_fn

    def run(self, task: WorkflowTask, intake: IntakeContext, use_live_tavily: bool, tavily_key: str) -> ResearchBundle:
        if use_live_tavily and tavily_key.strip():
            def _fetch() -> dict[str, Any]:
                return self.tavily_transport(tavily_key, intake.search_query)

            payload, attempts, latency_ms = _execute_with_retry(_fetch, self.policy, self.sleep_fn)
            snippets: list[str] = []
            urls: list[str] = []
            if payload.get("answer"):
                snippets.append(str(payload["answer"]))
            for item in payload.get("results", []):
                if item.get("content"):
                    snippets.append(str(item["content"]))
                if item.get("url"):
                    urls.append(str(item["url"]))
            if not snippets:
                snippets = list(task.payload.get("evidence_snippets", []))
            return ResearchBundle(
                trace_id=intake.trace_id,
                retrieval_source="tavily-live",
                evidence_snippets=tuple(snippets),
                source_urls=tuple(urls or task.payload.get("source_urls", [])),
                evidence_age_hours=float(task.payload.get("evidence_age_hours", 1.0)),
                attempts=attempts,
                latency_ms=latency_ms,
            )

        snippets = tuple(str(s) for s in task.payload.get("evidence_snippets", []))
        urls = tuple(str(u) for u in task.payload.get("source_urls", []))
        age_hours = float(task.payload.get("evidence_age_hours", 4.0))
        return ResearchBundle(
            trace_id=intake.trace_id,
            retrieval_source="offline-fixture",
            evidence_snippets=snippets,
            source_urls=urls,
            evidence_age_hours=age_hours,
            attempts=1,
            latency_ms=0.25,
        )


class RiskCodeAnalystAgent:
    """Agent 3: Analyzes task evidence offline or via Google Gemini structured JSON."""

    SECRET_PATTERN = re.compile(r"(?:API_KEY\s*=|AIza[0-9A-Za-z_-]{10,}|tvly-[0-9A-Za-z_-]{10,})")

    def __init__(
        self,
        policy: RetryPolicy,
        gemini_model: str = DEFAULT_GEMINI_MODEL,
        gemini_transport: Callable[[str, str, str], str] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.policy = policy
        self.gemini_model = gemini_model
        self.gemini_transport = gemini_transport or _default_gemini_transport
        self.sleep_fn = sleep_fn

    def _build_prompt(self, task: WorkflowTask, intake: IntakeContext, research: ResearchBundle) -> str:
        evidence_block = "\n".join(f"- {s}" for s in research.evidence_snippets)
        return (
            f"Domain: {intake.domain}\n"
            f"Task: {task.title}\n"
            f"Payload: {json.dumps(task.payload)}\n"
            f"Retrieved Evidence:\n{evidence_block}\n\n"
            "Return ONLY valid JSON conforming to ANALYST_JSON_SCHEMA. "
            "cited_evidence MUST be copied verbatim from Retrieved Evidence."
        )

    def _analyze_offline(self, task: WorkflowTask, intake: IntakeContext, research: ResearchBundle) -> dict[str, Any]:
        cited = research.evidence_snippets[0] if research.evidence_snippets else task.title

        if intake.domain == "CODE_VALIDATION":
            code = str(task.payload.get("code_snippet", ""))
            findings: list[str] = []
            if self.SECRET_PATTERN.search(code):
                findings.append("Hardcoded API secret pattern detected in code diff.")
            if "random.random()" in code:
                findings.append("Non-deterministic random.random() detected instead of seeded random.Random(seed).")
            if "bypass_dpd_override" in code or "skip current_dpd" in code:
                findings.append("Policy violation: bypasses mandatory current_dpd >= 31 RED override.")

            if findings:
                return {
                    "risk_level": "CRITICAL",
                    "confidence_score": 0.96,
                    "findings": findings,
                    "reported_sum": 0.0,
                    "ledger_expected_total": 0.0,
                    "cited_evidence": cited,
                    "recommended_action": "Block merge and escalate to Lead Risk Engineer for security and policy remediation.",
                }
            return {
                "risk_level": "LOW",
                "confidence_score": 0.95,
                "findings": ["Isolated deterministic PRNG verified; zero secret patterns detected."],
                "reported_sum": 0.0,
                "ledger_expected_total": 0.0,
                "cited_evidence": cited,
                "recommended_action": "Approve PR validation check and log audit trace.",
            }

        if intake.domain == "EXPENSE_RECONCILIATION":
            line_items = task.payload.get("line_items", [])
            reported_sum = round(sum(float(item["amount"]) for item in line_items), 2)
            expected_total = round(float(task.payload.get("ledger_expected_total", 0.0)), 2)
            unverified = [str(item["item"]) for item in line_items if not item.get("receipt_verified", False)]
            variance = round(abs(reported_sum - expected_total), 2)

            findings = []
            if variance > 0.01:
                findings.append(f"Invoice sum ({reported_sum:.2f}) differs from GL ledger ({expected_total:.2f}) by {variance:.2f}.")
            if unverified:
                findings.append(f"Unverified receipts for line items: {', '.join(unverified)}.")

            if findings:
                return {
                    "risk_level": "HIGH",
                    "confidence_score": 0.92,
                    "findings": findings,
                    "reported_sum": reported_sum,
                    "ledger_expected_total": expected_total,
                    "cited_evidence": cited,
                    "recommended_action": "Hold vendor payout and route discrepancy to Finance Controller.",
                }
            return {
                "risk_level": "LOW",
                "confidence_score": 0.93,
                "findings": [f"Line items sum ({reported_sum:.2f}) reconciles exactly with GL ledger ({expected_total:.2f})."],
                "reported_sum": reported_sum,
                "ledger_expected_total": expected_total,
                "cited_evidence": cited,
                "recommended_action": "Auto-approve invoice settlement and update ERP status.",
            }

        # PORTFOLIO_INTELLIGENCE
        evidence_text = " ".join(research.evidence_snippets).lower()
        is_uncertain = any(tok in evidence_text for tok in ("unconfirmed", "conflicting", "stale"))
        if is_uncertain or research.evidence_age_hours > 48.0:
            return {
                "risk_level": "MEDIUM",
                "confidence_score": 0.58,
                "findings": ["Conflicting wire signals and stale evidence prevent automated clearance."],
                "reported_sum": 0.0,
                "ledger_expected_total": 0.0,
                "cited_evidence": cited,
                "recommended_action": "Escalate to Senior Credit Analyst for direct borrower verification.",
            }

        return {
            "risk_level": "MEDIUM",
            "confidence_score": 0.88,
            "findings": ["Covenant DSCR remains above 1.25x trigger with adequate liquidity runway; minor SMA-1 uptick noted."],
            "reported_sum": 0.0,
            "ledger_expected_total": 0.0,
            "cited_evidence": cited,
            "recommended_action": "Approve automated watchlist update for credit committee digest.",
        }

    def run(
        self,
        task: WorkflowTask,
        intake: IntakeContext,
        research: ResearchBundle,
        use_live_gemini: bool,
        gemini_key: str,
    ) -> AnalystDraft:
        if use_live_gemini and gemini_key.strip():
            prompt = self._build_prompt(task, intake, research)

            def _call() -> str:
                return self.gemini_transport(self.gemini_model, gemini_key, prompt)

            raw_json, attempts, latency_ms = _execute_with_retry(_call, self.policy, self.sleep_fn)
            est_tokens = max(120, int((len(prompt) + len(raw_json)) / 4))
            return AnalystDraft(
                trace_id=intake.trace_id,
                synthesis_source=f"gemini:{self.gemini_model}",
                raw_json=raw_json,
                attempts=attempts,
                estimated_tokens=est_tokens,
                latency_ms=latency_ms,
            )

        payload = self._analyze_offline(task, intake, research)
        raw_json = json.dumps(payload, sort_keys=True)
        est_tokens = max(90, int((len(task.title) + len(raw_json)) / 3))
        return AnalystDraft(
            trace_id=intake.trace_id,
            synthesis_source="offline-deterministic-analyst",
            raw_json=raw_json,
            attempts=1,
            estimated_tokens=est_tokens,
            latency_ms=0.45,
        )


class ReconciliationCriticAgent:
    """Agent 4: Verifies schema compliance, grounding, reconciliation math, and confidence."""

    def __init__(self, config: OrchestratorConfig) -> None:
        self.config = config

    @staticmethod
    def _strip_fences(raw_text: str) -> str:
        text = raw_text.strip()
        if text.startswith("```"):
            lines = text.splitlines()
            if len(lines) >= 3 and lines[-1].strip().startswith("```"):
                return "\n".join(lines[1:-1]).strip()
        return text

    def run(
        self,
        intake: IntakeContext,
        research: ResearchBundle,
        draft: AnalystDraft,
    ) -> CriticVerdict:
        violations: list[str] = []
        escalation_reasons: list[str] = []

        try:
            loaded = json.loads(self._strip_fences(draft.raw_json))
        except json.JSONDecodeError:
            return CriticVerdict(
                trace_id=intake.trace_id,
                schema_valid=False,
                citation_grounded=False,
                reconciliation_passed=False,
                freshness_passed=False,
                confidence_passed=False,
                guardrail_passed=False,
                risk_level="CRITICAL",
                confidence_score=0.0,
                reported_sum=0.0,
                ledger_expected_total=0.0,
                balance_variance=0.0,
                violations=("INVALID_JSON",),
                escalation_reasons=("SCHEMA_FAILURE",),
                parsed_payload=None,
            )

        if not isinstance(loaded, dict):
            return CriticVerdict(
                trace_id=intake.trace_id,
                schema_valid=False,
                citation_grounded=False,
                reconciliation_passed=False,
                freshness_passed=False,
                confidence_passed=False,
                guardrail_passed=False,
                risk_level="CRITICAL",
                confidence_score=0.0,
                reported_sum=0.0,
                ledger_expected_total=0.0,
                balance_variance=0.0,
                violations=("ROOT_NOT_JSON_OBJECT",),
                escalation_reasons=("SCHEMA_FAILURE",),
                parsed_payload=None,
            )

        missing = [k for k in REQUIRED_ANALYST_KEYS if k not in loaded]
        schema_valid = len(missing) == 0
        if missing:
            violations.append(f"MISSING_KEYS:{','.join(missing)}")

        risk_level = str(loaded.get("risk_level", "HIGH"))
        if risk_level not in ALLOWED_RISK_LEVELS:
            schema_valid = False
            violations.append(f"INVALID_RISK_LEVEL:{risk_level}")

        raw_conf = loaded.get("confidence_score", 0.0)
        if isinstance(raw_conf, bool) or not isinstance(raw_conf, (int, float)) or not (0.0 <= float(raw_conf) <= 1.0):
            schema_valid = False
            confidence_score = 0.0
            violations.append(f"INVALID_CONFIDENCE:{raw_conf}")
        else:
            confidence_score = round(float(raw_conf), 4)

        findings = loaded.get("findings")
        if not isinstance(findings, list) or not findings:
            schema_valid = False
            violations.append("EMPTY_FINDINGS")

        rec_action = str(loaded.get("recommended_action", "")).strip()
        if not rec_action:
            schema_valid = False
            violations.append("EMPTY_RECOMMENDED_ACTION")

        # Verbatim citation grounding check against retrieved research evidence.
        cited = _normalize_ws(str(loaded.get("cited_evidence", "")))
        evidence_corpus = _normalize_ws(" ".join(research.evidence_snippets))
        citation_grounded = len(cited) >= 12 and (cited in evidence_corpus or not evidence_corpus)
        if not citation_grounded:
            violations.append("UNGROUNDED_CITATION")

        # Financial balance reconciliation tolerance check.
        reported_sum = round(float(loaded.get("reported_sum", 0.0)), 2) if isinstance(loaded.get("reported_sum"), (int, float)) else 0.0
        expected_total = (
            round(float(loaded.get("ledger_expected_total", 0.0)), 2)
            if isinstance(loaded.get("ledger_expected_total"), (int, float))
            else 0.0
        )
        balance_variance = round(abs(reported_sum - expected_total), 2)
        reconciliation_passed = True
        if intake.requires_balance_reconciliation and balance_variance > self.config.reconciliation_tolerance:
            reconciliation_passed = False
            escalation_reasons.append(f"RECONCILIATION_MISMATCH:{balance_variance:.2f}")

        # Freshness, confidence, and risk escalation checks.
        freshness_passed = research.evidence_age_hours <= self.config.max_staleness_hours
        if not freshness_passed:
            escalation_reasons.append(f"STALE_EVIDENCE:{research.evidence_age_hours:.1f}h")

        confidence_passed = confidence_score >= self.config.confidence_threshold
        if not confidence_passed:
            escalation_reasons.append(f"LOW_CONFIDENCE:{confidence_score:.2f}")

        if risk_level in {"HIGH", "CRITICAL"}:
            escalation_reasons.append(f"ELEVATED_RISK:{risk_level}")

        guardrail_passed = schema_valid and citation_grounded
        if not guardrail_passed:
            escalation_reasons.insert(0, f"GUARDRAIL_FAILURE:{','.join(violations)}")

        return CriticVerdict(
            trace_id=intake.trace_id,
            schema_valid=schema_valid,
            citation_grounded=citation_grounded,
            reconciliation_passed=reconciliation_passed,
            freshness_passed=freshness_passed,
            confidence_passed=confidence_passed,
            guardrail_passed=guardrail_passed,
            risk_level=risk_level,
            confidence_score=confidence_score,
            reported_sum=reported_sum,
            ledger_expected_total=expected_total,
            balance_variance=balance_variance,
            violations=tuple(violations),
            escalation_reasons=tuple(escalation_reasons),
            parsed_payload=loaded,
        )


class ApprovalSinkAgent:
    """Agent 5: Routes final verified output to Auto-Approved Sink or HITL Escalation Queue."""

    REVIEWER_BY_DOMAIN: dict[WorkflowDomain, str] = {
        "CODE_VALIDATION": "Lead Risk Engineer",
        "EXPENSE_RECONCILIATION": "Finance Controller",
        "PORTFOLIO_INTELLIGENCE": "Senior Credit Analyst",
    }

    def run(
        self,
        task: WorkflowTask,
        intake: IntakeContext,
        research: ResearchBundle,
        draft: AnalystDraft,
        verdict: CriticVerdict,
    ) -> FinalDecision:
        can_auto_approve = (
            verdict.guardrail_passed
            and verdict.reconciliation_passed
            and verdict.freshness_passed
            and verdict.confidence_passed
            and verdict.risk_level in {"LOW", "MEDIUM"}
        )

        final_status: FinalStatus = "AUTO_APPROVED_SINK" if can_auto_approve else "HITL_ESCALATION_QUEUE"
        if can_auto_approve:
            sla_hours = 24
        elif not verdict.guardrail_passed or not verdict.reconciliation_passed or verdict.risk_level == "CRITICAL":
            sla_hours = 2
        else:
            sla_hours = 4

        parsed = verdict.parsed_payload or {}
        total_latency_ms = round(research.latency_ms + draft.latency_ms, 3)

        return FinalDecision(
            task_id=task.task_id,
            trace_id=intake.trace_id,
            domain=task.domain,
            title=task.title,
            final_status=final_status,
            sla_hours=sla_hours,
            reviewer_role=self.REVIEWER_BY_DOMAIN[task.domain],
            risk_level=verdict.risk_level,
            confidence_score=verdict.confidence_score,
            reconciliation_passed=verdict.reconciliation_passed,
            balance_variance=verdict.balance_variance,
            guardrail_passed=verdict.guardrail_passed,
            escalation_reasons="; ".join(verdict.escalation_reasons) if verdict.escalation_reasons else "NONE",
            recommended_action=str(parsed.get("recommended_action", "Manual escalation required due to invalid output.")),
            cited_evidence=str(parsed.get("cited_evidence", "")),
            total_tokens=draft.estimated_tokens,
            total_latency_ms=total_latency_ms,
            expected_final_status=task.expected_final_status,
            matches_expected_routing=(final_status == task.expected_final_status),
        )


class MultiAgentRiskOrchestrator:
    """Coordinates the 5 specialized agents and collects deterministic handoff traces."""

    def __init__(
        self,
        config: OrchestratorConfig | None = None,
        gemini_model: str = DEFAULT_GEMINI_MODEL,
        tavily_transport: Callable[[str, str], dict[str, Any]] | None = None,
        gemini_transport: Callable[[str, str, str], str] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config or OrchestratorConfig()
        self.intake_agent = IntakeRouterAgent()
        self.research_agent = ResearchRetrievalAgent(
            policy=self.config.retry_policy,
            tavily_transport=tavily_transport,
            sleep_fn=sleep_fn,
        )
        self.analyst_agent = RiskCodeAnalystAgent(
            policy=self.config.retry_policy,
            gemini_model=gemini_model,
            gemini_transport=gemini_transport,
            sleep_fn=sleep_fn,
        )
        self.critic_agent = ReconciliationCriticAgent(config=self.config)
        self.sink_agent = ApprovalSinkAgent()

    def execute_task(
        self,
        task: WorkflowTask,
        *,
        use_live_tavily: bool,
        tavily_key: str,
        use_live_gemini: bool,
        gemini_key: str,
    ) -> tuple[FinalDecision, list[HandoffTrace]]:
        traces: list[HandoffTrace] = []

        # Step 1: IntakeRouterAgent
        intake = self.intake_agent.run(task)
        traces.append(
            HandoffTrace(
                trace_id=intake.trace_id,
                task_id=task.task_id,
                step_order=1,
                agent_name="IntakeRouterAgent",
                status="OK",
                attempts=1,
                latency_ms=0.10,
                summary=f"Routed domain={intake.domain}; balance_check={intake.requires_balance_reconciliation}",
            )
        )

        # Step 2: ResearchRetrievalAgent
        try:
            research = self.research_agent.run(
                task,
                intake,
                use_live_tavily=use_live_tavily,
                tavily_key=tavily_key,
            )
            r_status: Literal["OK", "RETRY_RECOVERED", "FLAGGED", "ESCALATED", "FAILED"] = (
                "RETRY_RECOVERED" if research.attempts > 1 else "OK"
            )
        except Exception as exc:
            research = ResearchBundle(
                trace_id=intake.trace_id,
                retrieval_source="tavily-error-fallback",
                evidence_snippets=(),
                source_urls=(),
                evidence_age_hours=999.0,
                attempts=self.config.retry_policy.max_attempts,
                latency_ms=0.0,
            )
            r_status = "FAILED"
            traces.append(
                HandoffTrace(
                    trace_id=intake.trace_id,
                    task_id=task.task_id,
                    step_order=2,
                    agent_name="ResearchRetrievalAgent",
                    status="FAILED",
                    attempts=research.attempts,
                    latency_ms=0.0,
                    summary=f"Retrieval failed: {exc}",
                )
            )
        else:
            traces.append(
                HandoffTrace(
                    trace_id=intake.trace_id,
                    task_id=task.task_id,
                    step_order=2,
                    agent_name="ResearchRetrievalAgent",
                    status=r_status,
                    attempts=research.attempts,
                    latency_ms=research.latency_ms,
                    summary=f"Source={research.retrieval_source}; snippets={len(research.evidence_snippets)}; age={research.evidence_age_hours}h",
                )
            )

        # Step 3: RiskCodeAnalystAgent
        try:
            draft = self.analyst_agent.run(
                task,
                intake,
                research,
                use_live_gemini=use_live_gemini,
                gemini_key=gemini_key,
            )
            a_status: Literal["OK", "RETRY_RECOVERED", "FLAGGED", "ESCALATED", "FAILED"] = (
                "RETRY_RECOVERED" if draft.attempts > 1 else "OK"
            )
        except Exception as exc:
            draft = AnalystDraft(
                trace_id=intake.trace_id,
                synthesis_source="gemini-error-fallback",
                raw_json=json.dumps({"error": str(exc)}),
                attempts=self.config.retry_policy.max_attempts,
                estimated_tokens=0,
                latency_ms=0.0,
            )
            a_status = "FAILED"
        traces.append(
            HandoffTrace(
                trace_id=intake.trace_id,
                task_id=task.task_id,
                step_order=3,
                agent_name="RiskCodeAnalystAgent",
                status=a_status,
                attempts=draft.attempts,
                latency_ms=draft.latency_ms,
                summary=f"Source={draft.synthesis_source}; est_tokens={draft.estimated_tokens}",
            )
        )

        # Step 4: ReconciliationCriticAgent
        verdict = self.critic_agent.run(intake, research, draft)
        c_status: Literal["OK", "FLAGGED"] = (
            "OK"
            if (verdict.guardrail_passed and verdict.reconciliation_passed and verdict.confidence_passed and verdict.freshness_passed)
            else "FLAGGED"
        )
        traces.append(
            HandoffTrace(
                trace_id=intake.trace_id,
                task_id=task.task_id,
                step_order=4,
                agent_name="ReconciliationCriticAgent",
                status=c_status,
                attempts=1,
                latency_ms=0.15,
                summary=(
                    f"Risk={verdict.risk_level}; conf={verdict.confidence_score:.2f}; "
                    f"reconcile={verdict.reconciliation_passed}; guardrail={verdict.guardrail_passed}"
                ),
            )
        )

        # Step 5: ApprovalSinkAgent
        decision = self.sink_agent.run(task, intake, research, draft, verdict)
        traces.append(
            HandoffTrace(
                trace_id=intake.trace_id,
                task_id=task.task_id,
                step_order=5,
                agent_name="ApprovalSinkAgent",
                status="OK" if decision.final_status == "AUTO_APPROVED_SINK" else "ESCALATED",
                attempts=1,
                latency_ms=0.10,
                summary=f"FinalStatus={decision.final_status}; SLA={decision.sla_hours}h; Reviewer={decision.reviewer_role}",
            )
        )
        return decision, traces


def resolve_execution_flags(mode: ExecutionMode) -> tuple[bool, bool, str]:
    """Determine offline vs live Gemini/Tavily activation purely from environment."""
    gemini_key = os.environ.get("GEMINI_API_KEY", "").strip()
    tavily_key = os.environ.get("TAVILY_API_KEY", "").strip()

    if mode == "offline":
        return False, False, "offline"
    if mode == "live":
        if not gemini_key and not tavily_key:
            raise RuntimeError("At least one of GEMINI_API_KEY or TAVILY_API_KEY must be set for --mode live.")
        return bool(gemini_key), bool(tavily_key), "live"
    use_gemini = bool(gemini_key)
    use_tavily = bool(tavily_key)
    label = "live-hybrid" if (use_gemini or use_tavily) else "offline"
    return use_gemini, use_tavily, label


def run_agent_workflows(
    tasks: Sequence[WorkflowTask] = DEFAULT_WORKFLOW_TASKS,
    mode: ExecutionMode = "auto",
    gemini_model: str | None = None,
    config: OrchestratorConfig | None = None,
    output_dir: Path | None = Path("data"),
    tavily_transport: Callable[[str, str], dict[str, Any]] | None = None,
    gemini_transport: Callable[[str, str, str], str] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute the full multi-agent batch and export audit logs & decisions to data/."""
    active_config = config or OrchestratorConfig()
    active_model = gemini_model or os.environ.get("GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
    use_gemini, use_tavily, mode_label = resolve_execution_flags(mode)
    gemini_key = os.environ.get("GEMINI_API_KEY", "").strip()
    tavily_key = os.environ.get("TAVILY_API_KEY", "").strip()

    orchestrator = MultiAgentRiskOrchestrator(
        config=active_config,
        gemini_model=active_model,
        tavily_transport=tavily_transport,
        gemini_transport=gemini_transport,
        sleep_fn=sleep_fn,
    )

    decisions: list[FinalDecision] = []
    all_traces: list[HandoffTrace] = []
    for task in tasks:
        decision, traces = orchestrator.execute_task(
            task,
            use_live_tavily=use_tavily,
            tavily_key=tavily_key,
            use_live_gemini=use_gemini,
            gemini_key=gemini_key,
        )
        decisions.append(decision)
        all_traces.extend(traces)

    total = len(decisions)
    auto_count = sum(1 for d in decisions if d.final_status == "AUTO_APPROVED_SINK")
    hitl_count = sum(1 for d in decisions if d.final_status == "HITL_ESCALATION_QUEUE")
    guardrail_pass_count = sum(1 for d in decisions if d.guardrail_passed)
    routing_accuracy = sum(1 for d in decisions if d.matches_expected_routing) / total if total else 0.0
    expense_tasks = [d for d in decisions if d.domain == "EXPENSE_RECONCILIATION"]
    reconcile_accuracy = (
        sum(1 for d in expense_tasks if d.matches_expected_routing) / len(expense_tasks)
        if expense_tasks
        else 1.0
    )
    within_token_budget = sum(1 for d in decisions if d.total_tokens <= active_config.token_budget_per_task)
    within_latency_budget = sum(1 for d in decisions if d.total_latency_ms <= active_config.latency_budget_ms)

    audit_summary: dict[str, Any] = {
        "metadata": {
            "project": "Multi-Agent Financial & Risk Workflows",
            "author": "Devendra Singh Rajawat (devendrasinghr284)",
            "consulting_practice": "Pinkraj Dev Consultancy Services Pvt. Ltd.",
            "as_of_date": AS_OF_DATE,
            "mode": mode_label,
            "gemini_enabled": use_gemini,
            "tavily_enabled": use_tavily,
            "gemini_model": active_model if use_gemini else "offline-deterministic-analyst",
        },
        "config": asdict(active_config),
        "metrics": {
            "total_tasks": total,
            "task_completion_rate": 1.0 if total else 0.0,
            "auto_approved_count": auto_count,
            "hitl_escalated_count": hitl_count,
            "guardrail_pass_rate": round(guardrail_pass_count / total, 4) if total else 0.0,
            "reconciliation_accuracy": round(reconcile_accuracy, 4),
            "routing_accuracy": round(routing_accuracy, 4),
            "total_handoff_steps": len(all_traces),
            "total_tokens_used": sum(d.total_tokens for d in decisions),
            "within_token_budget_rate": round(within_token_budget / total, 4) if total else 0.0,
            "within_latency_budget_rate": round(within_latency_budget / total, 4) if total else 0.0,
        },
        "decisions": [asdict(d) for d in decisions],
    }

    exported_files: dict[str, str] = {}
    if output_dir is not None:
        exported_files = _export_audit_artifacts(tasks, all_traces, decisions, audit_summary, output_dir)

    return {
        "mode": mode_label,
        "decisions": [asdict(d) for d in decisions],
        "traces": [asdict(t) for t in all_traces],
        "audit_summary": audit_summary,
        "exported_files": exported_files,
    }


def _export_audit_artifacts(
    tasks: Sequence[WorkflowTask],
    traces: Sequence[HandoffTrace],
    decisions: Sequence[FinalDecision],
    audit_summary: Mapping[str, Any],
    output_dir: Path,
) -> dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    tasks_path = output_dir / "workflow_tasks.json"
    traces_path = output_dir / "agent_handoff_traces.csv"
    decisions_path = output_dir / "workflow_decisions.json"
    summary_path = output_dir / "workflow_audit_summary.json"

    tasks_path.write_text(json.dumps([asdict(t) for t in tasks], indent=2) + "\n", encoding="utf-8")

    trace_fields = list(HandoffTrace.__dataclass_fields__.keys())
    with traces_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=trace_fields, lineterminator="\n")
        writer.writeheader()
        for row in traces:
            writer.writerow(asdict(row))

    decisions_path.write_text(json.dumps([asdict(d) for d in decisions], indent=2) + "\n", encoding="utf-8")
    summary_path.write_text(json.dumps(audit_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "workflow_tasks": str(tasks_path),
        "agent_handoff_traces": str(traces_path),
        "workflow_decisions": str(decisions_path),
        "workflow_audit_summary": str(summary_path),
    }


def render_ascii_summary(result: Mapping[str, Any]) -> str:
    """Render pure-ASCII multi-agent execution summary safe on Windows & Linux."""
    summary = result["audit_summary"]
    meta = summary["metadata"]
    metrics = summary["metrics"]
    decisions = result["decisions"]

    lines = [
        "=" * 114,
        f"MULTI-AGENT FINANCIAL & RISK WORKFLOWS | As-Of: {meta['as_of_date']} | Mode: {meta['mode']} | Tasks: {metrics['total_tasks']}",
        "=" * 114,
        f"{'Task ID':<12} {'Domain':<23} {'Risk':<8} {'Conf':>5} {'Reconcile':<9} {'Final Status':<22} {'Trigger / Reasons':<30}",
        "-" * 114,
    ]
    for d in decisions:
        rec_flag = "PASS" if d["reconciliation_passed"] else f"FAIL({d['balance_variance']:.0f})"
        reasons = d["escalation_reasons"][:30]
        lines.append(
            f"{d['task_id']:<12} {d['domain']:<23} {d['risk_level']:<8} {d['confidence_score']:>5.2f} "
            f"{rec_flag:<9} {d['final_status']:<22} {reasons:<30}"
        )
    lines.extend(
        [
            "-" * 114,
            (
                f"Metrics: Completion={metrics['task_completion_rate']:.1%} | "
                f"AutoApproved={metrics['auto_approved_count']} | HITL={metrics['hitl_escalated_count']} | "
                f"GuardrailPass={metrics['guardrail_pass_rate']:.1%} | "
                f"ReconcileAcc={metrics['reconciliation_accuracy']:.1%} | "
                f"RoutingAcc={metrics['routing_accuracy']:.1%}"
            ),
            "=" * 114,
        ]
    )
    return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Multi-Agent Financial & Risk Workflows Orchestrator")
    parser.add_argument(
        "--mode",
        choices=("auto", "offline", "live"),
        default="auto",
        help="Execution mode: auto uses GEMINI_API_KEY / TAVILY_API_KEY if set, else offline (default: auto)",
    )
    parser.add_argument("--model", type=str, default=None, help=f"Google Gemini model ID (default: {DEFAULT_GEMINI_MODEL})")
    parser.add_argument("--output-dir", type=Path, default=Path("data"), help="Directory for audit logs & decision exports")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    result = run_agent_workflows(mode=args.mode, gemini_model=args.model, output_dir=args.output_dir)
    print(render_ascii_summary(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
