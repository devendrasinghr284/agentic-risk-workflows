# Executive Case Brief — Multi-Agent Financial & Risk Workflows

**Author:** Devendra Singh Rajawat (`devendrasinghr284`)  
**Practice:** Pinkraj Dev Consultancy Services Pvt. Ltd.  
**Target Domain:** Senior Applied AI · End-to-End GenAI Engineering · Agentic Risk Architecture

---

## 1. Problem Framing & Orchestration Rationale

Financial and risk engineering teams routinely execute repetitive multi-step triage workflows across three domains:
1. **Code Validation (`CODE_VALIDATION`):** Screening model PR diffs for hardcoded API keys, non-deterministic PRNG bugs (`random.random()`), and policy override regressions before code hits production.
2. **Expense & Invoice Reconciliation (`EXPENSE_RECONCILIATION`):** Matching multi-line vendor invoices and verified receipts against ERP General Ledger (`GL`) settlement totals within strict accounting tolerances (`<= 0.01`).
3. **Portfolio Intelligence (`PORTFOLIO_INTELLIGENCE`):** Pulling timely market/covenant news via Tavily Search, synthesizing borrower risk impact with Google Gemini, and gating automated watchlist updates.

A single monolithic LLM prompt fails in production because it mixes retrieval, synthesis, arithmetic reconciliation, and authorization into an unauditable black box. `agentic-risk-workflows` decouples responsibilities into **five specialized agents with typed handoff contracts** and deterministic critic guardrails.

---

## 2. Agent Roles & Separation of Boundaries

| Step | Agent | Responsibility | Strict Boundary / Constraint |
| :--- | :--- | :--- | :--- |
| **1** | `IntakeRouterAgent` | Validates domain, assigns `trace_id`, builds search query & balance-check flag. | Never evaluates risk or skips schema validation. |
| **2** | `ResearchRetrievalAgent` | Fetches grounded snippets from offline fixtures or live **Tavily Search** (`TAVILY_API_KEY`). | Bounded 3-attempt exponential backoff; preserves source URLs & evidence age. |
| **3** | `RiskCodeAnalystAgent` | Produces structured JSON analysis offline or via **Google Gemini** (`GEMINI_API_KEY`). | Locked to `ANALYST_JSON_SCHEMA`; prohibited from issuing final auto-approval. |
| **4** | `ReconciliationCriticAgent` | Checks JSON schema, verbatim citation grounding, `abs(reported - ledger) <= 0.01`, staleness `<= 48h`, and confidence `>= 0.75`. | Deterministic Python enforcement—LLM cannot override critic failures. |
| **5** | `ApprovalSinkAgent` | Routes clean items to `AUTO_APPROVED_SINK` (24h SLA) or escalates breaches to `HITL_ESCALATION_QUEUE` (2h/4h SLA). | Routes domain-specific reviewers (`Lead Risk Engineer`, `Finance Controller`, `Senior Credit Analyst`). |

---

## 3. Production Failure Modes & Mitigations

| Failure Mode | Trigger Example | Detection & Deterministic Control |
| :--- | :--- | :--- |
| **LLM Hallucination / Fabricated Quote** | Gemini paraphrases or invents a non-existent audit finding or URL. | `ReconciliationCriticAgent` verifies verbatim substring `cited_evidence` inside `ResearchBundle.evidence_snippets` (`UNGROUNDED_CITATION` -> `HITL_ESCALATION_QUEUE`, 2h SLA). |
| **Arithmetic / Ledger Drift** | LLM mis-sums invoice line items or overlooks an unverified surcharge (`INV-8849`: `12,450.00` gap). | Explicit float arithmetic check `abs(reported_sum - ledger_expected_total) <= 0.01` forces `RECONCILIATION_MISMATCH` escalation regardless of confidence score. |
| **Tool / API Timeout or 429** | Transient Tavily Search or Gemini REST HTTP failure. | `_execute_with_retry` runs up to `3` attempts with exponential backoff (`0.25s * 2^attempt`); exhausted failures emit logged `FAILED` traces and escalate to HITL rather than dropping tasks silently. |
| **Stale or Conflicting Evidence** | Wire rumor aged `72.0h` (`> 48.0h` policy cap) or ambiguous text (`confidence = 0.58`). | `freshness_passed` (`<= 48.0h`) and `confidence_passed` (`>= 0.75`) block auto-approval (`STALE_EVIDENCE`, `LOW_CONFIDENCE`). |

---

## 4. Audit Trail & Governance Controls

- **Immutable Handoff Traceability (`data/agent_handoff_traces.csv`):** Logs every `trace_id`, `step_order`, `agent_name`, `status` (`OK`, `RETRY_RECOVERED`, `FLAGGED`, `ESCALATED`, `FAILED`), retry count, and millisecond latency.
- **No Unattended Privilege Escalation:** Even when `confidence_score >= 0.90`, `HIGH` or `CRITICAL` risks (e.g., hardcoded secret or bypassed DPD override in `PR-149`) route strictly to `HITL_ESCALATION_QUEUE`.
- **n8n Production Portability (`workflows/n8n_multi_branch_risk_workflow.json`):** Mirrors the Python orchestrator using Google Sheets intake/sinks, Tavily HTTP (`$env.TAVILY_API_KEY`), Gemini HTTP (`$env.GEMINI_API_KEY`), and an inline JS critic validator.
