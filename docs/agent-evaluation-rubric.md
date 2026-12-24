# Multi-Agent Evaluation Rubric & Production Release Gates

**Author:** Devendra Singh Rajawat (`devendrasinghr284`)  
**Practice:** Pinkraj Dev Consultancy Services Pvt. Ltd.  
**Scope:** Multi-Agent Orchestrator & n8n Risk Workflow Evaluation (`agentic-risk-workflows`)

---

## 1. Release Gate Summary

| Metric | Definition | Release Gate Target | Verified Offline Baseline |
| :--- | :--- | :--- | :--- |
| **Task Completion Rate** | Share of intake tasks reaching terminal sink (`AUTO_APPROVED_SINK` or `HITL_ESCALATION_QUEUE`) without unhandled exceptions | **`100%`** | `100%` (`6 / 6` tasks) |
| **Routing & Escalation Accuracy** | Share matching expected `AUTO_APPROVED_SINK` vs `HITL_ESCALATION_QUEUE` | **`>= 95%` (Target: `100%`)** | `100%` (`6 / 6` tasks) |
| **Expense Reconciliation Accuracy** | Share of `EXPENSE_RECONCILIATION` tasks correctly passing balanced batches & catching `> 0.01` variances | **`100%`** | `100%` (`INV-8821` pass, `INV-8849` catch) |
| **Guardrail & Citation Catch Rate** | Share of malformed JSON, ungrounded citations, stale evidence, and low-confidence outputs flagged before sink | **`100%`** | `100%` verified via unit tests |
| **Token Budget Compliance** | Share of tasks consuming `<= 4,000` estimated tokens per task (`OrchestratorConfig.token_budget_per_task`) | **`>= 99%`** | `100%` |
| **Latency Budget Compliance** | Share of tasks finishing retrieval + synthesis within `5,000 ms` (`OrchestratorConfig.latency_budget_ms`) | **`>= 95%`** | `100%` (offline) |

---

## 2. Per-Agent Evaluation Checklist

### A. `IntakeRouterAgent` & `ResearchRetrievalAgent`
- [ ] Rejects invalid/unsupported workflow domains early with explicit `ValueError`.
- [ ] Preserves deterministic `TRC-<task_id>` trace lineage across all 5 steps.
- [ ] Executes bounded exponential-backoff retries (`max_attempts = 3`) on transient Tavily failures and logs `RETRY_RECOVERED` in `agent_handoff_traces.csv`.

### B. `RiskCodeAnalystAgent`
- [ ] Never uses OpenAI SDKs or hardcoded keys; activates Gemini strictly from `GEMINI_API_KEY`.
- [ ] Enforces `ANALYST_JSON_SCHEMA` (`risk_level`, `confidence_score`, `findings`, `reported_sum`, `ledger_expected_total`, `cited_evidence`, `recommended_action`).
- [ ] Detects hardcoded keys (`AIza...`, `API_KEY = ...`), unseeded `random.random()`, and removed DPD overrides in `CODE_VALIDATION` snippets.

### C. `ReconciliationCriticAgent` & `ApprovalSinkAgent`
- [ ] Quarantines malformed JSON (`INVALID_JSON`) or ungrounded citations (`UNGROUNDED_CITATION`) to `HITL_ESCALATION_QUEUE` (`2h` SLA).
- [ ] Flags expense variances `> 0.01` (`RECONCILIATION_MISMATCH`) even if an LLM incorrectly reports high confidence.
- [ ] Escalates `confidence_score < 0.75` (`LOW_CONFIDENCE`) and stale evidence `> 48.0h` (`STALE_EVIDENCE`).
- [ ] Routes escalations to domain-matched reviewers (`Lead Risk Engineer`, `Finance Controller`, `Senior Credit Analyst`).
