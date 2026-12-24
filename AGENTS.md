# AGENTS.md — Repository Invariants & Multi-Agent Guardrails

This file defines non-negotiable engineering, security, and orchestration invariants for **`agentic-risk-workflows` (Multi-Agent Financial & Risk Workflows)**.

## 1. Synthetic Fixtures & Zero Hardcoded Secrets
- **Synthetic Fixtures Only:** All workflow tasks, code snippets, invoice/ledger line items, portfolio alerts, and retrieved snippets in `src/`, `workflows/`, and `data/` MUST be 100% synthetic. Never commit real customer PII, proprietary ledgers, or confidential source code.
- **Strictly Gemini & Tavily via Environment Variables:**
  - Optional live LLM synthesis MUST target **Google Gemini** via `GEMINI_API_KEY` environment variable only.
  - Optional live search retrieval MUST target **Tavily Search** via `TAVILY_API_KEY` environment variable only.
  - **NEVER** import or reference OpenAI SDKs or `OPENAI_API_KEY`.
  - **NEVER** hardcode API keys, OAuth tokens, or webhook URLs anywhere in code, n8n workflows, docs, or tests.

## 2. Offline Determinism & Zero-Network CI Mandate
- **Offline Mock Default:** `src/agent_workflow_orchestrator.py` MUST default to deterministic offline execution when `GEMINI_API_KEY` or `TAVILY_API_KEY` is absent (or when `--mode offline` is passed), requiring zero external network calls and zero third-party runtime dependencies beyond Python 3.11+ standard library.
- **Deterministic Audit Exports:** Repeated offline runs MUST produce byte-identical JSON and CSV outputs in `data/` (stable task/trace ordering and fixed `as_of_date = "2026-12-31"`).
- **Offline Pytest Suite:** All tests in `tests/test_agent_orchestrator.py` MUST execute 100% offline using mocked transports for Gemini/Tavily adapter tests.

## 3. Handoff, Reconciliation & Escalation Invariants
- **5-Stage Handoff Chain:** Every task MUST execute cleanly through `IntakeRouterAgent -> ResearchRetrievalAgent -> RiskCodeAnalystAgent -> ReconciliationCriticAgent -> ApprovalSinkAgent` with explicit logged `HandoffTrace` entries.
- **Financial Reconciliation Tolerance:** `EXPENSE_RECONCILIATION` tasks with `abs(reported_sum - ledger_expected_total) > tolerance` (`0.01`) MUST fail reconciliation and route to `HITL_ESCALATION_QUEUE`.
- **Confidence & Risk Escalation:** Any task with `confidence_score < 0.75`, `risk_level in {"HIGH", "CRITICAL"}`, stale evidence, or ungrounded citation MUST route to `HITL_ESCALATION_QUEUE` (never `AUTO_APPROVED_SINK`).
- **Retry/Backoff Safety:** Transient tool failures MUST retry up to `max_attempts` with bounded exponential backoff before failing cleanly to escalation.

## 4. Cross-Platform Safety & Required Verification
- Terminal stdout summaries MUST use pure ASCII (`cp1252` + `UTF-8` safe).
- Before committing or pushing any change, run and verify offline:
  ```bash
  python src/agent_workflow_orchestrator.py
  pytest -q
  ```
