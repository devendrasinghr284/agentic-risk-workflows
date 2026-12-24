# Multi-Agent Financial & Risk Workflows (`agentic-risk-workflows`)

An end-to-end, deterministic **Agentic AI & Financial Risk Orchestration** repository demonstrating a **5-stage multi-agent state machine** and an importable **n8n multi-branch workflow** across **Code Validation**, **Expense/Receipt Reconciliation**, and **Portfolio Intelligence**—with strict **Google Gemini (`GEMINI_API_KEY`)** and **Tavily Search (`TAVILY_API_KEY`)** integration hooks, deterministic offline mock execution, arithmetic reconciliation checks, and Human-in-the-Loop (HITL) escalation routing.

**Author:** Devendra Singh Rajawat ([GitHub: `devendrasinghr284`](https://github.com/devendrasinghr284))  
**Practice:** Pinkraj Dev Consultancy Services Pvt. Ltd.  
**License:** [MIT](LICENSE)

---

## 1. Multi-Agent State Machine Architecture

```mermaid
flowchart LR
    A["1. IntakeRouterAgent<br/>Domain Validation & Trace ID"] --> B["2. ResearchRetrievalAgent<br/>Offline Fixtures OR Tavily Search<br/>(Retry + Exp Backoff)"]
    B --> C["3. RiskCodeAnalystAgent<br/>Offline Rules OR Google Gemini 2.5 Flash<br/>(Structured JSON Schema)"]
    C --> D{"4. ReconciliationCriticAgent<br/>Schema, Citation Grounding,<br/>Balance <= 0.01, Age <= 48h, Conf >= 0.75"}
    D -- "All Checks PASS & Risk LOW/MEDIUM" --> E["5A. ApprovalSinkAgent<br/>AUTO_APPROVED_SINK (24h SLA)"]
    D -- "Mismatch / Low Conf / Stale / High Risk" --> F["5B. ApprovalSinkAgent<br/>HITL_ESCALATION_QUEUE (2h-4h SLA)"]
    E --> G["Audit Exports (data/)<br/>Handoff Traces & Decisions"]
    F --> G
```

### n8n Multi-Branch Blueprint (`workflows/n8n_multi_branch_risk_workflow.json`)

```mermaid
flowchart LR
    N1["Google Sheets Trigger<br/>(Risk_Intake_Queue)"] --> N2["Intake Router & Trace Builder"]
    N2 --> N3["Switch by Domain<br/>(CODE / EXPENSE / PORTFOLIO)"]
    N3 --> N4["HTTP Request: Tavily Search<br/>($env.TAVILY_API_KEY)"]
    N4 --> N5["HTTP Request: Google Gemini<br/>($env.GEMINI_API_KEY)"]
    N5 --> N6["Code Validator:<br/>Schema, Citation & Balance Check"]
    N6 --> N7{"IF Auto-Approved"}
    N7 -- "True" --> N8["Google Sheets:<br/>AUTO_APPROVED_SINK"]
    N7 -- "False" --> N9["Google Sheets:<br/>HITL_ESCALATION_QUEUE"]
```

---

## 2. Repository Structure

```text
agentic-risk-workflows/
├── .github/workflows/ci.yml                   # Python 3.11 CI: offline run + pytest -q
├── AGENTS.md                                  # Invariants: synthetic fixtures, Gemini/Tavily env vars only, offline CI
├── LICENSE                                    # MIT License
├── README.md                                  # Architecture, setup, verified run summary & links
├── pyproject.toml                             # Package metadata & pytest config
├── requirements.txt                           # Test dependency (pytest) + optional live SDK notes
├── workflows/
│   └── n8n_multi_branch_risk_workflow.json    # Importable n8n workflow (Sheets -> Tavily -> Gemini -> Critic -> Sheets)
├── docs/
│   ├── case-brief.md                          # Agent roles, boundaries, failure modes & governance audit trail
│   └── agent-evaluation-rubric.md             # Task completion, reconciliation accuracy, guardrail & budget gates
├── src/
│   ├── __init__.py
│   └── agent_workflow_orchestrator.py         # 5-agent orchestrator, retry/backoff, reconciliation critic & CLI
├── data/                                      # Deterministic offline audit logs & decisions
│   ├── workflow_tasks.json
│   ├── agent_handoff_traces.csv
│   ├── workflow_decisions.json
│   └── workflow_audit_summary.json
└── tests/
    └── test_agent_orchestrator.py             # Offline determinism, critic checks, retry/backoff & n8n validation tests
```

---

## 3. Setup & Execution

### 1. Offline Deterministic Execution (Default & CI Mode — Zero External Installs)
Runs completely offline using the Python 3.11+ standard library with zero API keys or network calls:
```bash
python src/agent_workflow_orchestrator.py
```

### 2. Automated Verification (`pytest`)
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate

pip install -r requirements.txt
python src/agent_workflow_orchestrator.py --mode offline
pytest -q
```

### 3. Optional Live Google Gemini & Tavily Integration
Strictly reads `GEMINI_API_KEY` and `TAVILY_API_KEY` from environment variables (never OpenAI SDKs or hardcoded keys). Built-in standard-library `urllib` REST clients work even without installing extra SDKs, or you can optionally install `google-genai` and `tavily-python`:
```powershell
# Windows PowerShell
$env:GEMINI_API_KEY="your-gemini-api-key"
$env:TAVILY_API_KEY="your-tavily-api-key"
python src/agent_workflow_orchestrator.py --mode live --model gemini-2.5-flash
```

### 4. Importing the n8n Workflow
1. Open n8n and import [workflows/n8n_multi_branch_risk_workflow.json](workflows/n8n_multi_branch_risk_workflow.json).
2. Configure `TAVILY_API_KEY` and `GEMINI_API_KEY` in n8n environment variables, connect your Google Sheets credential, and replace `YOUR_GOOGLE_SHEET_ID` with your spreadsheet ID.

---

## 4. Sample Multi-Agent Run Summary (`As-Of: 2026-12-31`, `Mode: offline`)

Summary Telemetry (`data/workflow_audit_summary.json`):
- **Tasks Executed:** `6` (`30` logged agent handoff steps across 5 agents) | **Task Completion Rate:** `100.0%`
- **Auto-Approved Sink:** `3` | **HITL Escalation Queue:** `3`
- **Guardrail Pass Rate:** `100.0%` | **Reconciliation Accuracy:** `100.0%` | **Routing Accuracy:** `100.0%`
- **Estimated Token Usage:** `1,032` total (`100.0%` within `4,000` token/task budget & `5,000 ms` latency budget)

| Task ID | Domain | Risk | Conf | Reconciliation | Final Sink Status (SLA) | Trigger / Escalation Reason |
| :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| `WF-2026-001` | `CODE_VALIDATION` | `LOW` | 0.95 | `PASS` (`0.00`) | `AUTO_APPROVED_SINK` (24h) | `NONE` (PR #142 passed deterministic & security checks) |
| `WF-2026-002` | `CODE_VALIDATION` | `CRITICAL` | 0.96 | `PASS` (`0.00`) | `HITL_ESCALATION_QUEUE` (2h) | `ELEVATED_RISK:CRITICAL` (Hardcoded key, `random.random()`, DPD bypass) |
| `WF-2026-003` | `EXPENSE_RECONCILIATION` | `LOW` | 0.93 | `PASS` (`0.00`) | `AUTO_APPROVED_SINK` (24h) | `NONE` (`INV-8821` matched GL `INR 148,520.00`) |
| `WF-2026-004` | `EXPENSE_RECONCILIATION` | `HIGH` | 0.92 | `FAIL` (`12,450.00`) | `HITL_ESCALATION_QUEUE` (2h) | `RECONCILIATION_MISMATCH:12450.00; ELEVATED_RISK:HIGH` |
| `WF-2026-005` | `PORTFOLIO_INTELLIGENCE` | `MEDIUM` | 0.88 | `PASS` (`0.00`) | `AUTO_APPROVED_SINK` (24h) | `NONE` (Grounded NBFC DSCR surveillance memo) |
| `WF-2026-006` | `PORTFOLIO_INTELLIGENCE` | `MEDIUM` | 0.58 | `PASS` (`0.00`) | `HITL_ESCALATION_QUEUE` (4h) | `STALE_EVIDENCE:72.0h; LOW_CONFIDENCE:0.58` |

---

## 5. Workflows, Documentation & Test Links
- [n8n Multi-Branch Risk Workflow](workflows/n8n_multi_branch_risk_workflow.json) — Importable workflow blueprint connecting Google Sheets, Tavily Search, Google Gemini, QA Critic, and escalation sinks.
- [Executive Case Brief](docs/case-brief.md) — Agent separation of concerns, failure mode controls (hallucinations, API timeouts, stale data), and audit trail notes.
- [Agent Evaluation Rubric](docs/agent-evaluation-rubric.md) — Quantitative gates for completion, reconciliation accuracy, guardrail catch rate, and latency/token budgets.
- [Multi-Agent Orchestrator](src/agent_workflow_orchestrator.py) — Python state machine, retry/backoff policy, critic checks, and audit exports.
- [Automated Pytest Suite](tests/test_agent_orchestrator.py) — Offline unit, reconciliation, retry/backoff, mocked live adapter, and n8n workflow validation tests.
- [Repository Invariants (`AGENTS.md`)](AGENTS.md) & [CI Workflow (`.github/workflows/ci.yml`)](.github/workflows/ci.yml).
