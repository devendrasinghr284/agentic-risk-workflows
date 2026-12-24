"""Offline automated pytest suite for agentic-risk-workflows."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from src.agent_workflow_orchestrator import (
    DEFAULT_WORKFLOW_TASKS,
    AnalystDraft,
    ApprovalSinkAgent,
    IntakeContext,
    OrchestratorConfig,
    ReconciliationCriticAgent,
    ResearchBundle,
    RetryPolicy,
    main,
    resolve_execution_flags,
    run_agent_workflows,
)


REPO_ROOT = Path(__file__).resolve().parent.parent
N8N_WORKFLOW_PATH = REPO_ROOT / "workflows" / "n8n_multi_branch_risk_workflow.json"
ORCHESTRATOR_PATH = REPO_ROOT / "src" / "agent_workflow_orchestrator.py"


def test_offline_determinism_and_no_openai_references(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)

    use_gemini, use_tavily, label = resolve_execution_flags("auto")
    assert (use_gemini, use_tavily, label) == (False, False, "offline")

    src_text = ORCHESTRATOR_PATH.read_text(encoding="utf-8").lower()
    assert "openai" not in src_text

    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    res_a = run_agent_workflows(mode="auto", output_dir=dir_a)
    res_b = run_agent_workflows(mode="offline", output_dir=dir_b)

    assert res_a["decisions"] == res_b["decisions"]
    assert res_a["traces"] == res_b["traces"]
    for filename in (
        "workflow_tasks.json",
        "agent_handoff_traces.csv",
        "workflow_decisions.json",
        "workflow_audit_summary.json",
    ):
        assert (dir_a / filename).read_text(encoding="utf-8") == (dir_b / filename).read_text(encoding="utf-8")


def test_handoff_chain_reconciliation_and_routing() -> None:
    result = run_agent_workflows(mode="offline", output_dir=None)
    decisions = {d["task_id"]: d for d in result["decisions"]}
    metrics = result["audit_summary"]["metrics"]

    assert len(decisions) == 6
    assert len(result["traces"]) == 30  # 6 tasks x 5 specialized agents

    for task in DEFAULT_WORKFLOW_TASKS:
        task_traces = [t for t in result["traces"] if t["task_id"] == task.task_id]
        assert [t["step_order"] for t in task_traces] == [1, 2, 3, 4, 5]
        assert [t["agent_name"] for t in task_traces] == [
            "IntakeRouterAgent",
            "ResearchRetrievalAgent",
            "RiskCodeAnalystAgent",
            "ReconciliationCriticAgent",
            "ApprovalSinkAgent",
        ]

    assert decisions["WF-2026-001"]["final_status"] == "AUTO_APPROVED_SINK"
    assert decisions["WF-2026-002"]["final_status"] == "HITL_ESCALATION_QUEUE"
    assert decisions["WF-2026-002"]["risk_level"] == "CRITICAL"

    assert decisions["WF-2026-003"]["final_status"] == "AUTO_APPROVED_SINK"
    assert decisions["WF-2026-003"]["reconciliation_passed"] is True
    assert decisions["WF-2026-003"]["balance_variance"] == 0.0

    assert decisions["WF-2026-004"]["final_status"] == "HITL_ESCALATION_QUEUE"
    assert decisions["WF-2026-004"]["reconciliation_passed"] is False
    assert decisions["WF-2026-004"]["balance_variance"] == pytest.approx(12450.0)

    assert decisions["WF-2026-005"]["final_status"] == "AUTO_APPROVED_SINK"
    assert decisions["WF-2026-006"]["final_status"] == "HITL_ESCALATION_QUEUE"
    assert "LOW_CONFIDENCE" in decisions["WF-2026-006"]["escalation_reasons"]
    assert "STALE_EVIDENCE" in decisions["WF-2026-006"]["escalation_reasons"]

    assert metrics["task_completion_rate"] == 1.0
    assert metrics["reconciliation_accuracy"] == 1.0
    assert metrics["routing_accuracy"] == 1.0
    assert metrics["auto_approved_count"] == 3
    assert metrics["hitl_escalated_count"] == 3


def test_critic_guardrails_schema_reconciliation_and_low_confidence() -> None:
    cfg = OrchestratorConfig(confidence_threshold=0.75, reconciliation_tolerance=0.01)
    critic = ReconciliationCriticAgent(cfg)
    sink = ApprovalSinkAgent()
    task = DEFAULT_WORKFLOW_TASKS[2]  # EXPENSE_RECONCILIATION
    intake = IntakeContext(
        trace_id="TRC-UNIT",
        task_id=task.task_id,
        domain="EXPENSE_RECONCILIATION",
        title=task.title,
        search_query="test",
        requires_balance_reconciliation=True,
    )
    research = ResearchBundle(
        trace_id="TRC-UNIT",
        retrieval_source="offline-fixture",
        evidence_snippets=("GL Settlement Batch INV-8821 verified against bank advice for INR 148520.00.",),
        source_urls=("internal://erp",),
        evidence_age_hours=2.0,
        attempts=1,
        latency_ms=0.2,
    )

    # 1. Malformed JSON rejected by critic.
    bad_json_draft = AnalystDraft("TRC-UNIT", "test", "{broken-json", 1, 50, 1.0)
    verdict_bad = critic.run(intake, research, bad_json_draft)
    assert verdict_bad.schema_valid is False
    assert verdict_bad.guardrail_passed is False
    assert sink.run(task, intake, research, bad_json_draft, verdict_bad).final_status == "HITL_ESCALATION_QUEUE"

    # 2. Ungrounded citation rejected even if numbers match.
    ungrounded_payload = {
        "risk_level": "LOW",
        "confidence_score": 0.95,
        "findings": ["Reconciled"],
        "reported_sum": 148520.0,
        "ledger_expected_total": 148520.0,
        "cited_evidence": "Fabricated bank memo that does not exist in retrieved evidence.",
        "recommended_action": "Approve",
    }
    ungrounded_draft = AnalystDraft("TRC-UNIT", "test", json.dumps(ungrounded_payload), 1, 80, 1.0)
    verdict_ungrounded = critic.run(intake, research, ungrounded_draft)
    assert verdict_ungrounded.citation_grounded is False
    assert "UNGROUNDED_CITATION" in verdict_ungrounded.violations
    assert sink.run(task, intake, research, ungrounded_draft, verdict_ungrounded).final_status == "HITL_ESCALATION_QUEUE"

    # 3. Balance mismatch escalates even with 0.99 confidence.
    mismatch_payload = dict(
        ungrounded_payload,
        reported_sum=149000.0,
        cited_evidence="GL Settlement Batch INV-8821 verified against bank advice for INR 148520.00.",
    )
    mismatch_draft = AnalystDraft("TRC-UNIT", "test", json.dumps(mismatch_payload), 1, 80, 1.0)
    verdict_mismatch = critic.run(intake, research, mismatch_draft)
    assert verdict_mismatch.reconciliation_passed is False
    assert verdict_mismatch.balance_variance == pytest.approx(480.0)
    assert sink.run(task, intake, research, mismatch_draft, verdict_mismatch).final_status == "HITL_ESCALATION_QUEUE"

    # 4. Low confidence (< 0.75) on LOW risk still escalates to HITL.
    low_conf_payload = dict(
        ungrounded_payload,
        confidence_score=0.62,
        cited_evidence="GL Settlement Batch INV-8821 verified against bank advice for INR 148520.00.",
    )
    low_conf_draft = AnalystDraft("TRC-UNIT", "test", json.dumps(low_conf_payload), 1, 80, 1.0)
    verdict_low_conf = critic.run(intake, research, low_conf_draft)
    assert verdict_low_conf.confidence_passed is False
    decision_low_conf = sink.run(task, intake, research, low_conf_draft, verdict_low_conf)
    assert decision_low_conf.final_status == "HITL_ESCALATION_QUEUE"
    assert decision_low_conf.sla_hours == 4


def test_retry_backoff_and_mocked_live_gemini_tavily(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="GEMINI_API_KEY"):
        resolve_execution_flags("live")

    monkeypatch.setenv("GEMINI_API_KEY", "dummy-gemini-env")
    monkeypatch.setenv("TAVILY_API_KEY", "dummy-tavily-env")
    assert resolve_execution_flags("auto") == (True, True, "live-hybrid")

    sleep_calls: list[float] = []
    tavily_calls = {"count": 0}

    def flaky_tavily(api_key: str, query: str) -> dict[str, object]:
        assert api_key == "dummy-tavily-env"
        tavily_calls["count"] += 1
        if tavily_calls["count"] == 1:
            raise RuntimeError("Transient 429 rate limit")
        return {
            "answer": "Verified Tavily answer: Kaveri FinServe NBFC maintains 1.38x DSCR and adequate liquidity.",
            "results": [{"url": "https://example.invalid/credit-note", "content": "DSCR verified at 1.38x."}],
        }

    def fake_gemini(model: str, api_key: str, prompt: str) -> str:
        assert api_key == "dummy-gemini-env"
        assert "gemini" in model
        return json.dumps(
            {
                "risk_level": "MEDIUM",
                "confidence_score": 0.91,
                "findings": ["Tavily verified DSCR 1.38x."],
                "reported_sum": 0.0,
                "ledger_expected_total": 0.0,
                "cited_evidence": "Verified Tavily answer: Kaveri FinServe NBFC maintains 1.38x DSCR and adequate liquidity.",
                "recommended_action": "Approve watchlist digest.",
            }
        )

    cfg = OrchestratorConfig(retry_policy=RetryPolicy(max_attempts=3, base_backoff_sec=0.25, backoff_multiplier=2.0))
    res = run_agent_workflows(
        tasks=(DEFAULT_WORKFLOW_TASKS[4],),
        mode="live",
        config=cfg,
        output_dir=None,
        tavily_transport=flaky_tavily,
        gemini_transport=fake_gemini,
        sleep_fn=sleep_calls.append,
    )

    assert tavily_calls["count"] == 2
    assert sleep_calls == [0.25]
    assert res["traces"][1]["status"] == "RETRY_RECOVERED"
    assert res["traces"][1]["attempts"] == 2
    assert res["decisions"][0]["final_status"] == "AUTO_APPROVED_SINK"


def test_n8n_workflow_blueprint_structure() -> None:
    raw = N8N_WORKFLOW_PATH.read_text(encoding="utf-8")
    assert "openai" not in raw.lower()
    assert "$env.TAVILY_API_KEY" in raw
    assert "$env.GEMINI_API_KEY" in raw

    workflow = json.loads(raw)
    node_names = {node["name"] for node in workflow["nodes"]}
    assert "Google Sheets Intake Trigger" in node_names
    assert "Domain Multi-Branch Router" in node_names
    assert "Research Agent (Tavily Search)" in node_names
    assert "Risk & Code Analyst (Google Gemini)" in node_names
    assert "Reconciliation & QA Validator" in node_names
    assert "Google Sheets Auto-Approved Update" in node_names
    assert "Google Sheets HITL Escalation Sink" in node_names


def test_cli_and_data_exports(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)

    exit_code = main(["--mode", "offline", "--output-dir", str(tmp_path)])
    assert exit_code == 0

    stdout = capsys.readouterr().out
    assert "MULTI-AGENT FINANCIAL & RISK WORKFLOWS" in stdout
    assert stdout.isascii()

    for fname in (
        "workflow_tasks.json",
        "agent_handoff_traces.csv",
        "workflow_decisions.json",
        "workflow_audit_summary.json",
    ):
        target = tmp_path / fname
        assert target.exists() and target.stat().st_size > 0

    with (tmp_path / "agent_handoff_traces.csv").open("r", encoding="utf-8", newline="") as handle:
        traces = list(csv.DictReader(handle))
    assert len(traces) == 30
