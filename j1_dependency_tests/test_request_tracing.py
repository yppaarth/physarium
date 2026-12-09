"""CLI tests over fake ABCA-style task events and gateway logs."""

from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "p2_request_tracing" / "examples"


def run_cli(*args):
    return subprocess.run(
        [sys.executable, "-m", "p2_request_tracing.cli", *args],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def common_args(identity, kind):
    return (
        identity,
        "--kind",
        kind,
        "--start",
        "2026-12-01T10:00:00Z",
        "--end",
        "2026-12-01T10:00:07Z",
        "--input",
        str(EXAMPLES / "task_events.jsonl"),
        "--input",
        str(EXAMPLES / "gateway_logs.jsonl"),
    )


def test_task_id_reconstructs_timeline_and_flags_hops_missing_task_id():
    output = run_cli(*common_args("task-42", "task_id"))

    assert "request task_created" in output
    assert "request session_started" in output
    assert "gateway model_request (llm_gateway, claude-sonnet)" in output
    assert "gateway memory_search" in output
    assert "tool agent_tool_call (read_file)" in output
    assert "cost agent_cost_update (cost_usd=0.0042, input_tokens=120, output_tokens=33)" in output
    assert "version runtime_version (agent_version=0.8.1, commit_sha=abc1234) [MISSING task_id]" in output
    assert "outside-window" not in output
    assert "req-other" not in output


def test_session_id_reconstructs_task_events_through_session_started():
    output = run_cli(*common_args("session-7", "session_id"))

    assert "Timeline for session_id=session-7" in output
    assert "task_created [MISSING session_id]" in output
    assert "task_id=task-42" in output
