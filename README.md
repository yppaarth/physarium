# Agent Platform Extensions

Standalone implementations and experiments for the coding-agent platform take-home. The cloned `abca/` and `agentic-platform/` projects next to this repository are read-only references; this project does not modify or include them.

## Task areas

- `e1_task_dependencies/` — task dependency behavior.
- `e5_human_approval/` — human approval behavior.
- `p2_request_tracing/` — JSONL timeline CLI joining task/session events and gateway logs.
- `j1_dependency_tests/` — dependency-focused tests and examples.
- `notes/` — design notes.

## Development

Requires Python 3.12. Install the test extra and run pytest with:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest
```

