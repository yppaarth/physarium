# P2: Request timeline CLI

The `p2-trace` command reads JSON Lines files containing ABCA-style TaskEvents
and structured gateway/runtime logs. It starts from a task or session ID, joins
additional records through shared task, session, request, correlation, trace,
and span IDs, filters to an inclusive time window, and prints a timestamped
timeline. Rows that joined without repeating the requested ID are marked
`[MISSING task_id]` or `[MISSING session_id]`.

```sh
p2-trace task-42 --kind task_id \
  --start 2026-12-01T10:00:00Z --end 2026-12-01T10:05:00Z \
  --input task-events.jsonl --input gateway-logs.jsonl
```

Run from the repository without installing the entry point:

```sh
python -m p2_request_tracing.cli session-7 --kind session_id \
  --start 2026-12-01T10:00:00Z --end 2026-12-01T10:05:00Z \
  --input p2_request_tracing/examples/task_events.jsonl \
  --input p2_request_tracing/examples/gateway_logs.jsonl
```

Example fixtures live under `examples/`. The join is intentionally best-effort:
it only finds a hop if at least one supported ID connects it to the selected
timeline. A missing-ID marker makes the gap visible; it cannot infer a missing
link from timestamps alone.
