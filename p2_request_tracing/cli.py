"""Build a best-effort timeline from JSONL task events and service logs."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Iterable


LINK_IDS = (
    "task_id",
    "session_id",
    "request_id",
    "correlation_id",
    "trace_id",
    "span_id",
    "parent_span_id",
)
VERSION_FIELDS = (
    "version",
    "agent_version",
    "model_version",
    "code_sha",
    "commit_sha",
    "head_sha",
)


@dataclass(frozen=True)
class Record:
    source: str
    line: int
    data: dict[str, Any]
    timestamp: datetime

    @property
    def ids(self) -> dict[str, str]:
        values: dict[str, str] = {}
        nested = self.data.get("metadata")
        for key in LINK_IDS:
            value = self.data.get(key)
            if value is None and isinstance(nested, dict):
                value = nested.get(key)
            if value is not None and str(value):
                values[key] = str(value)
        return values


def parse_timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("record is missing an ISO timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def read_jsonl(paths: Iterable[Path], start: datetime, end: datetime) -> list[Record]:
    records: list[Record] = []
    for path in paths:
        with path.open(encoding="utf-8") as stream:
            for line_number, raw in enumerate(stream, 1):
                if not raw.strip():
                    continue
                try:
                    data = json.loads(raw)
                    if not isinstance(data, dict):
                        raise ValueError("JSONL rows must be objects")
                    timestamp = parse_timestamp(data.get("timestamp"))
                except (json.JSONDecodeError, ValueError) as exc:
                    raise ValueError(f"{path}:{line_number}: {exc}") from exc
                if start <= timestamp <= end:
                    records.append(Record(str(path), line_number, data, timestamp))
    return records


def reconstruct(records: list[Record], query_id: str, id_kind: str) -> list[Record]:
    """Select records connected through shared task/session/request/trace IDs."""
    selected: set[int] = set()
    known_ids = {query_id}
    changed = True
    while changed:
        changed = False
        for index, record in enumerate(records):
            if index in selected:
                continue
            if not selected:
                shared = {query_id} if record.ids.get(id_kind) == query_id else set()
            else:
                shared = set(record.ids.values()) & known_ids
            if shared:
                selected.add(index)
                known_ids.update(record.ids.values())
                changed = True
    return sorted((records[index] for index in selected), key=lambda r: (r.timestamp, r.line))


def classify(record: Record) -> str:
    data = record.data
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    event_type = str(data.get("event_type", data.get("event", data.get("message", ""))))
    combined = f"{event_type} {data.get('service', '')}".lower()
    if any(field in data or field in metadata for field in VERSION_FIELDS) or "version" in combined:
        return "version"
    if "tool" in combined or "tool_name" in data or "tool_name" in metadata:
        return "tool"
    if "gateway" in combined or "model_id" in data or "model" in data:
        return "gateway"
    if any(field in data or field in metadata for field in ("cost_usd", "input_tokens", "output_tokens")) or "cost" in combined:
        return "cost"
    return "request"


def describe(record: Record) -> str:
    data = record.data
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    fields = {**metadata, **data}
    category = classify(record)
    label = str(data.get("event_type", data.get("event", data.get("message", category))))
    details: list[str] = []
    if category == "gateway":
        details.extend(str(fields[key]) for key in ("service", "model", "model_id", "operation") if fields.get(key) is not None)
    if category == "tool":
        details.extend(str(fields[key]) for key in ("tool_name", "name", "is_error") if fields.get(key) is not None)
    if category == "cost":
        details.extend(f"{key}={fields[key]}" for key in ("cost_usd", "input_tokens", "output_tokens") if fields.get(key) is not None)
    if category == "version":
        details.extend(f"{key}={fields[key]}" for key in VERSION_FIELDS if fields.get(key) is not None)
    suffix = f" ({', '.join(details)})" if details else ""
    return f"{category} {label}{suffix}"


def render(records: list[Record], query_id: str, id_kind: str) -> str:
    lines = [f"Timeline for {id_kind}={query_id}"]
    if not records:
        lines.append("No matching records in the selected time window.")
        return "\n".join(lines)
    for record in records:
        missing = f" [MISSING {id_kind}]" if record.ids.get(id_kind) != query_id else ""
        ids = ", ".join(f"{key}={value}" for key, value in record.ids.items())
        id_suffix = f" [ids: {ids}]" if ids else ""
        stamp = record.timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        lines.append(f"{stamp} {describe(record)}{missing}{id_suffix}  [{record.source}:{record.line}]")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("identity", help="task ID or session ID to trace")
    parser.add_argument("--kind", choices=("task_id", "session_id"), required=True)
    parser.add_argument("--start", required=True, help="inclusive ISO timestamp")
    parser.add_argument("--end", required=True, help="inclusive ISO timestamp")
    parser.add_argument("--input", type=Path, action="append", required=True, help="JSONL event or log file; repeatable")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        start, end = parse_timestamp(args.start), parse_timestamp(args.end)
        if start > end:
            raise ValueError("--start must be before or equal to --end")
        records = read_jsonl(args.input, start, end)
        timeline = reconstruct(records, args.identity, args.kind)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(render(timeline, args.identity, args.kind))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
