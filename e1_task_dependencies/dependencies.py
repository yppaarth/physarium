"""DynamoDB-backed task dependency edges and single-worker release claims.

Task lifecycle rows live in the caller's task table. Dependency relationships
live separately in an edge table keyed by ``(child_task_id, parent_task_id)``.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from botocore.exceptions import ClientError

_GRAPH_REVISION_KEY = {
    "child_task_id": {"S": "__dependency_graph__"},
    "parent_task_id": {"S": "REVISION"},
}
_MAX_EDGE_WRITE_RETRIES = 3


class CompletionCriterion(StrEnum):
    """Parent milestone required before a dependent task can start."""

    PR_OPENED = "pr_opened"
    CHECKS_GREEN = "checks_green"
    MERGED = "merged"


class DependencyError(ValueError):
    """Invalid task or dependency operation."""


class DependencyCycleError(DependencyError):
    """An edge would make the dependency graph cyclic."""


@dataclass(frozen=True)
class ReleaseClaim:
    """A successful conditional claim and the branch inputs for the launcher."""

    task_id: str
    base_branch: str
    merge_branches: tuple[str, ...] = ()


class DependencyService:
    """Manage dependency edges and claim a task once its parents succeeded.

    Task items use ABCA's ``status``, ``branch_name``, and ``build_passed``
    fields. This standalone gate adds ``child_status`` and
    ``dependency_version`` to that task item for conditional release claims;
    the dependency edges themselves stay in ``edge_table``.
    """

    def __init__(
        self,
        dynamodb_client: Any,
        task_table: str,
        edge_table: str,
        default_branch: str = "main",
        completion_criterion: CompletionCriterion | str = CompletionCriterion.MERGED,
    ) -> None:
        self._ddb = dynamodb_client
        self._task_table = task_table
        self._edge_table = edge_table
        self._default_branch = default_branch
        self._completion_criterion = CompletionCriterion(completion_criterion)

    def add_dependency(self, child_task_id: str, parent_task_id: str) -> bool:
        """Add ``child depends on parent``; return False for an existing edge."""
        if not child_task_id or not parent_task_id:
            raise DependencyError("task IDs must be non-empty")
        if child_task_id == parent_task_id:
            raise DependencyCycleError("a task cannot depend on itself")

        edge_key = {
            "child_task_id": {"S": child_task_id},
            "parent_task_id": {"S": parent_task_id},
        }
        for _ in range(_MAX_EDGE_WRITE_RETRIES):
            graph_version = self._get_graph_version()
            if self._ddb.get_item(
                TableName=self._edge_table,
                Key=edge_key,
                ConsistentRead=True,
            ).get("Item"):
                return False

            child = self._get_task(child_task_id)
            parent = self._get_task(parent_task_id)
            if child is None or parent is None:
                raise DependencyError("child and parent tasks must already exist")
            if child.get("status") != "SUBMITTED":
                raise DependencyError("dependencies can only be added to SUBMITTED tasks")
            if child.get("child_status", "ready") not in {"ready", "blocked"}:
                raise DependencyError("task release has already been claimed")
            if self._has_dependency_path(parent_task_id, child_task_id):
                raise DependencyCycleError(
                    f"adding {child_task_id!r} -> {parent_task_id!r} would create a cycle"
                )

            try:
                self._ddb.transact_write_items(
                    TransactItems=[
                        {
                            "Put": {
                                "TableName": self._edge_table,
                                "Item": edge_key,
                                "ConditionExpression": (
                                    "attribute_not_exists(child_task_id) "
                                    "AND attribute_not_exists(parent_task_id)"
                                ),
                            }
                        },
                        {
                            "Update": {
                                "TableName": self._task_table,
                                "Key": {"task_id": {"S": child_task_id}},
                                "UpdateExpression": (
                                    "SET child_status = :blocked, "
                                    "dependency_version = if_not_exists(dependency_version, :zero) + :one"
                                ),
                                "ConditionExpression": (
                                    "#status = :submitted AND "
                                    "(child_status IN (:ready, :blocked) "
                                    "OR attribute_not_exists(child_status))"
                                ),
                                "ExpressionAttributeNames": {"#status": "status"},
                                "ExpressionAttributeValues": {
                                    ":submitted": {"S": "SUBMITTED"},
                                    ":ready": {"S": "ready"},
                                    ":blocked": {"S": "blocked"},
                                    ":zero": {"N": "0"},
                                    ":one": {"N": "1"},
                                },
                            }
                        },
                        {
                            "Update": {
                                "TableName": self._edge_table,
                                "Key": _GRAPH_REVISION_KEY,
                                "UpdateExpression": (
                                    "SET graph_version = if_not_exists(graph_version, :zero) + :one"
                                ),
                                "ConditionExpression": (
                                    "graph_version = :version OR attribute_not_exists(graph_version)"
                                ),
                                "ExpressionAttributeValues": {
                                    ":version": {"N": str(graph_version)},
                                    ":zero": {"N": "0"},
                                    ":one": {"N": "1"},
                                },
                            }
                        },
                    ]
                )
            except ClientError as error:
                if error.response.get("Error", {}).get("Code") == "TransactionCanceledException":
                    if self._ddb.get_item(
                        TableName=self._edge_table,
                        Key=edge_key,
                        ConsistentRead=True,
                    ).get("Item"):
                        return False
                    if self._get_graph_version() != graph_version:
                        continue
                    raise DependencyError("task changed state while adding dependency") from error
                raise
            return True

        raise DependencyError("dependency graph is changing; retry adding this edge")

    def release_task(self, task_id: str) -> ReleaseClaim | None:
        """Claim release if all parents succeeded; return its branch plan.

        A ``None`` result means a parent is unfinished or another worker
        already claimed this task. The successful claim is conditional on the
        dependency version read before checking parents, so a concurrent edge
        insertion invalidates this release attempt.
        """
        task = self._get_task(task_id)
        if task is None:
            raise DependencyError(f"unknown task {task_id!r}")
        if task.get("status") != "SUBMITTED":
            return None
        if task.get("child_status", "ready") not in {"ready", "blocked"}:
            return None
        if task.get("blocked_reason"):
            return None

        version = int(task.get("dependency_version", 0))
        parent_ids = self._get_parent_ids(task_id)
        parents: list[dict[str, Any]] = []
        for parent_id in parent_ids:
            parent = self._get_task(parent_id)
            if parent is None:
                return None
            blocked_reason = self._parent_block_reason(parent)
            if blocked_reason:
                self._block_child(task_id, parent_id, blocked_reason, version)
                return None
            if not self._parent_meets_criterion(parent):
                return None
            branch = parent.get("branch_name")
            if not branch:
                raise DependencyError(f"completed parent {parent_id!r} has no branch_name")
            parents.append(parent)

        branches = tuple(sorted(parent["branch_name"] for parent in parents))
        if len(branches) == 1:
            base_branch, merge_branches = branches[0], []
        elif branches:
            base_branch, merge_branches = self._default_branch, list(branches)
        else:
            base_branch, merge_branches = self._default_branch, []

        try:
            self._ddb.update_item(
                TableName=self._task_table,
                Key={"task_id": {"S": task_id}},
                UpdateExpression=(
                    "SET child_status = :releasing, base_branch = :base, "
                    "merge_branches = :merges"
                ),
                ConditionExpression=(
                    "#status = :submitted AND (child_status IN (:ready, :blocked) "
                    "OR attribute_not_exists(child_status)) "
                    "AND (dependency_version = :version "
                    "OR attribute_not_exists(dependency_version))"
                ),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":submitted": {"S": "SUBMITTED"},
                    ":version": {"N": str(version)},
                    ":ready": {"S": "ready"},
                    ":blocked": {"S": "blocked"},
                    ":releasing": {"S": "releasing"},
                    ":base": {"S": base_branch},
                    ":merges": {"L": [{"S": branch} for branch in merge_branches]},
                },
            )
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return None
            raise

        return ReleaseClaim(task_id, base_branch, tuple(merge_branches))

    def reconcile_dependents(self, parent_task_id: str) -> tuple[ReleaseClaim, ...]:
        """Recheck direct dependents after a parent task's status/PR changes.

        Call this from the task terminal or PR-state update path. Failed,
        cancelled, timed-out, or otherwise terminally ineligible parents leave
        dependents in ``child_status=blocked`` with a reason. Eligible children
        are atomically claimed and returned for the caller to launch.
        """
        child_ids: list[str] = []
        request: dict[str, Any] = {
            "TableName": self._edge_table,
            "IndexName": "ParentTaskIndex",
            "KeyConditionExpression": "parent_task_id = :parent",
            "ExpressionAttributeValues": {":parent": {"S": parent_task_id}},
        }
        while True:
            page = self._ddb.query(**request)
            child_ids.extend(item["child_task_id"]["S"] for item in page.get("Items", []))
            if "LastEvaluatedKey" not in page:
                break
            request["ExclusiveStartKey"] = page["LastEvaluatedKey"]

        claims = (self.release_task(child_id) for child_id in child_ids)
        return tuple(claim for claim in claims if claim is not None)

    def _parent_meets_criterion(self, parent: dict[str, Any]) -> bool:
        if parent.get("status") != "COMPLETED":
            return False
        if self._completion_criterion is CompletionCriterion.PR_OPENED:
            return bool(parent.get("pr_number") or parent.get("pr_url"))
        if self._completion_criterion is CompletionCriterion.CHECKS_GREEN:
            return parent.get("build_passed") is True
        return parent.get("pr_state") == "merged"

    def _parent_block_reason(self, parent: dict[str, Any]) -> str | None:
        status = parent.get("status")
        terminal_reasons = {
            "FAILED": "parent_failed",
            "CANCELLED": "parent_cancelled",
            "TIMED_OUT": "parent_timed_out",
        }
        if status in terminal_reasons:
            return terminal_reasons[status]
        if status != "COMPLETED":
            return None

        if self._completion_criterion is CompletionCriterion.PR_OPENED:
            return None if parent.get("pr_number") or parent.get("pr_url") else "parent_completed_without_pr"
        if self._completion_criterion is CompletionCriterion.CHECKS_GREEN:
            return (
                None
                if parent.get("build_passed") is True
                else "parent_checks_not_green"
            )
        if parent.get("pr_state") == "closed":
            return "parent_pr_closed_unmerged"
        if parent.get("pr_state") == "not_found":
            return "parent_pr_not_found"
        if not (parent.get("pr_number") or parent.get("pr_url")):
            return "parent_completed_without_pr"
        return None

    def _block_child(
        self,
        child_task_id: str,
        parent_task_id: str,
        reason: str,
        version: int,
    ) -> None:
        try:
            self._ddb.update_item(
                TableName=self._task_table,
                Key={"task_id": {"S": child_task_id}},
                UpdateExpression=(
                    "SET child_status = :blocked, blocked_reason = :reason, "
                    "blocking_parent_task_id = :parent"
                ),
                ConditionExpression=(
                    "#status = :submitted AND (child_status IN (:ready, :blocked) "
                    "OR attribute_not_exists(child_status)) "
                    "AND (dependency_version = :version "
                    "OR attribute_not_exists(dependency_version))"
                ),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":submitted": {"S": "SUBMITTED"},
                    ":blocked": {"S": "blocked"},
                    ":ready": {"S": "ready"},
                    ":reason": {"S": reason},
                    ":parent": {"S": parent_task_id},
                    ":version": {"N": str(version)},
                },
            )
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise

    def _get_task(self, task_id: str) -> dict[str, Any] | None:
        item = self._ddb.get_item(
            TableName=self._task_table,
            Key={"task_id": {"S": task_id}},
            ConsistentRead=True,
        ).get("Item")
        if item is None:
            return None
        return {name: self._decode(value) for name, value in item.items()}

    def _get_parent_ids(self, child_task_id: str) -> list[str]:
        parents: list[str] = []
        request: dict[str, Any] = {
            "TableName": self._edge_table,
            "KeyConditionExpression": "child_task_id = :child",
            "ExpressionAttributeValues": {":child": {"S": child_task_id}},
            "ConsistentRead": True,
        }
        while True:
            page = self._ddb.query(**request)
            parents.extend(item["parent_task_id"]["S"] for item in page.get("Items", []))
            if "LastEvaluatedKey" not in page:
                return parents
            request["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def _get_graph_version(self) -> int:
        item = self._ddb.get_item(
            TableName=self._edge_table,
            Key=_GRAPH_REVISION_KEY,
            ConsistentRead=True,
        ).get("Item")
        return int(item["graph_version"]["N"]) if item else 0

    def _has_dependency_path(self, start: str, target: str) -> bool:
        """Walk parent edges from ``start`` to see whether ``target`` is an ancestor."""
        pending = [start]
        visited: set[str] = set()
        while pending:
            current = pending.pop()
            if current == target:
                return True
            if current in visited:
                continue
            visited.add(current)
            pending.extend(self._get_parent_ids(current))
        return False

    @staticmethod
    def _decode(attribute: dict[str, Any]) -> Any:
        if "S" in attribute:
            return attribute["S"]
        if "N" in attribute:
            return int(attribute["N"])
        if "BOOL" in attribute:
            return attribute["BOOL"]
        if "L" in attribute:
            return [DependencyService._decode(value) for value in attribute["L"]]
        return attribute

