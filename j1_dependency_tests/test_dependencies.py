"""Moto-backed tests for the standalone dependency gate."""

import boto3
import pytest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from moto import mock_aws

from e1_task_dependencies import (
    CompletionCriterion,
    DependencyCycleError,
    DependencyService,
)


@pytest.fixture
def dependency_service():
    with mock_aws():
        ddb = boto3.client("dynamodb", region_name="us-east-1")
        ddb.create_table(
            TableName="tasks",
            KeySchema=[{"AttributeName": "task_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "task_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        ddb.create_table(
            TableName="task-dependency-edges",
            KeySchema=[
                {"AttributeName": "child_task_id", "KeyType": "HASH"},
                {"AttributeName": "parent_task_id", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "child_task_id", "AttributeType": "S"},
                {"AttributeName": "parent_task_id", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "ParentTaskIndex",
                    "KeySchema": [
                        {"AttributeName": "parent_task_id", "KeyType": "HASH"},
                        {"AttributeName": "child_task_id", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        service = DependencyService(ddb, "tasks", "task-dependency-edges")
        yield ddb, service


def put_task(
    ddb,
    task_id,
    status="SUBMITTED",
    branch_name=None,
    build_passed=None,
    pr_state=None,
    pr_url=None,
):
    item = {
        "task_id": {"S": task_id},
        "status": {"S": status},
        "child_status": {"S": "ready"},
    }
    if branch_name is not None:
        item["branch_name"] = {"S": branch_name}
    if build_passed is not None:
        item["build_passed"] = {"BOOL": build_passed}
    if pr_state is not None:
        item["pr_state"] = {"S": pr_state}
    if pr_url is not None:
        item["pr_url"] = {"S": pr_url}
    ddb.put_item(TableName="tasks", Item=item)


class ReleaseBarrierClient:
    """Pause both workers immediately before the release claim reaches DynamoDB."""

    def __init__(self, client, barrier):
        self._client = client
        self._barrier = barrier

    def update_item(self, **kwargs):
        values = kwargs.get("ExpressionAttributeValues", {})
        if kwargs.get("TableName") == "tasks" and ":releasing" in values:
            self._barrier.wait(timeout=10)
        return self._client.update_item(**kwargs)

    def __getattr__(self, name):
        return getattr(self._client, name)


def test_release_waits_for_parent_and_uses_parent_branch(dependency_service):
    ddb, service = dependency_service
    put_task(ddb, "A", status="RUNNING", branch_name="work/task-a")
    put_task(ddb, "B", branch_name="work/task-b")

    assert service.add_dependency("B", "A") is True
    assert service.release_task("B") is None

    ddb.update_item(
        TableName="tasks",
        Key={"task_id": {"S": "A"}},
        UpdateExpression="SET #status = :done, pr_state = :merged, pr_url = :url",
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
            ":done": {"S": "COMPLETED"},
            ":merged": {"S": "merged"},
            ":url": {"S": "https://example.test/pr/1"},
        },
    )
    claim = service.release_task("B")

    assert claim is not None
    assert claim.base_branch == "work/task-a"
    assert claim.merge_branches == ()


def test_conditional_claim_allows_only_one_worker(dependency_service):
    ddb, service = dependency_service
    put_task(ddb, "A", status="COMPLETED", branch_name="work/task-a", pr_state="merged", pr_url="https://example.test/pr/1")
    put_task(ddb, "B", branch_name="work/task-b")
    service.add_dependency("B", "A")

    first = service.release_task("B")
    second = service.release_task("B")

    assert first is not None
    assert second is None
    task = ddb.get_item(
        TableName="tasks", Key={"task_id": {"S": "B"}}, ConsistentRead=True
    )["Item"]
    assert task["child_status"]["S"] == "releasing"
    assert task["base_branch"]["S"] == "work/task-a"


def test_two_threads_only_one_can_claim_release(dependency_service):
    ddb, _ = dependency_service
    put_task(ddb, "A", status="COMPLETED", branch_name="work/task-a", pr_state="merged", pr_url="https://example.test/pr/1")
    put_task(ddb, "B", branch_name="work/task-b")
    service = DependencyService(ddb, "tasks", "task-dependency-edges")
    service.add_dependency("B", "A")

    barrier = Barrier(2)
    racing_client = ReleaseBarrierClient(ddb, barrier)
    workers = [
        DependencyService(racing_client, "tasks", "task-dependency-edges")
        for _ in range(2)
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(lambda worker: worker.release_task("B"), workers))

    winners = [claim for claim in claims if claim is not None]
    assert len(winners) == 1
    assert winners[0].base_branch == "work/task-a"


def test_add_dependency_rejects_a_cycle(dependency_service):
    ddb, service = dependency_service
    for task_id in ("A", "B", "C"):
        put_task(ddb, task_id, branch_name=f"work/{task_id.lower()}")

    service.add_dependency("B", "A")
    service.add_dependency("C", "B")

    with pytest.raises(DependencyCycleError):
        service.add_dependency("A", "C")


def test_parent_with_failed_build_does_not_release_child(dependency_service):
    ddb, service = dependency_service
    put_task(ddb, "A", status="COMPLETED", branch_name="work/task-a", build_passed=False)
    put_task(ddb, "B", branch_name="work/task-b")
    service.add_dependency("B", "A")

    assert service.release_task("B") is None


def test_multiple_parents_use_default_base_and_merge_branches(dependency_service):
    ddb, service = dependency_service
    put_task(ddb, "A", status="COMPLETED", branch_name="work/a", pr_state="merged", pr_url="https://example.test/pr/1")
    put_task(ddb, "B", status="COMPLETED", branch_name="work/b", pr_state="merged", pr_url="https://example.test/pr/2")
    put_task(ddb, "C", branch_name="work/c")
    service.add_dependency("C", "A")
    service.add_dependency("C", "B")

    claim = service.release_task("C")

    assert claim is not None
    assert claim.base_branch == "main"
    assert claim.merge_branches == ("work/a", "work/b")


@pytest.mark.parametrize(
    ("parent_status", "expected_reason"),
    [("FAILED", "parent_failed"), ("CANCELLED", "parent_cancelled")],
)
def test_failed_or_cancelled_parent_blocks_dependent(
    dependency_service, parent_status, expected_reason
):
    ddb, service = dependency_service
    put_task(ddb, "A", status=parent_status, branch_name="work/task-a")
    put_task(ddb, "B", branch_name="work/task-b")
    service.add_dependency("B", "A")

    assert service.reconcile_dependents("A") == ()
    child = ddb.get_item(
        TableName="tasks", Key={"task_id": {"S": "B"}}, ConsistentRead=True
    )["Item"]
    assert child["child_status"]["S"] == "blocked"
    assert child["blocked_reason"]["S"] == expected_reason
    assert child["blocking_parent_task_id"]["S"] == "A"
    assert service.release_task("B") is None


def test_default_completion_criterion_waits_for_merge(dependency_service):
    ddb, service = dependency_service
    put_task(ddb, "A", status="COMPLETED", branch_name="work/task-a")
    ddb.update_item(
        TableName="tasks",
        Key={"task_id": {"S": "A"}},
        UpdateExpression="SET pr_number = :pr, pr_state = :state",
        ExpressionAttributeValues={":pr": {"N": "17"}, ":state": {"S": "open"}},
    )
    put_task(ddb, "B", branch_name="work/task-b")
    service.add_dependency("B", "A")

    assert service.release_task("B") is None
    ddb.update_item(
        TableName="tasks",
        Key={"task_id": {"S": "A"}},
        UpdateExpression="SET pr_state = :state",
        ExpressionAttributeValues={":state": {"S": "merged"}},
    )
    claim = service.reconcile_dependents("A")

    assert len(claim) == 1
    assert claim[0].base_branch == "work/task-a"


@pytest.mark.parametrize(
    ("criterion", "parent_fields"),
    [
        (CompletionCriterion.PR_OPENED, {"pr_url": {"S": "https://example/pr/17"}}),
        (CompletionCriterion.CHECKS_GREEN, {"build_passed": {"BOOL": True}}),
    ],
)
def test_configurable_completion_criteria(dependency_service, criterion, parent_fields):
    ddb, _ = dependency_service
    service = DependencyService(
        ddb,
        "tasks",
        "task-dependency-edges",
        completion_criterion=criterion,
    )
    put_task(ddb, "A", status="COMPLETED", branch_name="work/task-a")
    ddb.update_item(
        TableName="tasks",
        Key={"task_id": {"S": "A"}},
        UpdateExpression="SET " + ", ".join(f"{name} = :{name}" for name in parent_fields),
        ExpressionAttributeValues={f":{name}": value for name, value in parent_fields.items()},
    )
    put_task(ddb, "B", branch_name="work/task-b")
    service.add_dependency("B", "A")

    claim = service.release_task("B")

    assert claim is not None
    assert claim.base_branch == "work/task-a"

