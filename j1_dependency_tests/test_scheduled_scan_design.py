"""Regression comparisons for a naive scheduled scan and the edge-table gate."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock

import boto3
import pytest
from moto import mock_aws

from e1_task_dependencies import CompletionCriterion, DependencyService


class NaiveDependsOnScanner:
    """Test-only sketch of depends_on arrays plus a full scheduled table scan."""

    def __init__(self, tasks):
        self.tasks = tasks
        self.task_reads = 0
        self.started = []
        self._lock = Lock()

    def scan_and_start(self, before_writes=None):
        eligible = []
        for task_id, task in self.tasks.items():
            self.task_reads += 1
            if task["status"] != "SUBMITTED":
                continue
            parents = [self.tasks[parent_id] for parent_id in task.get("depends_on", [])]
            # Naive policy: a task row marked COMPLETED or carrying a PR is "done".
            if all(parent["status"] == "COMPLETED" or parent.get("pr_url") for parent in parents):
                eligible.append(task_id)

        if before_writes:
            before_writes()
        for task_id in eligible:
            self.tasks[task_id]["status"] = "RUNNING"
            with self._lock:
                self.started.append(task_id)
        return eligible


@pytest.fixture
def ddb():
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        client.create_table(
            TableName="tasks",
            KeySchema=[{"AttributeName": "task_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "task_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        client.create_table(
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
        yield client


def put_task(client, task_id, status="SUBMITTED", branch=None, pr_state=None, pr_url=None):
    item = {
        "task_id": {"S": task_id},
        "status": {"S": status},
        "child_status": {"S": "ready"},
    }
    for key, value in (("branch_name", branch), ("pr_state", pr_state), ("pr_url", pr_url)):
        if value is not None:
            item[key] = {"S": value}
    client.put_item(TableName="tasks", Item=item)


class CountingClient:
    def __init__(self, client, barrier=None, task_population=0):
        self.client = client
        self.barrier = barrier
        self.task_population = task_population
        self.task_get_reads = 0
        self.task_scan_reads = 0
        self._lock = Lock()

    def get_item(self, **kwargs):
        if kwargs.get("TableName") == "tasks":
            with self._lock:
                self.task_get_reads += 1
        return self.client.get_item(**kwargs)

    def scan(self, **kwargs):
        result = self.client.scan(**kwargs)
        if kwargs.get("TableName") == "tasks":
            with self._lock:
                self.task_scan_reads += max(
                    result.get("ScannedCount", 0), self.task_population
                )
        return result

    def update_item(self, **kwargs):
        values = kwargs.get("ExpressionAttributeValues", {})
        if self.barrier and kwargs.get("TableName") == "tasks" and ":releasing" in values:
            self.barrier.wait(timeout=10)
        return self.client.update_item(**kwargs)

    def __getattr__(self, name):
        return getattr(self.client, name)


@pytest.mark.xfail(strict=True, reason="each scheduled scan snapshots eligibility before either worker writes")
def test_naive_depends_on_two_scans_start_a_task_once():
    scanner = NaiveDependsOnScanner(
        {
            "A": {"status": "COMPLETED", "branch_name": "work/a"},
            "B": {"status": "SUBMITTED", "depends_on": ["A"]},
        }
    )
    barrier = Barrier(2)
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: scanner.scan_and_start(barrier.wait), range(2)))

    assert scanner.started.count("B") == 1


def test_edge_table_conditional_claim_allows_only_one_concurrent_worker(ddb):
    put_task(ddb, "A", status="COMPLETED", branch="work/a", pr_state="merged", pr_url="https://example/pr/1")
    put_task(ddb, "B")
    DependencyService(ddb, "tasks", "task-dependency-edges").add_dependency("B", "A")

    racing = CountingClient(ddb, Barrier(2))
    workers = [DependencyService(racing, "tasks", "task-dependency-edges") for _ in range(2)]
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(lambda worker: worker.release_task("B"), workers))

    assert sum(claim is not None for claim in claims) == 1


@pytest.mark.xfail(strict=True, reason="a full minute scan reads every task row regardless of eligibility")
def test_naive_minute_scan_stays_below_1000_reads_at_100k_tasks():
    tasks = {
        f"task-{index}": {"status": "SUBMITTED", "depends_on": ["parent"]}
        for index in range(100_000)
    }
    tasks["parent"] = {"status": "COMPLETED"}
    scanner = NaiveDependsOnScanner(tasks)

    scanner.scan_and_start()

    assert scanner.task_reads <= 1_000


def test_edge_table_release_uses_point_reads_without_scanning_task_table(ddb):
    # A task scan would visit 100k rows. Count it as such without spending test
    # time inserting synthetic rows; point reads against the selected task and
    # its actual parents are counted from the real service calls.
    put_task(
        ddb,
        "A",
        status="COMPLETED",
        branch="work/a",
        pr_state="merged",
        pr_url="https://example/pr/1",
    )
    put_task(ddb, "B")
    DependencyService(ddb, "tasks", "task-dependency-edges").add_dependency("B", "A")
    counted = CountingClient(ddb, task_population=100_000)
    claim = DependencyService(counted, "tasks", "task-dependency-edges").release_task("B")

    assert claim is not None
    assert counted.task_get_reads == 2
    assert counted.task_scan_reads == 0


@pytest.mark.xfail(strict=True, reason="naive completion treats any completed task or PR URL as finished")
def test_naive_default_does_not_release_child_for_open_pr():
    scanner = NaiveDependsOnScanner(
        {
            "A": {"status": "COMPLETED", "pr_url": "https://example/pr/1", "pr_state": "open"},
            "B": {"status": "SUBMITTED", "depends_on": ["A"]},
        }
    )

    scanner.scan_and_start()

    assert "B" not in scanner.started


def test_completion_policy_can_require_merge_or_explicitly_accept_open_pr(ddb):
    put_task(ddb, "A", status="COMPLETED", branch="work/a", pr_state="open", pr_url="https://example/pr/1")
    put_task(ddb, "B")
    merged_policy = DependencyService(ddb, "tasks", "task-dependency-edges")
    merged_policy.add_dependency("B", "A")

    assert merged_policy.release_task("B") is None

    pr_opened_policy = DependencyService(
        ddb,
        "tasks",
        "task-dependency-edges",
        completion_criterion=CompletionCriterion.PR_OPENED,
    )
    claim = pr_opened_policy.release_task("B")

    assert claim is not None
    assert claim.base_branch == "work/a"
