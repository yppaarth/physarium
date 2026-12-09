# E1: Task dependencies

Dependencies live in a separate DynamoDB edge table with `child_task_id` as
the partition key and `parent_task_id` as the sort key. An edge means “child
waits for parent.” The task table keeps its regular uppercase lifecycle
`status`; this gate uses ABCA's lowercase `child_status` values separately.

`DependencyService.add_dependency(child, parent)` checks for a cycle and
transactionally writes the edge while moving the child to `blocked`. It rejects
self-edges, missing tasks, and changes after release has been claimed.

`DependencyService.release_task(task_id)` returns `None` until every parent is
eligible under the configured completion criterion. The constructor accepts
`completion_criterion="pr_opened"`, `"checks_green"`, or `"merged"`; it defaults
to `"merged"`. A parent must also have task status `COMPLETED`. Once eligible,
the service conditionally
changes `child_status` to `releasing`, stores the selected `base_branch`, and
returns a `ReleaseClaim`. With one parent, the parent's `branch_name` becomes
the child's base branch. With multiple parents, it uses the default branch and
returns their branches as merge inputs, matching ABCA's stacked/merge behavior.
The caller launches the task from the returned claim; the conditional update
allows only one worker to receive it.

`dependency_version` is an internal concurrency guard: adding an edge while a
worker is checking parents invalidates that worker's claim. The DynamoDB client
can be a real boto3 client or Moto's mocked client.

Edge inserts also advance one graph revision in the edge table inside the same
transaction. A concurrent edge insert invalidates the cycle check and is
rechecked before retrying, so concurrent inserts cannot silently create a cycle.

Call `reconcile_dependents(parent_task_id)` when a parent's task status or PR
state changes. It uses `ParentTaskIndex` to re-evaluate direct children. A
failed, cancelled, timed-out, or terminally ineligible parent leaves its child
in `child_status="blocked"` with `blocked_reason` and
`blocking_parent_task_id` recorded, instead of leaving it silently pending.

