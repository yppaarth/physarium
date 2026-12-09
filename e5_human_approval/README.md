# E5: Human approval

`ApprovalStore` records approval state in SQLite so another process can reopen
the same database and continue. Each request stores a SHA-256 hash of the exact
payload bytes, its expiry time, and its `pending`, `approved`, or `expired`
state. The payload itself is not persisted.

```python
from e5_human_approval import ApprovalStore

store = ApprovalStore("approvals.sqlite3")
request = store.create_request(diff_text, ttl_seconds=3600)
store.approve(request.request_id)

# Check against the exact content at the point of use.
if store.validate(request.request_id, diff_text):
    apply_change()
```

Approval is a one-time transition from pending to approved. Repeated approvals
raise `ApprovalError`. A changed payload fails validation because its hash does
not match. Expiry is enforced on reads and writes; a periodic caller can also
invoke `expire_due()` to transition overdue pending requests without waiting
for another operation on each request.
