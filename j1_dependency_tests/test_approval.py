"""SQLite-backed tests for the standalone approval lifecycle."""

import subprocess
import sys

import pytest

from e5_human_approval import ApprovalError, ApprovalStore


class FakeClock:
    def __init__(self, now=1_000.0):
        self.now = now

    def __call__(self):
        return self.now


def test_request_binds_approval_to_exact_payload_and_only_approves_once(tmp_path):
    clock = FakeClock()
    store = ApprovalStore(str(tmp_path / "approvals.sqlite3"), clock)
    payload = "diff --git a/readme b/readme\n typo -> type\n"
    request = store.create_request(payload, ttl_seconds=60)

    assert request.payload_hash
    assert store.approve(request.request_id).status == "approved"
    assert store.validate(request.request_id, payload)
    assert not store.validate(request.request_id, payload + "changed")
    with pytest.raises(ApprovalError, match="already approved"):
        store.approve(request.request_id)


def test_expired_pending_request_is_transitioned_and_cannot_be_approved(tmp_path):
    clock = FakeClock()
    store = ApprovalStore(str(tmp_path / "approvals.sqlite3"), clock)
    request = store.create_request(b"exact payload", ttl_seconds=10)
    clock.now += 10

    assert store.expire_due() == 1
    assert store.get_request(request.request_id).status == "expired"
    with pytest.raises(ApprovalError, match="expired"):
        store.approve(request.request_id)
    assert not store.validate(request.request_id, b"exact payload")


def test_new_store_instance_resumes_persisted_approval(tmp_path):
    database = str(tmp_path / "approvals.sqlite3")
    clock = FakeClock()
    first_process = ApprovalStore(database, clock)
    request = first_process.create_request(b"payload", ttl_seconds=60)

    # A subprocess opens the same SQLite file and approves the persisted request.
    script = (
        "from e5_human_approval import ApprovalStore; "
        f"store = ApprovalStore({database!r}, clock=lambda: {clock.now}); "
        f"assert store.get_request({request.request_id!r}).status == 'pending'; "
        f"store.approve({request.request_id!r})"
    )
    subprocess.run([sys.executable, "-c", script], check=True)

    resumed_process = ApprovalStore(database, clock)
    assert resumed_process.validate(request.request_id, b"payload")
