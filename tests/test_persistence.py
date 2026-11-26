"""Restart persistence and startup recovery."""
import time

from fastapi.testclient import TestClient

from app.main import create_app
from tests.factories import dep_rs_pod, status_map


def test_ticket_and_uids_survive_restart_and_retry_continues(db_path):
    # First "process": open a ticket without running it.
    app1 = create_app(db_path, resume_stale=False)
    with TestClient(app1) as c1:
        r = c1.post(
            "/api/restore-jobs",
            json={"job_id": "persist-1", "namespace": "shop", "auto_run": False, "objects": dep_rs_pod()},
        )
        assert r.status_code == 201
        assert r.json()["status"] == "pending"

    # Second "process", same SQLite file / volume.
    app2 = create_app(db_path, resume_stale=False)
    with TestClient(app2) as c2:
        got = c2.get("/api/restore-jobs/persist-1")
        assert got.status_code == 200
        body = got.json()
        assert body["status"] == "pending"
        assert len(body["objects"]) == 3

        retry = c2.post("/api/restore-jobs/persist-1/retry")
        assert retry.status_code == 200
        done = retry.json()
        assert done["status"] == "completed", done

        # Query by ticket again: UIDs still there.
        again = c2.get("/api/restore-jobs/persist-1").json()
        st = status_map(again)
        rs_uid = st["ReplicaSet/web-rs"]["target_uid"]
        assert rs_uid

        target = c2.get("/api/target/objects", params={"namespace": "shop"}).json()
        pod = [o for o in target if o["kind"] == "Pod"][0]
        assert pod["manifest"]["metadata"]["ownerReferences"][0]["uid"] == rs_uid


def test_confirmed_uids_survive_restart(db_path):
    app1 = create_app(db_path, resume_stale=False)
    with TestClient(app1) as c1:
        c1.post(
            "/api/restore-jobs",
            json={"job_id": "persist-2", "namespace": "shop", "objects": dep_rs_pod()},
        )
        uid_before = c1.get("/api/restore-jobs/persist-2").json()["objects"][1]["target_uid"]

    app2 = create_app(db_path, resume_stale=False)
    with TestClient(app2) as c2:
        body = c2.get("/api/restore-jobs/persist-2").json()
        assert body["status"] == "completed"
        assert body["objects"][1]["target_uid"] == uid_before
        # Retry after restart verifies instead of duplicating.
        retried = c2.post("/api/restore-jobs/persist-2/retry").json()
        assert retried["status"] == "completed"
        target = c2.get("/api/target/objects").json()
        assert len(target) == 3


def test_startup_auto_resumes_stale_running_ticket(db_path):
    # Simulate a process killed mid-pass: job left 'running'.
    app1 = create_app(db_path, resume_stale=False)
    with TestClient(app1) as c1:
        c1.post(
            "/api/restore-jobs",
            json={"job_id": "stale-1", "namespace": "shop", "auto_run": False, "objects": dep_rs_pod()},
        )
        app1.state.store.set_job_status("stale-1", "running")

    # New process with startup recovery enabled (default).
    app2 = create_app(db_path, resume_stale=True)
    with TestClient(app2) as c2:
        deadline = time.time() + 5
        status = None
        while time.time() < deadline:
            status = c2.get("/api/restore-jobs/stale-1").json()["status"]
            if status in ("completed", "completed_with_conflicts", "incomplete"):
                break
            time.sleep(0.02)
        assert status == "completed", status
        assert len(c2.get("/api/target/objects").json()) == 3
