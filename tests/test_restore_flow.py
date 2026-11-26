"""Happy-path and lost-receipt idempotency tests."""
from tests.factories import dep_rs_pod, status_map


def test_health_and_docs(client):
    assert client.get("/healthz").json()["status"] == "ok"
    docs = client.get("/docs")
    assert docs.status_code == 200
    openapi = client.get("/openapi.json").json()
    assert "/api/restore-jobs" in openapi["paths"]


def test_happy_path_creates_new_uids_and_rewrites_owner_refs(client):
    resp = client.post(
        "/api/restore-jobs",
        json={"job_id": "j-happy", "namespace": "shop", "objects": dep_rs_pod()},
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["status"] == "completed", body
    st = status_map(body)

    dep = st["Deployment/web"]
    rs = st["ReplicaSet/web-rs"]
    pod = st["Pod/web-pod"]

    assert dep["status"] == "created" and dep["target_uid"]
    assert rs["status"] == "created" and rs["target_uid"]
    assert pod["status"] == "created" and pod["target_uid"]

    # New UIDs differ from source backup UIDs.
    assert dep["target_uid"] != dep["source_uid"]
    assert rs["target_uid"] != rs["source_uid"]
    assert pod["target_uid"] != pod["source_uid"]

    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    by_key = {(o["kind"], o["name"]): o for o in target}
    assert len(target) == 3

    rs_manifest = by_key[("ReplicaSet", "web-rs")]["manifest"]
    pod_manifest = by_key[("Pod", "web-pod")]["manifest"]

    # ownerReferences now point at the confirmed NEW uids.
    assert rs_manifest["metadata"]["ownerReferences"][0]["uid"] == dep["target_uid"]
    assert pod_manifest["metadata"]["ownerReferences"][0]["uid"] == rs["target_uid"]

    # Configuration preserved.
    assert pod_manifest["metadata"]["labels"] == {"app": "web"}
    assert pod_manifest["spec"]["containers"][0]["image"] == "nginx:1.27"
    assert dep_rs_pod()[0]["spec"] == dep_rs_pod()[0]["spec"]  # factory sanity
    dep_manifest = by_key[("Deployment", "web")]["manifest"]
    assert dep_manifest["spec"]["replicas"] == 2

    # Provenance annotations stamped.
    assert rs_manifest["metadata"]["annotations"]["restore.example.io/job-id"] == "j-happy"

    # Server-managed source fields are not carried as-is (source had no uid in
    # this factory beyond metadata.uid which must have been replaced).
    assert dep_manifest["metadata"]["uid"] == dep["target_uid"]


def test_lost_receipt_is_reclaimed_on_retry_without_duplicates(client):
    objects = dep_rs_pod()
    objects.append(
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "side", "namespace": "shop", "uid": "src-cm"},
            "data": {"a": "b"},
        }
    )
    resp = client.post(
        "/api/restore-jobs",
        json={
            "job_id": "j-lost",
            "namespace": "shop",
            "objects": objects,
            "faults": [{"object_key": "ReplicaSet/web-rs", "lose_receipt_times": 1}],
        },
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["status"] == "incomplete", body["status"]
    st = status_map(body)

    # Receipt lost on RS; Pod cannot be created before owner UID is confirmed.
    assert st["ReplicaSet/web-rs"]["status"] == "receipt_lost"
    assert st["ReplicaSet/web-rs"]["target_uid"] is None
    assert st["Pod/web-pod"]["status"] == "waiting_owner"
    # Owner branch root and unrelated branch still restored.
    assert st["Deployment/web"]["status"] == "created"
    assert st["ConfigMap/side"]["status"] == "created"

    # The target nevertheless persisted the RS with a real UID.
    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    rs_targets = [o for o in target if o["kind"] == "ReplicaSet" and o["name"] == "web-rs"]
    assert len(rs_targets) == 1
    real_rs_uid = rs_targets[0]["uid"]
    assert rs_targets[0]["provenance_job"] == "j-lost"

    # Retry the SAME ticket: reclaim, don't create duplicate.
    retry = client.post("/api/restore-jobs/j-lost/retry")
    assert retry.status_code == 200
    body2 = retry.json()
    assert body2["status"] == "completed", body2
    st2 = status_map(body2)
    assert st2["ReplicaSet/web-rs"]["status"] == "adopted"
    assert st2["ReplicaSet/web-rs"]["target_uid"] == real_rs_uid
    assert st2["ReplicaSet/web-rs"]["attempts"] == 1
    assert st2["Pod/web-pod"]["status"] == "created"

    target2 = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    rs_now = [o for o in target2 if o["kind"] == "ReplicaSet" and o["name"] == "web-rs"]
    assert len(rs_now) == 1
    pod = [o for o in target2 if o["kind"] == "Pod" and o["name"] == "web-pod"][0]
    assert pod["manifest"]["metadata"]["ownerReferences"][0]["uid"] == real_rs_uid
    assert len(target2) == 4  # Deployment, RS, Pod, ConfigMap

    # A second retry stays idempotent.
    again = client.post("/api/restore-jobs/j-lost/retry").json()
    assert again["status"] == "completed"
    st3 = status_map(again)
    assert st3["ReplicaSet/web-rs"]["status"] == "adopted"
    target3 = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    assert len(target3) == 4


def test_repost_same_ticket_is_idempotent_retry(client):
    payload = {
        "job_id": "j-repost",
        "namespace": "shop",
        "objects": dep_rs_pod(),
        "faults": [{"object_key": "Deployment/web", "lose_receipt_times": 1}],
    }
    first = client.post("/api/restore-jobs", json=payload)
    assert first.json()["status"] == "incomplete"

    # Re-POST identical envelope to the same ticket: behaves as retry.
    second = client.post("/api/restore-jobs", json=payload)
    assert second.status_code == 200
    assert second.json()["status"] == "completed"

    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    deps = [o for o in target if o["kind"] == "Deployment"]
    assert len(deps) == 1
