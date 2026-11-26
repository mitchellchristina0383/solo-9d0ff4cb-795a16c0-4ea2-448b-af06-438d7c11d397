"""Foreign-name collision: conflict node + subtree skipped, other branches run."""


def _chain_and_friend():
    return [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "root", "namespace": "shop", "uid": "u-root"},
            "data": {"k": "backup"},
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "child",
                "namespace": "shop",
                "uid": "u-child",
                "ownerReferences": [
                    {"apiVersion": "v1", "kind": "ConfigMap", "name": "root", "uid": "u-root"}
                ],
            },
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "grandchild",
                "namespace": "shop",
                "uid": "u-grandchild",
                "ownerReferences": [
                    {"apiVersion": "v1", "kind": "ConfigMap", "name": "child", "uid": "u-child"}
                ],
            },
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "independent", "namespace": "shop", "uid": "u-ind"},
            "data": {"branch": "free"},
        },
    ]


def test_foreign_collision_skips_entire_subtree_but_not_other_branches(client):
    # Someone else already owns ConfigMap/root in the target.
    plant = client.post(
        "/api/target/objects",
        json={
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "root", "namespace": "shop", "uid": "foreign-uid-1"},
            "data": {"k": "already-there"},
        },
    )
    assert plant.status_code == 201, plant.text

    resp = client.post(
        "/api/restore-jobs",
        json={"job_id": "j-collide", "namespace": "shop", "objects": _chain_and_friend()},
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["status"] == "completed_with_conflicts", body
    st = {o["object_key"]: o for o in body["objects"]}

    assert st["ConfigMap/root"]["status"] == "conflict"
    assert st["ConfigMap/root"]["target_uid"] is None
    assert "foreign-uid-1" in st["ConfigMap/root"]["message"]
    assert st["ConfigMap/child"]["status"] == "skipped_conflict"
    assert st["ConfigMap/grandchild"]["status"] == "skipped_conflict"
    assert st["ConfigMap/independent"]["status"] == "created"
    assert st["ConfigMap/independent"]["target_uid"]

    # Foreign object untouched.
    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    roots = [o for o in target if o["name"] == "root"]
    assert len(roots) == 1
    assert roots[0]["uid"] == "foreign-uid-1"
    assert roots[0]["manifest"]["data"] == {"k": "already-there"}

    # Only foreign root + independent were persisted; child/grandchild absent.
    names = {o["name"] for o in target}
    assert names == {"root", "independent"}

    # Retry keeps reporting the conflict (foreign object still there).
    again = client.post("/api/restore-jobs/j-collide/retry").json()
    assert again["status"] == "completed_with_conflicts"
    st2 = {o["object_key"]: o for o in again["objects"]}
    assert st2["ConfigMap/root"]["status"] == "conflict"
    assert st2["ConfigMap/child"]["status"] == "skipped_conflict"


def test_our_own_existing_object_is_not_a_conflict(client):
    # A first ticket creates ConfigMap/a. A second ticket that happens to
    # contain same kind/name but no matching provenance must conflict, whereas
    # retrying the FIRST ticket adopts rather than conflicts.
    obj = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "a", "namespace": "shop", "uid": "src-a"},
    }
    r1 = client.post("/api/restore-jobs", json={"job_id": "ticket-one", "namespace": "shop", "objects": [obj]})
    assert r1.json()["status"] == "completed"

    retry_one = client.post("/api/restore-jobs/ticket-one/retry").json()
    assert retry_one["objects"][0]["status"] == "created"  # verified, stays created

    r2 = client.post(
        "/api/restore-jobs",
        json={"job_id": "ticket-two", "namespace": "shop", "objects": [dict(obj)]},
    )
    assert r2.json()["objects"][0]["status"] == "conflict"
