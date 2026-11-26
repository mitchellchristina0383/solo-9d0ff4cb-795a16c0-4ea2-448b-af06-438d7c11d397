"""Package validation: owners, cycles, namespaces, duplicates, 404/409."""
from tests.factories import dep_rs_pod


def test_multiple_in_package_owners_rejected(client):
    objs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "o1", "namespace": "ns", "uid": "1"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "o2", "namespace": "ns", "uid": "2"}},
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": "child",
                "namespace": "ns",
                "uid": "3",
                "ownerReferences": [
                    {"kind": "ConfigMap", "name": "o1", "uid": "1"},
                    {"kind": "ConfigMap", "name": "o2", "uid": "2"},
                ],
            },
        },
    ]
    r = client.post("/api/restore-jobs", json={"namespace": "ns", "objects": objs})
    assert r.status_code == 400
    assert any("at most one" in i for i in r.json()["detail"]["issues"])


def test_cycle_rejected(client):
    objs = [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "a",
                "namespace": "ns",
                "uid": "a",
                "ownerReferences": [{"kind": "ConfigMap", "name": "b", "uid": "b"}],
            },
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "b",
                "namespace": "ns",
                "uid": "b",
                "ownerReferences": [{"kind": "ConfigMap", "name": "a", "uid": "a"}],
            },
        },
    ]
    r = client.post("/api/restore-jobs", json={"namespace": "ns", "objects": objs})
    assert r.status_code == 400
    assert any("cycle" in i for i in r.json()["detail"]["issues"])


def test_namespace_mismatch_rejected(client):
    objs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a", "namespace": "one"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "b", "namespace": "two"}},
    ]
    r = client.post("/api/restore-jobs", json={"objects": objs})
    assert r.status_code == 400
    assert any("one namespace" in i for i in r.json()["detail"]["issues"])


def test_missing_namespace_everywhere_rejected(client):
    objs = [{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}}]
    r = client.post("/api/restore-jobs", json={"objects": objs})
    assert r.status_code == 400


def test_duplicate_kind_name_rejected(client):
    objs = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a", "namespace": "ns"}},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a", "namespace": "ns"}},
    ]
    r = client.post("/api/restore-jobs", json={"namespace": "ns", "objects": objs})
    assert r.status_code == 400
    assert any("duplicate" in i for i in r.json()["detail"]["issues"])


def test_ticket_conflicting_body_returns_409(client):
    payload1 = {"job_id": "fixed", "namespace": "shop", "objects": dep_rs_pod()}
    assert client.post("/api/restore-jobs", json=payload1).status_code == 201
    payload2 = {
        "job_id": "fixed",
        "namespace": "shop",
        "objects": [
            {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "totally-different", "namespace": "shop"}}
        ],
    }
    r = client.post("/api/restore-jobs", json=payload2)
    assert r.status_code == 409


def test_unknown_ticket_404(client):
    assert client.get("/api/restore-jobs/nope").status_code == 404
    assert client.post("/api/restore-jobs/nope/retry").status_code == 404


def test_lenient_endpoint_accepts_bare_list(client):
    r = client.post("/api/restore", json=dep_rs_pod())
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "completed"


def test_lenient_endpoint_accepts_k8s_list(client):
    r = client.post("/api/restore", json={"apiVersion": "v1", "kind": "List", "items": dep_rs_pod()[:1]})
    assert r.status_code == 200
    assert len(r.json()["objects"]) == 1
