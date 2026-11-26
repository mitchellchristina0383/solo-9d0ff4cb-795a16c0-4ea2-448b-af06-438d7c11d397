"""Service targetPort reconfiguration: verification, conflicts, interleaving.

Covers:
* happy path with per-Pod numeric port differences and a not-ready Pod;
* stale resourceVersion (no config/version change);
* no ready backends; missing / ambiguous named container ports;
* protocol-sensitive and Service-port-sensitive matching;
* selector-less Service rejection;
* mid-verification backend additions (new matching Pod is included);
* mid-verification concurrent Service change (stale version, nothing written);
* other-namespace restore keeps writing while a reconfiguration is in flight;
* effective configuration query, including after a process restart.
"""
from __future__ import annotations

import threading
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.reconfigure import ReconfigureError, reconfigure_service
from app.schemas import ServiceReconfigureIn


# --------------------------------------------------------------------------- #
# Factories
# --------------------------------------------------------------------------- #


def service_obj(
    name: str = "web",
    namespace: str = "shop",
    *,
    selector: dict[str, str] | None = None,
    ports: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": name, "namespace": namespace, "uid": f"src-svc-{name}"},
        "spec": {
            "selector": {"app": "web"} if selector is None else selector,
            "ports": ports
            or [
                {"name": "http", "port": 80, "protocol": "TCP", "targetPort": "http-old"},
            ],
        },
    }


def pod_obj(
    name: str,
    *,
    namespace: str = "shop",
    labels: dict[str, str] | None = None,
    container_ports: list[dict[str, Any]] | None = None,
    ready: bool = True,
    uid: str | None = None,
) -> dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": uid or f"src-pod-{name}",
            "labels": {"app": "web"} if labels is None else labels,
        },
        "spec": {
            "containers": [
                {"name": "web", "image": "nginx:1.27", "ports": container_ports or []}
            ]
        },
        "status": {
            "phase": "Running" if ready else "Pending",
            "conditions": [
                {"type": "Initialized", "status": "True"},
                {"type": "Ready", "status": "True" if ready else "False"},
            ],
        },
    }


def seed_service_and_pods(
    client,
    *,
    pods: list[dict[str, Any]],
    service: dict[str, Any] | None = None,
    job_id: str = "j-svc",
    namespace: str = "shop",
) -> dict[str, Any]:
    objects = [service or service_obj(namespace=namespace)] + pods
    resp = client.post(
        "/api/restore-jobs",
        json={"job_id": job_id, "namespace": namespace, "objects": objects},
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["status"] == "completed", body
    return client.get(
        "/api/services/effective",
        params={"namespace": namespace, "service_name": (service or service_obj())["metadata"]["name"]},
    ).json()


def reconfigure_request(
    *,
    namespace: str = "shop",
    service_name: str = "web",
    resource_version: str,
    changes: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "namespace": namespace,
        "service_name": service_name,
        "resource_version": resource_version,
        "changes": changes
        or [{"port": 80, "protocol": "TCP", "new_target_port_name": "http-new"}],
    }


NEW_PORT = [{"name": "http-new", "containerPort": 8081, "protocol": "TCP"}]


# --------------------------------------------------------------------------- #
# Happy path
# --------------------------------------------------------------------------- #


def test_reconfigure_happy_path_resolves_ports_per_pod_and_bumps_version(client):
    effective = seed_service_and_pods(
        client,
        pods=[
            pod_obj("web-pod-a", container_ports=NEW_PORT),
            pod_obj("web-pod-b", container_ports=[{"name": "http-new", "containerPort": 18081}]),
            pod_obj("web-pod-starting", container_ports=NEW_PORT, ready=False),
        ],
    )
    assert effective["ready_pod_count"] == 2
    old_rv = effective["resource_version"]

    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(resource_version=old_rv),
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["backend_count"] == 2
    assert body["resource_version"] != old_rv

    backends = {b["pod_name"]: b for b in body["changes"][0]["backends"]}
    assert backends["web-pod-a"]["actual_port"] == 8081
    assert backends["web-pod-b"]["actual_port"] == 18081  # port number differs per Pod
    assert {b["container_name"] for b in backends.values()} == {"web"}
    assert {b["target_port_name"] for b in backends.values()} == {"http-new"}

    # Only targetPort changed; selector and other fields preserved.
    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    svc = next(o for o in target if o["kind"] == "Service")
    assert svc["resource_version"] == body["resource_version"]
    assert svc["manifest"]["spec"]["selector"] == {"app": "web"}
    assert svc["manifest"]["spec"]["ports"][0]["targetPort"] == "http-new"
    assert svc["manifest"]["spec"]["ports"][0]["port"] == 80

    # Effective query reflects the persisted configuration, still two backends.
    again = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "web"},
    ).json()
    assert again["resource_version"] == body["resource_version"]
    assert again["ports"][0]["target_port"] == "http-new"
    assert again["ports"][0]["ready_backend_count"] == 2


def test_protocol_defaults_to_tcp_and_is_case_insensitive(client):
    svc = service_obj(
        ports=[{"name": "http", "port": 80, "targetPort": "old"}],
    )
    seed_service_and_pods(
        client,
        service=svc,
        pods=[pod_obj("p1", container_ports=[{"name": "http-new", "containerPort": 8081}])],
    )
    rv = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "web"},
    ).json()["resource_version"]
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=rv,
            changes=[{"port": 80, "protocol": "tcp", "new_target_port_name": "http-new"}],
        ),
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["changes"][0]["protocol"] == "TCP"


# --------------------------------------------------------------------------- #
# Stale version
# --------------------------------------------------------------------------- #


def test_stale_resource_version_is_rejected_and_nothing_changes(client):
    effective = seed_service_and_pods(
        client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
    )
    rv = effective["resource_version"]

    # First reconfiguration succeeds and moves the version.
    ok = client.post(
        "/api/services/reconfigure", json=reconfigure_request(resource_version=rv)
    )
    assert ok.status_code == 200
    new_rv = ok.json()["resource_version"]

    # Replaying the OLD version must fail.
    stale = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=rv,
            changes=[{"port": 80, "protocol": "TCP", "new_target_port_name": "http-new"}],
        ),
    )
    assert stale.status_code == 409
    assert "resourceVersion expired" in stale.json()["detail"]["message"]
    assert new_rv in stale.json()["detail"]["message"]

    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    svc = next(o for o in target if o["kind"] == "Service")
    assert svc["resource_version"] == new_rv  # version preserved, no second bump
    assert svc["manifest"]["spec"]["ports"][0]["targetPort"] == "http-new"


# --------------------------------------------------------------------------- #
# Backend / port verification failures
# --------------------------------------------------------------------------- #


def test_no_ready_backends_rejected(client):
    seed_service_and_pods(
        client,
        pods=[pod_obj("p-starting", container_ports=NEW_PORT, ready=False)],
    )
    rv = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "web"},
    ).json()["resource_version"]
    resp = client.post(
        "/api/services/reconfigure", json=reconfigure_request(resource_version=rv)
    )
    assert resp.status_code == 409
    assert "no ready Pods" in resp.json()["detail"]["message"]

    svc = next(
        o
        for o in client.get("/api/target/objects", params={"namespace": "shop"}).json()
        if o["kind"] == "Service"
    )
    assert svc["resource_version"] == rv  # untouched


def test_matching_pod_without_labels_is_not_a_backend(client):
    seed_service_and_pods(
        client,
        pods=[pod_obj("p-other", labels={"app": "billing"}, container_ports=NEW_PORT)],
    )
    rv = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "web"},
    ).json()["resource_version"]
    resp = client.post(
        "/api/services/reconfigure", json=reconfigure_request(resource_version=rv)
    )
    assert resp.status_code == 409
    assert "no ready Pods" in resp.json()["detail"]["message"]


def test_missing_named_port_rejected_with_reason_and_service_untouched(client):
    effective = seed_service_and_pods(
        client,
        pods=[
            pod_obj("p1", container_ports=NEW_PORT),
            pod_obj("p2", container_ports=[{"name": "other-name", "containerPort": 8082}]),
        ],
    )
    rv = effective["resource_version"]
    resp = client.post(
        "/api/services/reconfigure", json=reconfigure_request(resource_version=rv)
    )
    assert resp.status_code == 400
    issues = resp.json()["detail"]["issues"]
    assert any("Pod/p2" in i and "no container port named http-new/TCP" in i for i in issues)

    svc = next(
        o
        for o in client.get("/api/target/objects", params={"namespace": "shop"}).json()
        if o["kind"] == "Service"
    )
    assert svc["resource_version"] == rv
    assert svc["manifest"]["spec"]["ports"][0]["targetPort"] == "http-old"


def test_ambiguous_named_port_rejected_with_candidates(client):
    ambiguous = [
        {"name": "http-new", "containerPort": 8081, "protocol": "TCP"},
        {"name": "http-new", "containerPort": 8082, "protocol": "TCP"},
    ]
    effective = seed_service_and_pods(
        client,
        pods=[
            pod_obj("p1", container_ports=NEW_PORT),
            pod_obj("p2", container_ports=ambiguous),
        ],
    )
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(resource_version=effective["resource_version"]),
    )
    assert resp.status_code == 400
    issues = resp.json()["detail"]["issues"]
    assert any("ambiguous" in i and "Pod/p2" in i and "8081" in i and "8082" in i for i in issues)


def test_port_name_with_wrong_protocol_is_not_a_match(client):
    # Same name exists but only as UDP; the TCP Service port must fail.
    effective = seed_service_and_pods(
        client,
        pods=[
            pod_obj(
                "p1",
                container_ports=[{"name": "http-new", "containerPort": 8081, "protocol": "UDP"}],
            )
        ],
    )
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(resource_version=effective["resource_version"]),
    )
    assert resp.status_code == 400
    assert "no container port named http-new/TCP" in resp.json()["detail"]["issues"][0]


def test_unknown_service_port_rejected(client):
    effective = seed_service_and_pods(
        client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
    )
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=effective["resource_version"],
            changes=[{"port": 9999, "protocol": "TCP", "new_target_port_name": "http-new"}],
        ),
    )
    assert resp.status_code == 400
    assert "has no port 9999/TCP" in resp.json()["detail"]["issues"][0]


def test_two_service_ports_must_both_resolve_atomically(client):
    svc = service_obj(
        ports=[
            {"name": "http", "port": 80, "protocol": "TCP", "targetPort": "http-old"},
            {"name": "metrics", "port": 8080, "protocol": "TCP", "targetPort": "metrics-old"},
        ]
    )
    effective = seed_service_and_pods(
        client,
        service=svc,
        pods=[
            pod_obj(
                "p1",
                container_ports=[
                    {"name": "http-new", "containerPort": 8081, "protocol": "TCP"},
                    # metrics-new intentionally missing
                ],
            )
        ],
    )
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=effective["resource_version"],
            changes=[
                {"port": 80, "protocol": "TCP", "new_target_port_name": "http-new"},
                {"port": 8080, "protocol": "TCP", "new_target_port_name": "metrics-new"},
            ],
        ),
    )
    assert resp.status_code == 400
    assert any("metrics-new/TCP" in i for i in resp.json()["detail"]["issues"])

    # Whole Service kept: neither port remapped, version unchanged.
    target = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    svc_now = next(o for o in target if o["kind"] == "Service")
    assert svc_now["resource_version"] == effective["resource_version"]
    assert [p["targetPort"] for p in svc_now["manifest"]["spec"]["ports"]] == [
        "http-old",
        "metrics-old",
    ]


def test_selectorless_service_rejected(client):
    headless = service_obj(selector={})
    seed_service_and_pods(
        client,
        service=headless,
        pods=[pod_obj("p1", container_ports=NEW_PORT)],
    )
    rv = client.get("/api/target/objects", params={"namespace": "shop"}).json()
    svc_rv = next(o for o in rv if o["kind"] == "Service")["resource_version"]
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(resource_version=svc_rv),
    )
    assert resp.status_code == 400
    assert "no label selector" in resp.json()["detail"]["message"]


def test_unknown_service_404(client):
    resp = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(resource_version="123"),
    )
    assert resp.status_code == 404
    assert client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "ghost"},
    ).status_code == 404


def test_effective_query_resolves_numeric_target_port(client):
    svc = service_obj(
        name="dns",
        ports=[{"name": "dns", "port": 53, "protocol": "UDP", "targetPort": 5353}],
    )
    seed_service_and_pods(
        client,
        service=svc,
        pods=[
            pod_obj(
                "p1",
                container_ports=[{"name": "dns-x", "containerPort": 5353, "protocol": "UDP"}],
            )
        ],
    )
    body = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "dns"},
    ).json()
    port = body["ports"][0]
    assert port["target_port"] == 5353
    assert port["ready_backend_count"] == 1
    backend = port["backends"][0]
    assert backend["actual_port"] == 5353
    assert backend["target_port_name"] is None  # numeric targetPort carries no name


def test_repeated_reconfigure_with_old_version_keeps_first_write(client):
    effective = seed_service_and_pods(
        client,
        pods=[
            pod_obj(
                "p1",
                container_ports=[
                    {"name": "new1", "containerPort": 1},
                    {"name": "new2", "containerPort": 2},
                ],
            )
        ],
    )
    rv = effective["resource_version"]
    first = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=rv,
            changes=[{"port": 80, "protocol": "TCP", "new_target_port_name": "new1"}],
        ),
    )
    assert first.status_code == 200

    second = client.post(
        "/api/services/reconfigure",
        json=reconfigure_request(
            resource_version=rv,
            changes=[{"port": 80, "protocol": "TCP", "new_target_port_name": "new2"}],
        ),
    )
    assert second.status_code == 409
    kept = client.get(
        "/api/services/effective",
        params={"namespace": "shop", "service_name": "web"},
    ).json()
    assert kept["ports"][0]["target_port"] == "new1"
    assert kept["resource_version"] == first.json()["resource_version"]


def test_duplicate_change_entry_rejected_by_schema(client):
    resp = client.post(
        "/api/services/reconfigure",
        json={
            "namespace": "shop",
            "service_name": "web",
            "resource_version": "1",
            "changes": [
                {"port": 80, "new_target_port_name": "a"},
                {"port": 80, "new_target_port_name": "b"},
            ],
        },
    )
    assert resp.status_code == 422


# --------------------------------------------------------------------------- #
# Interleaving with restores
# --------------------------------------------------------------------------- #


def _reconfigure_model(rv: str, **over: Any) -> ServiceReconfigureIn:
    payload = reconfigure_request(resource_version=rv, **over)
    return ServiceReconfigureIn(**payload)


def test_new_matching_pod_added_during_verification_is_included(app):
    with TestClient(app) as client:
        seed_service_and_pods(
            client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
        )
        rv = client.get(
            "/api/services/effective",
            params={"namespace": "shop", "service_name": "web"},
        ).json()["resource_version"]

        def add_backend(_ready_pods):
            client.post(
                "/api/restore-jobs",
                json={
                    "job_id": "j-late-backend",
                    "namespace": "shop",
                    "objects": [
                        pod_obj(
                            "p-late",
                            container_ports=[
                                {"name": "http-new", "containerPort": 9999}
                            ],
                            uid="src-pod-late",
                        )
                    ],
                },
            )

        result = reconfigure_service(
            app.state.store,
            app.state.target,
            _reconfigure_model(rv),
            on_verified=add_backend,
        )
        assert result["backend_count"] == 2
        names = {b["pod_name"] for b in result["changes"][0]["backends"]}
        assert names == {"p1", "p-late"}
        ports = {b["actual_port"] for b in result["changes"][0]["backends"]}
        assert ports == {8081, 9999}


def test_service_changed_during_verification_fails_stale_and_keeps_config(app):
    with TestClient(app) as client:
        effective = seed_service_and_pods(
            client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
        )
        rv = effective["resource_version"]

        def mutate_service(_ready_pods):
            # A separate concurrent writer moves the Service version by
            # changing an unrelated field (here: a reconfigure to another
            # valid targetPort, driven directly through the target store).
            row = app.state.target.get("Service", "shop", "web")
            manifest = row["manifest"]
            manifest["metadata"]["resourceVersion"] = str(int(rv) + 1000)
            manifest["spec"]["ports"][0]["name"] = "http-renamed"
            updated = app.state.store.target_update(
                "Service",
                "shop",
                "web",
                manifest,
                manifest["metadata"]["resourceVersion"],
                expected_resource_version=rv,
            )
            assert updated is not None

        with pytest.raises(ReconfigureError) as exc_info:
            reconfigure_service(
                app.state.store,
                app.state.target,
                _reconfigure_model(rv),
                on_verified=mutate_service,
            )
        assert exc_info.value.status_code == 409
        assert "resourceVersion expired during verification" in exc_info.value.message

        row = app.state.target.get("Service", "shop", "web")
        assert row["resource_version"] == str(int(rv) + 1000)
        # The concurrent change stays; our rejected remap was not applied.
        assert row["manifest"]["spec"]["ports"][0]["targetPort"] == "http-old"


def test_other_namespace_restore_writes_while_reconfiguration_in_flight(app):
    with TestClient(app) as client:
        seed_service_and_pods(
            client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
        )
        rv = client.get(
            "/api/services/effective",
            params={"namespace": "shop", "service_name": "web"},
        ).json()["resource_version"]

        restore_started = threading.Event()
        release = threading.Event()

        def restore_other_namespace():
            restore_started.set()
            release.wait(timeout=5)
            client.post(
                "/api/restore-jobs",
                json={
                    "job_id": "j-other-ns",
                    "namespace": "billing",
                    "objects": [
                        {
                            "apiVersion": "v1",
                            "kind": "ConfigMap",
                            "metadata": {"name": "billing-cm", "namespace": "billing"},
                            "data": {"ok": "yes"},
                        }
                    ],
                },
            )

        def hook(_ready_pods):
            t = threading.Thread(target=restore_other_namespace)
            t.start()
            restore_started.wait(timeout=5)
            release.set()
            t.join(timeout=5)

        result = reconfigure_service(
            app.state.store,
            app.state.target,
            _reconfigure_model(rv),
            on_verified=hook,
        )
        assert result["backend_count"] == 1

        # The other-namespace restore committed concurrently and is visible.
        billing = client.get("/api/target/objects", params={"namespace": "billing"}).json()
        assert [o["name"] for o in billing] == ["billing-cm"]
        job = client.get("/api/restore-jobs/j-other-ns").json()
        assert job["status"] == "completed"


def test_same_namespace_restore_can_commit_between_verify_and_commit(app):
    """A same-ns restore is not blocked; its new ready Pod joins the backends."""
    with TestClient(app) as client:
        seed_service_and_pods(
            client, pods=[pod_obj("p1", container_ports=NEW_PORT)]
        )
        rv = client.get(
            "/api/services/effective",
            params={"namespace": "shop", "service_name": "web"},
        ).json()["resource_version"]

        def add_same_ns_pod(_ready_pods):
            client.post(
                "/api/restore-jobs",
                json={
                    "job_id": "j-same-ns-late",
                    "namespace": "shop",
                    "objects": [
                        pod_obj(
                            "p-same-ns-late",
                            container_ports=[{"name": "http-new", "containerPort": 7777}],
                            uid="src-pod-same-ns",
                        )
                    ],
                },
            )

        result = reconfigure_service(
            app.state.store,
            app.state.target,
            _reconfigure_model(rv),
            on_verified=add_same_ns_pod,
        )
        assert result["backend_count"] == 2
        assert {b["pod_name"] for b in result["changes"][0]["backends"]} == {
            "p1",
            "p-same-ns-late",
        }


# --------------------------------------------------------------------------- #
# Restart persistence
# --------------------------------------------------------------------------- #


def test_reconfiguration_survives_restart_and_effective_query_works(db_path):
    app1 = create_app(db_path, resume_stale=False)
    with TestClient(app1) as c1:
        seed_service_and_pods(
            c1,
            pods=[
                pod_obj("p1", container_ports=NEW_PORT),
                pod_obj("p2", container_ports=[{"name": "http-new", "containerPort": 18081}]),
            ],
        )
        rv = c1.get(
            "/api/services/effective",
            params={"namespace": "shop", "service_name": "web"},
        ).json()["resource_version"]
        applied = c1.post(
            "/api/services/reconfigure",
            json=reconfigure_request(resource_version=rv),
        ).json()
        assert applied["resource_version"] != rv

    # New process, same SQLite volume.
    app2 = create_app(db_path, resume_stale=False)
    with TestClient(app2) as c2:
        effective = c2.get(
            "/api/services/effective",
            params={"namespace": "shop", "service_name": "web"},
        ).json()
        assert effective["resource_version"] == applied["resource_version"]
        assert effective["ports"][0]["target_port"] == "http-new"
        ports = {b["pod_name"]: b["actual_port"] for b in effective["ports"][0]["backends"]}
        assert ports == {"p1": 8081, "p2": 18081}

        target = c2.get("/api/target/objects", params={"namespace": "shop"}).json()
        svc = next(o for o in target if o["kind"] == "Service")
        assert svc["manifest"]["spec"]["ports"][0]["targetPort"] == "http-new"
