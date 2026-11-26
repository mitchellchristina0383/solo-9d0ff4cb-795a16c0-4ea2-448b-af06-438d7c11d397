"""Object factories and small assertions helpers for tests/e2e."""
from __future__ import annotations

import time
from typing import Any

import httpx


def dep_rs_pod(prefix: str = "web", namespace: str = "shop") -> list[dict[str, Any]]:
    dep, rs, pod = prefix, f"{prefix}-rs", f"{prefix}-pod"
    return [
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": dep, "namespace": namespace, "uid": f"src-dep-{prefix}"},
            "spec": {"replicas": 2, "template": {"spec": {"containers": [{"name": "web", "image": "nginx:1.27"}]}}},
        },
        {
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {
                "name": rs,
                "namespace": namespace,
                "uid": f"src-rs-{prefix}",
                "ownerReferences": [
                    {"apiVersion": "apps/v1", "kind": "Deployment", "name": dep, "uid": f"src-dep-{prefix}", "controller": True}
                ],
            },
            "spec": {"replicas": 2},
        },
        {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod,
                "namespace": namespace,
                "uid": f"src-pod-{prefix}",
                "labels": {"app": prefix},
                "ownerReferences": [
                    {"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": rs, "uid": f"src-rs-{prefix}", "controller": True}
                ],
            },
            "spec": {"containers": [{"name": "web", "image": "nginx:1.27"}]},
        },
    ]


def status_map(body: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {o["object_key"]: o for o in body["objects"]}


def wait_for_job(
    client: httpx.Client | Any,
    job_id: str,
    terminal: tuple[str, ...] = ("completed", "completed_with_conflicts", "incomplete"),
    timeout: float = 5.0,
) -> dict[str, Any]:
    deadline = time.time() + timeout
    body: dict[str, Any] | None = None
    while time.time() < deadline:
        resp = client.get(f"/api/restore-jobs/{job_id}")
        resp.raise_for_status()
        body = resp.json()
        if body["status"] in terminal:
            return body
        time.sleep(0.02)
    raise AssertionError(f"job did not reach terminal state: {body and body['status']}")
