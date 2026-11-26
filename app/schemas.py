"""Pydantic request/response schemas (also drives the /docs UI)."""
from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class FaultRuleIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    object_key: str | None = Field(
        default=None,
        description="Target object in `Kind/name` form (same namespace).",
        examples=["ReplicaSet/web-7d9f6b8c5"],
    )
    kind: str | None = Field(default=None, description="Optional with `name`.")
    name: str | None = None
    lose_receipt_times: int = Field(
        default=1,
        ge=1,
        le=20,
        description=(
            "The simulated target commits the create and then loses the "
            "response this many times."
        ),
    )

    def resolved_key(self) -> str:
        if self.object_key:
            return self.object_key
        if self.kind and self.name:
            return f"{self.kind}/{self.name}"
        raise ValueError("fault needs object_key or kind+name")


SHOP_EXAMPLE: dict[str, Any] = {
    "job_id": "restore-demo-0001",
    "namespace": "shop",
    "faults": [
        {
            "object_key": "ReplicaSet/web-7d9f6b8c5",
            "lose_receipt_times": 1,
        }
    ],
    "objects": [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "shop-config",
                "namespace": "shop",
                "uid": "src-uid-config-1",
                "labels": {"app": "web"},
            },
            "data": {"LOG_LEVEL": "info", "FEATURE_X": "on"},
        },
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "web",
                "namespace": "shop",
                "uid": "src-uid-deploy-1",
                "labels": {"app": "web"},
            },
            "spec": {
                "replicas": 2,
                "selector": {"matchLabels": {"app": "web"}},
                "template": {
                    "metadata": {"labels": {"app": "web"}},
                    "spec": {
                        "containers": [
                            {"name": "web", "image": "nginx:1.27", "ports": [{"containerPort": 8080}]}
                        ]
                    },
                },
            },
        },
        {
            "apiVersion": "apps/v1",
            "kind": "ReplicaSet",
            "metadata": {
                "name": "web-7d9f6b8c5",
                "namespace": "shop",
                "uid": "src-uid-rs-1",
                "labels": {"app": "web", "pod-template-hash": "7d9f6b8c5"},
                "ownerReferences": [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "name": "web",
                        "uid": "src-uid-deploy-1",
                        "controller": True,
                        "blockOwnerDeletion": True,
                    }
                ],
            },
            "spec": {"replicas": 2},
        },
        {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "web-7d9f6b8c5-abcde",
                "namespace": "shop",
                "uid": "src-uid-pod-1",
                "labels": {"app": "web"},
                "ownerReferences": [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "ReplicaSet",
                        "name": "web-7d9f6b8c5",
                        "uid": "src-uid-rs-1",
                        "controller": True,
                        "blockOwnerDeletion": True,
                    }
                ],
            },
            "spec": {"containers": [{"name": "web", "image": "nginx:1.27"}]},
        },
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "db-credentials", "namespace": "shop", "uid": "src-uid-secret-1"},
            "type": "Opaque",
            "stringData": {"password": "restore-me"},
        },
    ],
}

COLLISION_JOB_EXAMPLE: dict[str, Any] = {
    "job_id": "restore-collision-0001",
    "namespace": "shop",
    "objects": [
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "shared-config", "namespace": "shop", "uid": "src-uid-shared"},
            "data": {"keep": "backup-value"},
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "shared-child",
                "namespace": "shop",
                "uid": "src-uid-shared-child",
                "ownerReferences": [
                    {"apiVersion": "v1", "kind": "ConfigMap", "name": "shared-config", "uid": "src-uid-shared"}
                ],
            },
            "data": {"child": "yes"},
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "independent-config", "namespace": "shop", "uid": "src-uid-independent"},
            "data": {"branch": "independent"},
        },
    ],
}

FOREIGN_OBJECT_EXAMPLE: dict[str, Any] = {
    "apiVersion": "v1",
    "kind": "ConfigMap",
    "metadata": {"name": "shared-config", "namespace": "shop", "uid": "foreign-fixed-uid"},
    "data": {"keep": "already-in-target"},
}

HAPPY_EXAMPLE: dict[str, Any] = {
    **{k: v for k, v in SHOP_EXAMPLE.items() if k != "faults"},
    "job_id": "restore-happy-0001",
}

# Rendered as named examples in Swagger UI's request-body dropdown.
JOB_CREATE_OPENAPI_EXTRA: dict[str, Any] = {
    "requestBody": {
        "content": {
            "application/json": {
                "examples": {
                    "lost-receipt-demo": {
                        "summary": "Shop backup + one lost create receipt",
                        "description": (
                            "First call ends `incomplete`: the ReplicaSet is "
                            "`receipt_lost` and its Pod `waiting_owner`. Then call "
                            "POST /api/restore-jobs/restore-demo-0001/retry."
                        ),
                        "value": SHOP_EXAMPLE,
                    },
                    "collision-demo": {
                        "summary": "Foreign name collision + subtree skip",
                        "description": (
                            "First submit the foreign object example via "
                            "POST /api/target/objects, then submit this ticket."
                        ),
                        "value": COLLISION_JOB_EXAMPLE,
                    },
                    "happy-path": {
                        "summary": "Shop backup without fault injection",
                        "value": HAPPY_EXAMPLE,
                    },
                }
            }
        }
    }
}


class RestoreJobCreate(BaseModel):
    model_config = ConfigDict(
        extra="ignore",
        json_schema_extra={"examples": [SHOP_EXAMPLE, COLLISION_JOB_EXAMPLE]},
    )

    job_id: str | None = Field(
        default=None,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$",
        description="Ticket number. Generated when omitted. Reuse it to retry.",
    )
    namespace: str | None = Field(
        default=None,
        description="Shared namespace; may be omitted when every object sets metadata.namespace.",
    )
    objects: list[dict[str, Any]] = Field(
        min_length=1, description="Kubernetes object JSON documents, all in one namespace."
    )
    faults: list[FaultRuleIn] = Field(
        default_factory=list,
        description="Fault injection rules for the local simulated target.",
    )
    auto_run: bool = Field(
        default=True,
        description="Run a restore pass immediately. Set false to only open the ticket.",
    )


class ObjectStatusOut(BaseModel):
    seq: int
    object_key: str = Field(description="`Kind/name`")
    api_version: str
    kind: str
    namespace: str
    name: str
    source_uid: str | None
    owner_key: str | None
    status: str = Field(
        description=(
            "pending | waiting_owner | receipt_lost | created | adopted | "
            "conflict | skipped_conflict | error"
        )
    )
    target_uid: str | None = Field(description="New UID confirmed in the target, when available.")
    message: str | None
    attempts: int
    updated_at: str


class JobOut(BaseModel):
    job_id: str
    namespace: str
    status: str = Field(
        description="pending | running | incomplete | completed | completed_with_conflicts"
    )
    request_hash: str | None = None
    message: str | None
    created_at: str
    updated_at: str
    counts: dict[str, int]
    objects: list[ObjectStatusOut]


class JobSummaryOut(BaseModel):
    job_id: str
    namespace: str
    status: str
    message: str | None
    created_at: str
    updated_at: str
    counts: dict[str, int] | None = None


class TargetObjectOut(BaseModel):
    kind: str
    namespace: str
    name: str
    api_version: str
    uid: str
    resource_version: str
    provenance_job: str | None
    provenance_key: str | None
    manifest: dict[str, Any]
    created_at: str
