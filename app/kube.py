"""Helpers for dealing with Kubernetes-shaped JSON objects."""
from __future__ import annotations

import copy
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from .config import PROVENANCE_JOB, PROVENANCE_KEY, PROVENANCE_SOURCE_UID

# Metadata fields assigned by the API server / controllers. They must not be
# copied into a Create call against the new cluster.
SERVER_METADATA_FIELDS = (
    "uid",
    "resourceVersion",
    "generation",
    "creationTimestamp",
    "deletionTimestamp",
    "deletionGracePeriodSeconds",
    "managedFields",
    "selfLink",
)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def new_uid() -> str:
    return str(uuid4())


def object_key(kind: str, name: str) -> str:
    """Stable in-package / target uniqueness key: ``Kind/name``.

    Same kind + same name is what the task defines as a collision. The
    namespace is tracked separately (everything in one job shares it).
    """
    return f"{kind}/{name}"


def key_of_manifest(obj: dict[str, Any]) -> str:
    return object_key(obj["kind"], obj["metadata"]["name"])


def ensure_namespace(obj: dict[str, Any], namespace: str) -> dict[str, Any]:
    """Return a deep copy with ``metadata.namespace`` normalized."""
    out = copy.deepcopy(obj)
    meta = out.setdefault("metadata", {})
    if not meta.get("namespace"):
        meta["namespace"] = namespace
    return out


def ref_matches_owner(ref: dict[str, Any], owner: "ObjectRecord") -> bool:  # noqa: F821
    """Whether an ownerReference points at the planned in-package owner."""
    ref_uid = ref.get("uid")
    if ref_uid and owner.source_uid and ref_uid == owner.source_uid:
        return True
    if ref.get("kind") == owner.kind and ref.get("name") == owner.name:
        # Name/kind only count when the UIDs do not openly disagree.
        if not ref_uid or not owner.source_uid or ref_uid == owner.source_uid:
            return True
    return False


def build_create_manifest(
    manifest: dict[str, Any],
    *,
    job_id: str,
    key: str,
    owner: "ObjectRecord | None" = None,  # noqa: F821
    owner_target_uid: str | None = None,
    source_uid: str | None = None,
) -> dict[str, Any]:
    """Prepare the body sent to the target cluster.

    * keeps the full object configuration (spec/data/labels/annotations/...),
    * drops server-managed metadata from the source cluster,
    * stamps ticket provenance used for idempotent reclamation,
    * rewrites the in-package ownerReference UID to the confirmed new UID.
    """
    out = copy.deepcopy(manifest)
    meta = out.setdefault("metadata", {})

    for field in SERVER_METADATA_FIELDS:
        meta.pop(field, None)

    annotations = dict(meta.get("annotations") or {})
    annotations[PROVENANCE_JOB] = job_id
    annotations[PROVENANCE_KEY] = key
    if source_uid:
        annotations[PROVENANCE_SOURCE_UID] = source_uid
    meta["annotations"] = annotations

    if owner is not None and owner_target_uid:
        for ref in meta.get("ownerReferences") or []:
            if ref_matches_owner(ref, owner):
                ref["uid"] = owner_target_uid

    return out
