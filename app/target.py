"""A local, persistent simulation of the destination Kubernetes API.

It enforces the same uniqueness as Kubernetes on (kind, namespace, name),
mints a brand-new UID for every successful create, and can be told to lose
the create *receipt* after the object has already been persisted. That models
a response/network failure where the client cannot know whether the create
landed.
"""
from __future__ import annotations

import json
import time
from typing import Any

from .db import Store
from .kube import new_uid, utcnow_iso


class TargetError(Exception):
    pass


class TargetConflict(TargetError):
    """409: an object of same kind/namespace/name already exists."""

    def __init__(self, message: str, existing: dict[str, Any]):
        super().__init__(message)
        self.existing = existing


class ReceiptLost(TargetError):
    """The target committed the object but the response never reached us.

    Deliberately carries no UID: the caller must reconcile by identity and
    provenance on retry instead of learning the result of this call.
    """


class SimulatedTarget:
    def __init__(self, store: Store):
        self.store = store

    # ---- reads ----

    def get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        row = self.store.target_get(kind, namespace, name)
        if row is None:
            return None
        return self._decorate(row)

    def list(self, namespace: str | None = None) -> list[dict[str, Any]]:
        return [self._decorate(r) for r in self.store.target_list(namespace)]

    @staticmethod
    def _decorate(row: dict[str, Any]) -> dict[str, Any]:
        row["manifest"] = json.loads(row["manifest"])
        return row

    # ---- writes ----

    def create(
        self,
        manifest: dict[str, Any],
        *,
        job_id: str | None = None,
        fault_key: str | None = None,
    ) -> dict[str, Any]:
        kind = manifest["kind"]
        name = manifest["metadata"]["name"]
        namespace = manifest["metadata"].get("namespace", "default")
        api_version = manifest.get("apiVersion", "v1")

        existing = self.store.target_get(kind, namespace, name)
        if existing is not None:
            decorated = self._decorate(existing)
            raise TargetConflict(
                f"{kind}/{name} already exists in namespace {namespace}",
                decorated,
            )

        uid = new_uid()
        resource_version = str(int(time.time() * 1_000_000))
        stored_manifest = json.loads(json.dumps(manifest, ensure_ascii=False))
        meta = stored_manifest.setdefault("metadata", {})
        meta["uid"] = uid
        meta["resourceVersion"] = resource_version
        meta["creationTimestamp"] = utcnow_iso()

        annotations = meta.get("annotations") or {}
        record = {
            "kind": kind,
            "namespace": namespace,
            "name": name,
            "api_version": api_version,
            "uid": uid,
            "resource_version": resource_version,
            "manifest": stored_manifest,
            "provenance_job": annotations.get("restore.example.io/job-id"),
            "provenance_key": annotations.get("restore.example.io/object-key"),
        }
        # Persist first: from this moment the object exists at the target.
        self.store.target_insert(record)

        # Fault injection: lose the receipt *after* a successful commit.
        if job_id and fault_key and self.store.consume_fault(job_id, fault_key):
            raise ReceiptLost(
                f"connection to target reset after creating {kind}/{name}; "
                "receipt was lost"
            )

        row = self.store.target_get(kind, namespace, name)
        return self._decorate(row)  # type: ignore[arg-type]

    def plant_foreign(self, manifest: dict[str, Any]) -> dict[str, Any]:
        """Insert an object that did **not** come from a restore ticket.

        Used to simulate a same-name object already living in the new cluster.
        A caller-supplied metadata.uid is preserved so tests can tell objects
        apart; otherwise the simulator mints one.
        """
        kind = manifest["kind"]
        name = manifest["metadata"]["name"]
        namespace = manifest["metadata"].get("namespace", "default")
        if self.store.target_get(kind, namespace, name) is not None:
            raise TargetConflict(
                f"{kind}/{name} already exists in namespace {namespace}",
                self.get(kind, namespace, name) or {},
            )

        stored = json.loads(json.dumps(manifest, ensure_ascii=False))
        meta = stored.setdefault("metadata", {})
        uid = meta.get("uid") or new_uid()
        meta["uid"] = uid
        rv = meta.get("resourceVersion") or str(int(time.time() * 1_000_000))
        meta["resourceVersion"] = rv
        meta.setdefault("creationTimestamp", utcnow_iso())
        annotations = meta.get("annotations") or {}

        record = {
            "kind": kind,
            "namespace": namespace,
            "name": name,
            "api_version": manifest.get("apiVersion", "v1"),
            "uid": uid,
            "resource_version": rv,
            "manifest": stored,
            "provenance_job": annotations.get("restore.example.io/job-id"),
            "provenance_key": annotations.get("restore.example.io/object-key"),
        }
        self.store.target_insert(record)
        return self.get(kind, namespace, name)  # type: ignore[return-value]
