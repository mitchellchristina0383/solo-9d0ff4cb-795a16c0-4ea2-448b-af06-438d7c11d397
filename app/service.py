"""Application service: opening tickets and assembling views."""
from __future__ import annotations

from typing import Any

from .config import JOB_PENDING, JOB_RUNNING
from .db import Store
from .kube import new_uid
from .restore import (
    JobValidationError,
    plan_objects,
    request_hash,
    try_run_job,
)
from .target import SimulatedTarget


def job_view(store: Store, job_id: str) -> dict[str, Any] | None:
    job = store.get_job(job_id)
    if job is None:
        return None
    objects = store.list_objects(job_id)
    counts: dict[str, int] = {}
    for o in objects:
        counts[o.status] = counts.get(o.status, 0) + 1
    return {
        **job,
        "counts": counts,
        "objects": [o.view() for o in objects],
    }


def job_summaries(store: Store) -> list[dict[str, Any]]:
    out = []
    for j in store.list_jobs():
        objects = store.list_objects(j["job_id"])
        counts: dict[str, int] = {}
        for o in objects:
            counts[o.status] = counts.get(o.status, 0) + 1
        out.append({**j, "counts": counts})
    return out


def open_job(
    store: Store,
    target: SimulatedTarget,
    *,
    job_id: str | None,
    namespace: str | None,
    objects: list[Any],
    faults: list[dict[str, Any]] | None,
    auto_run: bool,
) -> tuple[dict[str, Any], bool]:
    """Create a ticket (or replay an identical one) and maybe run it.

    Returns ``(job_view, newly_created)``. Raises JobValidationError or
    ValueError (ticket id reused with a different request).
    """
    faults = faults or []
    ns, planned = plan_objects(namespace, objects)

    resolved_faults: list[dict[str, Any]] = []
    planned_keys = {p.key for p in planned}
    for f in faults:
        key = f.get("object_key") or (
            f"{f['kind']}/{f['name']}" if f.get("kind") and f.get("name") else None
        )
        if not key:
            raise JobValidationError(
                ["each fault needs 'object_key' ('Kind/name') or kind+name"]
            )
        if key not in planned_keys:
            raise JobValidationError(
                [f"fault targets {key}, which is not part of the object package"]
            )
        resolved_faults.append(
            {"object_key": key, "lose_receipt_times": int(f.get("lose_receipt_times", 1))}
        )

    req_hash = request_hash(namespace, objects, resolved_faults)
    if not job_id:
        job_id = f"restore-{new_uid().replace('-', '')[:12]}"

    existing = store.get_job(job_id)
    if existing is not None:
        if existing["request_hash"] != req_hash:
            raise ValueError(
                f"ticket {job_id} already exists with a different request body"
            )
        # Re-POST of the same ticket behaves like a retry/reconciliation.
        try_run_job(store, target, job_id)
        view = job_view(store, job_id)
        assert view is not None
        return view, False

    store.create_job(
        job_id=job_id,
        namespace=ns,
        status=JOB_RUNNING if auto_run else JOB_PENDING,
        request_hash=req_hash,
        fault_config=resolved_faults,
    )
    for p in planned:
        store.insert_object(
            job_id=job_id,
            seq=p.seq,
            key=p.key,
            api_version=p.api_version,
            kind=p.kind,
            namespace=p.namespace,
            name=p.name,
            source_uid=p.source_uid,
            owner_key=p.owner_key,
            manifest=p.manifest,
        )
    for f in resolved_faults:
        store.add_fault_rule(job_id, f["object_key"], f["lose_receipt_times"])

    if auto_run:
        try_run_job(store, target, job_id)

    view = job_view(store, job_id)
    assert view is not None
    return view, True
