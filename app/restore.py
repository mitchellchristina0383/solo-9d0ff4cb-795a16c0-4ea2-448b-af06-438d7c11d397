"""Validation, dependency planning and the restore execution engine.

Correctness invariants implemented here:

* owners are always processed before their in-package dependants;
* a child is only created once the owner's **new** target UID is confirmed;
* every create is reconciled against the target by (kind/namespace/name) plus
  ticket provenance, so retrying a ticket reclaims objects whose create
  receipt was lost instead of creating duplicates;
* a foreign same-kind/same-name object marks that node ``conflict`` and the
  whole descendant subtree ``skipped_conflict``, while unrelated branches
  keep restoring.
"""
from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass
from typing import Any

from .config import (
    CONFIRMED_STATUSES,
    CONFLICT_BAD_STATUSES,
    JOB_COMPLETED,
    JOB_COMPLETED_CONFLICTS,
    JOB_INCOMPLETE,
    JOB_RUNNING,
    ST_ADOPTED,
    ST_CONFLICT,
    ST_CREATED,
    ST_ERROR,
    ST_PENDING,
    ST_RECEIPT_LOST,
    ST_SKIPPED_CONFLICT,
    ST_WAITING_OWNER,
)
from .db import ObjectRecord, Store
from .kube import build_create_manifest, ensure_namespace, object_key
from .target import ReceiptLost, SimulatedTarget, TargetConflict


class JobValidationError(Exception):
    def __init__(self, issues: list[str]):
        super().__init__("; ".join(issues))
        self.issues = issues


@dataclass
class PlannedObject:
    seq: int
    key: str
    api_version: str
    kind: str
    namespace: str
    name: str
    source_uid: str | None
    owner_key: str | None
    manifest: dict[str, Any]


# --------------------------------------------------------------------------- #
# Validation + planning
# --------------------------------------------------------------------------- #


def _resolve_owner_key(
    ref: dict[str, Any],
    uid_index: dict[str, str],
    key_index: set[str],
    key_source_uid: dict[str, str | None],
) -> str | None:
    ref_uid = ref.get("uid")
    if ref_uid and ref_uid in uid_index:
        return uid_index[ref_uid]

    kind, name = ref.get("kind"), ref.get("name")
    if kind and name:
        key = object_key(kind, name)
        if key in key_index:
            owner_source_uid = key_source_uid.get(key)
            # If both sides carry different explicit UIDs, the reference is
            # to some other (out-of-package) object despite the name match.
            if ref_uid and owner_source_uid and ref_uid != owner_source_uid:
                return None
            return key
    return None


def plan_objects(
    default_namespace: str | None, raw_objects: list[Any]
) -> tuple[str, list[PlannedObject]]:
    issues: list[str] = []

    if not isinstance(raw_objects, list) or not raw_objects:
        raise JobValidationError(["'objects' must be a non-empty array"])

    # Structural checks ------------------------------------------------------
    for i, obj in enumerate(raw_objects):
        where = f"objects[{i}]"
        if not isinstance(obj, dict):
            issues.append(f"{where}: must be a JSON object")
            continue
        if not obj.get("kind") or not isinstance(obj.get("kind"), str):
            issues.append(f"{where}: missing string 'kind'")
        meta = obj.get("metadata")
        if not isinstance(meta, dict) or not meta.get("name"):
            issues.append(f"{where}: missing 'metadata.name'")
        if "apiVersion" not in obj:
            issues.append(f"{where} ({obj.get('kind', '?')}): missing 'apiVersion'")

    if issues:
        raise JobValidationError(issues)

    # Namespace normalization ------------------------------------------------
    namespaces = {
        (obj.get("metadata") or {}).get("namespace") or default_namespace
        for obj in raw_objects
    }
    if len(namespaces) != 1 or None in namespaces:
        raise JobValidationError(
            [
                "all objects must share one namespace: set 'namespace' in the "
                "request or metadata.namespace on every object"
            ]
        )
    namespace = namespaces.pop()

    normalized = [ensure_namespace(obj, namespace) for obj in raw_objects]

    # Duplicate kind/name inside the package --------------------------------
    seen: dict[str, int] = {}
    for i, obj in enumerate(normalized):
        key = object_key(obj["kind"], obj["metadata"]["name"])
        if key in seen:
            issues.append(
                f"duplicate object {key}: objects[{seen[key]}] and objects[{i}]"
            )
        else:
            seen[key] = i
    if issues:
        raise JobValidationError(issues)

    uid_index: dict[str, str] = {}
    key_source_uid: dict[str, str | None] = {}
    for obj in normalized:
        key = object_key(obj["kind"], obj["metadata"]["name"])
        source_uid = obj["metadata"].get("uid")
        key_source_uid[key] = source_uid
        if source_uid:
            uid_index[source_uid] = key

    # Owner resolution: at most one in-package owner -------------------------
    owner_of: dict[str, str | None] = {}
    for obj in normalized:
        key = object_key(obj["kind"], obj["metadata"]["name"])
        refs = (obj.get("metadata") or {}).get("ownerReferences") or []
        if not isinstance(refs, list):
            issues.append(f"{key}: metadata.ownerReferences must be a list")
            continue
        in_package: set[str] = set()
        for ref in refs:
            if not isinstance(ref, dict):
                continue
            owner_key = _resolve_owner_key(
                ref, uid_index, set(seen.keys()), key_source_uid
            )
            if owner_key is not None and owner_key != key:
                in_package.add(owner_key)
        if len(in_package) > 1:
            issues.append(
                f"{key}: object has {len(in_package)} in-package owners "
                f"({', '.join(sorted(in_package))}); at most one is allowed"
            )
        owner_of[key] = next(iter(in_package)) if in_package else None

    if issues:
        raise JobValidationError(issues)

    # Cycle detection --------------------------------------------------------
    cycle = _find_cycle(set(seen.keys()), owner_of)
    if cycle:
        raise JobValidationError(
            ["owner relationship contains a cycle: " + " -> ".join(cycle)]
        )

    planned: list[PlannedObject] = []
    for i, obj in enumerate(normalized):
        meta = obj["metadata"]
        key = object_key(obj["kind"], meta["name"])
        planned.append(
            PlannedObject(
                seq=i,
                key=key,
                api_version=obj.get("apiVersion", "v1"),
                kind=obj["kind"],
                namespace=namespace,
                name=meta["name"],
                source_uid=meta.get("uid"),
                owner_key=owner_of[key],
                manifest=obj,
            )
        )
    return namespace, planned


def _find_cycle(keys: set[str], owner_of: dict[str, str | None]) -> list[str] | None:
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {k: WHITE for k in keys}
    stack: list[str] = []

    def visit(node: str) -> list[str] | None:
        color[node] = GRAY
        stack.append(node)
        owner = owner_of.get(node)
        if owner is not None and owner in keys:
            if color[owner] == GRAY:
                idx = stack.index(owner)
                return stack[idx:] + [owner]
            if color[owner] == WHITE:
                found = visit(owner)
                if found:
                    return found
        stack.pop()
        color[node] = BLACK
        return None

    for k in sorted(keys):
        if color[k] == WHITE:
            found = visit(k)
            if found:
                return found
    return None


def topological_order(records: list[ObjectRecord]) -> list[str]:
    """Owner-first ordering with input sequence as stable tie-breaker."""
    by_key = {r.object_key: r for r in records}
    children: dict[str, list[str]] = {k: [] for k in by_key}
    indegree: dict[str, int] = {k: 0 for k in by_key}

    for r in records:
        if r.owner_key and r.owner_key in by_key:
            indegree[r.object_key] += 1
            children[r.owner_key].append(r.object_key)

    ready = sorted((r.seq, k) for k, d in indegree.items() if d == 0)
    order: list[str] = []
    while ready:
        ready.sort()
        _, key = ready.pop(0)
        order.append(key)
        for child in children[key]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append((by_key[child].seq, child))

    if len(order) != len(records):
        # Validated at submission; defensive fallback to input order.
        seen = set(order)
        order.extend(r.object_key for r in records if r.object_key not in seen)
    return order


def request_hash(
    namespace: str | None,
    objects: list[dict[str, Any]],
    faults: list[dict[str, Any]],
) -> str:
    payload = json.dumps(
        {"namespace": namespace, "objects": objects, "faults": faults},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# Execution
# --------------------------------------------------------------------------- #

_locks_guard = threading.Lock()
_job_locks: dict[str, threading.Lock] = {}


def _job_lock(job_id: str) -> threading.Lock:
    with _locks_guard:
        lock = _job_locks.get(job_id)
        if lock is None:
            lock = threading.Lock()
            _job_locks[job_id] = lock
        return lock


def try_run_job(store: Store, target: SimulatedTarget, job_id: str) -> bool:
    """Run one reconciliation pass. Returns False if the job is already running."""
    lock = _job_lock(job_id)
    if not lock.acquire(blocking=False):
        return False
    try:
        _run_job(store, target, job_id)
    finally:
        lock.release()
    return True


def _run_job(store: Store, target: SimulatedTarget, job_id: str) -> None:
    job = store.get_job(job_id)
    if job is None:
        return
    store.set_job_status(job_id, JOB_RUNNING)

    records = store.list_objects(job_id)
    states = {r.object_key: r for r in records}

    for key in topological_order(records):
        rec = states[key]
        try:
            _process_one(store, target, job_id, rec, states)
        except Exception as exc:  # defensive: one bad object never kills the pass
            _set_state(
                rec,
                store,
                status=ST_ERROR,
                message=f"internal restore error: {type(exc).__name__}: {exc}",
            )

    final_records = store.list_objects(job_id)
    counts: dict[str, int] = {}
    for r in final_records:
        counts[r.status] = counts.get(r.status, 0) + 1

    unfinished = sum(
        counts.get(s, 0)
        for s in (
            ST_PENDING,
            ST_WAITING_OWNER,
            ST_RECEIPT_LOST,
            ST_ERROR,
        )
    )
    conflicts = counts.get(ST_CONFLICT, 0) + counts.get(ST_SKIPPED_CONFLICT, 0)

    if unfinished:
        status = JOB_INCOMPLETE
        message = (
            f"{unfinished} object(s) not confirmed yet; retry ticket {job_id} "
            "to reconcile"
        )
    elif conflicts:
        status = JOB_COMPLETED_CONFLICTS
        message = f"{counts.get(ST_CONFLICT, 0)} conflict(s); " f"{conflicts} node(s) skipped in total"
    else:
        status = JOB_COMPLETED
        message = f"all {len(final_records)} object(s) restored and confirmed"
    store.set_job_status(job_id, status, message)


def _set_state(
    rec: ObjectRecord,
    store: Store,
    *,
    status: str | None = None,
    target_uid: str | None = None,
    message: str | None = None,
) -> None:
    store.update_object(
        rec.job_id,
        rec.object_key,
        status=status,
        target_uid=target_uid,
        message=message,
    )
    if status is not None:
        rec.status = status
    if target_uid is not None:
        rec.target_uid = target_uid
    if message is not None:
        rec.message = message


def _provenance_is_ours(existing: dict[str, Any], job_id: str, key: str) -> bool:
    pjob = existing.get("provenance_job")
    pkey = existing.get("provenance_key")
    if pjob != job_id:
        return False
    return pkey is None or pkey == key


def _process_one(
    store: Store,
    target: SimulatedTarget,
    job_id: str,
    rec: ObjectRecord,
    states: dict[str, ObjectRecord],
) -> None:
    # 1) Owner gate ----------------------------------------------------------
    owner = states.get(rec.owner_key) if rec.owner_key else None
    if owner is not None:
        if owner.status in CONFLICT_BAD_STATUSES:
            _set_state(
                rec,
                store,
                status=ST_SKIPPED_CONFLICT,
                target_uid=None,
                message=(
                    f"skipped because owner {owner.object_key} is "
                    f"{owner.status}: {owner.message or 'foreign conflict'}"
                ),
            )
            return
        if owner.status not in CONFIRMED_STATUSES:
            _set_state(
                rec,
                store,
                status=ST_WAITING_OWNER,
                message=(
                    f"waiting for confirmed target UID of owner "
                    f"{owner.object_key} (currently {owner.status})"
                ),
            )
            return

    # 2) Reconcile: maybe the object already exists at the target -----------
    existing = target.get(rec.kind, rec.namespace, rec.name)
    if existing is not None:
        if _provenance_is_ours(existing, job_id, rec.object_key):
            uid = existing["uid"]
            if rec.status in CONFIRMED_STATUSES and rec.target_uid == uid:
                _set_state(
                    rec,
                    store,
                    message=f"verified existing target object with UID {uid}",
                )
            else:
                _set_state(
                    rec,
                    store,
                    status=ST_ADOPTED,
                    target_uid=uid,
                    message=(
                        "reclaimed object already created by this ticket "
                        f"(lost/unknown receipt); target UID {uid} confirmed"
                    ),
                )
            return

        foreign_job = existing.get("provenance_job")
        provenance = (
            f"restore ticket {foreign_job}"
            if foreign_job
            else "no restore-ticket provenance (pre-existing/foreign object)"
        )
        _set_state(
            rec,
            store,
            status=ST_CONFLICT,
            target_uid=None,
            message=(
                f"target already has {rec.kind}/{rec.name} in namespace "
                f"{rec.namespace} with UID {existing['uid']} from elsewhere "
                f"({provenance}); reporting conflict and skipping subtree"
            ),
        )
        return

    # 3) Create at the target -----------------------------------------------
    if rec.status in CONFIRMED_STATUSES and rec.target_uid:
        # Our recorded object vanished from the target (e.g. target reset).
        # Fall through and recreate it.
        pass

    manifest = build_create_manifest(
        rec.manifest,
        job_id=job_id,
        key=rec.object_key,
        owner=owner,
        owner_target_uid=owner.target_uid if owner else None,
        source_uid=rec.source_uid,
    )

    store.update_object(job_id, rec.object_key, increment_attempts=True)
    rec.attempts += 1

    try:
        created = target.create(
            manifest, job_id=job_id, fault_key=rec.object_key
        )
    except ReceiptLost as exc:
        # The target persisted the object and minted a UID, but we must not
        # learn it from this call. Retry reconciles and adopts it.
        _set_state(
            rec,
            store,
            status=ST_RECEIPT_LOST,
            message=(
                f"{exc}. The create was committed but its receipt is unknown; "
                "retry this ticket to reclaim the object by provenance."
            ),
        )
        return
    except TargetConflict as exc:
        existing = target.get(rec.kind, rec.namespace, rec.name) or (
            exc.existing if isinstance(exc.existing, dict) else None
        )
        if existing and _provenance_is_ours(existing, job_id, rec.object_key):
            _set_state(
                rec,
                store,
                status=ST_ADOPTED,
                target_uid=existing["uid"],
                message="reclaimed object after a target-side create conflict",
            )
        else:
            foreign_job = (existing or {}).get("provenance_job")
            provenance = (
                f"restore ticket {foreign_job}"
                if foreign_job
                else "no restore-ticket provenance"
            )
            _set_state(
                rec,
                store,
                status=ST_CONFLICT,
                target_uid=None,
                message=(
                    f"target conflict: {rec.kind}/{rec.name} already exists "
                    f"from elsewhere ({provenance}); subtree skipped"
                ),
            )
        return
    except Exception as exc:  # network/5xx style failure: retryable
        _set_state(
            rec,
            store,
            status=ST_ERROR,
            message=f"create failed: {type(exc).__name__}: {exc}",
        )
        return

    _set_state(
        rec,
        store,
        status=ST_CREATED,
        target_uid=created["uid"],
        message=f"created in target with new UID {created['uid']}",
    )
