"""Service targetPort reconfiguration against the simulated target cluster.

A restored Service may still reference a *named* container port that no longer
exists on the restored workloads. Operators can remap those targetPorts here.

Correctness invariants (all enforced in this module):

* the request carries the Service's current ``resourceVersion``; any mismatch
  is rejected and **no part** of the Service configuration is modified;
* backends are the *ready* Pods, in the same namespace, whose labels satisfy
  the Service's label selector -- Pods added while the check runs are picked
  up by a second fresh read before the write;
* every requested Service port must resolve, on every ready backend, to
  exactly one container port carrying the new name and the Service port's
  protocol; the numeric port may differ from Pod to Pod, but zero or multiple
  matches abort the whole reconfiguration;
* verification and the conditional write run under a namespace-scoped lock,
  so restores in *other* namespaces keep writing concurrently while only
  same-namespace topology changes are serialized against the reconfiguration.
"""
from __future__ import annotations

import copy
import threading
import time
from typing import Any, Callable

from .db import Store
from .target import SimulatedTarget

SERVICE_KIND = "Service"


class ReconfigureError(Exception):
    """Expected, client-facing reconfiguration failure.

    ``status_code`` mirrors the Kubernetes API: 404 for missing objects,
    409 for stale versions / no ready backends, 400 for malformed Service
    configuration or ports that cannot be resolved unambiguously.
    """

    def __init__(self, status_code: int, message: str, issues: list[str] | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.issues = issues or []


# --------------------------------------------------------------------------- #
# Namespace-scoped locking
# --------------------------------------------------------------------------- #

_ns_locks_guard = threading.Lock()
_namespace_locks: dict[str, threading.Lock] = {}


def namespace_lock(namespace: str) -> threading.Lock:
    """Per-namespace lock shared by all reconfiguration calls.

    Restore tickets never take this lock: a restore into another namespace
    (or even the same namespace, which commits its own objects through the
    store's internal lock) is never blocked. Same-namespace reconfigurations
    serialize so their read/verify/write sequences cannot interleave.
    """
    with _ns_locks_guard:
        lock = _namespace_locks.get(namespace)
        if lock is None:
            lock = threading.Lock()
            _namespace_locks[namespace] = lock
        return lock


# --------------------------------------------------------------------------- #
# Manifest helpers
# --------------------------------------------------------------------------- #


def _protocol_of(value: Any) -> str:
    return str(value or "TCP").strip().upper()


def _service_selector(svc_manifest: dict[str, Any]) -> dict[str, str]:
    spec = svc_manifest.get("spec") if isinstance(svc_manifest.get("spec"), dict) else {}
    selector = spec.get("selector")
    if not isinstance(selector, dict) or not selector:
        return {}
    return {str(k): str(v) for k, v in selector.items()}


def _service_ports(svc_manifest: dict[str, Any]) -> list[dict[str, Any]]:
    spec = svc_manifest.get("spec") if isinstance(svc_manifest.get("spec"), dict) else {}
    ports = spec.get("ports")
    return ports if isinstance(ports, list) else []


def _labels_match(selector: dict[str, str], labels: Any) -> bool:
    if not isinstance(labels, dict):
        return False
    return all(labels.get(k) == v for k, v in selector.items())


def _pod_is_ready(pod_manifest: dict[str, Any]) -> tuple[bool, str]:
    status = pod_manifest.get("status")
    if not isinstance(status, dict):
        return False, "pod has no status block"
    phase = status.get("phase")
    if phase != "Running":
        return False, f"pod phase is {phase or 'unset'}, not Running"
    conditions = status.get("conditions")
    if not isinstance(conditions, list):
        return False, "pod has no status conditions"
    for cond in conditions:
        if isinstance(cond, dict) and cond.get("type") == "Ready":
            if cond.get("status") == "True":
                return True, "ready"
            return False, f"Ready condition is {cond.get('status', 'unset')}"
    return False, "pod has no Ready condition"


def matching_ready_pods(
    target: SimulatedTarget, namespace: str, selector: dict[str, str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return ``(ready_pods, not_ready_matches)`` for a Service selector.

    Only regular (non-`kind`-restricted) Pod objects in the same namespace are
    considered; readiness follows ``status.phase=Running`` plus a
    ``Ready=True`` condition, exactly as the kubelet/endpoints controller see it.
    """
    ready: list[dict[str, Any]] = []
    not_ready: list[dict[str, Any]] = []
    for row in target.list(namespace):
        if row.get("kind") != "Pod":
            continue
        manifest = row.get("manifest") or {}
        labels = (manifest.get("metadata") or {}).get("labels")
        if not _labels_match(selector, labels):
            continue
        ok, reason = _pod_is_ready(manifest)
        if ok:
            ready.append(row)
        else:
            not_ready.append({"row": row, "reason": reason})
    ready.sort(key=lambda r: r["name"])
    not_ready.sort(key=lambda item: item["row"]["name"])
    return ready, not_ready


def _resolve_named_container_port(
    pod_manifest: dict[str, Any], port_name: str, protocol: str
) -> tuple[str | None, int | None, list[str]]:
    """Find the unique container port named ``port_name``/``protocol``.

    Init containers are excluded (they never receive traffic). Returns
    ``(container_name, container_port, candidates)``; ``candidates`` is empty
    on a missing port and has more than one entry on ambiguity.
    """
    spec = pod_manifest.get("spec") if isinstance(pod_manifest.get("spec"), dict) else {}
    containers = spec.get("containers")
    if not isinstance(containers, list):
        return None, None, []
    matches: list[tuple[str, int]] = []
    for container in containers:
        if not isinstance(container, dict):
            continue
        cname = str(container.get("name") or "?")
        for cp in container.get("ports") or []:
            if not isinstance(cp, dict):
                continue
            if cp.get("name") != port_name:
                continue
            if _protocol_of(cp.get("protocol")) != protocol:
                continue
            port_number = cp.get("containerPort")
            if isinstance(port_number, bool) or not isinstance(port_number, int):
                continue
            matches.append((cname, port_number))
    if len(matches) == 1:
        (cname, port_number), = matches
        return cname, port_number, []
    if len(matches) > 1:
        candidates = [f"{cname}:{port}/{protocol}" for cname, port in matches]
        return None, None, candidates
    return None, None, []


# --------------------------------------------------------------------------- #
# Reconfiguration
# --------------------------------------------------------------------------- #


def _verify_against_backends(
    changes: list[Any], ready_pods: list[dict[str, Any]]
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Resolve every requested port on every ready backend.

    Raises ReconfigureError (400) on the first missing or ambiguous port;
    otherwise returns a mapping keyed by ``(service_port, protocol)`` with
    one resolved backend entry per ready Pod.
    """
    issues: list[str] = []
    resolved: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for change in changes:
        key = (change.port, change.normalized_protocol())
        backends: list[dict[str, Any]] = []
        for pod in ready_pods:
            pod_manifest = pod["manifest"]
            pod_name = pod["name"]
            cname, actual_port, candidates = _resolve_named_container_port(
                pod_manifest, change.new_target_port_name, key[1]
            )
            if candidates:
                issues.append(
                    f"Pod/{pod_name}: port name "
                    f"{change.new_target_port_name}/{key[1]} is ambiguous, "
                    f"{len(candidates)} container ports match: "
                    + ", ".join(candidates)
                )
                continue
            if cname is None:
                issues.append(
                    f"Pod/{pod_name}: no container port named "
                    f"{change.new_target_port_name}/{key[1]}"
                )
                continue
            backends.append(
                {
                    "pod_name": pod_name,
                    "pod_uid": pod["uid"],
                    "container_name": cname,
                    "target_port_name": change.new_target_port_name,
                    "actual_port": actual_port,
                }
            )
        resolved[key] = backends
    if issues:
        raise ReconfigureError(
            400,
            "reconfiguration rejected: the new targetPort name is missing or "
            "ambiguous on at least one backend; the Service configuration is "
            "left untouched",
            issues,
        )
    return resolved


def _next_resource_version(current: str) -> str:
    """Mint a strictly larger opaque-but-monotonic resourceVersion."""
    base = int(time.time() * 1_000_000)
    try:
        return str(max(int(current) + 1, base))
    except (TypeError, ValueError):
        return f"{base}-{threading.get_ident()}"


def reconfigure_service(
    store: Store,
    target: SimulatedTarget,
    request: Any,
    *,
    on_verified: Callable[[list[dict[str, Any]]], None] | None = None,
) -> dict[str, Any]:
    """Validate and apply one Service targetPort reconfiguration.

    ``on_verified`` is an optional hook invoked after the first verification
    pass and before the second fresh read; tests use it to interleave a
    concurrent restore (new matching backends must then be included, and a
    concurrently mutated Service must surface as a stale version).
    """
    namespace = request.namespace
    service_name = request.service_name

    with namespace_lock(namespace):
        svc = target.get(SERVICE_KIND, namespace, service_name)
        if svc is None:
            raise ReconfigureError(
                404,
                f"Service/{service_name} not found in namespace {namespace}",
            )
        svc_manifest = svc["manifest"]
        selector = _service_selector(svc_manifest)
        if not selector:
            raise ReconfigureError(
                400,
                f"Service/{service_name} has no label selector "
                "(spec.selector); only selector-based Services can be "
                "reconfigured here",
            )
        if svc["resource_version"] != request.resource_version:
            raise ReconfigureError(
                409,
                f"resourceVersion expired: expected the Service's current "
                f"version {svc['resource_version']}, request carried "
                f"{request.resource_version}; re-read the Service and retry; "
                "no configuration was changed",
            )

        service_ports = _service_ports(svc_manifest)
        sp_index = {
            (sp.get("port"), _protocol_of(sp.get("protocol"))): sp
            for sp in service_ports
            if isinstance(sp, dict) and isinstance(sp.get("port"), int)
        }
        unknown = [
            f"Service has no port {change.port}/{change.normalized_protocol()}"
            for change in request.changes
            if (change.port, change.normalized_protocol()) not in sp_index
        ]
        if unknown:
            raise ReconfigureError(
                400,
                "reconfiguration rejected: requested Service port(s) do not "
                "exist; the Service configuration is left untouched",
                unknown,
            )

        # First verification pass over the currently ready backends.
        ready_pods, _ = matching_ready_pods(target, namespace, selector)
        if not ready_pods:
            raise ReconfigureError(
                409,
                f"no ready Pods in namespace {namespace} match selector "
                f"{selector}; the Service configuration is left untouched",
            )
        _verify_against_backends(request.changes, ready_pods)

        if on_verified is not None:
            on_verified(ready_pods)

        # Second, fresh read: backends added during verification must be
        # included, and a concurrently modified Service must fail the version
        # check instead of being overwritten.
        svc_again = target.get(SERVICE_KIND, namespace, service_name)
        if svc_again is None:
            raise ReconfigureError(
                409,
                f"Service/{service_name} disappeared during verification; "
                "no configuration was changed",
            )
        if svc_again["resource_version"] != request.resource_version:
            raise ReconfigureError(
                409,
                f"resourceVersion expired during verification: current "
                f"version is {svc_again['resource_version']}, request "
                f"carried {request.resource_version}; re-read the Service "
                "and retry; no configuration was changed",
            )
        ready_pods, _not_ready = matching_ready_pods(target, namespace, selector)
        if not ready_pods:
            raise ReconfigureError(
                409,
                f"no ready Pods in namespace {namespace} match selector "
                f"{selector} at commit time; the Service configuration is "
                "left untouched",
            )
        resolved = _verify_against_backends(request.changes, ready_pods)

        # All checks passed: build the new manifest, changing only targetPorts.
        new_manifest = copy.deepcopy(svc_again["manifest"])
        for sp in new_manifest.get("spec", {}).get("ports", []):
            if not isinstance(sp, dict):
                continue
            key = (sp.get("port"), _protocol_of(sp.get("protocol")))
            change = next(
                (
                    c
                    for c in request.changes
                    if (c.port, c.normalized_protocol()) == key
                ),
                None,
            )
            if change is not None:
                sp["targetPort"] = change.new_target_port_name
        new_manifest["metadata"]["resourceVersion"] = _next_resource_version(
            request.resource_version
        )

        updated = store.target_update(
            SERVICE_KIND,
            namespace,
            service_name,
            new_manifest,
            new_manifest["metadata"]["resourceVersion"],
            expected_resource_version=request.resource_version,
        )
        if updated is None:
            # Lost an update race despite the namespace lock; same semantics
            # as an expired version.
            latest = target.get(SERVICE_KIND, namespace, service_name)
            current_rv = latest["resource_version"] if latest else "unknown"
            raise ReconfigureError(
                409,
                f"resourceVersion expired at commit time: current version is "
                f"{current_rv}; re-read the Service and retry; no "
                "configuration was changed",
            )

        changes_out = [
            {
                "service_port": change.port,
                "protocol": change.normalized_protocol(),
                "new_target_port_name": change.new_target_port_name,
                "backends": resolved[(change.port, change.normalized_protocol())],
            }
            for change in request.changes
        ]
        return {
            "kind": SERVICE_KIND,
            "namespace": namespace,
            "name": service_name,
            "uid": updated["uid"],
            "resource_version": updated["resource_version"],
            "change_count": len(request.changes),
            "backend_count": len(ready_pods),
            "changes": changes_out,
        }


# --------------------------------------------------------------------------- #
# Effective-configuration query (survives restarts; reads the persisted target)
# --------------------------------------------------------------------------- #


def effective_service(
    target: SimulatedTarget, namespace: str, service_name: str
) -> dict[str, Any]:
    svc = target.get(SERVICE_KIND, namespace, service_name)
    if svc is None:
        raise ReconfigureError(
            404,
            f"Service/{service_name} not found in namespace {namespace}",
        )
    manifest = svc["manifest"]
    selector = _service_selector(manifest)
    if not selector:
        raise ReconfigureError(
            400,
            f"Service/{service_name} has no label selector "
            "(spec.selector); effective backend resolution is only "
            "supported for selector-based Services",
        )

    ready_pods, not_ready = matching_ready_pods(target, namespace, selector)
    ports_out: list[dict[str, Any]] = []
    for sp in _service_ports(manifest):
        if not isinstance(sp, dict) or not isinstance(sp.get("port"), int):
            continue
        protocol = _protocol_of(sp.get("protocol"))
        target_port = sp.get("targetPort", sp.get("port"))
        backends: list[dict[str, Any]] = []
        unresolved: list[dict[str, Any]] = []
        for pod in ready_pods:
            pod_manifest = pod["manifest"]
            if isinstance(target_port, str):
                cname, actual_port, candidates = _resolve_named_container_port(
                    pod_manifest, target_port, protocol
                )
                if candidates:
                    unresolved.append(
                        {
                            "pod_name": pod["name"],
                            "reason": "ambiguous container port name",
                            "candidates": candidates,
                        }
                    )
                    continue
                if cname is None:
                    unresolved.append(
                        {
                            "pod_name": pod["name"],
                            "reason": f"no container port named {target_port}/{protocol}",
                        }
                    )
                    continue
            elif isinstance(target_port, int) and not isinstance(target_port, bool):
                cname, actual_port = _resolve_numeric_container_port(
                    pod_manifest, target_port, protocol
                )
                if cname is None:
                    unresolved.append(
                        {
                            "pod_name": pod["name"],
                            "reason": f"no container port {target_port}/{protocol}",
                        }
                    )
                    continue
            else:
                unresolved.append(
                    {"pod_name": pod["name"], "reason": "unsupported targetPort type"}
                )
                continue
            backends.append(
                {
                    "pod_name": pod["name"],
                    "pod_uid": pod["uid"],
                    "container_name": cname,
                    "target_port_name": target_port if isinstance(target_port, str) else None,
                    "actual_port": actual_port,
                }
            )
        for item in not_ready:
            unresolved.append(
                {
                    "pod_name": item["row"]["name"],
                    "reason": f"not ready: {item['reason']}",
                }
            )
        ports_out.append(
            {
                "service_port": sp["port"],
                "protocol": protocol,
                "target_port": target_port,
                "ready_backend_count": len(backends),
                "backends": backends,
                "unresolved": unresolved or None,
            }
        )

    return {
        "kind": SERVICE_KIND,
        "namespace": namespace,
        "name": service_name,
        "uid": svc["uid"],
        "resource_version": svc["resource_version"],
        "selector": selector,
        "ready_pod_count": len(ready_pods),
        "ports": ports_out,
    }


def _resolve_numeric_container_port(
    pod_manifest: dict[str, Any], port_number: int, protocol: str
) -> tuple[str | None, int | None]:
    spec = pod_manifest.get("spec") if isinstance(pod_manifest.get("spec"), dict) else {}
    containers = spec.get("containers")
    if not isinstance(containers, list):
        return None, None
    for container in containers:
        if not isinstance(container, dict):
            continue
        for cp in container.get("ports") or []:
            if not isinstance(cp, dict):
                continue
            if (
                cp.get("containerPort") == port_number
                and _protocol_of(cp.get("protocol")) == protocol
            ):
                return str(container.get("name") or "?"), port_number
    return None, None
