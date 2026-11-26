"""FastAPI entrypoint for the Kubernetes backup restore service.

Run locally / in Compose:
    uvicorn app.main:app --host 0.0.0.0 --port 8000

Open http://localhost:8000/docs to submit backups and query ticket status.
"""
from __future__ import annotations

import logging
import threading
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from . import __version__
from .config import default_db_path
from .db import Store
from .reconfigure import (
    ReconfigureError,
    effective_service,
    reconfigure_service,
)
from .restore import JobValidationError, try_run_job
from .schemas import (
    FOREIGN_OBJECT_EXAMPLE,
    JOB_CREATE_OPENAPI_EXTRA,
    JobOut,
    JobSummaryOut,
    RestoreJobCreate,
    SERVICE_RECONFIGURE_OPENAPI_EXTRA,
    EffectiveServiceOut,
    ServiceReconfigureIn,
    ServiceReconfigureOut,
    TargetObjectOut,
)
from .service import job_summaries, job_view, open_job
from .target import SimulatedTarget, TargetConflict

logger = logging.getLogger("restore")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def create_app(db_path: str | None = None, *, resume_stale: bool = True) -> FastAPI:
    db_path = db_path or default_db_path()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = Store(db_path)
        target = SimulatedTarget(store)
        app.state.store = store
        app.state.target = target

        # A process killed mid-pass leaves jobs in 'running'. Continue them
        # in background threads after restart; every step is reconciled.
        if resume_stale:
            for job_id in store.stale_running_jobs():
                logger.info("resuming interrupted ticket %s after startup", job_id)
                t = threading.Thread(
                    target=try_run_job, args=(store, target, job_id), daemon=True
                )
                t.start()
        try:
            yield
        finally:
            store.close()

    app = FastAPI(
        title="Kubernetes Backup Restore Service",
        version=__version__,
        description=(
            "Restores controllers and their sub-resources into a new cluster. "
            "Owners are restored first; ownerReference UIDs are rewritten to "
            "the UIDs confirmed in the target. Tickets are idempotent and "
            "survive restarts.\n\n"
            "**Quick demo in /docs:** open `POST /api/restore-jobs`, use the "
            "prefilled `restore-demo-0001` example (one lost receipt), call it "
            "once, then call `POST /api/restore-jobs/restore-demo-0001/retry`.\n\n"
            "**Service targetPort reconfiguration:** after a restore, a "
            "selector-based Service can be remapped to new named container "
            "ports via `POST /api/services/reconfigure` (optimistic "
            "resourceVersion + per-Pod readiness verification); "
            "`GET /api/services/effective` shows the persisted effective "
            "configuration and per-Pod resolved port numbers."
        ),
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # ---------------- meta ----------------

    @app.get("/", tags=["meta"])
    def root() -> dict[str, str]:
        return {
            "service": "k8s-backup-restore",
            "version": __version__,
            "docs": "/docs",
            "health": "/healthz",
        }

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, str]:
        store: Store = app.state.store
        with store._lock:  # cheap connectivity check
            store._conn.execute("SELECT 1").fetchone()
        return {"status": "ok", "db": store.path}

    # ---------------- restore jobs ----------------

    @app.post(
        "/api/restore-jobs",
        response_model=JobOut,
        tags=["restore-jobs"],
        summary="Open (or idempotently replay) a restore ticket",
        openapi_extra=JOB_CREATE_OPENAPI_EXTRA,
    )
    def create_restore_job(payload: RestoreJobCreate, response: Response) -> dict[str, Any]:
        store: Store = app.state.store
        target: SimulatedTarget = app.state.target
        try:
            view, created = open_job(
                store,
                target,
                job_id=payload.job_id,
                namespace=payload.namespace,
                objects=payload.objects,
                faults=[f.model_dump(exclude_none=True) for f in payload.faults],
                auto_run=payload.auto_run,
            )
        except JobValidationError as exc:
            raise HTTPException(status_code=400, detail={"message": "invalid backup package", "issues": exc.issues})
        except ValueError as exc:
            raise HTTPException(status_code=409, detail={"message": str(exc)})
        response.status_code = 201 if created else 200
        return view

    @app.get(
        "/api/restore-jobs",
        response_model=list[JobSummaryOut],
        tags=["restore-jobs"],
        summary="List restore tickets",
    )
    def list_restore_jobs() -> list[dict[str, Any]]:
        return job_summaries(app.state.store)

    @app.get(
        "/api/restore-jobs/{job_id}",
        response_model=JobOut,
        tags=["restore-jobs"],
        summary="Query per-object status and new target UIDs by ticket number",
    )
    def get_restore_job(job_id: str) -> dict[str, Any]:
        view = job_view(app.state.store, job_id)
        if view is None:
            raise HTTPException(status_code=404, detail={"message": f"unknown ticket {job_id}"})
        return view

    @app.post(
        "/api/restore-jobs/{job_id}/retry",
        response_model=JobOut,
        tags=["restore-jobs"],
        summary="Retry / continue the original ticket (idempotent reconciliation)",
    )
    def retry_restore_job(job_id: str) -> dict[str, Any]:
        store: Store = app.state.store
        target: SimulatedTarget = app.state.target
        if store.get_job(job_id) is None:
            raise HTTPException(status_code=404, detail={"message": f"unknown ticket {job_id}"})
        ran = try_run_job(store, target, job_id)
        if not ran:
            raise HTTPException(status_code=409, detail={"message": f"ticket {job_id} is already being processed"})
        return job_view(store, job_id)  # type: ignore[return-value]

    # ---------------- lenient single endpoint for raw K8s JSON ----------------

    @app.post(
        "/api/restore",
        response_model=JobOut,
        tags=["restore-jobs"],
        summary="Lenient submit: bare object, array, K8s List or envelope",
        include_in_schema=True,
    )
    async def restore_lenient(request: Request) -> dict[str, Any]:
        try:
            body = await request.json()
        except Exception:
            raise HTTPException(status_code=400, detail={"message": "request body must be JSON"})

        kwargs: dict[str, Any] = {"faults": [], "auto_run": True, "job_id": None, "namespace": None}
        if isinstance(body, list):
            kwargs["objects"] = body
        elif isinstance(body, dict):
            if isinstance(body.get("objects"), list):
                kwargs["objects"] = body["objects"]
                kwargs["job_id"] = body.get("job_id")
                kwargs["namespace"] = body.get("namespace")
                kwargs["faults"] = body.get("faults") or []
                kwargs["auto_run"] = body.get("auto_run", True)
            elif body.get("kind") == "List" and isinstance(body.get("items"), list):
                kwargs["objects"] = body["items"]
            elif isinstance(body.get("items"), list):
                kwargs["objects"] = body["items"]
            elif body.get("kind") and isinstance(body.get("metadata"), dict):
                kwargs["objects"] = [body]
            else:
                raise HTTPException(
                    status_code=400,
                    detail={
                        "message": (
                            "unrecognized body: send a K8s object, an array of "
                            "objects, a v1 List, or an envelope with 'objects'"
                        )
                    },
                )
        else:
            raise HTTPException(status_code=400, detail={"message": "body must be object or array"})

        store: Store = app.state.store
        target: SimulatedTarget = app.state.target
        try:
            view, _ = open_job(store, target, **kwargs)
        except JobValidationError as exc:
            raise HTTPException(status_code=400, detail={"message": "invalid backup package", "issues": exc.issues})
        except ValueError as exc:
            raise HTTPException(status_code=409, detail={"message": str(exc)})
        return view

    # ---------------- simulated target inspection / seeding ----------------

    @app.get(
        "/api/target/objects",
        response_model=list[TargetObjectOut],
        tags=["simulated-target"],
        summary="List objects currently stored in the simulated new cluster",
    )
    def list_target_objects(namespace: str | None = Query(default=None)) -> list[dict[str, Any]]:
        return app.state.target.list(namespace)

    @app.post(
        "/api/target/objects",
        response_model=TargetObjectOut,
        status_code=201,
        tags=["simulated-target"],
        summary="Plant a foreign object in the target (for collision tests)",
        openapi_extra={
            "requestBody": {
                "content": {"application/json": {"examples": {"foreign": {"value": FOREIGN_OBJECT_EXAMPLE}}}}
            }
        },
    )
    def plant_target_object(payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload.get("kind"), str) or not isinstance(payload.get("metadata"), dict):
            raise HTTPException(status_code=400, detail={"message": "object requires 'kind' and 'metadata'"})
        if not payload["metadata"].get("name"):
            raise HTTPException(status_code=400, detail={"message": "object requires 'metadata.name'"})
        target: SimulatedTarget = app.state.target
        try:
            planted = target.plant_foreign(payload)
        except TargetConflict as exc:
            raise HTTPException(status_code=409, detail={"message": str(exc)})
        return planted

    # ---------------- Service targetPort reconfiguration ----------------

    @app.post(
        "/api/services/reconfigure",
        response_model=ServiceReconfigureOut,
        tags=["service-reconfiguration"],
        summary="Remap a restored Service's named targetPorts after backend verification",
        openapi_extra=SERVICE_RECONFIGURE_OPENAPI_EXTRA,
    )
    def reconfigure_service_port(payload: ServiceReconfigureIn) -> dict[str, Any]:
        store: Store = app.state.store
        target: SimulatedTarget = app.state.target
        try:
            return reconfigure_service(store, target, payload)
        except ReconfigureError as exc:
            detail: dict[str, Any] = {"message": exc.message}
            if exc.issues:
                detail["issues"] = exc.issues
            raise HTTPException(status_code=exc.status_code, detail=detail)

    @app.get(
        "/api/services/effective",
        response_model=EffectiveServiceOut,
        tags=["service-reconfiguration"],
        summary="Query a Service's effective targetPorts and per-Pod resolved ports",
    )
    def get_effective_service(
        namespace: str = Query(..., min_length=1),
        service_name: str = Query(..., min_length=1, alias="service_name"),
    ) -> dict[str, Any]:
        target: SimulatedTarget = app.state.target
        try:
            return effective_service(target, namespace, service_name)
        except ReconfigureError as exc:
            detail = {"message": exc.message}
            if exc.issues:
                detail["issues"] = exc.issues
            raise HTTPException(status_code=exc.status_code, detail=detail)

    return app


# uvicorn app.main:app
app = create_app()
