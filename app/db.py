"""SQLite persistence: restore tickets, per-object state and the simulated
target cluster's store.

All writes are committed immediately so a process restart / kill never loses
more than the in-flight call. A single connection guarded by an RLock is
adequate because the service runs with one uvicorn worker.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .kube import utcnow_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id        TEXT PRIMARY KEY,
    namespace     TEXT NOT NULL,
    status        TEXT NOT NULL,
    request_hash  TEXT,
    fault_config  TEXT,
    message       TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS objects (
    job_id       TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    object_key   TEXT NOT NULL,
    api_version  TEXT NOT NULL,
    kind         TEXT NOT NULL,
    namespace    TEXT NOT NULL,
    name         TEXT NOT NULL,
    source_uid   TEXT,
    owner_key    TEXT,
    manifest     TEXT NOT NULL,
    status       TEXT NOT NULL,
    target_uid   TEXT,
    message      TEXT,
    attempts     INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (job_id, object_key)
);
CREATE INDEX IF NOT EXISTS idx_objects_job ON objects(job_id, seq);

CREATE TABLE IF NOT EXISTS target_objects (
    kind              TEXT NOT NULL,
    namespace         TEXT NOT NULL,
    name              TEXT NOT NULL,
    api_version       TEXT NOT NULL,
    uid               TEXT NOT NULL UNIQUE,
    resource_version  TEXT NOT NULL,
    manifest          TEXT NOT NULL,
    provenance_job    TEXT,
    provenance_key    TEXT,
    created_at        TEXT NOT NULL,
    PRIMARY KEY (kind, namespace, name)
);

CREATE TABLE IF NOT EXISTS fault_rules (
    job_id     TEXT NOT NULL,
    match_key  TEXT NOT NULL,
    lose_times INTEGER NOT NULL,
    hit_count  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (job_id, match_key)
);
"""


@dataclass
class ObjectRecord:
    job_id: str
    seq: int
    object_key: str
    api_version: str
    kind: str
    namespace: str
    name: str
    source_uid: str | None
    owner_key: str | None
    manifest: dict[str, Any]
    status: str
    target_uid: str | None
    message: str | None
    attempts: int
    created_at: str
    updated_at: str

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "ObjectRecord":
        return cls(
            job_id=row["job_id"],
            seq=row["seq"],
            object_key=row["object_key"],
            api_version=row["api_version"],
            kind=row["kind"],
            namespace=row["namespace"],
            name=row["name"],
            source_uid=row["source_uid"],
            owner_key=row["owner_key"],
            manifest=json.loads(row["manifest"]),
            status=row["status"],
            target_uid=row["target_uid"],
            message=row["message"],
            attempts=row["attempts"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def view(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "object_key": self.object_key,
            "api_version": self.api_version,
            "kind": self.kind,
            "namespace": self.namespace,
            "name": self.name,
            "source_uid": self.source_uid,
            "owner_key": self.owner_key,
            "status": self.status,
            "target_uid": self.target_uid,
            "message": self.message,
            "attempts": self.attempts,
            "updated_at": self.updated_at,
        }


class Store:
    def __init__(self, path: str):
        self.path = path
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ---------------- jobs ----------------

    def create_job(
        self,
        *,
        job_id: str,
        namespace: str,
        status: str,
        request_hash: str,
        fault_config: list[dict[str, Any]],
    ) -> None:
        now = utcnow_iso()
        with self._lock:
            self._conn.execute(
                """INSERT INTO jobs(job_id, namespace, status, request_hash,
                                    fault_config, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (
                    job_id,
                    namespace,
                    status,
                    request_hash,
                    json.dumps(fault_config or []),
                    now,
                    now,
                ),
            )
            self._conn.commit()

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
        if row is None:
            return None
        return {
            "job_id": row["job_id"],
            "namespace": row["namespace"],
            "status": row["status"],
            "request_hash": row["request_hash"],
            "fault_config": json.loads(row["fault_config"] or "[]"),
            "message": row["message"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM jobs ORDER BY created_at DESC, job_id"
            ).fetchall()
        return [
            {
                "job_id": r["job_id"],
                "namespace": r["namespace"],
                "status": r["status"],
                "message": r["message"],
                "created_at": r["created_at"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]

    def set_job_status(self, job_id: str, status: str, message: str | None = None) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET status=?, message=COALESCE(?, message), updated_at=? "
                "WHERE job_id=?",
                (status, message, utcnow_iso(), job_id),
            )
            self._conn.commit()

    def stale_running_jobs(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id FROM jobs WHERE status='running' ORDER BY created_at"
            ).fetchall()
        return [r["job_id"] for r in rows]

    # ---------------- objects ----------------

    def insert_object(
        self,
        *,
        job_id: str,
        seq: int,
        key: str,
        api_version: str,
        kind: str,
        namespace: str,
        name: str,
        source_uid: str | None,
        owner_key: str | None,
        manifest: dict[str, Any],
    ) -> None:
        now = utcnow_iso()
        with self._lock:
            self._conn.execute(
                """INSERT INTO objects(job_id, seq, object_key, api_version, kind,
                                       namespace, name, source_uid, owner_key,
                                       manifest, status, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?, 'pending', ?, ?)""",
                (
                    job_id,
                    seq,
                    key,
                    api_version,
                    kind,
                    namespace,
                    name,
                    source_uid,
                    owner_key,
                    json.dumps(manifest, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            self._conn.commit()

    def list_objects(self, job_id: str) -> list[ObjectRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM objects WHERE job_id=? ORDER BY seq", (job_id,)
            ).fetchall()
        return [ObjectRecord.from_row(r) for r in rows]

    def update_object(
        self,
        job_id: str,
        key: str,
        *,
        status: str | None = None,
        target_uid: str | None = None,
        message: str | None = None,
        increment_attempts: bool = False,
    ) -> None:
        fields = ["updated_at=?"]
        values: list[Any] = [utcnow_iso()]
        if status is not None:
            fields.append("status=?")
            values.append(status)
        if target_uid is not None:
            fields.append("target_uid=?")
            values.append(target_uid)
        if message is not None:
            fields.append("message=?")
            values.append(message)
        if increment_attempts:
            fields.append("attempts=attempts+1")
        values.extend([job_id, key])
        with self._lock:
            self._conn.execute(
                f"UPDATE objects SET {', '.join(fields)} WHERE job_id=? AND object_key=?",
                values,
            )
            self._conn.commit()

    # ---------------- fault rules ----------------

    def add_fault_rule(self, job_id: str, match_key: str, lose_times: int) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT INTO fault_rules(job_id, match_key, lose_times)
                   VALUES (?,?,?)
                   ON CONFLICT(job_id, match_key)
                   DO UPDATE SET lose_times=excluded.lose_times""",
                (job_id, match_key, max(1, int(lose_times))),
            )
            self._conn.commit()

    def consume_fault(self, job_id: str, match_key: str) -> bool:
        """Return True if this call must lose its receipt.

        The hit counter is updated and committed *before* the simulated
        exception, mirroring a target that processed and persisted the create
        but whose response never reached the client.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT lose_times, hit_count FROM fault_rules "
                "WHERE job_id=? AND match_key=?",
                (job_id, match_key),
            ).fetchone()
            if row is None or row["hit_count"] >= row["lose_times"]:
                return False
            self._conn.execute(
                "UPDATE fault_rules SET hit_count=hit_count+1 "
                "WHERE job_id=? AND match_key=?",
                (job_id, match_key),
            )
            self._conn.commit()
            return True

    # ---------------- simulated target ----------------

    def target_get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM target_objects WHERE kind=? AND namespace=? AND name=?",
                (kind, namespace, name),
            ).fetchone()
        return dict(row) if row is not None else None

    def target_list(self, namespace: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if namespace:
                rows = self._conn.execute(
                    "SELECT * FROM target_objects WHERE namespace=? "
                    "ORDER BY kind, name",
                    (namespace,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM target_objects ORDER BY namespace, kind, name"
                ).fetchall()
        return [dict(r) for r in rows]

    def target_insert(self, obj: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT INTO target_objects(kind, namespace, name, api_version,
                       uid, resource_version, manifest, provenance_job,
                       provenance_key, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    obj["kind"],
                    obj["namespace"],
                    obj["name"],
                    obj["api_version"],
                    obj["uid"],
                    obj["resource_version"],
                    json.dumps(obj["manifest"], ensure_ascii=False),
                    obj.get("provenance_job"),
                    obj.get("provenance_key"),
                    utcnow_iso(),
                ),
            )
            self._conn.commit()

    def target_update(
        self,
        kind: str,
        namespace: str,
        name: str,
        manifest: dict[str, Any],
        new_resource_version: str,
        *,
        expected_resource_version: str,
    ) -> dict[str, Any] | None:
        """Optimistic-concurrency update of a target object.

        Returns the fresh row when the stored ``resource_version`` still
        equals ``expected_resource_version``; returns ``None`` when the object
        is gone or its version has moved (the caller must then report a stale
        version without changing anything).
        """
        with self._lock:
            current = self._conn.execute(
                "SELECT resource_version FROM target_objects "
                "WHERE kind=? AND namespace=? AND name=?",
                (kind, namespace, name),
            ).fetchone()
            if current is None or current["resource_version"] != expected_resource_version:
                return None
            self._conn.execute(
                "UPDATE target_objects SET manifest=?, resource_version=? "
                "WHERE kind=? AND namespace=? AND name=?",
                (
                    json.dumps(manifest, ensure_ascii=False),
                    new_resource_version,
                    kind,
                    namespace,
                    name,
                ),
            )
            self._conn.commit()
        return self.target_get(kind, namespace, name)
