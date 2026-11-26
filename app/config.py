"""Application configuration.

The only persistent knob is the SQLite path. In Docker Compose it points at
the named volume ``/data/restore.db``; locally it defaults to ``./data``.
"""
from __future__ import annotations

import os
from pathlib import Path

PROVENANCE_JOB = "restore.example.io/job-id"
PROVENANCE_KEY = "restore.example.io/object-key"
PROVENANCE_SOURCE_UID = "restore.example.io/source-uid"

# Object statuses
ST_PENDING = "pending"
ST_WAITING_OWNER = "waiting_owner"
ST_RECEIPT_LOST = "receipt_lost"
ST_CREATED = "created"
ST_ADOPTED = "adopted"
ST_CONFLICT = "conflict"
ST_SKIPPED_CONFLICT = "skipped_conflict"
ST_ERROR = "error"

CONFIRMED_STATUSES = {ST_CREATED, ST_ADOPTED}
CONFLICT_BAD_STATUSES = {ST_CONFLICT, ST_SKIPPED_CONFLICT}

# Job statuses
JOB_PENDING = "pending"
JOB_RUNNING = "running"
JOB_COMPLETED = "completed"
JOB_COMPLETED_CONFLICTS = "completed_with_conflicts"
JOB_INCOMPLETE = "incomplete"


def default_db_path() -> str:
    env = os.environ.get("RESTORE_DB_PATH")
    if env:
        return env
    return str(Path(__file__).resolve().parent.parent / "data" / "restore.db")
