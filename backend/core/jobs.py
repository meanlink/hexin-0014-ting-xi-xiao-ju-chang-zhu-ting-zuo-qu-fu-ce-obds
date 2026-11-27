from fastapi import APIRouter, Depends
from psycopg.types.json import Jsonb

from core.access import allow
from core.db import transaction
from core.errors import DomainError

router = APIRouter(tags=["Worker"])
JOB_FIELDS = "id, kind, status, result, error, created_at, completed_at"


def enqueue(conn, kind: str, payload: dict) -> dict:
    return conn.execute(
        "INSERT INTO jobs (kind,payload) VALUES (%s,%s) RETURNING id, kind, status",
        (kind, Jsonb(payload)),
    ).fetchone()


@router.get("/jobs/{job_id}")
def detail(job_id: int, _user=Depends(allow())):
    with transaction() as conn:
        row = conn.execute(
            f"SELECT {JOB_FIELDS} FROM jobs WHERE id=%s", (job_id,)
        ).fetchone()
    if row is None:
        raise DomainError(404, "Job not found")
    return row


def _retry_job(job_id: int, user):
    with transaction() as conn:
        job = conn.execute(
            "SELECT * FROM jobs WHERE id=%s FOR UPDATE", (job_id,)
        ).fetchone()
        if job is None:
            raise DomainError(404, "Job not found")

        # Sweep diagnostics are resumable and pinned: continue pending groups
        # against the original samples instead of re-enqueuing fresh work.
        from domain.sweep_diagnostics import JOB_KIND_ALIASES, run_sweep_job

        if job["kind"] in JOB_KIND_ALIASES:
            result = run_sweep_job(conn, job["payload"], durable=False)
            conn.execute(
                "UPDATE jobs SET status='succeeded', result=%s, error=NULL, "
                "completed_at=now() WHERE id=%s",
                (Jsonb(result), job_id),
            )
            row = conn.execute(
                f"SELECT {JOB_FIELDS} FROM jobs WHERE id=%s", (job_id,)
            ).fetchone()
            return row

        conn.execute(
            "UPDATE jobs SET status='queued', error=NULL, result=NULL, "
            "completed_at=NULL WHERE id=%s",
            (job_id,),
        )
        return conn.execute(
            f"SELECT {JOB_FIELDS} FROM jobs WHERE id=%s", (job_id,)
        ).fetchone()


@router.post("/jobs/{job_id}/retry")
def retry(job_id: int, user=Depends(allow("admin", "operator"))):
    return _retry_job(job_id, user)


@router.post("/jobs/{job_id}/resume")
def resume(job_id: int, user=Depends(allow("admin", "operator"))):
    return _retry_job(job_id, user)


@router.post("/jobs/{job_id}/rerun")
def rerun(job_id: int, user=Depends(allow("admin", "operator"))):
    return _retry_job(job_id, user)
