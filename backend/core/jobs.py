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


def reset_queued(conn, job_id: int):
    # 中断恢复：把失败或崩溃留下的 running 任务重新置为 queued，复用同一任务行。
    row = conn.execute(
        "UPDATE jobs SET status='queued', result=NULL, error=NULL, completed_at=NULL "
        "WHERE id=%s AND status IN ('running', 'failed') RETURNING id",
        (job_id,),
    ).fetchone()
    if row is None:
        raise DomainError(409, "Only interrupted or failed jobs can be retried")
    return row


@router.get("/jobs/{job_id}")
def detail(job_id: int, _user=Depends(allow())):
    with transaction() as conn:
        row = conn.execute(
            f"SELECT {JOB_FIELDS} FROM jobs WHERE id=%s", (job_id,)
        ).fetchone()
    if row is None:
        raise DomainError(404, "Job not found")
    return row
