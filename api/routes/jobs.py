"""
api/routes/jobs.py

Job status polling. Only the person who uploaded can read a job.

JOB_STORE is in memory, so jobs are lost on restart and the API must run as a
single instance. The statement itself is stored in the database as soon as a
job completes, so a lost job only loses the progress message, not the data.
"""

from fastapi import APIRouter, HTTPException

from api.auth import CurrentUser


class JobStatus:
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETE = "complete"
    FAILED = "failed"


JOB_STORE: dict[str, dict] = {}
router = APIRouter()


@router.get("/{job_id}")
async def get_job_status(job_id: str, user=CurrentUser):
    job = JOB_STORE.get(job_id)
    if not job or job["user_id"] != user["user_id"]:
        raise HTTPException(status_code=404, detail="Job not found.")
    return {"job_id": job_id, "status": job["status"], "result": job["result"], "error": job["error"]}
