"""
api/routes/statements.py

Upload a statement (PDF, CSV, Excel) or a scan or photo (JPG, PNG, WebP).

The file is processed in the background with the signed-in person's own
settings (holder name, transfer threshold) and personal rules, stored under
their profile, and deleted from disk. The web app polls /api/jobs/{job_id}.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, File, HTTPException, UploadFile

from api import db
from api.auth import CurrentUser
from api.routes.jobs import JOB_STORE, JobStatus
from pipeline.envelopes import HolderProfile, rules_from_rows
from pipeline.processor import run_pipeline
from utils.logger import logger

router = APIRouter()

UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "./uploads"))
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
MAX_SIZE_BYTES = int(os.getenv("MAX_UPLOAD_SIZE_MB", 15)) * 1024 * 1024
ALLOWED = {"pdf", "csv", "xls", "xlsx", "jpg", "jpeg", "png", "webp"}


@router.post("/upload")
async def upload_statement(background_tasks: BackgroundTasks, file: UploadFile = File(...), user=CurrentUser):
    ext = Path(file.filename or "").suffix.lower().lstrip(".")
    if ext not in ALLOWED:
        raise HTTPException(status_code=400, detail="Upload a PDF, CSV, Excel file, or a photo (JPG, PNG, WebP).")
    content = await file.read()
    if len(content) > MAX_SIZE_BYTES:
        raise HTTPException(status_code=413, detail=f"File too large. Maximum {MAX_SIZE_BYTES // 1024 // 1024} MB.")

    job_id = str(uuid.uuid4())
    path = UPLOAD_DIR / f"{job_id}.{ext}"          # never trust the client's file name on disk
    path.write_bytes(content)
    JOB_STORE[job_id] = {"status": JobStatus.PENDING, "user_id": user["user_id"], "result": None, "error": None}
    background_tasks.add_task(process_upload, job_id, path, ext, file.filename or f"statement.{ext}",
                              len(content) // 1024, user["user_id"])
    return {"job_id": job_id, "status": JobStatus.PENDING}


def process_upload(job_id: str, path: Path, ext: str, file_name: str, size_kb: int, user_id: str) -> None:
    JOB_STORE[job_id]["status"] = JobStatus.PROCESSING
    try:
        settings = db.user_settings(user_id)
        holder = None
        if settings.get("holder_name"):
            name = settings["holder_name"]
            holder = HolderProfile(full_name=name, surname=settings.get("surname") or name.split()[0])
        result = run_pipeline(
            path, file_type=ext, user_id=user_id, holder=holder,
            user_rules=rules_from_rows(db.user_rules(user_id)),
            small_transfer_limit=float(settings.get("small_transfer_limit") or 10_000),
            envelope_groups=db.custom_groups(user_id),
        )
        stored = db.save_statement(user_id, file_name, ext, size_kb, result)
        df = result.transactions
        JOB_STORE[job_id].update(status=JobStatus.COMPLETE, result={
            **stored,
            "tx_count": result.tx_count,
            "bank": result.bank_detected,
            "period_start": result.period_start,
            "period_end": result.period_end,
            "reconciled": result.reconciliation.get("matches"),
            "scan_method": result.statement_meta.get("scan_method"),
            "needs_review": int((df["envelope_confidence"] < 0.6).sum()),
            "warnings": result.warnings,
        })
    except Exception as e:
        logger.exception(f"Job {job_id} failed")
        message = str(e) if isinstance(e, (RuntimeError, ValueError)) else "Processing failed. Please try again."
        JOB_STORE[job_id].update(status=JobStatus.FAILED, error=message)
    finally:
        path.unlink(missing_ok=True)
