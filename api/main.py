"""
api/main.py — VenaNow API.

The API does one job: read and scan statements, which needs Python. Reading
and editing a person's data (transactions, budgets, settings, recategorise)
happens in the web app directly against Supabase, under row level security
with the person's own sign-in.

The earlier dashboard, recommendations, health and chat routes took a user id
in the URL without checking who was asking, so they are no longer mounted.
"""

import os

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.routes import investments, jobs, statements
from utils.logger import logger

app = FastAPI(title="VenaNow API", version="2.0.0", docs_url="/api/docs", redoc_url=None)

origins = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "http://localhost:5173").split(",") if o.strip()]
app.add_middleware(CORSMiddleware, allow_origins=origins, allow_credentials=False,
                   allow_methods=["GET", "POST"], allow_headers=["Authorization", "Content-Type"])

app.include_router(statements.router, prefix="/api/statements", tags=["Statements"])
app.include_router(jobs.router, prefix="/api/jobs", tags=["Jobs"])
app.include_router(investments.router, prefix="/api", tags=["Investments"])


@app.get("/api/ping")
def ping():
    return {"status": "ok", "service": "VenaNow API v2"}


@app.exception_handler(Exception)
async def unexpected_error(request: Request, exc: Exception):
    logger.exception(f"Unhandled error on {request.url.path}")
    return JSONResponse(status_code=500, content={"detail": "Something went wrong. Please try again."})
