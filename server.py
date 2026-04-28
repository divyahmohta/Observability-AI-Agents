"""FastAPI server wrapping the Google ADK observability agent with streaming SSE."""

import asyncio
import enum
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator
from sse_starlette.sse import EventSourceResponse

from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService

load_dotenv()

# ---------------------------------------------------------------------------
# ADK Runner setup
# ---------------------------------------------------------------------------

_runner: Runner | None = None
_session_service = InMemorySessionService()
APP_NAME = "observability-agents"

MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT_JOBS", "2"))
MAX_STORED_JOBS = int(os.getenv("MAX_STORED_JOBS", "1000"))
JOB_TTL_SECONDS = int(os.getenv("JOB_TTL_SECONDS", "3600"))
_semaphore: asyncio.Semaphore | None = None


def _get_semaphore() -> asyncio.Semaphore:
    global _semaphore
    if _semaphore is None:
        _semaphore = asyncio.Semaphore(MAX_CONCURRENT)
    return _semaphore


def _get_runner() -> Runner:
    global _runner
    if _runner is None:
        from agents.observability_agent import root_agent

        _runner = Runner(
            agent=root_agent,
            app_name=APP_NAME,
            session_service=_session_service,
        )
    return _runner


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

_API_KEY = os.getenv("API_KEY")


async def _verify_api_key(request: Request) -> None:
    if not _API_KEY:
        return  # no key configured — open access
    key = request.headers.get("x-api-key") or request.query_params.get("api_key")
    if key != _API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


# ---------------------------------------------------------------------------
# Job queue
# ---------------------------------------------------------------------------


class JobStatus(str, enum.Enum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class _Job:
    __slots__ = (
        "id", "query", "session_id", "status",
        "response", "error", "created_at", "started_at", "finished_at",
        "_task",
    )

    def __init__(self, job_id: str, query: str, session_id: str) -> None:
        self.id = job_id
        self.query = query
        self.session_id = session_id
        self.status: JobStatus = JobStatus.QUEUED
        self.response: str | None = None
        self.error: str | None = None
        self.created_at: float = time.time()
        self.started_at: float | None = None
        self.finished_at: float | None = None
        self._task: asyncio.Task | None = None


# job_id → _Job  (in-memory; swap for Redis/DB for persistence)
_jobs: dict[str, _Job] = {}


def _evict_stale_jobs() -> None:
    """Remove finished jobs older than JOB_TTL_SECONDS and cap total stored jobs."""
    now = time.time()
    stale = [
        jid for jid, j in _jobs.items()
        if j.status in (JobStatus.COMPLETED, JobStatus.FAILED)
        and j.finished_at is not None
        and (now - j.finished_at) > JOB_TTL_SECONDS
    ]
    for jid in stale:
        del _jobs[jid]
    # hard cap: drop oldest finished jobs if over limit
    if len(_jobs) > MAX_STORED_JOBS:
        finished = sorted(
            ((jid, j) for jid, j in _jobs.items()
             if j.status in (JobStatus.COMPLETED, JobStatus.FAILED)),
            key=lambda x: x[1].created_at,
        )
        to_remove = len(_jobs) - MAX_STORED_JOBS
        for jid, _ in finished[:to_remove]:
            del _jobs[jid]


async def _run_job(job: _Job) -> None:
    sem = _get_semaphore()
    await sem.acquire()
    try:
        job.status = JobStatus.RUNNING
        job.started_at = time.time()

        runner = _get_runner()
        session = await _session_service.get_session(
            app_name=APP_NAME, user_id="api", session_id=job.session_id
        )
        if session is None:
            session = await _session_service.create_session(
                app_name=APP_NAME, user_id="api", session_id=job.session_id
            )

        from google.genai import types

        content = types.Content(
            role="user", parts=[types.Part.from_text(text=job.query)]
        )

        final_text = ""
        async for event in runner.run_async(
            user_id="api", session_id=session.id, new_message=content
        ):
            if event.is_final_response() and event.content and event.content.parts:
                final_text = "".join(
                    p.text for p in event.content.parts if p.text
                )

        job.response = final_text
        job.status = JobStatus.COMPLETED
    except Exception as exc:
        job.status = JobStatus.FAILED
        job.error = str(exc)
    finally:
        job.finished_at = time.time()
        sem.release()


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    _get_runner()  # warm up the agent graph
    yield
    # Graceful shutdown: cancel running/queued jobs
    for job in _jobs.values():
        if job.status in (JobStatus.QUEUED, JobStatus.RUNNING) and job._task:
            job._task.cancel()
            job.status = JobStatus.FAILED
            job.error = "Server shutting down"
            job.finished_at = time.time()


app = FastAPI(
    title="Observability AI Agents",
    version="0.1.0",
    description="Multi-agent observability system powered by Google ADK",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------


class QueryRequest(BaseModel):
    query: str
    session_id: str | None = None

    @field_validator("query")
    @classmethod
    def _validate_query(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("query must not be empty")
        return v.strip()


class QueryResponse(BaseModel):
    session_id: str
    response: str


class JobSubmitResponse(BaseModel):
    job_id: str
    status: JobStatus


class JobStatusResponse(BaseModel):
    job_id: str
    status: JobStatus
    query: str
    session_id: str
    created_at: float
    started_at: float | None = None
    finished_at: float | None = None
    queue_position: int | None = None


class JobResultResponse(BaseModel):
    job_id: str
    status: JobStatus
    session_id: str
    response: str | None = None
    error: str | None = None


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/agents")
async def list_agents():
    runner = _get_runner()
    agent = runner.agent
    sub_agents = [
        {"name": sa.name, "description": getattr(sa, "description", "")}
        for sa in getattr(agent, "sub_agents", [])
    ]
    return {"root": agent.name, "sub_agents": sub_agents}


@app.post("/query", response_model=QueryResponse, dependencies=[Depends(_verify_api_key)])
async def query(req: QueryRequest):
    runner = _get_runner()
    session_id = req.session_id or str(uuid.uuid4())

    session = await _session_service.get_session(
        app_name=APP_NAME, user_id="api", session_id=session_id
    )
    if session is None:
        session = await _session_service.create_session(
            app_name=APP_NAME, user_id="api", session_id=session_id
        )

    from google.genai import types

    content = types.Content(
        role="user", parts=[types.Part.from_text(text=req.query)]
    )

    final_text = ""
    async for event in runner.run_async(
        user_id="api", session_id=session.id, new_message=content
    ):
        if event.is_final_response() and event.content and event.content.parts:
            final_text = "".join(p.text for p in event.content.parts if p.text)

    return QueryResponse(session_id=session.id, response=final_text)


@app.post("/query/stream", dependencies=[Depends(_verify_api_key)])
async def query_stream(req: QueryRequest):
    runner = _get_runner()
    session_id = req.session_id or str(uuid.uuid4())

    session = await _session_service.get_session(
        app_name=APP_NAME, user_id="api", session_id=session_id
    )
    if session is None:
        session = await _session_service.create_session(
            app_name=APP_NAME, user_id="api", session_id=session_id
        )

    from google.genai import types

    content = types.Content(
        role="user", parts=[types.Part.from_text(text=req.query)]
    )

    async def _event_generator() -> AsyncGenerator[dict, None]:
        async for event in runner.run_async(
            user_id="api", session_id=session.id, new_message=content
        ):
            agent_name = getattr(event, "author", "system")
            if event.content and event.content.parts:
                text = "".join(p.text for p in event.content.parts if p.text)
                if text:
                    yield {
                        "event": "agent_response",
                        "data": json.dumps({"agent": agent_name, "text": text, "final": event.is_final_response()}),
                    }
        yield {"event": "done", "data": json.dumps({"session_id": session.id})}

    return EventSourceResponse(_event_generator())


# ---- Async job queue (submit → poll → retrieve) ----


@app.post(
    "/jobs",
    response_model=JobSubmitResponse,
    status_code=202,
    dependencies=[Depends(_verify_api_key)],
)
async def submit_job(req: QueryRequest):
    """Submit a query as a background job. Returns immediately with a job ID."""
    job_id = str(uuid.uuid4())
    session_id = req.session_id or str(uuid.uuid4())
    job = _Job(job_id=job_id, query=req.query, session_id=session_id)
    _jobs[job_id] = job
    job._task = asyncio.create_task(_run_job(job))
    _evict_stale_jobs()
    return JobSubmitResponse(job_id=job_id, status=job.status)


@app.get(
    "/jobs/{job_id}",
    response_model=JobStatusResponse,
    dependencies=[Depends(_verify_api_key)],
)
async def get_job_status(job_id: str):
    """Poll the status of a submitted job."""
    job = _jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    queue_position: int | None = None
    if job.status == JobStatus.QUEUED:
        queue_position = sum(
            1 for j in _jobs.values()
            if j.status == JobStatus.QUEUED and j.created_at < job.created_at
        ) + 1

    return JobStatusResponse(
        job_id=job.id,
        status=job.status,
        query=job.query,
        session_id=job.session_id,
        created_at=job.created_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
        queue_position=queue_position,
    )


@app.get(
    "/jobs/{job_id}/result",
    response_model=JobResultResponse,
    dependencies=[Depends(_verify_api_key)],
)
async def get_job_result(job_id: str):
    """Retrieve the result of a completed job."""
    job = _jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    if job.status in (JobStatus.QUEUED, JobStatus.RUNNING):
        return JSONResponse(
            status_code=202,
            content={"job_id": job.id, "status": job.status.value, "detail": f"Job is still {job.status.value}"},
            headers={"Retry-After": "5"},
        )

    return JobResultResponse(
        job_id=job.id,
        status=job.status,
        session_id=job.session_id,
        response=job.response,
        error=job.error,
    )


@app.get("/jobs", dependencies=[Depends(_verify_api_key)])
async def list_jobs(status: JobStatus | None = None, limit: int = 50):
    """List jobs, optionally filtered by status."""
    jobs = sorted(_jobs.values(), key=lambda j: j.created_at, reverse=True)
    if status is not None:
        jobs = [j for j in jobs if j.status == status]
    return [
        {
            "job_id": j.id,
            "status": j.status,
            "query": j.query[:100],
            "created_at": j.created_at,
        }
        for j in jobs[:limit]
    ]


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "server:app",
        host=os.getenv("API_HOST", "0.0.0.0"),
        port=int(os.getenv("API_PORT", "8000")),
        reload=True,
    )
