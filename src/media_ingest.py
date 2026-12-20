from __future__ import annotations

import math
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import PurePosixPath
from typing import Annotated, Any
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from .infrai_client import InfraiClient, InfraiError


PART_SIZE = 8 * 1024 * 1024
BUCKET = os.environ.get("MEDIA_BUCKET", "creator-media")


class JobStatus(StrEnum):
    QUEUED = "queued"
    READY = "ready"


class StartIngestion(BaseModel):
    asset_id: str = Field(min_length=1, max_length=80)
    creator_id: str = Field(min_length=1, max_length=80)
    filename: str = Field(min_length=1, max_length=255)
    content_type: str = Field(pattern=r"^(video|audio)/")
    size_bytes: int = Field(gt=0)

    @field_validator("filename")
    @classmethod
    def plain_filename(cls, value: str) -> str:
        if PurePosixPath(value).name != value:
            raise ValueError("filename must not contain a path")
        return value


class PartUpload(BaseModel):
    part_number: int = Field(ge=1)
    etag: str = Field(min_length=1)


class CompleteIngestion(BaseModel):
    parts: list[PartUpload] = Field(min_length=1)


class MarkReady(BaseModel):
    output_key: str = Field(min_length=1)


class UploadSession(BaseModel):
    upload_id: str
    asset_id: str
    object_key: str
    part_size_bytes: int
    part_count: int


class PartTicket(BaseModel):
    part_number: int
    upload_url: str
    method: str = "PUT"


class ProcessingJob(BaseModel):
    job_id: str
    asset_id: str
    status: JobStatus
    source_key: str
    output_key: str | None = None


class Delivery(BaseModel):
    asset_id: str
    download_url: str
    expires_seconds: int = 900


@dataclass
class SessionRecord:
    asset_id: str
    object_key: str
    expected_parts: int


class MediaWorkflow:
    def __init__(self, storage: InfraiClient) -> None:
        self.storage = storage
        self.sessions: dict[str, SessionRecord] = {}
        self.jobs: dict[str, ProcessingJob] = {}

    async def start(self, item: StartIngestion) -> UploadSession:
        object_key = f"incoming/{item.creator_id}/{item.asset_id}/{item.filename}"
        created = await self.storage.create_multipart(
            BUCKET, object_key, item.content_type, f"asset:{item.asset_id}"
        )
        upload_id = str(created["upload_id"])
        part_size = int(created.get("part_size_min") or PART_SIZE)
        part_count = math.ceil(item.size_bytes / part_size)
        self.sessions[upload_id] = SessionRecord(item.asset_id, object_key, part_count)
        return UploadSession(
            upload_id=upload_id,
            asset_id=item.asset_id,
            object_key=object_key,
            part_size_bytes=part_size,
            part_count=part_count,
        )

    async def part_ticket(self, upload_id: str, part_number: int) -> PartTicket:
        session = self._session(upload_id)
        if part_number > session.expected_parts:
            raise HTTPException(status_code=422, detail="part_number exceeds the upload plan")
        signed = await self.storage.presign_part(upload_id, part_number)
        return PartTicket(part_number=part_number, upload_url=str(signed["url"]))

    async def complete(self, upload_id: str, request: CompleteIngestion) -> ProcessingJob:
        session = self._session(upload_id)
        numbers = [part.part_number for part in request.parts]
        if numbers != list(range(1, session.expected_parts + 1)):
            raise HTTPException(status_code=422, detail="parts must match the ordered upload plan")
        parts = [part.model_dump() for part in request.parts]
        await self.storage.complete_multipart(upload_id, parts, f"complete:{session.asset_id}")
        job = ProcessingJob(
            job_id=f"job_{uuid4().hex}",
            asset_id=session.asset_id,
            status=JobStatus.QUEUED,
            source_key=session.object_key,
        )
        self.jobs[job.job_id] = job
        return job

    def mark_ready(self, job_id: str, request: MarkReady) -> ProcessingJob:
        job = self._job(job_id)
        ready = job.model_copy(update={"status": JobStatus.READY, "output_key": request.output_key})
        self.jobs[job_id] = ready
        return ready

    async def delivery(self, job_id: str) -> Delivery:
        job = self._job(job_id)
        if job.status != JobStatus.READY or not job.output_key:
            raise HTTPException(status_code=409, detail="media processing is still queued")
        signed = await self.storage.presign_delivery(BUCKET, job.output_key)
        return Delivery(asset_id=job.asset_id, download_url=str(signed["url"]))

    def _session(self, upload_id: str) -> SessionRecord:
        session = self.sessions.get(upload_id)
        if session is None:
            raise HTTPException(status_code=404, detail="upload session not found")
        return session

    def _job(self, job_id: str) -> ProcessingJob:
        job = self.jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="processing job not found")
        return job


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = InfraiClient()
    await client.create_bucket(BUCKET)
    app.state.workflow = MediaWorkflow(client)
    yield
    await client.close()


app = FastAPI(title="Creator media ingestion", lifespan=lifespan)


def workflow(request: Request) -> MediaWorkflow:
    return request.app.state.workflow


Workflow = Annotated[MediaWorkflow, Depends(workflow)]


@app.exception_handler(InfraiError)
async def infrai_error_handler(_: Request, error: InfraiError) -> JSONResponse:
    status = error.status_code if 400 <= error.status_code < 500 else 502
    return JSONResponse(status_code=status, content={"error": error.code, "detail": str(error)})


@app.post("/ingestions", response_model=UploadSession, status_code=201)
async def start_ingestion(item: StartIngestion, flow: Workflow) -> UploadSession:
    return await flow.start(item)


@app.post("/ingestions/{upload_id}/parts/{part_number}", response_model=PartTicket)
async def sign_part(upload_id: str, part_number: int, flow: Workflow) -> PartTicket:
    return await flow.part_ticket(upload_id, part_number)


@app.post("/ingestions/{upload_id}/complete", response_model=ProcessingJob)
async def complete_ingestion(
    upload_id: str, item: CompleteIngestion, flow: Workflow
) -> ProcessingJob:
    return await flow.complete(upload_id, item)


@app.post("/jobs/{job_id}/ready", response_model=ProcessingJob)
async def mark_job_ready(job_id: str, item: MarkReady, flow: Workflow) -> ProcessingJob:
    return flow.mark_ready(job_id, item)


@app.get("/jobs/{job_id}/delivery", response_model=Delivery)
async def creator_delivery(job_id: str, flow: Workflow) -> Delivery:
    return await flow.delivery(job_id)

