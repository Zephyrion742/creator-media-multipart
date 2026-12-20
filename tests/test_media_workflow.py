from __future__ import annotations

import asyncio

from src.media_ingest import (
    CompleteIngestion,
    JobStatus,
    MediaWorkflow,
    PartUpload,
    StartIngestion,
)


class RecordingStorage:
    def __init__(self, part_size: int = 8) -> None:
        self.part_size = part_size
        self.completed: list[dict[str, object]] | None = None

    async def create_multipart(
        self, bucket: str, key: str, content_type: str, request_id: str
    ) -> dict[str, object]:
        return {"upload_id": "upload-7", "part_size_min": self.part_size}

    async def complete_multipart(
        self, upload_id: str, parts: list[dict[str, object]], request_id: str
    ) -> dict[str, object]:
        self.completed = parts
        return {"key": "assembled"}


def test_large_video_plan_becomes_one_queued_processing_job() -> None:
    asyncio.run(run_large_video_scenario())


async def run_large_video_scenario() -> None:
    storage = RecordingStorage(part_size=8)
    workflow = MediaWorkflow(storage)  # type: ignore[arg-type]
    session = await workflow.start(
        StartIngestion(
            asset_id="launch-cut",
            creator_id="creator-42",
            filename="launch.mp4",
            content_type="video/mp4",
            size_bytes=17,
        )
    )

    assert session.part_count == 3
    assert session.object_key == "incoming/creator-42/launch-cut/launch.mp4"

    parts = [PartUpload(part_number=n, etag=f"etag-{n}") for n in range(1, 4)]
    job = await workflow.complete("upload-7", CompleteIngestion(parts=parts))

    assert job.status == JobStatus.QUEUED
    assert job.asset_id == "launch-cut"
    assert storage.completed == [
        {"part_number": 1, "etag": "etag-1"},
        {"part_number": 2, "etag": "etag-2"},
        {"part_number": 3, "etag": "etag-3"},
    ]
