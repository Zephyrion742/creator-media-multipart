from __future__ import annotations

import argparse
import mimetypes
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream a media asset through the ingestion service")
    parser.add_argument("path", type=Path)
    parser.add_argument("--service", default="http://127.0.0.1:8000")
    parser.add_argument("--creator", default="demo-creator")
    args = parser.parse_args()

    path: Path = args.path
    content_type = mimetypes.guess_type(path.name)[0] or "video/mp4"
    size = path.stat().st_size
    asset_id = uuid4().hex

    with httpx.Client(base_url=args.service, timeout=120.0) as service:
        session = checked_json(
            service.request(
                method="POST",
                url="/ingestions",
                json={
                    "asset_id": asset_id,
                    "creator_id": args.creator,
                    "filename": path.name,
                    "content_type": content_type,
                    "size_bytes": size,
                },
            )
        )
        completed_parts: list[dict[str, Any]] = []
        with path.open("rb") as media:
            for part_number in range(1, session["part_count"] + 1):
                ticket = checked_json(
                    service.request(
                        method="POST",
                        url=f"/ingestions/{session['upload_id']}/parts/{part_number}",
                    )
                )
                chunk = media.read(session["part_size_bytes"])
                uploaded = httpx.request(
                    method="PUT", url=ticket["upload_url"], content=chunk, timeout=120.0
                )
                uploaded.raise_for_status()
                completed_parts.append(
                    {"part_number": part_number, "etag": uploaded.headers["ETag"]}
                )

        job = checked_json(
            service.request(
                method="POST",
                url=f"/ingestions/{session['upload_id']}/complete",
                json={"parts": completed_parts},
            )
        )
        print(f"asset={asset_id} job={job['job_id']} status={job['status']}")


def checked_json(response: httpx.Response) -> dict[str, Any]:
    response.raise_for_status()
    return response.json()


if __name__ == "__main__":
    main()

