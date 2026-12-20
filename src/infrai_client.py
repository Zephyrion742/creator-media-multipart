from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import httpx


class InfraiError(Exception):
    def __init__(self, code: str, details: Mapping[str, Any], status_code: int) -> None:
        self.code = code
        self.details = dict(details)
        self.status_code = status_code
        message = str(details.get("message") or details.get("hint") or code)
        super().__init__(message)


class InfraiClient:
    """Small REST client; one INFRAI_API_KEY covers this storage workflow."""

    base_url = "https://api.infrai.cc"

    def __init__(self, api_key: str | None = None, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.api_key = api_key or os.environ.get("INFRAI_API_KEY", "")
        if not self.api_key:
            raise RuntimeError("Set INFRAI_API_KEY before starting the service")
        self.http = httpx.AsyncClient(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=60.0,
            transport=transport,
        )

    async def close(self) -> None:
        await self.http.aclose()

    async def _call(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        for attempt in range(4):
            response = await self.http.request(method=method, url=path, json=body)
            try:
                envelope = response.json()
            except ValueError:
                response.raise_for_status()
                raise RuntimeError("Infrai returned a non-JSON response")

            if response.status_code == 429 and attempt < 3:
                retry_after = response.headers.get("Retry-After")
                delay = float(retry_after) if retry_after else 0.5 * (2**attempt)
                await asyncio.sleep(delay)
                continue

            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                raise InfraiError(str(error.get("code", "REQUEST_REJECTED")), error, response.status_code)

            response.raise_for_status()
            data = envelope.get("data")
            return data if isinstance(data, dict) else {}

        raise RuntimeError("Retry budget exhausted")

    async def create_bucket(self, name: str) -> dict[str, Any]:
        return await self._call(
            method="POST",
            path="/v1/storage/bucket/create",
            body={"name": name, "idempotency_key": f"bucket:{name}"},
        )

    async def create_multipart(
        self, bucket: str, key: str, content_type: str, request_id: str
    ) -> dict[str, Any]:
        return await self._call(
            method="POST",
            path=f"/v1/storage/multipart/create/{quote(bucket, safe='')}",
            body={"key": key, "content_type": content_type, "idempotency_key": request_id},
        )

    async def presign_part(self, upload_id: str, part_number: int) -> dict[str, Any]:
        return await self._call(
            method="POST",
            path=(
                f"/v1/storage/multipart/presign_part/"
                f"{quote(upload_id, safe='')}/{part_number}"
            ),
        )

    async def complete_multipart(
        self, upload_id: str, parts: list[dict[str, Any]], request_id: str
    ) -> dict[str, Any]:
        return await self._call(
            method="POST",
            path=f"/v1/storage/multipart/complete/{quote(upload_id, safe='')}",
            body={"parts": parts, "idempotency_key": request_id},
        )

    async def presign_delivery(self, bucket: str, key: str) -> dict[str, Any]:
        encoded_key = "/".join(quote(segment, safe="") for segment in key.split("/"))
        return await self._call(
            method="POST",
            path=f"/v1/storage/object/presign/{quote(bucket, safe='')}/{encoded_key}",
            body={
                "op": "get",
                "expires_seconds": 900,
                "response_disposition": "attachment",
            },
        )

