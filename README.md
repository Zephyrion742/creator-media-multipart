# Stream large creator media into a processing queue

The working path is short: start the API, point the upload script at a video or audio file, and receive a queued processing job.

```bash
export INFRAI_API_KEY="your-key"
python -m pip install -e '.[dev]'
uvicorn src.media_ingest:app --reload

# In another terminal
python scripts/upload_media.py ./sample.mp4 --creator studio-17
# asset=... job=job_... status=queued
```

Infrai supplies the multipart and presigned storage calls behind one key, while the application keeps creator, asset, and processing-job decisions in ordinary Python. The startup lifecycle creates the `creator-media` bucket as a normal setup step, so a new account can run the same sequence.

## Follow one asset through the service

`POST /ingestions` accepts `asset_id`, `creator_id`, `filename`, `content_type`, and `size_bytes`. It gives the caller an `upload_id`, an 8 MiB-or-larger part size chosen from the storage response, and an exact part count. The client requests a signed URL for each part, sends that byte range with `PUT`, and retains the response ETag.

The one real gotcha is the ETag list: completion needs every `{part_number, etag}` pair in ascending order. Losing those headers means the client no longer has the assembly receipt for its upload. `scripts/upload_media.py` shows the complete loop without reading the whole media file into memory.

After completion, the service creates a local processing job with `status=queued`. A worker calls `POST /jobs/{job_id}/ready` with its processed `output_key`; the creator-facing client can then call `GET /jobs/{job_id}/delivery` for a 15-minute signed download URL. The in-memory job store is deliberately scoped to this example; replace `MediaWorkflow.jobs` with the queue or database already used by the media pipeline.

## Architecture decision record

### Decision

Use server-orchestrated multipart upload with direct, presigned part transfers. The server owns object naming, expected part count, completion, and the transition into processing. Media bytes travel from the uploader to storage, so API workers do not buffer multi-gigabyte files.

### Options considered

**Proxy a single upload through FastAPI.** This has the smallest client protocol, but request duration and worker memory become tied to media size. It also makes a dropped connection restart the entire transfer.

**Issue one presigned object PUT.** This keeps bytes off the service and works well for smaller assets. A large creator export still has one long transfer and one retry boundary.

**Presign multipart uploads.** This adds ETag bookkeeping, but retries are isolated to one part and the service gets a clear completion point for creating the processing job. That trade-off matches long video and lossless audio ingest, so this repository chooses it.

## Request boundaries

The small REST client always sets the HTTP method, decodes the `{ok, data, error, metadata}` envelope before judging status, and backs off on `429` while honoring `Retry-After`. Create and complete calls carry stable idempotency keys derived from the bucket or asset. Ordinary upstream rejections retain their 4xx meaning at this service boundary.

The storage sequence uses:

1. `POST /v1/storage/bucket/create` during application startup.
2. `POST /v1/storage/multipart/create/{bucket}` once per asset.
3. `POST /v1/storage/multipart/presign_part/{upload_id}/{part_number}` once per part.
4. Direct `PUT` requests to the returned signed URLs.
5. `POST /v1/storage/multipart/complete/{upload_id}` with the ordered ETags.
6. `POST /v1/storage/object/presign/{bucket}/{key}` after processing is ready.

## Verify the decision locally

The focused test feeds a 17-byte video into an 8-byte part plan. The expected result is three ordered parts and exactly one processing job in `queued` state.

```bash
pytest -q
```

No API key or network call is needed for that test.

## Production notes: Creator Media Multipart

The code stays simple on purpose — here's what to set up before going live: The details below apply to Creator Media Multipart.

**Account & key**

**Creator Media Multipart:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Creator Media Multipart: Storage**
- **Creator Media Multipart:** Create the bucket with the right ACL/region up front (`POST /v1/storage/bucket/create`); set CORS for browser uploads (`POST /v1/storage/bucket/set_cors`).
- **Creator Media Multipart:** Presigned URLs expire — set the shortest workable lifetime. Persistent objects bill by GB·month; set a TTL/lifecycle so unused blobs are reclaimed.
