"""HTTP API and application lifecycle."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Optional

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse

from . import __version__
from .config import Settings
from .errors import InvalidRequest, ServiceError
from .schemas import (
    AssetListResponse,
    AssetView,
    ClaimRequest,
    ClaimResponse,
    CommitResponse,
    ErrorBody,
    ErrorResponse,
    LockView,
    ReleaseRequest,
    ReleaseResponse,
    ServiceStatus,
    SweepResponse,
)
from .store import AssetRecord, Store

logger = logging.getLogger("assetsvc")

DOWNLOAD_CHUNK = 1024 * 1024


def _store(request: Request) -> Store:
    store: Optional[Store] = request.app.state.store
    if store is None:  # pragma: no cover - lifespan guarantees this
        raise RuntimeError("storage is not initialised")
    return store


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content=ErrorResponse(error=ErrorBody(code=code, message=message)).model_dump(),
    )


def _asset_view(record: AssetRecord) -> AssetView:
    lock = record.lock
    commit = record.commit
    return AssetView(
        asset_id=record.asset_id,
        locked=lock is not None,
        lock=LockView(
            holder=lock.holder,
            acquired_at=lock.acquired_at,
            reclaim_deadline=lock.reclaim_deadline,
            claim_count=lock.claim_count,
        )
        if lock
        else None,
        committed=commit is not None,
        generation=commit.generation if commit else None,
        size=commit.size if commit else None,
        sha256=commit.sha256 if commit else None,
        uploaded_at=commit.uploaded_at if commit else None,
    )


# --------------------------------------------------------------------- handlers


async def health(request: Request) -> ServiceStatus:
    settings: Settings = request.app.state.settings
    return ServiceStatus(
        status="ok",
        version=__version__,
        reclaim_window_seconds=settings.reclaim_window_seconds,
        sweep_interval_seconds=settings.sweep_interval_seconds,
        max_upload_bytes=settings.max_upload_bytes,
    )


async def claim_asset(asset_id: str, payload: ClaimRequest, request: Request) -> ClaimResponse:
    store = _store(request)
    result = await asyncio.to_thread(
        store.claim, asset_id, payload.holder, credential=payload.credential
    )
    return ClaimResponse(**result.__dict__)


async def release_asset(
    asset_id: str, payload: ReleaseRequest, request: Request
) -> ReleaseResponse:
    released = await asyncio.to_thread(
        _store(request).release, asset_id, payload.holder, payload.credential
    )
    return ReleaseResponse(asset_id=asset_id, released=released)


async def upload_asset(
    asset_id: str,
    request: Request,
    x_holder: Optional[str] = Header(default=None, alias="X-Lock-Holder"),
    x_credential: Optional[str] = Header(default=None, alias="X-Lock-Credential"),
) -> CommitResponse:
    store = _store(request)
    holder = (x_holder or "").strip()
    credential = (x_credential or "").strip()
    if not holder or not credential:
        raise InvalidRequest("X-Lock-Holder and X-Lock-Credential headers are required")

    # Authorise before consuming the body so an unauthorised client fails
    # fast.  The full check runs again at commit time, after the body is
    # staged, so a handover that races the transfer still wins.
    await asyncio.to_thread(store.authorize_upload, asset_id, holder, credential)

    staged = store.begin_upload()
    try:
        async for chunk in request.stream():
            if chunk:
                staged.write(chunk)
        result = await asyncio.to_thread(
            store.commit, asset_id, holder, credential, staged
        )
    except BaseException:
        staged.abort()
        raise
    return CommitResponse(**result.__dict__)


async def download_asset(asset_id: str, request: Request):
    info = await asyncio.to_thread(_store(request).download_info, asset_id)
    etag = f'"{info.sha256}"'
    headers = {
        "ETag": etag,
        "X-Generation": str(info.generation),
        "X-Content-SHA256": info.sha256,
        "Content-Disposition": f'attachment; filename="{asset_id}"',
    }
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers={"ETag": etag})

    def stream():
        # Re-open at request time: the blob is immutable and the path is
        # resolved from the last complete commit, so a concurrent upload
        # cannot change what this response is reading.
        with info.path.open("rb") as handle:
            while True:
                chunk = handle.read(DOWNLOAD_CHUNK)
                if not chunk:
                    break
                yield chunk

    return StreamingResponse(
        stream(),
        media_type="application/octet-stream",
        headers={**headers, "Content-Length": str(info.size)},
    )


async def list_assets(request: Request) -> AssetListResponse:
    records = await asyncio.to_thread(_store(request).list_assets)
    return AssetListResponse(assets=[_asset_view(record) for record in records])


async def sweep_locks(request: Request) -> SweepResponse:
    released = await asyncio.to_thread(_store(request).sweep_expired)
    return SweepResponse(released=released)


# --------------------------------------------------------------------- app


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    resolved = settings or Settings.from_env()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        store = Store(
            resolved.data_dir,
            reclaim_window_seconds=resolved.reclaim_window_seconds,
            max_upload_bytes=resolved.max_upload_bytes,
        )
        if resolved.enforce_singleton:
            store.acquire_singleton()
        overdue = store.open()
        if overdue:
            store.sweep_expired()
        app.state.store = store
        app.state.settings = resolved

        stop = asyncio.Event()

        async def sweeper() -> None:
            while not stop.is_set():
                try:
                    await asyncio.wait_for(
                        stop.wait(), timeout=resolved.sweep_interval_seconds
                    )
                    return
                except asyncio.TimeoutError:
                    pass
                try:
                    await asyncio.to_thread(store.sweep_expired)
                except Exception:  # pragma: no cover - defensive
                    logger.exception("periodic lock sweep failed")

        task = asyncio.create_task(sweeper())
        try:
            yield
        finally:
            stop.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            store.close()
            app.state.store = None

    app = FastAPI(
        title="Asset Lock Service",
        version=__version__,
        description=(
            "Single-instance file asset service with restart-safe exclusive write "
            "locks. Lock state lives on the volume; after a restart the original "
            "holder can swap its old credential for a fresh one within a "
            "configurable window, after which the lock is released to everyone."
        ),
        lifespan=lifespan,
    )
    app.state.store = None
    app.state.settings = resolved

    @app.exception_handler(InvalidRequest)
    async def invalid_request_handler(_request: Request, exc: InvalidRequest) -> JSONResponse:
        return _error(exc.status_code, exc.code, exc.message)

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        # Keep one error envelope for every client-visible failure.
        first = exc.errors()[0] if exc.errors() else {}
        location = ".".join(str(part) for part in first.get("loc", ()))
        message = first.get("msg", "invalid request")
        return _error(400, "invalid_request", f"{location}: {message}" if location else message)

    @app.exception_handler(ServiceError)
    async def service_error_handler(_request: Request, exc: ServiceError) -> JSONResponse:
        return _error(exc.status_code, exc.code, exc.message)


    app.add_api_route(
        "/healthz", health, methods=["GET"], response_model=ServiceStatus, tags=["service"]
    )
    app.add_api_route(
        "/assets/{asset_id}/lock",
        claim_asset,
        methods=["POST"],
        response_model=ClaimResponse,
        tags=["locks"],
    )
    app.add_api_route(
        "/assets/{asset_id}/lock",
        release_asset,
        methods=["DELETE"],
        response_model=ReleaseResponse,
        tags=["locks"],
    )
    app.add_api_route(
        "/assets/{asset_id}/content",
        upload_asset,
        methods=["PUT"],
        response_model=CommitResponse,
        tags=["content"],
    )
    app.add_api_route(
        "/assets/{asset_id}/content",
        download_asset,
        methods=["GET"],
        response_model=None,
        tags=["content"],
    )
    app.add_api_route(
        "/assets",
        list_assets,
        methods=["GET"],
        response_model=AssetListResponse,
        tags=["service"],
    )
    app.add_api_route(
        "/admin/sweep",
        sweep_locks,
        methods=["POST"],
        response_model=SweepResponse,
        tags=["service"],
    )
    return app


app = create_app()
