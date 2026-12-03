"""JSON metadata models returned by the API."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field

CREDENTIAL_NOTE = (
    "Bearer credential for this lock grant. Shown only in this response; "
    "keep it to reclaim the lock after a service restart."
)


class ClaimRequest(BaseModel):
    holder: str = Field(min_length=1, max_length=200, description="Workstation identifier")
    credential: Optional[str] = Field(
        default=None,
        max_length=4096,
        description=(
            "Credential from the previous grant for this asset. Supply it only to "
            "reclaim a lock that survived a service restart."
        ),
    )


class ClaimResponse(BaseModel):
    asset_id: str
    holder: str
    credential: str = Field(description=CREDENTIAL_NOTE)
    reclaimed: bool
    committed_generation: int = Field(
        description="Generation of the last complete commit when the lock was taken"
    )
    acquired_at: float
    reclaim_deadline: Optional[float] = Field(
        description="Unix time by which a restart-orphaned lock must be reclaimed; null if live"
    )


class ReleaseRequest(BaseModel):
    holder: str = Field(min_length=1, max_length=200)
    credential: str = Field(min_length=1, max_length=4096)


class ReleaseResponse(BaseModel):
    asset_id: str
    released: bool


class CommitResponse(BaseModel):
    asset_id: str
    generation: int
    size: int
    sha256: str


class LockView(BaseModel):
    holder: str
    acquired_at: float
    reclaim_deadline: Optional[float]
    claim_count: int


class AssetView(BaseModel):
    asset_id: str
    locked: bool
    lock: Optional[LockView]
    committed: bool
    generation: Optional[int]
    size: Optional[int]
    sha256: Optional[str]
    uploaded_at: Optional[float]


class AssetListResponse(BaseModel):
    assets: list[AssetView]


class ServiceStatus(BaseModel):
    status: str
    version: str
    reclaim_window_seconds: float
    sweep_interval_seconds: float
    max_upload_bytes: int


class ErrorBody(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorBody


class SweepResponse(BaseModel):
    released: list[str]
