"""Persistent state store.

All authoritative state (lock ownership, commit records and staged payloads)
lives in a directory that must survive process restarts.  Nothing authority-
relevant is kept in memory: every operation re-reads the on-disk record, so a
restarted process immediately sees locks that were held by its predecessor.

Layout under the data directory::

    state/objects/<sha256 of asset id>.json     lock/commit record per asset
    state/guards/<sha256 of asset id>.guard     per-asset flock serialisation
    blobs/<sha256 of asset id>/<generation>.blob    immutable committed payload
    tmp/<uuid>.part                             in-progress uploads
    service.pid                                 advisory singleton ownership
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import secrets
import tempfile
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator, Optional

from .errors import Conflict, NotFound, PayloadTooLarge, StaleCredential


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass
class LockRecord:
    """An outstanding exclusive write lock.

    ``credential_id`` names one grant.  A credential is never reused: reclaim
    after a restart mints a fresh grant and invalidates the old one, so an
    in-flight upload authorised with the previous credential cannot commit
    after a handover.

    ``reclaim_deadline`` is set only for locks that were outstanding when the
    service started.  While it is open the lock is reserved for its original
    holder; when it passes, the lock is released.  A lock granted during a live
    run has no deadline, so an active workstation is never cut off by a timer.
    """

    holder: str
    credential_id: str
    credential_hash: str
    acquired_at: float
    reclaim_deadline: Optional[float] = None
    claim_count: int = 1

    def verify(self, credential: str) -> bool:
        return secrets.compare_digest(self.credential_hash, _digest(credential))

    def expired(self, now: float) -> bool:
        return self.reclaim_deadline is not None and now >= self.reclaim_deadline


@dataclass
class CommitRecord:
    generation: int
    size: int
    sha256: str
    uploaded_at: float
    holder: str


@dataclass
class AssetRecord:
    asset_id: str
    updated_at: float
    lock: Optional[LockRecord] = None
    commit: Optional[CommitRecord] = None


@dataclass
class ClaimResult:
    asset_id: str
    holder: str
    credential: str
    reclaimed: bool
    committed_generation: int
    acquired_at: float
    reclaim_deadline: Optional[float]


@dataclass
class CommitResult:
    asset_id: str
    generation: int
    size: int
    sha256: str


@dataclass
class DownloadInfo:
    asset_id: str
    path: Path
    generation: int
    size: int
    sha256: str
    uploaded_at: float


class StagedUpload:
    """In-progress upload written to a private temp file.

    The body is hashed and size-checked while streaming.  The lock is checked
    again at commit time, under the per-asset guard, so a handover that races
    the transfer still wins.
    """

    def __init__(self, tmp_dir: Path, max_bytes: int) -> None:
        tmp_dir.mkdir(parents=True, exist_ok=True)
        self.path = tmp_dir / f"{uuid.uuid4().hex}.part"
        self.max_bytes = max_bytes
        self.size = 0
        self._digest = hashlib.sha256()
        self._handle = self.path.open("wb")
        self._moved = False

    def write(self, chunk: bytes) -> None:
        if not chunk:
            return
        self.size += len(chunk)
        if self.size > self.max_bytes:
            raise PayloadTooLarge(f"upload exceeds {self.max_bytes} bytes")
        self._digest.update(chunk)
        self._handle.write(chunk)

    def seal(self) -> None:
        if not self._handle.closed:
            self._handle.flush()
            os.fsync(self._handle.fileno())
            self._handle.close()

    @property
    def sha256(self) -> str:
        return self._digest.hexdigest()

    def mark_moved(self) -> None:
        self._moved = True

    @property
    def moved(self) -> bool:
        return self._moved

    def abort(self) -> None:
        self.seal()
        if not self._moved:
            with contextlib.suppress(FileNotFoundError):
                self.path.unlink()


class Store:
    def __init__(
        self,
        data_dir: Path,
        reclaim_window_seconds: float,
        max_upload_bytes: int,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.state_dir = self.data_dir / "state" / "objects"
        self.guard_dir = self.data_dir / "state" / "guards"
        self.blob_root = self.data_dir / "blobs"
        self.tmp_dir = self.data_dir / "tmp"
        self.reclaim_window_seconds = reclaim_window_seconds
        self.max_upload_bytes = max_upload_bytes
        self._pid_path = self.data_dir / "service.pid"
        self._pid_handle = None

    # ---------------------------------------------------------------- lifecycle

    def open(self, *, boot_time: Optional[float] = None) -> list[str]:
        """Create the layout and stamp reclaim deadlines on orphaned locks.

        Because the service is single-instance, a lock record still outstanding
        at boot can only have been left by a previous incarnation.  It gets
        ``boot + reclaim_window`` as its deadline, unless a deadline stamped by
        an earlier boot is closer.  Returns ids whose deadline is already past.
        """
        boot_time = time.time() if boot_time is None else boot_time
        for path in (self.state_dir, self.guard_dir, self.blob_root, self.tmp_dir):
            path.mkdir(parents=True, exist_ok=True)
        # Partial uploads from a crashed process can never be committed.
        for leftover in self.tmp_dir.glob("*.part"):
            with contextlib.suppress(FileNotFoundError):
                leftover.unlink()

        overdue: list[str] = []
        for asset_id in self._asset_ids():
            with self._per_asset_guard(asset_id):
                record = self._load(asset_id)
                if record is None or record.lock is None:
                    continue
                candidate = boot_time + self.reclaim_window_seconds
                deadline = record.lock.reclaim_deadline
                if deadline is not None:
                    candidate = min(candidate, deadline)
                record.lock.reclaim_deadline = candidate
                if candidate <= boot_time:
                    overdue.append(asset_id)
                self._save(record)
        _fsync_dir(self.data_dir)
        return overdue

    def close(self) -> None:
        if self._pid_handle is not None:
            with contextlib.suppress(OSError):
                self._pid_handle.close()
            self._pid_handle = None

    def acquire_singleton(self) -> None:
        """Take an exclusive advisory lock on the volume.

        The service is single-instance; an OS advisory lock is preferred over
        a bare PID file because the kernel releases it automatically when the
        process dies, which is exactly the restart semantics wanted here.
        """
        handle = self._pid_path.open("a+")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise RuntimeError(
                f"another asset service instance already holds {self._pid_path}"
            ) from exc
        handle.seek(0)
        handle.truncate()
        handle.write(f"{os.getpid()}\n")
        handle.flush()
        os.fsync(handle.fileno())
        self._pid_handle = handle

    # ---------------------------------------------------------------- records

    def _state_path(self, asset_id: str) -> Path:
        return self.state_dir / f"{_digest(asset_id)}.json"

    def _asset_ids(self) -> list[str]:
        ids: list[str] = []
        for path in self.state_dir.glob("*.json"):
            try:
                with path.open("r", encoding="utf-8") as handle:
                    asset_id = json.load(handle).get("asset_id")
            except (OSError, ValueError):
                continue
            if isinstance(asset_id, str):
                ids.append(asset_id)
        return ids

    def _load(self, asset_id: str) -> Optional[AssetRecord]:
        path = self._state_path(asset_id)
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as handle:
            raw = json.load(handle)
        if raw.get("asset_id") != asset_id:
            # A digest collision is practically impossible; stay defensive.
            return None
        lock = raw.get("lock")
        commit = raw.get("commit")
        return AssetRecord(
            asset_id=asset_id,
            updated_at=float(raw["updated_at"]),
            lock=LockRecord(**lock) if lock else None,
            commit=CommitRecord(**commit) if commit else None,
        )

    def _save(self, record: AssetRecord) -> None:
        record.updated_at = time.time()
        payload = {
            "asset_id": record.asset_id,
            "updated_at": record.updated_at,
            "lock": asdict(record.lock) if record.lock else None,
            "commit": asdict(record.commit) if record.commit else None,
        }
        path = self._state_path(record.asset_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".state-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, sort_keys=True, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, path)
            _fsync_dir(path.parent)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp_name)
            raise

    @contextlib.contextmanager
    def _per_asset_guard(self, asset_id: str) -> Iterator[None]:
        """Serialise read-modify-write for one asset across threads/requests."""
        self.guard_dir.mkdir(parents=True, exist_ok=True)
        guard_path = self.guard_dir / f"{_digest(asset_id)}.guard"
        handle = guard_path.open("a+")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def list_assets(self) -> list[AssetRecord]:
        return [record for record in (self._load(i) for i in self._asset_ids()) if record]

    # ---------------------------------------------------------------- locking

    def claim(
        self,
        asset_id: str,
        holder: str,
        *,
        credential: Optional[str] = None,
        now: Optional[float] = None,
    ) -> ClaimResult:
        """Acquire a lock, or reclaim one left behind by a restart.

        Normal acquisition succeeds when no live lock is outstanding; an
        expired orphaned lock is released first and then treated as unlocked.

        Passing ``credential`` is a reclaim attempt by the original holder.  It
        succeeds only while the boot-stamped reclaim window is open and mints a
        fresh credential that invalidates the presented one.
        """
        now = time.time() if now is None else now
        with self._per_asset_guard(asset_id):
            record = self._load(asset_id) or AssetRecord(asset_id=asset_id, updated_at=now)
            existing = record.lock

            if existing is not None and existing.expired(now):
                record.lock = None
                self._save(record)
                existing = None

            if credential is not None:
                if existing is None:
                    raise Conflict("no outstanding lock to reclaim; claim without a credential")
                if existing.reclaim_deadline is None:
                    raise Conflict(
                        "outstanding lock was issued during this service run; "
                        "it is not a restart orphan, so there is nothing to reclaim"
                    )
                if existing.holder != holder:
                    raise Conflict("outstanding lock belongs to a different holder")
                if not existing.verify(credential):
                    raise Conflict("credential does not match the outstanding lock")
                fresh = secrets.token_urlsafe(32)
                record.lock = LockRecord(
                    holder=existing.holder,
                    credential_id=uuid.uuid4().hex,
                    credential_hash=_digest(fresh),
                    acquired_at=now,
                    # Back in the holder's hands: no deadline until a future
                    # service restart stamps a new window.
                    reclaim_deadline=None,
                    claim_count=existing.claim_count + 1,
                )
                self._save(record)
                return ClaimResult(
                    asset_id=asset_id,
                    holder=record.lock.holder,
                    credential=fresh,
                    reclaimed=True,
                    committed_generation=self._committed_generation(record),
                    acquired_at=record.lock.acquired_at,
                    reclaim_deadline=None,
                )

            if existing is not None:
                raise Conflict("asset is locked; it may be pending reclaim by its holder")

            fresh = secrets.token_urlsafe(32)
            record.lock = LockRecord(
                holder=holder,
                credential_id=uuid.uuid4().hex,
                credential_hash=_digest(fresh),
                acquired_at=now,
                reclaim_deadline=None,
            )
            self._save(record)
            return ClaimResult(
                asset_id=asset_id,
                holder=holder,
                credential=fresh,
                reclaimed=False,
                committed_generation=self._committed_generation(record),
                acquired_at=record.lock.acquired_at,
                reclaim_deadline=None,
            )

    @staticmethod
    def _committed_generation(record: AssetRecord) -> int:
        return record.commit.generation if record.commit else 0

    def _require_live_lock(
        self,
        asset_id: str,
        holder: str,
        credential: str,
        now: float,
        *,
        action: str,
    ) -> LockRecord:
        """Validate lock ownership; the caller must already hold the guard."""
        record = self._load(asset_id)
        lock = record.lock if record else None
        if record is None or lock is None:
            raise Conflict(f"lock is required to {action} for this asset")
        if lock.expired(now):
            raise Conflict(f"lock reclaim window has expired; cannot {action}")
        if lock.holder != holder:
            raise Conflict(f"lock belongs to a different holder; cannot {action}")
        if not lock.verify(credential):
            raise StaleCredential(f"lock credential is stale; cannot {action}")
        return lock

    # ---------------------------------------------------------------- uploads

    def begin_upload(self) -> StagedUpload:
        return StagedUpload(self.tmp_dir, self.max_upload_bytes)

    def authorize_upload(
        self,
        asset_id: str,
        holder: str,
        credential: str,
        *,
        now: Optional[float] = None,
    ) -> None:
        """Validate ownership before the body is consumed, to fail fast.

        The same checks run again in :meth:`commit` after the body is staged,
        so a handover during the transfer still wins.
        """
        now = time.time() if now is None else now
        with self._per_asset_guard(asset_id):
            self._require_live_lock(asset_id, holder, credential, now, action="upload")

    def commit(
        self,
        asset_id: str,
        holder: str,
        credential: str,
        staged: StagedUpload,
        *,
        now: Optional[float] = None,
    ) -> CommitResult:
        """Atomically publish a staged upload if the caller still owns the lock.

        Runs under the per-asset guard with a fresh read.  A credential issued
        for an earlier grant is rejected, so a workstation that lost the lock to
        a handover cannot overwrite the file even though its upload completed.
        The lock is kept: a holder may publish several replacements and then
        release the lock explicitly.
        """
        now = time.time() if now is None else now
        staged.seal()
        try:
            with self._per_asset_guard(asset_id):
                self._require_live_lock(asset_id, holder, credential, now, action="upload")
                record = self._load(asset_id)
                assert record is not None
                generation = self._committed_generation(record) + 1

                blob_dir = self.blob_root / _digest(asset_id)
                blob_dir.mkdir(parents=True, exist_ok=True)
                destination = blob_dir / f"{generation}.blob"
                if destination.exists():  # pragma: no cover - would need external tampering
                    raise Conflict("destination already exists; upload was not committed")

                # Staging in the destination directory and os.replace means a
                # concurrent download sees either the previous complete blob or
                # this one, never a partial write.
                fd, staged_name = tempfile.mkstemp(
                    dir=str(blob_dir), prefix=".upload-", suffix=".tmp"
                )
                os.close(fd)
                os.replace(staged.path, staged_name)
                os.replace(staged_name, destination)
                staged.mark_moved()
                _fsync_dir(blob_dir)

                record.commit = CommitRecord(
                    generation=generation,
                    size=staged.size,
                    sha256=staged.sha256,
                    uploaded_at=now,
                    holder=holder,
                )
                self._save(record)
                # Immutable blobs for earlier generations are intentionally kept
                # so a download that started before this commit can finish.
                return CommitResult(
                    asset_id=asset_id,
                    generation=generation,
                    size=staged.size,
                    sha256=staged.sha256,
                )
        finally:
            if not staged.moved:
                with contextlib.suppress(FileNotFoundError):
                    staged.path.unlink()

    def release(self, asset_id: str, holder: str, credential: str) -> bool:
        with self._per_asset_guard(asset_id):
            record = self._load(asset_id)
            if record is None or record.lock is None:
                return False
            lock = record.lock
            if lock.holder != holder:
                raise Conflict("lock belongs to a different holder")
            if not lock.verify(credential):
                raise StaleCredential("lock credential is stale; lock was not released")
            record.lock = None
            self._save(record)
            return True

    def sweep_expired(self, *, now: Optional[float] = None) -> list[str]:
        """Release locks whose reclaim deadline has passed.

        Called at startup and periodically.  Guarded like every other mutation
        so it cannot race a commit or a claim.
        """
        now = time.time() if now is None else now
        released: list[str] = []
        for asset_id in self._asset_ids():
            with self._per_asset_guard(asset_id):
                record = self._load(asset_id)
                if record is None or record.lock is None:
                    continue
                if record.lock.expired(now):
                    record.lock = None
                    self._save(record)
                    released.append(asset_id)
        return released

    # ---------------------------------------------------------------- reads

    def download_info(self, asset_id: str) -> DownloadInfo:
        record = self._load(asset_id)
        if record is None or record.commit is None:
            raise NotFound("no committed file for this asset")
        commit = record.commit
        path = self.blob_root / _digest(asset_id) / f"{commit.generation}.blob"
        if not path.exists():  # pragma: no cover - volume corruption
            raise NotFound("committed file is missing from storage")
        return DownloadInfo(
            asset_id=asset_id,
            path=path,
            generation=commit.generation,
            size=commit.size,
            sha256=commit.sha256,
            uploaded_at=commit.uploaded_at,
        )
