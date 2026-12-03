"""Configuration read once at process start."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_float(name: str, default: float, *, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    reclaim_window_seconds: float
    sweep_interval_seconds: float
    max_upload_bytes: int
    enforce_singleton: bool = True

    @classmethod
    def from_env(cls, **overrides: object) -> "Settings":
        values: dict[str, object] = {
            "data_dir": Path(os.getenv("ASSET_DATA_DIR", "./data")),
            "reclaim_window_seconds": _env_float(
                "ASSET_RECLAIM_WINDOW_SECONDS", 300.0, minimum=0.0
            ),
            "sweep_interval_seconds": _env_float(
                "ASSET_SWEEP_INTERVAL_SECONDS", 2.0, minimum=0.05
            ),
            "max_upload_bytes": _env_int("ASSET_MAX_UPLOAD_BYTES", 1024 * 1024 * 1024),
            "enforce_singleton": _env_bool("ASSET_ENFORCE_SINGLETON", True),
        }
        values.update(overrides)
        return cls(**values)  # type: ignore[arg-type]
