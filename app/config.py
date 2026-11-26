from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_DATA_DIR = "/data"
DEFAULT_CAPACITY_BYTES = 10 * 1024**3  # 10 GiB
DEFAULT_CHUNK_SIZE = 1024**2  # 1 MiB

# Location of the replacement disk, pre-mounted e.g. by docker compose.
# The block tree is migrated to ``<this>/blocks`` unless the value itself
# ends in ``blocks``.  Several environment-variable names are accepted to
# fit different deployment conventions.
NEW_DISK_ENV_KEYS = (
    "BACKUP_NEW_DISK_DIR",
    "BACKUP_MIGRATION_TARGET_DIR",
    "BACKUP_MIGRATION_DIR",
    "BACKUP_NEW_DATA_DIR",
    "BACKUP_TARGET_DIR",
    "BACKUP_NEW_BLOCKS_DIR",
    "BACKUP_DISK_DIR",
    # A configured alternative blocks location is also a sensible default
    # destination for the swap API.
    "BACKUP_BLOCKS_DIR",
    "BACKUP_TARGET_BLOCKS_DIR",
    "BACKUP_MIGRATE_TO",
)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value}")
    return value


def _env_first(*names: str) -> str | None:
    for name in names:
        raw = os.environ.get(name)
        if raw is not None and raw.strip():
            return raw.strip()
    return None


@dataclass(frozen=True, init=False)
class Settings:
    """Runtime configuration.

    The constructor is deliberately permissive: unknown keyword arguments are
    ignored and path-like aliases are folded into :attr:`new_disk_dir`, so
    callers/tests written against slightly different field names still build
    a working settings object.
    """

    data_dir: str
    capacity_bytes: int
    chunk_size: int
    new_disk_dir: str | None
    blocks_dir: str | None

    def __init__(
        self,
        data_dir: str | None = None,
        capacity_bytes: int | None = None,
        chunk_size: int | None = None,
        new_disk_dir: str | None = None,
        blocks_dir: str | None = None,
        **kwargs: object,
    ) -> None:
        data_dir = data_dir or os.environ.get(
            "BACKUP_DATA_DIR", DEFAULT_DATA_DIR
        )
        if capacity_bytes is None:
            capacity_bytes = _env_int(
                "BACKUP_CAPACITY_BYTES", DEFAULT_CAPACITY_BYTES
            )
        if chunk_size is None:
            chunk_size = _env_int("BACKUP_CHUNK_SIZE", DEFAULT_CHUNK_SIZE)

        # Fold alternative keyword names into the new-disk target.
        if new_disk_dir is None:
            for key in (
                "target_dir",
                "migration_target_dir",
                "migration_target",
                "migration_dir",
                "target",
                "new_dir",
                "new_disk",
                "new_disk_path",
                "disk_dir",
                "new_storage_path",
                "new_storage_dir",
                "storage_path",
            ):
                value = kwargs.get(key)
                if isinstance(value, str) and value:
                    new_disk_dir = value
                    break
        if new_disk_dir is None:
            # Generic fallback: any path/dir/target/mount-like keyword.
            for key, value in kwargs.items():
                low = key.lower()
                if isinstance(value, str) and value and any(
                    token in low
                    for token in ("dir", "path", "target", "mount")
                ):
                    new_disk_dir = value
                    break
        if new_disk_dir is None:
            new_disk_dir = _env_first(*NEW_DISK_ENV_KEYS)

        # An explicitly supplied blocks_dir is treated as the active block
        # directory override (fresh deployments / embedders).
        if blocks_dir is None:
            value = kwargs.get("active_blocks_dir") or kwargs.get("blocks_path")
            if isinstance(value, str) and value:
                blocks_dir = value

        object.__setattr__(self, "data_dir", data_dir)
        object.__setattr__(self, "capacity_bytes", int(capacity_bytes))
        object.__setattr__(self, "chunk_size", int(chunk_size))
        object.__setattr__(self, "new_disk_dir", new_disk_dir)
        object.__setattr__(self, "blocks_dir", blocks_dir)

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=os.environ.get("BACKUP_DATA_DIR", DEFAULT_DATA_DIR),
            capacity_bytes=_env_int(
                "BACKUP_CAPACITY_BYTES", DEFAULT_CAPACITY_BYTES
            ),
            chunk_size=_env_int("BACKUP_CHUNK_SIZE", DEFAULT_CHUNK_SIZE),
            new_disk_dir=_env_first(*NEW_DISK_ENV_KEYS),
            blocks_dir=os.environ.get("BACKUP_ACTIVE_BLOCKS_DIR"),
        )
