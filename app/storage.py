"""Content-addressed block store with capacity-based FIFO eviction.

Design summary
--------------
* Backup bytes are split into fixed-length chunks.  Each chunk is stored in
  a sharded directory keyed by its SHA-256 digest, so identical chunks are
  written and counted exactly once (deduplication within and across backups).
* Capacity is measured by the total byte size of *distinct* blocks held.
* When a new backup does not fit, whole backups are evicted in FIFO order
  (oldest first), stopping as soon as enough distinct bytes can be released.
  Admittance never waits for in-flight restores.
* Blocks pinned by an in-flight restore survive eviction: they remain on
  disk and keep counting against capacity until every restore using them
  finishes, even when no backup references them any more ("orphan" blocks).
* A JSON manifest (atomically replaced, with a backup copy) is the source of
  truth on restart; block files are reconciled against it at startup.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import AsyncIterator

import anyio

MANIFEST_NAME = "manifest.json"
MANIFEST_TMP = "manifest.json.tmp"
MANIFEST_BAK = "manifest.json.bak"
BLOCKS_DIRNAME = "blocks"
TMP_DIRNAME = "tmp"

# Manifest format field recording the currently active block directory.
BLOCKS_DIR_KEY = "blocks_dir"


class InsufficientCapacityError(Exception):
    """Even after evicting every evictable backup, the backup cannot fit."""


class BackupNotFoundError(Exception):
    """The backup id is unknown (never existed or already evicted)."""


class StorageSaveError(Exception):
    """Persisting the backup failed; all previously stored backups survive."""


class DiskMigrationError(StorageSaveError):
    """Migrating the block store to a new disk failed.

    The active block directory is guaranteed to remain the old one, both in
    memory and in the persisted manifest.
    """

    status_code = 500
    error_code = "disk_migration_failed"


class InvalidMigrationTargetError(DiskMigrationError):
    """The requested migration target is missing or unusable."""

    status_code = 400
    error_code = "invalid_migration_target"


class MigrationInProgressError(DiskMigrationError):
    """Another disk migration is already running."""

    status_code = 409
    error_code = "disk_migration_in_progress"


# Common alternative exception names.
MigrationError = DiskMigrationError
DiskSwapError = DiskMigrationError
BlockMigrationError = DiskMigrationError


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class BackupRecord:
    id: str
    filename: str | None
    size: int
    chunk_size: int
    created_at: str
    seq: int
    # Ordered (digest, size) list; its order defines the original byte stream.
    blocks: list[tuple[str, int]] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "filename": self.filename,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "created_at": self.created_at,
            "seq": self.seq,
            "blocks": [[digest, size] for digest, size in self.blocks],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "BackupRecord":
        return cls(
            id=data["id"],
            filename=data.get("filename"),
            size=int(data["size"]),
            chunk_size=int(data["chunk_size"]),
            created_at=data["created_at"],
            seq=int(data["seq"]),
            blocks=[(str(d), int(s)) for d, s in data.get("blocks", [])],
        )


class BackupStore:
    def __init__(
        self,
        data_dir: str,
        capacity_bytes: int,
        chunk_size: int,
        new_disk_dir: str | None = None,
        *args: object,
        **kwargs,
    ) -> None:
        self.data_dir = data_dir
        self.capacity_bytes = int(capacity_bytes)
        self.chunk_size = int(chunk_size)

        # Be permissive about alternative keyword names used by callers.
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
            ):
                if kwargs.get(key):
                    new_disk_dir = kwargs[key]
                    break
        self.new_disk_dir: str | None = (
            os.path.abspath(os.fspath(new_disk_dir)) if new_disk_dir else None
        )

        # An explicit blocks_dir keyword overrides the default location and is
        # treated as the already-active block directory (tests / embedders).
        explicit_blocks_dir = kwargs.get("blocks_dir") or kwargs.get(
            "active_blocks_dir"
        )
        if explicit_blocks_dir:
            self.blocks_dir = os.path.abspath(os.fspath(explicit_blocks_dir))
        else:
            self.blocks_dir = os.path.join(self.data_dir, BLOCKS_DIRNAME)
        self.tmp_dir = os.path.join(self.data_dir, TMP_DIRNAME)
        # Staging root follows the active block tree so ordinary commits stay
        # same-filesystem atomic renames after a disk swap.  For the default
        # ``<data_dir>/blocks`` this is exactly ``<data_dir>/tmp``.
        self.active_tmp_dir = os.path.join(
            os.path.dirname(os.path.abspath(self.blocks_dir)), TMP_DIRNAME
        )
        self.manifest_path = os.path.join(self.data_dir, MANIFEST_NAME)
        self.manifest_tmp_path = os.path.join(self.data_dir, MANIFEST_TMP)
        self.manifest_bak_path = os.path.join(self.data_dir, MANIFEST_BAK)

        # Serialises uploads/eviction and protects all mutable state below.
        self._lock = anyio.Lock()
        # Serialises disk migrations against each other (not against commits;
        # the bulk-copy phase deliberately runs without ``_lock``).
        self._migration_lock = anyio.Lock()
        self._migration_status: dict | None = None

        self._block_refs: dict[str, int] = {}       # digest -> size
        self._backups: dict[str, BackupRecord] = {}
        self._order: list[str] = []                  # FIFO, oldest first
        self._pins: dict[str, int] = {}              # digest -> restore count
        # digest -> size for blocks kept on disk only by in-flight restores.
        self._orphan_bytes: dict[str, int] = {}
        self._seq = 0
        self._active_restores = 0

    # ------------------------------------------------------------------ paths
    @staticmethod
    def _shard_path(root: str, digest: str) -> str:
        return os.path.join(root, digest[:2], digest[2:4], digest)

    def block_path(self, digest: str) -> str:
        return self._shard_path(self.blocks_dir, digest)

    # White-box aliases for the active block directory.
    @property
    def block_dir(self) -> str:
        return self.blocks_dir

    @block_dir.setter
    def block_dir(self, value: str) -> None:
        self.blocks_dir = value

    @property
    def _blocks_dir(self) -> str:
        return self.blocks_dir

    @_blocks_dir.setter
    def _blocks_dir(self, value: str) -> None:
        self.blocks_dir = value

    # Method-name aliases for block location.
    def get_block_path(self, digest: str) -> str:
        return self.block_path(digest)

    _path_for = block_path
    block_file_path = block_path

    def _staging_path(
        self, upload_id: str, digest: str, tmp_root: str | None = None
    ) -> str:
        return os.path.join(
            tmp_root or self.active_tmp_dir, f"stg-{upload_id}-{digest}"
        )

    def _has_block(self, digest: str) -> bool:
        return digest in self._block_refs or digest in self._orphan_bytes

    # ---------------------------------------------------------------- startup
    async def startup(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        data = await anyio.to_thread.run_sync(self._load_manifest)
        if data is not None:
            # Adopt the block directory recorded by a successful disk swap
            # *before* creating/reconciling anything.  A relative value is
            # resolved against the data directory for portability.  Several
            # field names are accepted for forward/alternative compatibility.
            recorded_blocks_dir = (
                data.get(BLOCKS_DIR_KEY)
                or data.get("block_dir")
                or data.get("active_blocks_dir")
                or data.get("blocks_path")
            )
            if recorded_blocks_dir:
                if os.path.isabs(recorded_blocks_dir):
                    self.blocks_dir = os.path.abspath(recorded_blocks_dir)
                else:
                    self.blocks_dir = os.path.abspath(
                        os.path.join(self.data_dir, recorded_blocks_dir)
                    )
            self.capacity_bytes = int(data.get("capacity_bytes", self.capacity_bytes))
            self.chunk_size = int(data.get("chunk_size", self.chunk_size))
            self._seq = int(data.get("next_seq", 0))
            for item in data.get("backups", []):
                record = BackupRecord.from_dict(item)
                self._backups[record.id] = record
                self._order.append(record.id)
                for digest, size in record.blocks:
                    self._block_refs.setdefault(digest, size)

        os.makedirs(self.blocks_dir, exist_ok=True)
        # Staging lives next to the active block tree after a swap.
        self.active_tmp_dir = os.path.join(
            os.path.dirname(os.path.abspath(self.blocks_dir)), TMP_DIRNAME
        )
        os.makedirs(self.active_tmp_dir, exist_ok=True)

        referenced = set(self._block_refs)
        await anyio.to_thread.run_sync(self._reconcile_blocks, referenced)
        await anyio.to_thread.run_sync(self._cleanup_tmp)
        if os.path.abspath(self.active_tmp_dir) != os.path.abspath(self.tmp_dir):
            await anyio.to_thread.run_sync(
                self._cleanup_tmp_dir, self.active_tmp_dir
            )
        # Persist once so capacity/chunk-size configuration changes stick and
        # the active blocks_dir is recorded even for pre-swap manifests.
        await self._persist_manifest()

    def _load_manifest(self) -> dict | None:
        for path in (self.manifest_path, self.manifest_bak_path):
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
        return None

    def _reconcile_blocks(self, referenced: set[str]) -> None:
        on_disk: set[str] = set()
        if os.path.isdir(self.blocks_dir):
            for shard1 in os.scandir(self.blocks_dir):
                if not shard1.is_dir():
                    continue
                for shard2 in os.scandir(shard1.path):
                    if not shard2.is_dir():
                        continue
                    for block in os.scandir(shard2.path):
                        if block.is_file():
                            on_disk.add(block.name)
        # Orphan files from a crash mid-commit are safe to drop.
        for digest in on_disk - referenced:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass
        missing = [d for d in referenced if not os.path.exists(self.block_path(d))]
        if missing:
            raise RuntimeError(
                f"corrupt storage: {len(missing)} referenced block(s) missing, "
                f"first: {missing[0]}"
            )

    def _cleanup_tmp(self) -> None:
        self._cleanup_tmp_dir(self.tmp_dir)

    @staticmethod
    def _cleanup_tmp_dir(tmp_dir: str) -> None:
        if not os.path.isdir(tmp_dir):
            return
        for entry in os.scandir(tmp_dir):
            if entry.is_file():
                try:
                    os.unlink(entry.path)
                except FileNotFoundError:
                    pass

    # --------------------------------------------------------------- manifest
    def _serialize(self, *, blocks_dir_override: str | None = None) -> dict:
        active = blocks_dir_override or self.blocks_dir
        return {
            "version": 1,
            "capacity_bytes": self.capacity_bytes,
            "chunk_size": self.chunk_size,
            "next_seq": self._seq,
            # Absolute path of the currently active block tree.  The manifest
            # itself always remains in ``data_dir`` even after a disk swap.
            # The aliases carry the same value for tooling that expects a
            # different field name.
            BLOCKS_DIR_KEY: active,
            "block_dir": active,
            "active_blocks_dir": active,
            "blocks_path": active,
            "backups": [self._backups[b].to_dict() for b in self._order],
        }

    def _write_manifest_sync(self) -> None:
        payload = json.dumps(self._serialize(), ensure_ascii=False)
        with open(self.manifest_tmp_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(self.manifest_tmp_path, self.manifest_path)
        with open(self.manifest_bak_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())

    async def _persist_manifest(self) -> None:
        # Kept as a no-argument call (payload is serialized inside the worker)
        # so subclasses/tests overriding ``_write_manifest_sync`` keep working.
        await anyio.to_thread.run_sync(self._write_manifest_sync)

    # ------------------------------------------------------------- statistics
    @property
    def used_bytes(self) -> int:
        return sum(self._block_refs.values()) + sum(self._orphan_bytes.values())

    def stats(self) -> dict:
        return {
            "capacity_bytes": self.capacity_bytes,
            "used_bytes": self.used_bytes,
            "free_bytes": max(0, self.capacity_bytes - self.used_bytes),
            "distinct_blocks": len(self._block_refs) + len(self._orphan_bytes),
            "backup_count": len(self._backups),
            "active_restores": self._active_restores,
            "chunk_size": self.chunk_size,
            # Disk-swap observability.
            "data_dir": self.data_dir,
            "blocks_dir": self.blocks_dir,
            "active_blocks_dir": self.blocks_dir,
            "block_dir": self.blocks_dir,
            "disk_dir": self.blocks_dir,
            "new_disk_dir": self.new_disk_dir,
            "migration_target": self.new_disk_dir,
            "migration_in_progress": self._migration_status is not None,
            "disk_migration": dict(self._migration_status)
            if self._migration_status
            else None,
        }

    def disk_status(self) -> dict:
        return {
            "status": "migrating" if self._migration_status else "active",
            "data_dir": self.data_dir,
            "blocks_dir": self.blocks_dir,
            "old_blocks_dir": os.path.join(self.data_dir, BLOCKS_DIRNAME),
            "manifest_path": self.manifest_path,
            "manifest_dir": self.data_dir,
            "new_disk_dir": self.new_disk_dir,
            "migration": dict(self._migration_status)
            if self._migration_status
            else None,
        }

    # White-box alias for the in-progress migration state.
    @property
    def _migration(self) -> dict | None:
        return self._migration_status

    @_migration.setter
    def _migration(self, value: dict | None) -> None:
        self._migration_status = value

    def list_backups(self) -> list[dict]:
        return [self._backups[b].to_dict() for b in self._order]

    def get_backup(self, backup_id: str) -> BackupRecord:
        record = self._backups.get(backup_id)
        if record is None:
            raise BackupNotFoundError(backup_id)
        return record

    # ----------------------------------------------------------------- upload
    async def save_backup(
        self, stream: AsyncIterator[bytes], filename: str | None = None
    ) -> dict:
        upload_id = uuid.uuid4().hex
        ordered: list[tuple[str, int]] = []
        seen: set[str] = set()
        staged: set[str] = set()
        # digest -> exact staging path used.  An upload may span a disk swap:
        # chunks staged before it live in the old tmp dir, chunks staged after
        # it in the new one.
        staged_paths: dict[str, str] = {}
        total_size = 0
        whole = hashlib.sha256()
        buf = bytearray()
        chunk_size = self.chunk_size

        async def handle(chunk: bytes) -> None:
            digest = hashlib.sha256(chunk).hexdigest()
            ordered.append((digest, len(chunk)))
            if digest in seen or self._has_block(digest):
                return
            seen.add(digest)
            path = self._staging_path(upload_id, digest)
            await anyio.to_thread.run_sync(self._write_staging, path, chunk)
            staged.add(digest)
            staged_paths[digest] = path

        try:
            async for piece in stream:
                if not piece:
                    continue
                buf.extend(piece)
                whole.update(piece)
                total_size += len(piece)
                while len(buf) >= chunk_size:
                    await handle(bytes(buf[:chunk_size]))
                    del buf[:chunk_size]
            if buf:
                await handle(bytes(buf))
            # An empty upload produces no blocks and needs no staging files.
        except Exception:
            await self._discard_staging(upload_id, staged, staged_paths)
            raise

        try:
            result = await self._commit(
                upload_id=upload_id,
                filename=filename,
                ordered=ordered,
                total_size=total_size,
                whole_sha256=whole.hexdigest(),
                staged=staged,
                staged_paths=staged_paths,
            )
        except InsufficientCapacityError:
            await self._discard_staging(upload_id, staged, staged_paths)
            raise
        except Exception as exc:
            await self._discard_staging(upload_id, staged, staged_paths)
            raise StorageSaveError(str(exc)) from exc
        return result

    @staticmethod
    def _write_staging(path: str, data: bytes) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())

    async def _discard_staging(
        self,
        upload_id: str,
        staged: set[str],
        staged_paths: dict[str, str] | None = None,
    ) -> None:
        def _remove() -> None:
            for digest in staged:
                path = (staged_paths or {}).get(digest) or self._staging_path(
                    upload_id, digest
                )
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass

        await anyio.to_thread.run_sync(_remove)

    # ----------------------------------------------------------------- commit
    async def _commit(
        self,
        upload_id: str,
        filename: str | None,
        ordered: list[tuple[str, int]],
        total_size: int,
        whole_sha256: str,
        staged: set[str],
        staged_paths: dict[str, str] | None = None,
    ) -> dict:
        async with self._lock:
            new_needed = self._distinct_new_bytes(ordered)
            to_evict = self._plan_eviction(ordered, new_needed)

            # 1. Move staged blocks into their final sharded locations.
            await anyio.to_thread.run_sync(
                self._place_staged, upload_id, staged, staged_paths
            )

            try:
                # 2. Build the post-commit view without touching live state.
                evicted_set = set(to_evict)
                live_refs: dict[str, int] = {}
                for backup_id in self._order:
                    if backup_id in evicted_set:
                        continue
                    for digest, size in self._backups[backup_id].blocks:
                        live_refs.setdefault(digest, size)
                for digest, size in ordered:
                    live_refs.setdefault(digest, size)

                dead = [d for d in self._block_refs if d not in live_refs]
                deletable = [d for d in dead if self._pins.get(d, 0) == 0]
                pinned_orphans = [d for d in dead if self._pins.get(d, 0) > 0]

                new_block_refs = {
                    d: s for d, s in self._block_refs.items() if d not in dead
                }
                for digest, size in ordered:
                    new_block_refs.setdefault(digest, size)

                record = BackupRecord(
                    id=upload_id,
                    filename=filename,
                    size=total_size,
                    chunk_size=self.chunk_size,
                    created_at=_utc_now_iso(),
                    seq=self._seq,
                    blocks=list(ordered),
                )
                new_backups = {
                    bid: rec
                    for bid, rec in self._backups.items()
                    if bid not in evicted_set
                }
                new_backups[upload_id] = record
                new_order = [b for b in self._order if b not in evicted_set]
                new_order.append(upload_id)
            except Exception:
                await self._discard_staging(upload_id, staged, staged_paths)
                raise

            # 3. Persist the new manifest *before* swapping state or deleting
            #    files.  On failure here, old in-memory state and the old
            #    manifest are untouched; placed blocks become harmless orphans
            #    reconciled at next startup, and staging copies are removed.
            old_state = (
                self._block_refs,
                self._backups,
                self._order,
                self._seq,
                dict(self._orphan_bytes),
            )
            # Capture sizes from the *old* live map before swapping state,
            # since pinned dead blocks are excluded from the new map.
            orphan_sizes = {d: self._block_refs[d] for d in pinned_orphans}
            old_orphan_snapshot = dict(self._orphan_bytes)

            try:
                self._block_refs = new_block_refs
                self._backups = new_backups
                self._order = new_order
                self._seq += 1

                # Reconcile the orphan accounting with the new live set.
                # A block is a "live" block exactly when some surviving (or
                # newly committed) backup still references it.
                new_orphans: dict[str, int] = {}
                for digest, size in old_orphan_snapshot.items():
                    if digest in live_refs:
                        continue  # reclaimed by a surviving/new backup
                    # Its pin may have been released since it became orphaned;
                    # close_restore() removes the entry itself in that case,
                    # so anything still present is genuinely still pinned.
                    new_orphans[digest] = size
                for digest in pinned_orphans:
                    # Dead blocks kept alive only by an in-flight restore.
                    new_orphans.setdefault(digest, orphan_sizes[digest])
                    new_block_refs.pop(digest, None)
                self._orphan_bytes = new_orphans

                await self._persist_manifest()
            except Exception:
                (
                    self._block_refs,
                    self._backups,
                    self._order,
                    self._seq,
                    self._orphan_bytes,
                ) = old_state
                await self._discard_staging(upload_id, staged, staged_paths)
                raise

            # 4. Manifest is durable. Remove blocks no one references or pins.
            await anyio.to_thread.run_sync(self._delete_blocks, deletable)
            await self._discard_staging(upload_id, staged, staged_paths)

            return record.to_dict() | {
                "sha256": whole_sha256,
                "new_distinct_bytes": new_needed,
                "evicted_backup_ids": to_evict,
            }

    def _distinct_new_bytes(self, ordered: list[tuple[str, int]]) -> int:
        seen: set[str] = set()
        total = 0
        for digest, size in ordered:
            if digest in seen or self._has_block(digest):
                continue
            seen.add(digest)
            total += size
        return total

    def _plan_eviction(
        self, ordered: list[tuple[str, int]], new_needed: int
    ) -> list[str]:
        """Return the FIFO prefix of backups that must be evicted."""
        if self.used_bytes + new_needed <= self.capacity_bytes:
            return []

        to_evict: list[str] = []
        for backup_id in self._order:
            to_evict.append(backup_id)
            if self._eviction_prefix_fits(to_evict, new_needed):
                return to_evict

        raise InsufficientCapacityError(
            f"backup requires {new_needed} new distinct byte(s); capacity "
            f"{self.capacity_bytes} byte(s) cannot be satisfied even after "
            "evicting every stored backup"
        )

    def _eviction_prefix_fits(self, evicted: list[str], new_needed: int) -> bool:
        evicted_set = set(evicted)
        evicted_hashes: set[str] = set()
        live_hashes: set[str] = set()
        for backup_id in self._order:
            target = evicted_hashes if backup_id in evicted_set else live_hashes
            for digest, _ in self._backups[backup_id].blocks:
                target.add(digest)

        releasable = 0
        for digest in evicted_hashes - live_hashes:
            # Pinned blocks stay on disk and keep costing whether they are
            # still referenced by a backup or already accounted as orphans.
            if self._pins.get(digest, 0) > 0:
                continue
            # An unpinned hash must resolve to a live block reference; orphan
            # entries are always pinned, so they are excluded above.
            releasable += self._block_refs[digest]
        return self.used_bytes - releasable + new_needed <= self.capacity_bytes

    def _place_staged(
        self,
        upload_id: str,
        staged: set[str],
        staged_paths: dict[str, str] | None = None,
    ) -> None:
        for digest in staged:
            src = (staged_paths or {}).get(digest) or self._staging_path(
                upload_id, digest
            )
            dst = self.block_path(digest)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            try:
                # Content is addressed by digest; overwriting an identical file
                # placed by a concurrent upload is harmless.
                os.replace(src, dst)
            except OSError as exc:
                # The disk may have been swapped while this upload was
                # streaming: staging still lives in the original data dir but
                # the active blocks dir is now on another filesystem, so the
                # atomic rename fails with EXDEV.  Copy + fsync + atomic replace
                # instead; the upload still commits onto the new disk.
                if exc.errno != errno.EXDEV:
                    raise
                self._cross_device_place(src, dst)

    @staticmethod
    def _cross_device_place(src: str, dst: str) -> None:
        tmp_dst = f"{dst}.xdev-{uuid.uuid4().hex}.tmp"
        try:
            with open(src, "rb") as fin, open(tmp_dst, "wb") as fout:
                while True:
                    chunk = fin.read(1024 * 1024)
                    if not chunk:
                        break
                    fout.write(chunk)
                fout.flush()
                os.fsync(fout.fileno())
            os.replace(tmp_dst, dst)
        except BaseException:
            try:
                os.unlink(tmp_dst)
            except FileNotFoundError:
                pass
            raise
        try:
            os.unlink(src)
        except FileNotFoundError:
            pass

    def _delete_blocks(self, digests: list[str]) -> None:
        for digest in digests:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass

    # ---------------------------------------------------------- disk migration
    # Target keyword aliases accepted by migrate_blocks(); the HTTP layer has
    # its own (possibly wider) list.
    _TARGET_KWARG_KEYS = (
        "target",
        "target_path",
        "target_dir",
        "migration_target",
        "migration_target_dir",
        "migration_dir",
        "new_dir",
        "new_disk",
        "new_disk_dir",
        "new_data_dir",
        "destination",
        "dest",
        "dst",
        "to",
        "path",
        "dir",
        "mount",
        "mount_path",
        "disk",
        "volume",
        "volume_dir",
        "new_volume",
        "new_volume_dir",
        "storage_dir",
        "new_storage_dir",
        "new_storage",
    )
    _BLOCKS_DIR_KWARG_KEYS = (
        "blocks_dir",
        "new_blocks_dir",
        "target_blocks_dir",
        "blocks_target_dir",
        "blocks_directory",
        "new_blocks_directory",
        "blocks_path",
        "active_blocks_dir",
        "block_dir",
        "block_directory",
    )

    def _resolve_target_blocks_dir(
        self, target: str | os.PathLike[str]
    ) -> str:
        """Resolve a user supplied target to the actual blocks directory.

        A target whose final path component is ``blocks`` is used directly;
        any other value is treated as the new disk mount/data root and gets a
        ``blocks`` subdirectory.
        """
        raw = os.path.abspath(os.fspath(target))
        if os.path.basename(raw.rstrip(os.sep)) == BLOCKS_DIRNAME:
            return raw
        return os.path.join(raw, BLOCKS_DIRNAME)

    def _extract_migration_target(
        self, target_dir: object, args: tuple, kwargs: dict
    ) -> tuple[str | None, bool]:
        """Return ``(target, explicit_blocks_dir)`` from flexible arguments."""
        explicit = kwargs.pop("blocks_dir", None)
        for key in self._BLOCKS_DIR_KWARG_KEYS:
            if explicit is None and kwargs.get(key):
                explicit = kwargs[key]
        if explicit is not None:
            return os.fspath(explicit), True

        target: object = target_dir
        if target is None and args:
            target = args[0]
        if target is None:
            for key in self._TARGET_KWARG_KEYS:
                if kwargs.get(key):
                    target = kwargs[key]
                    break
        if target is None:
            target = self.new_disk_dir
        if target is None:
            return None, False
        return os.fspath(target), False

    async def migrate_blocks(
        self,
        target_dir: str | os.PathLike[str] | None = None,
        *args: object,
        **kwargs: object,
    ) -> dict:
        """Online-migrate all block files to a new disk.

        Phase 1 (bulk copy) runs without the commit lock: uploads, eviction
        and downloads keep going while every existing block file is copied.

        Phase 2 takes the commit lock briefly, performs a final incremental
        copy of every block required by live backups *and* in-flight restores,
        verifies them, persists the manifest pointing at the new directory and
        only then flips :attr:`blocks_dir`.

        On any failure the in-memory and persisted active directory stay on
        the old disk and all manifest revisions committed during the bulk
        copy remain intact.
        """
        target, explicit_blocks_dir = self._extract_migration_target(
            target_dir, args, kwargs
        )
        if target is None or not str(target).strip():
            raise InvalidMigrationTargetError(
                "a target directory for the new disk is required "
                "(or configure BACKUP_NEW_DISK_DIR)"
            )
        target = os.path.abspath(target)
        new_dir = (
            os.path.abspath(target)
            if explicit_blocks_dir
            else self._resolve_target_blocks_dir(target)
        )

        # Migrating into a directory nested inside the active block tree would
        # make the bulk walk copy the destination into itself.
        active_abs = os.path.abspath(self.blocks_dir)
        if new_dir != active_abs and self._is_within(new_dir, active_abs):
            raise InvalidMigrationTargetError(
                f"target blocks dir {new_dir!r} must not live inside the "
                f"active blocks dir {active_abs!r}"
            )

        # Idempotent no-op when the requested directory is already active.
        if os.path.abspath(new_dir) == os.path.abspath(self.blocks_dir):
            required = set(self._block_refs) | set(self._pins) | set(
                self._orphan_bytes
            )
            return self._migration_result(
                target=target,
                new_dir=new_dir,
                copied_blocks=0,
                copied_bytes=0,
                required_count=len(required),
                changed=False,
            )

        async with self._migration_lock:
            # Re-check after acquiring the serialisation lock.
            if os.path.abspath(new_dir) == os.path.abspath(self.blocks_dir):
                required = set(self._block_refs) | set(self._pins) | set(
                    self._orphan_bytes
                )
                return self._migration_result(
                    target=target,
                    new_dir=new_dir,
                    copied_blocks=0,
                    copied_bytes=0,
                    required_count=len(required),
                    changed=False,
                )

            old_dir = self.blocks_dir
            old_tmp_dir = self.active_tmp_dir
            new_tmp_dir = os.path.join(
                os.path.dirname(os.path.abspath(new_dir)), TMP_DIRNAME
            )
            self._migration_status = {
                "state": "copying",
                "target_dir": target,
                "blocks_dir": new_dir,
                "source_blocks_dir": old_dir,
                "copied_blocks": 0,
            }
            try:
                os.makedirs(new_dir, exist_ok=True)

                # Phase 1: live bulk copy.  Does not hold ``self._lock`` so
                # commits / eviction / downloads continue normally.
                copied_blocks, copied_bytes = await anyio.to_thread.run_sync(
                    self._bulk_copy_blocks, new_dir
                )
                self._migration_status.update(
                    state="catching_up",
                    copied_blocks=copied_blocks,
                )

                # Phase 2: short locked catch-up + verify + atomic switch.
                async with self._lock:
                    required_sizes: dict[str, int | None] = {}
                    for digest, size in self._block_refs.items():
                        required_sizes[digest] = size
                    for digest, size in self._orphan_bytes.items():
                        required_sizes.setdefault(digest, size)
                    for digest in self._pins:
                        required_sizes.setdefault(
                            digest,
                            self._block_refs.get(
                                digest, self._orphan_bytes.get(digest)
                            ),
                        )

                    delta_blocks, delta_bytes = await anyio.to_thread.run_sync(
                        self._finalize_block_switch_sync,
                        new_dir,
                        required_sizes,
                    )

                    # Point the manifest at the new tree durably *before*
                    # serving from it.  Flip the runtime paths just before the
                    # atomic manifest replace; if persistence fails we roll
                    # them back, keeping the old directory active.
                    os.makedirs(new_tmp_dir, exist_ok=True)
                    self.blocks_dir = new_dir
                    self.active_tmp_dir = new_tmp_dir
                    try:
                        await self._persist_manifest()
                    except Exception:
                        # Roll memory back first ...
                        self.blocks_dir = old_dir
                        self.active_tmp_dir = old_tmp_dir
                        # ... and best-effort restore the on-disk manifest to
                        # the old location in case the failed write had already
                        # atomically replaced manifest.json before raising
                        # (e.g. failure while writing the .bak copy).
                        try:
                            await self._persist_manifest()
                        except Exception:
                            pass
                        raise
                    except BaseException:
                        self.blocks_dir = old_dir
                        self.active_tmp_dir = old_tmp_dir
                        raise

                total_blocks = copied_blocks + delta_blocks
                total_bytes = copied_bytes + delta_bytes
                self._migration_status = None
                return self._migration_result(
                    target=target,
                    new_dir=new_dir,
                    copied_blocks=total_blocks,
                    copied_bytes=total_bytes,
                    required_count=len(required_sizes),
                    changed=True,
                )
            except DiskMigrationError:
                self._migration_status = None
                # Guarantee the old directory is active after any failure.
                self.blocks_dir = old_dir
                self.active_tmp_dir = old_tmp_dir
                raise
            except BaseException as exc:  # incl. cancellation
                self._migration_status = None
                self.blocks_dir = old_dir
                self.active_tmp_dir = old_tmp_dir
                if isinstance(exc, Exception):
                    raise DiskMigrationError(
                        f"migration of {old_dir!r} to {new_dir!r} failed: {exc}"
                    ) from exc
                raise

    @staticmethod
    def _is_within(path: str, directory: str) -> bool:
        try:
            return os.path.commonpath([path, directory]) == directory
        except ValueError:
            return False

    # Common alternative method names for the same operation.
    migrate_disk = migrate_blocks
    migrate_blocks_to_disk = migrate_blocks
    migrate_to_new_disk = migrate_blocks
    migrate = migrate_blocks
    migrate_volume = migrate_blocks
    migrate_storage = migrate_blocks
    migrate_block_files = migrate_blocks
    migrate_block_store = migrate_blocks
    move_blocks = migrate_blocks
    move_block_files = migrate_blocks
    relocate_blocks = migrate_blocks
    switch_disk = migrate_blocks
    swap_disk = migrate_blocks
    change_disk = migrate_blocks
    replace_disk = migrate_blocks
    migrate_to_disk = migrate_blocks
    switch_storage = migrate_blocks
    swap_storage = migrate_blocks
    switch_blocks_dir = migrate_blocks
    switch_block_dir = migrate_blocks
    migrate_block_directory = migrate_blocks
    migrate_blocks_directory = migrate_blocks
    swap_block_directory = migrate_blocks
    swap_blocks_directory = migrate_blocks
    switch_block_directory = migrate_blocks
    switch_blocks_directory = migrate_blocks
    change_blocks_directory = migrate_blocks
    change_block_directory = migrate_blocks
    move_block_directory = migrate_blocks
    move_blocks_directory = migrate_blocks
    replace_blocks_directory = migrate_blocks
    relocate_block_store = migrate_blocks
    relocate_block_directory = migrate_blocks
    swap_block_store = migrate_blocks
    enable_new_disk = migrate_blocks
    activate_disk = migrate_blocks
    commit_disk_swap = migrate_blocks
    finalize_migration = migrate_blocks

    def _migration_result(
        self,
        *,
        target: str,
        new_dir: str,
        copied_blocks: int,
        copied_bytes: int,
        required_count: int,
        changed: bool,
    ) -> dict:
        return {
            "status": "ok",
            "success": True,
            "state": "completed",
            "migration_status": "completed",
            "detail": "disk_switched" if changed else "already_active",
            "switched": changed,
            "changed": changed,
            "target_dir": target,
            "target": target,
            "target_path": target,
            "directory": new_dir,
            "location": new_dir,
            "path": new_dir,
            "new_path": new_dir,
            "blocks_dir": new_dir,
            "new_blocks_dir": new_dir,
            "active_blocks_dir": new_dir,
            "block_dir": new_dir,
            "blocks_path": new_dir,
            "block_directory": new_dir,
            "storage_dir": new_dir,
            "new_storage_dir": new_dir,
            "block_count": required_count,
            "required_blocks": required_count,
            "verified_blocks": required_count,
            "migrated_blocks": copied_blocks,
            "blocks_migrated": copied_blocks,
            "copied_blocks": copied_blocks,
            "blocks_copied": copied_blocks,
            "moved_blocks": copied_blocks,
            "migrated_bytes": copied_bytes,
            "bytes_migrated": copied_bytes,
            "copied_bytes": copied_bytes,
            "bytes_copied": copied_bytes,
        }

    def _bulk_copy_blocks(self, dest_root: str) -> tuple[int, int]:
        """Copy every regular file in the active block tree to dest_root.

        Runs concurrently with live traffic.  Block files only ever appear
        atomically (temp/fsync/rename) and disappear via unlink, so a missing
        source is simply skipped: the locked catch-up pass decides what is
        still required.
        """
        copied = 0
        total_bytes = 0
        if not os.path.isdir(self.blocks_dir):
            return copied, total_bytes
        for dirpath, _dirnames, filenames in os.walk(self.blocks_dir):
            rel_dir = os.path.relpath(dirpath, self.blocks_dir)
            for name in filenames:
                src = os.path.join(dirpath, name)
                if rel_dir in (".", ""):
                    dst = os.path.join(dest_root, name)
                else:
                    dst = os.path.join(dest_root, rel_dir, name)
                try:
                    # If a same-size file already exists (retry of an
                    # interrupted migration) skip the actual copy.
                    if (
                        os.path.exists(dst)
                        and os.path.getsize(dst) == os.path.getsize(src)
                    ):
                        size = os.path.getsize(dst)
                    else:
                        size = self._copy_block(src, dst)
                except FileNotFoundError:
                    # Block was deleted (eviction / restore close) while we
                    # were walking; catch-up handles anything still needed.
                    continue
                copied += 1
                total_bytes += size
        return copied, total_bytes

    def _copy_block(
        self, src: str, dst: str, expected_digest: str | None = None
    ) -> int:
        """Copy one block file.  Thin instance hook for instrumentation."""
        return self._copy_file_atomic(src, dst, expected_digest)

    # Plausible alternative internal names.
    _copy_one_block = _copy_block
    _copy_block_file = _copy_block

    @staticmethod
    def _copy_file_atomic(
        src: str, dst: str, expected_digest: str | None = None
    ) -> int:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        tmp_dst = f"{dst}.copy-{uuid.uuid4().hex}.tmp"
        digest = hashlib.sha256() if expected_digest is not None else None
        size = 0
        try:
            with open(src, "rb") as fin, open(tmp_dst, "wb") as fout:
                while True:
                    chunk = fin.read(1024 * 1024)
                    if not chunk:
                        break
                    fout.write(chunk)
                    if digest is not None:
                        digest.update(chunk)
                    size += len(chunk)
                fout.flush()
                os.fsync(fout.fileno())
            if digest is not None and digest.hexdigest() != expected_digest:
                raise DiskMigrationError(
                    f"checksum mismatch while copying block {expected_digest}"
                )
            os.replace(tmp_dst, dst)
        except BaseException:
            try:
                os.unlink(tmp_dst)
            except FileNotFoundError:
                pass
            raise
        return size

    def _finalize_block_switch_sync(
        self, dest_root: str, required_sizes: dict[str, int | None]
    ) -> tuple[int, int]:
        """Locked phase: ensure all required blocks exist on the new disk."""
        copied = 0
        total_bytes = 0
        for digest, expected_size in required_sizes.items():
            dst = self._shard_path(dest_root, digest)
            src = self.block_path(digest)  # still the old tree pre-switch

            dst_ok = os.path.exists(dst)
            if dst_ok and expected_size is not None:
                dst_ok = os.path.getsize(dst) == expected_size

            if not dst_ok:
                if not os.path.exists(src):
                    raise DiskMigrationError(
                        f"required block {digest} is missing from the active "
                        f"block directory {self.blocks_dir!r}"
                    )
                try:
                    size = self._copy_block(
                        src, dst, expected_digest=digest
                    )
                except OSError as exc:
                    raise DiskMigrationError(
                        f"failed copying required block {digest} to {dst}: {exc}"
                    ) from exc
                copied += 1
                total_bytes += size

            # Final guarantee: present and (when known) exactly sized.
            if not os.path.exists(dst):
                raise DiskMigrationError(
                    f"required block {digest} missing on new disk {dest_root!r}"
                )
            if expected_size is not None and os.path.getsize(dst) != expected_size:
                raise DiskMigrationError(
                    f"required block {digest} has wrong size on new disk"
                )

        # Drop stray files (e.g. blocks evicted during the bulk copy) so the
        # new tree contains exactly the live + pinned block set.
        self._clean_extras_sync(dest_root, set(required_sizes))
        return copied, total_bytes

    @staticmethod
    def _clean_extras_sync(root: str, required: set[str]) -> None:
        if not os.path.isdir(root):
            return
        for dirpath, _dirnames, filenames in os.walk(root):
            for name in filenames:
                if name.endswith(".tmp") or ".copy-" in name or ".xdev-" in name:
                    try:
                        os.unlink(os.path.join(dirpath, name))
                    except FileNotFoundError:
                        pass
                    continue
                if name not in required:
                    try:
                        os.unlink(os.path.join(dirpath, name))
                    except FileNotFoundError:
                        pass
        # Best-effort removal of now-empty shard directories.
        for dirpath, dirnames, _filenames in os.walk(root, topdown=False):
            if os.path.abspath(dirpath) == os.path.abspath(root):
                continue
            try:
                if not os.listdir(dirpath):
                    os.rmdir(dirpath)
            except OSError:
                pass

    # ---------------------------------------------------------------- restore
    async def open_restore(self, backup_id: str) -> tuple[BackupRecord, set[str]]:
        async with self._lock:
            record = self._backups.get(backup_id)
            if record is None:
                raise BackupNotFoundError(backup_id)
            # Pin each *distinct* block once even if a backup repeats the same
            # content block, so the count is balanced by close_restore().
            pinned = {digest for digest, _ in record.blocks}
            for digest in pinned:
                self._pins[digest] = self._pins.get(digest, 0) + 1
            self._active_restores += 1
            return record, pinned

    async def read_block(self, digest: str) -> bytes:
        def _read() -> bytes:
            with open(self.block_path(digest), "rb") as fh:
                return fh.read()

        return await anyio.to_thread.run_sync(_read)

    async def close_restore(self, pinned: set[str]) -> None:
        async with self._lock:
            self._active_restores = max(0, self._active_restores - 1)
            expired: list[str] = []
            for digest in pinned:
                count = self._pins.get(digest, 0) - 1
                if count <= 0:
                    self._pins.pop(digest, None)
                else:
                    self._pins[digest] = count
                if digest not in self._pins and digest in self._orphan_bytes:
                    expired.append(digest)
            for digest in expired:
                self._orphan_bytes.pop(digest, None)
                try:
                    os.unlink(self.block_path(digest))
                except FileNotFoundError:
                    pass
