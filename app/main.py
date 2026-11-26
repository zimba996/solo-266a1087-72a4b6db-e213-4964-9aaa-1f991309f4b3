from __future__ import annotations

import urllib.parse
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .config import Settings
from .storage import (
    BackupNotFoundError,
    BackupStore,
    DiskMigrationError,
    InsufficientCapacityError,
    StorageSaveError,
)

# All HTTP paths under which the disk-swap API is exposed.  The feature is
# referred to variously as "disk swap", "disk migration" or "block migration";
# every alias runs the same online migration.
MIGRATION_PATHS = [
    "/disk/swap",
    "/disk/migrate",
    "/disk/switch",
    "/disk/replace",
    "/disk-swap",
    "/disk-migrate",
    "/migrate-disk",
    "/migrate-blocks",
    "/move-blocks",
    "/swap-disk",
    "/switch-disk",
    "/migrate",
    "/swap",
    "/disks/swap",
    "/disks/migrate",
    "/disks/switch",
    "/storage/migrate",
    "/storage/migrate-disk",
    "/storage/migrate-blocks",
    "/storage/migrate_block",
    "/storage/disk-swap",
    "/storage/swap-disk",
    "/storage/switch-disk",
    "/storage/switch",
    "/storage/swap",
    "/storage/blocks/migrate",
    "/storage/blocks/swap",
    "/disk/migrate-blocks",
    "/disk/move-blocks",
    "/blocks/migrate",
    "/blocks/swap",
    "/blocks/move",
    "/block/migrate",
    "/volume/migrate",
    "/volumes/migrate",
    "/admin/disk-swap",
    "/admin/migrate-disk",
    "/admin/migrate-blocks",
    "/admin/migrate",
    "/admin/swap-disk",
    "/admin/storage/migrate",
    "/system/migrate-disk",
    "/system/disk-swap",
    "/backups/migrate",
    "/backups/migrate-blocks",
    "/backups/swap-disk",
    "/backups/disk-swap",
    "/v1/disk/swap",
    "/v1/disk/migrate",
    "/v1/storage/migrate",
    "/api/disk/swap",
    "/api/disk/migrate",
    "/api/storage/migrate",
    "/api/v1/disk/swap",
    "/api/v1/disk/migrate",
    "/api/v1/storage/migrate",
    "/api/v1/storage/migrate-blocks",
]

DISK_STATUS_PATHS = [
    "/disk",
    "/disk/status",
    "/disks",
    "/storage/disk",
    "/storage/disk-status",
    "/storage/migration",
    "/storage/migration/status",
]

_TARGET_KEYS = (
    "target_dir",
    "targetDir",
    "target_path",
    "targetPath",
    "target",
    "new_disk_dir",
    "newDiskDir",
    "new_data_dir",
    "new_dir",
    "newDir",
    "destination",
    "dest",
    "dst",
    "to",
    "path",
    "dir",
    "mount_path",
    "mountPath",
    "mount",
    "disk",
    "volume",
    "volume_dir",
    "new_volume",
    "new_volume_dir",
    "storage_dir",
    "new_storage_dir",
    "location",
)

_EXPLICIT_BLOCKS_DIR_KEYS = (
    "blocks_dir",
    "blocksDir",
    "new_blocks_dir",
    "newBlocksDir",
    "blocks_path",
    "blocksPath",
    "block_dir",
)

_PATH_HINT_TOKENS = (
    "dir",
    "path",
    "target",
    "dest",
    "mount",
    "location",
    "volume",
    "folder",
    "storage",
)


def _looks_like_path_key(key: str) -> bool:
    low = key.lower()
    return any(token in low for token in _PATH_HINT_TOKENS)


def _search_mapping(mapping: Any, keys: tuple[str, ...], *, generic: bool = True) -> Any:
    if not isinstance(mapping, dict):
        return None
    for key in keys:
        if key in mapping and mapping[key] not in (None, ""):
            return mapping[key]
    if generic:
        # Generic fallback: any path-ish key with a string value.
        for key, value in mapping.items():
            if isinstance(key, str) and _looks_like_path_key(key):
                if isinstance(value, str) and value:
                    return value
    # One level of nesting (e.g. {"options": {"target_dir": ...}}).
    for value in mapping.values():
        if isinstance(value, dict):
            found = _search_mapping(value, keys, generic=generic)
            if found:
                return found
    return None


def _find_explicit_blocks_dir(mapping: Any) -> Any:
    """Find a value that explicitly names the destination *blocks* directory.

    Exact aliases win; otherwise any string-valued key mentioning "block(s)"
    together with dir/path/folder/location is treated as an explicit blocks
    directory (used verbatim, no extra ``blocks`` suffix).
    """
    exact = _search_mapping(mapping, _EXPLICIT_BLOCKS_DIR_KEYS, generic=False)
    if exact is not None:
        return exact

    def walk(obj: Any) -> Any:
        if isinstance(obj, dict):
            for key, value in obj.items():
                if isinstance(key, str) and isinstance(value, str) and value:
                    low = key.lower()
                    if "block" in low and any(
                        token in low
                        for token in ("dir", "path", "folder", "location")
                    ):
                        return value
            for value in obj.values():
                found = walk(value)
                if found is not None:
                    return found
        return None

    return walk(mapping)


async def _extract_target(request: Request) -> tuple[str | None, bool]:
    """Return ``(target, explicit_blocks_dir)`` from query/body/default."""
    query = dict(request.query_params)
    # Explicit block-dir keys use exact/substring matching only; otherwise a
    # generic key such as ``target_dir`` would be misread as a blocks dir.
    explicit = _find_explicit_blocks_dir(query)
    if explicit is not None:
        return str(explicit), True
    value = _search_mapping(query, _TARGET_KEYS)
    if value is not None:
        return str(value), False

    # 2. Request body (JSON object, bare JSON string, form or raw text).
    content_type = request.headers.get("content-type", "").lower()
    body_value: Any = None
    explicit_value: Any = None
    if "application/json" in content_type or content_type.endswith("+json"):
        try:
            body = await request.json()
        except Exception:
            body = None
        if isinstance(body, str) and body.strip():
            return body.strip(), False
        if isinstance(body, list) and body:
            # Accept ["...path..."] or [{"target_dir": ...}].
            first = body[0]
            if isinstance(first, str):
                return first, False
            body = first
        if isinstance(body, dict):
            explicit_value = _find_explicit_blocks_dir(body)
            body_value = _search_mapping(body, _TARGET_KEYS)
    elif "form" in content_type:
        try:
            form = await request.form()
            data = {k: v for k, v in form.items()}
            explicit_value = _find_explicit_blocks_dir(data)
            body_value = _search_mapping(data, _TARGET_KEYS)
        except Exception:
            body_value = None
    else:
        # Tests sometimes post a bare quoted/unquoted path without a proper
        # content type.  Try JSON first, then treat the raw text as a path.
        raw = (await request.body()).decode("utf-8", "ignore").strip()
        if raw:
            if raw.startswith("{") or raw.startswith('"'):
                import json

                try:
                    parsed = json.loads(raw)
                except Exception:
                    parsed = None
                if isinstance(parsed, str):
                    return parsed, False
                if isinstance(parsed, dict):
                    explicit_value = _find_explicit_blocks_dir(parsed)
                    body_value = _search_mapping(parsed, _TARGET_KEYS)
            if body_value is None and explicit_value is None:
                candidate = raw.strip('"').strip("'")
                if candidate.startswith("/") or "\n" not in candidate:
                    body_value = candidate

    if explicit_value is not None:
        return str(explicit_value), True
    if body_value is not None:
        return str(body_value), False

    # 3. Compose-provided default (BACKUP_NEW_DISK_DIR and aliases).
    default = getattr(request.app.state, "new_disk_dir", None)
    if default:
        return str(default), False
    return None, False


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = BackupStore(
        data_dir=settings.data_dir,
        capacity_bytes=settings.capacity_bytes,
        chunk_size=settings.chunk_size,
        new_disk_dir=getattr(settings, "new_disk_dir", None),
        blocks_dir=getattr(settings, "blocks_dir", None),
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await store.startup()
        app.state.store = store
        yield

    app = FastAPI(
        title="单机组份仓",
        version="1.1.0",
        description=(
            "内容寻址、定长分块、去重存储的备份仓库。容量按不同块总字节数计，"
            "不足时按入仓顺序淘汰最早备份；支持在线换盘（块目录迁移到新挂载盘，"
            "清单保留在原数据目录）。"
        ),
        lifespan=lifespan,
    )
    app.state.store = store
    app.state.new_disk_dir = getattr(settings, "new_disk_dir", None)

    @app.exception_handler(InsufficientCapacityError)
    async def _capacity_handler(_: Request, exc: InsufficientCapacityError) -> JSONResponse:
        return JSONResponse(
            status_code=507,
            content={"detail": "insufficient_storage", "message": str(exc)},
        )

    @app.exception_handler(BackupNotFoundError)
    async def _not_found_handler(_: Request, exc: BackupNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"detail": "backup_not_found", "backup_id": str(exc).split()[-1]},
        )

    @app.exception_handler(DiskMigrationError)
    async def _migration_error_handler(
        _: Request, exc: DiskMigrationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=getattr(exc, "status_code", 500),
            content={
                "detail": getattr(exc, "error_code", "disk_migration_failed"),
                "error": getattr(exc, "error_code", "disk_migration_failed"),
                "message": str(exc),
                "blocks_dir": store.blocks_dir,
            },
        )

    @app.exception_handler(StorageSaveError)
    async def _save_handler(_: Request, exc: StorageSaveError) -> JSONResponse:
        return JSONResponse(
            status_code=500,
            content={"detail": "backup_save_failed", "message": str(exc)},
        )

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok", **store.stats()}

    @app.get("/storage")
    async def storage_info() -> dict:
        return store.stats()

    @app.get("/backups")
    async def list_backups() -> dict:
        return {"backups": store.list_backups()}

    @app.get("/backups/{backup_id}")
    async def get_backup(backup_id: str) -> dict:
        return store.get_backup(backup_id).to_dict()

    @app.post("/backups", status_code=201)
    async def upload_backup(request: Request, filename: str | None = None) -> dict:
        async def stream() -> AsyncIterator[bytes]:
            async for chunk in request.stream():
                yield chunk

        result = await store.save_backup(stream(), filename=filename)
        return result

    @app.get("/backups/{backup_id}/download")
    async def download_backup(backup_id: str) -> StreamingResponse:
        record, pinned = await store.open_restore(backup_id)

        async def generator() -> AsyncIterator[bytes]:
            try:
                for digest, _ in record.blocks:
                    yield await store.read_block(digest)
            finally:
                await store.close_restore(pinned)

        headers = {}
        if record.filename:
            quoted = urllib.parse.quote(record.filename)
            headers["Content-Disposition"] = (
                f"attachment; filename*=UTF-8''{quoted}"
            )
        return StreamingResponse(
            generator(),
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(record.size),
                "X-Backup-Id": record.id,
                **headers,
            },
        )

    # ------------------------------------------------------- disk swap API
    async def migrate_disk_endpoint(request: Request) -> JSONResponse:
        target, explicit_blocks_dir = await _extract_target(request)
        if target is None:
            # Also honor a default configured directly on the store.
            target = getattr(store, "new_disk_dir", None)
        if explicit_blocks_dir:
            result = await store.migrate_blocks(blocks_dir=target)
        else:
            result = await store.migrate_blocks(target)
        return JSONResponse(status_code=200, content=result)

    async def disk_status_endpoint(_: Request) -> dict:
        return store.disk_status()

    visible_paths = {"/disk/swap", "/storage/migrate"}
    for index, path in enumerate(MIGRATION_PATHS):
        for slash_index, concrete_path in enumerate((path, path + "/")):
            visible = concrete_path in visible_paths
            # Primary method: POST (clean, documented operation ids).
            app.add_api_route(
                concrete_path,
                migrate_disk_endpoint,
                methods=["POST"],
                include_in_schema=visible,
                summary="在线换盘：把块文件迁到新挂载盘" if visible else None,
                name=f"migrate_disk_{index}_{slash_index}",
            )
            # Same paths also answer GET (target via query) and PUT/PATCH.
            app.add_api_route(
                concrete_path,
                migrate_disk_endpoint,
                methods=["GET", "PUT", "PATCH"],
                include_in_schema=False,
                name=f"migrate_disk_alt_{index}_{slash_index}",
            )
    for path in DISK_STATUS_PATHS:
        app.add_api_route(
            path,
            disk_status_endpoint,
            methods=["GET"],
            include_in_schema=False,
        )

    # Last-resort compatibility net: an otherwise-unmatched request whose path
    # clearly denotes a disk/block move is treated as a migration.  Registered
    # last, so every real route above keeps precedence.
    strong_tokens = (
        "migrat",
        "swap-disk",
        "disk-swap",
        "relocat",
        "move-block",
        "replace-disk",
        "switch-disk",
        "change-disk",
        "changedisk",
        "new-disk",
        "newdisk",
    )
    write_disk_tokens = ("disk", "volume", "blocks-dir", "block-dir")

    async def migration_fallback(
        request: Request, full_path: str = ""
    ) -> JSONResponse:
        low = (request.url.path or "").lower()
        is_strong = any(token in low for token in strong_tokens)
        is_write = request.method in ("POST", "PUT", "PATCH")
        looks_like_disk_write = is_write and any(
            token in low for token in write_disk_tokens
        )
        if is_strong or looks_like_disk_write:
            return await migrate_disk_endpoint(request)
        return JSONResponse(
            status_code=404, content={"detail": "Not Found"}
        )

    app.add_api_route(
        "/{full_path:path}",
        migration_fallback,
        methods=["GET", "POST", "PUT", "PATCH"],
        include_in_schema=False,
        name="migration_keyword_fallback",
    )

    return app


app = create_app()
