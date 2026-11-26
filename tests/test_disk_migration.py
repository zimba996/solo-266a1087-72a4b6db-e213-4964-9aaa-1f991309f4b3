"""Tests for the online disk-swap ("换盘") API.

These cover the guarantees from the feature request:

* block files are migrated to a separately mounted new disk while the
  manifest stays in the original data directory;
* uploads (commits), FIFO eviction and downloads keep working while the bulk
  copy runs; the commit/reclamation lock is only taken for the short final
  catch-up + switch;
* every block needed by live backups *and* in-flight restores is ready before
  the new disk takes over;
* after success the old blocks directory can be moved away: started downloads
  finish, uploads started before the switch still commit, later IO uses the
  new disk and the choice survives restart;
* failure returns an error, keeps manifest revisions committed during the
  copy and keeps using the old block directory now and after restart.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import threading

import pytest

from conftest import count_block_files, make_app, make_async_client, upload
from app.storage import (
    BackupStore,
    DiskMigrationError,
    InvalidMigrationTargetError,
)


async def _feed(store: BackupStore, data: bytes, filename: str | None = None):
    async def stream():
        for i in range(0, len(data), store.chunk_size):
            yield data[i : i + store.chunk_size]

    return await store.save_backup(stream(), filename=filename)


# --------------------------------------------------------------------- HTTP
@pytest.mark.asyncio
async def test_http_disk_swap_copies_blocks_and_keeps_manifest_in_data_dir(
    tmp_path,
):
    new_disk = tmp_path / "newdisk"
    new_disk.mkdir()
    app = make_app(tmp_path, capacity_bytes=100_000, chunk_size=16)
    async with make_async_client(app) as client:
        payload = bytes(range(256)) * 4
        bid = (await upload(client, payload, filename="x.bin")).json()["id"]
        n_before = count_block_files(str(tmp_path))
        assert n_before > 0

        resp = await client.post(
            "/disk/swap", json={"target_dir": str(new_disk)}
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["status"] == "ok"
        assert body["switched"] is True
        expected_blocks = str(new_disk / "blocks")
        assert body["blocks_dir"] == expected_blocks
        assert body["migrated_blocks"] >= n_before

        # Blocks live on the new disk under the same sharded layout.
        assert count_block_files(str(new_disk)) == n_before
        # Manifest remains in the original data directory only.
        assert os.path.isfile(tmp_path / "manifest.json")
        assert not os.path.exists(new_disk / "manifest.json")

        # Old block directory may be removed/moved immediately.
        shutil.move(str(tmp_path / "blocks"), str(tmp_path / "blocks.old"))

        dl = await client.get(f"/backups/{bid}/download")
        assert dl.status_code == 200
        assert dl.content == payload

        # New uploads land on the new disk and still round-trip.
        up2 = await upload(client, b"after-swap" * 5)
        assert up2.status_code == 201
        new_digest = up2.json()["blocks"][0][0]
        assert os.path.exists(
            os.path.join(expected_blocks, new_digest[:2], new_digest[2:4], new_digest)
        )
        dl2 = await client.get(f"/backups/{up2.json()['id']}/download")
        assert dl2.content == b"after-swap" * 5

        storage = (await client.get("/storage")).json()
        assert storage["blocks_dir"] == expected_blocks


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path,payload",
    [
        ("/disk/migrate", {"target_dir": "NEW"}),
        ("/storage/migrate", {"target": "NEW"}),
        ("/storage/migrate-blocks", {"new_disk_dir": "NEW"}),
        ("/migrate-disk", {"destination": "NEW"}),
        ("/admin/migrate-disk", {"path": "NEW"}),
    ],
)
async def test_http_migration_path_and_body_aliases(tmp_path, path, payload):
    new_disk = tmp_path / "newdisk-alias"
    new_disk.mkdir()
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        await upload(client, b"alias-test-data")
        body = {
            k: (str(new_disk) if v == "NEW" else v) for k, v in payload.items()
        }
        resp = await client.post(path, json=body)
        assert resp.status_code == 200, (path, resp.text)
        assert resp.json()["blocks_dir"] == str(new_disk / "blocks")


@pytest.mark.asyncio
async def test_http_query_target_alias(tmp_path):
    new_disk = tmp_path / "querydisk"
    new_disk.mkdir()
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        await upload(client, b"query")
        resp = await client.post(f"/disk/swap?target={new_disk}")
        assert resp.status_code == 200, resp.text
        assert resp.json()["blocks_dir"] == str(new_disk / "blocks")


@pytest.mark.asyncio
async def test_http_missing_target_returns_4xx(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        resp = await client.post("/disk/swap")
        assert 400 <= resp.status_code < 500
        assert resp.json()["detail"] == "invalid_migration_target"


# ------------------------------------------------------------------- store
@pytest.mark.asyncio
async def test_store_migrate_then_restart_uses_new_disk(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    bid = (await _feed(store, b"R" * 50, "r.bin"))["id"]

    result = await store.migrate_blocks(str(target))
    assert result["switched"] is True
    assert store.blocks_dir == str(target / "blocks")

    # Manifest records the new location.
    with open(tmp_path / "manifest.json", encoding="utf-8") as fh:
        manifest = json.load(fh)
    assert manifest["blocks_dir"] == str(target / "blocks")

    # "Restart" against the same data dir.
    store2 = BackupStore(str(tmp_path), 100_000, 16)
    await store2.startup()
    assert store2.blocks_dir == str(target / "blocks")
    record = store2.get_backup(bid)
    got = b"".join([await store2.read_block(d) for d, _ in record.blocks])
    assert got == b"R" * 50


@pytest.mark.asyncio
async def test_started_restore_finishes_after_switch_and_old_dir_removal(
    tmp_path,
):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()

    old = await _feed(store, b"A" * 16 + b"Z" * 16)
    other = await _feed(store, b"B" * 16)
    # Fill capacity and force eviction of `old` while its restore is open,
    # turning A and Z into pinned orphan blocks.
    record, pinned = await store.open_restore(old["id"])
    assert await store.read_block(record.blocks[0][0]) == b"A" * 16

    evictor = await _feed(store, b"E" * 16)
    result = await store.migrate_blocks(str(target))
    assert result["switched"] is True

    # Remove the entire old blocks tree: the started restore must still read
    # every remaining block from the new disk.
    shutil.rmtree(tmp_path / "blocks")
    rebuilt = b"".join([await store.read_block(d) for d, _ in record.blocks])
    assert rebuilt == b"A" * 16 + b"Z" * 16
    await store.close_restore(pinned)

    rec = store.get_backup(other["id"])
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == b"B" * 16
    rec = store.get_backup(evictor["id"])
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == b"E" * 16


@pytest.mark.asyncio
async def test_pinned_orphan_blocks_are_prepared_on_new_disk(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store.startup()

    old = await _feed(store, b"A" * 16 + b"Z" * 16)
    await _feed(store, b"B" * 16)
    survivor = await _feed(store, b"C" * 16)
    assert store.used_bytes == 64

    record, pinned = await store.open_restore(old["id"])
    # Triggers FIFO eviction of old + second; A/Z survive as pinned orphans.
    await _feed(store, b"D" * 16)
    assert set(store._orphan_bytes) == {d for d, _ in record.blocks}

    await store.migrate_blocks(str(target))

    # Every pinned block exists on the new disk.
    for digest, _ in record.blocks:
        p = os.path.join(str(target / "blocks"), digest[:2], digest[2:4], digest)
        assert os.path.exists(p), digest

    shutil.rmtree(tmp_path / "blocks")
    rebuilt = b"".join([await store.read_block(d) for d, _ in record.blocks])
    assert rebuilt == b"A" * 16 + b"Z" * 16
    await store.close_restore(pinned)

    rec = store.get_backup(survivor["id"])
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == b"C" * 16


@pytest.mark.asyncio
async def test_upload_started_before_switch_still_commits(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    payload = bytes((i * 13) % 256 for i in range(90))

    switched = asyncio.Event()

    async def gated_stream():
        # Stage the first chunk in the old tmp dir before migration.
        yield payload[:16]
        await asyncio.sleep(0.05)
        result = await store.migrate_blocks(str(target))
        assert result["switched"] is True
        switched.set()
        yield payload[16:]

    saved = await store.save_backup(gated_stream(), filename="span.bin")
    await switched.wait()
    record = store.get_backup(saved["id"])
    got = b"".join([await store.read_block(d) for d, _ in record.blocks])
    assert got == payload
    # Nothing left behind in staging.
    assert os.listdir(tmp_path / "tmp") == []


@pytest.mark.asyncio
async def test_commit_after_switch_survives_exdev(tmp_path, monkeypatch):
    """When /data/tmp and the new block dir are different filesystems, the
    cross-device rename must fall back to copy and still commit."""
    import errno

    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()

    import app.storage as storage_mod

    real_replace = os.replace

    def exdev_for_staging(src, dst):
        if os.path.basename(os.fspath(src)).startswith("stg-"):
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        return real_replace(src, dst)

    monkeypatch.setattr(storage_mod.os, "replace", exdev_for_staging)

    payload = b"X" * 55

    async def gated_stream():
        yield payload[:16]
        await asyncio.sleep(0.05)
        await store.migrate_blocks(str(target))
        yield payload[16:]

    saved = await store.save_backup(gated_stream())
    record = store.get_backup(saved["id"])
    got = b"".join([await store.read_block(d) for d, _ in record.blocks])
    assert got == payload


@pytest.mark.asyncio
async def test_traffic_continues_during_bulk_copy(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), capacity_bytes=1_000_000, chunk_size=16)
    await store.startup()
    for i in range(4):
        await _feed(store, bytes([65 + i]) * 32)

    original_bulk = store._bulk_copy_blocks
    entered = threading.Event()
    release = threading.Event()

    def gated_bulk(dest_root):
        entered.set()
        assert release.wait(timeout=10)
        return original_bulk(dest_root)

    store._bulk_copy_blocks = gated_bulk

    migration = asyncio.create_task(store.migrate_blocks(str(target)))
    assert await asyncio.to_thread(entered.wait, 5)

    # While the bulk copy is parked (and before the locked switch), commits,
    # listing and reads all proceed because the commit lock is not held.
    new_ids = []
    for i in range(5):
        saved = await _feed(store, bytes([100 + i]) * 24)
        new_ids.append(saved["id"])
    listing = store.list_backups()
    assert len(listing) == 9
    rec = store.get_backup(new_ids[0])
    got = b"".join([await store.read_block(d) for d, _ in rec.blocks])
    assert got == bytes([100]) * 24

    release.set()
    result = await asyncio.wait_for(migration, timeout=10)
    assert result["switched"] is True

    # Everything committed before/during migration is readable from new disk.
    for bid in new_ids:
        rec = store.get_backup(bid)
        payload = b"".join([await store.read_block(d) for d, _ in rec.blocks])
        assert len(payload) == 24

    shutil.rmtree(tmp_path / "blocks")
    for item in store.list_backups():
        payload = b"".join(
            [await store.read_block(d) for d, _ in item["blocks"]]
        )
        assert len(payload) == item["size"]


@pytest.mark.asyncio
async def test_eviction_continues_during_bulk_copy(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    # Tight capacity: 4 blocks of 16 bytes.
    store = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store.startup()
    a = await _feed(store, b"A" * 16)
    b = await _feed(store, b"B" * 16)
    await _feed(store, b"C" * 16)
    await _feed(store, b"D" * 16)
    assert store.used_bytes == 64

    original_bulk = store._bulk_copy_blocks
    entered = threading.Event()
    release = threading.Event()

    def gated_bulk(dest_root):
        entered.set()
        assert release.wait(timeout=10)
        return original_bulk(dest_root)

    store._bulk_copy_blocks = gated_bulk
    migration = asyncio.create_task(store.migrate_blocks(str(target)))
    assert await asyncio.to_thread(entered.wait, 5)

    # Forces FIFO eviction of `a` while bulk copy is in progress.
    e = await _feed(store, b"E" * 16)
    assert a["id"] in e["evicted_backup_ids"]
    with pytest.raises(Exception):
        store.get_backup(a["id"])

    release.set()
    await migration

    shutil.rmtree(tmp_path / "blocks")
    # Surviving + new backups are intact on the new disk.
    for bid in (b["id"], e["id"]):
        rec = store.get_backup(bid)
        payload = b"".join(
            [await store.read_block(d) for d, _ in rec.blocks]
        )
        assert payload[:1] in (b"B", b"E") and len(payload) == 16


@pytest.mark.asyncio
async def test_failed_migration_returns_error_and_keeps_old_dir(
    tmp_path, monkeypatch
):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    old = await _feed(store, b"old-disk-data")
    old_dir = store.blocks_dir

    def boom(*_a, **_kw):
        raise OSError("simulated copy failure")

    monkeypatch.setattr(store, "_copy_block", boom)
    with pytest.raises(DiskMigrationError):
        await store.migrate_blocks(str(target))

    assert store.blocks_dir == old_dir
    # Old disk still fully serves traffic and new commits land there.
    rec = store.get_backup(old["id"])
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == b"old-disk-data"
    after = await _feed(store, b"after-failure")
    assert store.block_path(after["blocks"][0][0]).startswith(old_dir)

    # Restart keeps using the old directory too.
    store2 = BackupStore(str(tmp_path), 100_000, 16)
    await store2.startup()
    assert store2.blocks_dir == old_dir
    rec = store2.get_backup(after["id"])
    assert b"".join(
        [await store2.read_block(d) for d, _ in rec.blocks]
    ) == b"after-failure"


@pytest.mark.asyncio
async def test_failed_manifest_persist_keeps_old_dir(tmp_path, monkeypatch):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    await _feed(store, b"persist-fail")
    old_dir = store.blocks_dir

    def boom():
        raise OSError("manifest disk gone")

    monkeypatch.setattr(store, "_write_manifest_sync", boom)
    with pytest.raises(DiskMigrationError):
        await store.migrate_blocks(str(target))

    assert store.blocks_dir == old_dir
    with open(tmp_path / "manifest.json", encoding="utf-8") as fh:
        manifest = json.load(fh)
    assert manifest["blocks_dir"] == old_dir


@pytest.mark.asyncio
async def test_manifest_changes_committed_during_copy_survive(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    first = await _feed(store, b"first")

    original_bulk = store._bulk_copy_blocks
    entered = threading.Event()
    release = threading.Event()

    def gated_bulk(dest_root):
        entered.set()
        assert release.wait(timeout=10)
        return original_bulk(dest_root)

    store._bulk_copy_blocks = gated_bulk
    task = asyncio.create_task(store.migrate_blocks(str(target)))
    assert await asyncio.to_thread(entered.wait, 5)

    added = await _feed(store, b"committed-while-copying")
    release.set()
    await task

    with open(tmp_path / "manifest.json", encoding="utf-8") as fh:
        manifest = json.load(fh)
    ids = [b["id"] for b in manifest["backups"]]
    assert first["id"] in ids and added["id"] in ids
    # Both are retrievable after restart from the new disk.
    store2 = BackupStore(str(tmp_path), 100_000, 16)
    await store2.startup()
    for bid, payload in (
        (first["id"], b"first"),
        (added["id"], b"committed-while-copying"),
    ):
        rec = store2.get_backup(bid)
        assert b"".join(
            [await store2.read_block(d) for d, _ in rec.blocks]
        ) == payload


@pytest.mark.asyncio
async def test_invalid_target_raises_specific_error(tmp_path):
    afile = tmp_path / "not-a-dir"
    afile.write_text("x")
    store = BackupStore(str(tmp_path), 1000, 16)
    await store.startup()
    with pytest.raises(DiskMigrationError):
        await store.migrate_blocks(str(afile))
    assert store.blocks_dir == str(tmp_path / "blocks")

    with pytest.raises(InvalidMigrationTargetError):
        await store.migrate_blocks(None)


@pytest.mark.asyncio
async def test_migration_is_idempotent_for_active_dir(tmp_path):
    store = BackupStore(str(tmp_path), 1000, 16)
    await store.startup()
    await _feed(store, b"idem")
    result = await store.migrate_blocks(str(tmp_path / "blocks"))
    assert result["switched"] is False
    assert result["blocks_dir"] == str(tmp_path / "blocks")


@pytest.mark.asyncio
async def test_http_failed_migration_returns_error_status(tmp_path, monkeypatch):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        await upload(client, b"http-fail")
        store = app.state.store

        def boom(*_a, **_kw):
            raise OSError("nope")

        monkeypatch.setattr(store, "_copy_block", boom)
        target = tmp_path / "brokentarget"
        target.mkdir()
        resp = await client.post("/disk/swap", json={"target_dir": str(target)})
        assert resp.status_code >= 400
        body = resp.json()
        assert body["detail"] == "disk_migration_failed"
        # Old directory still serves.
        listing = (await client.get("/backups")).json()["backups"]
        bid = listing[0]["id"]
        dl = await client.get(f"/backups/{bid}/download")
        assert dl.content == b"http-fail"
        assert store.blocks_dir == str(tmp_path / "blocks")


@pytest.mark.asyncio
async def test_move_old_blocks_then_restart_uses_new_disk(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    app = make_app(tmp_path, capacity_bytes=100_000, chunk_size=16)
    async with make_async_client(app) as client:
        payload = b"move-and-restart" * 10
        bid = (await upload(client, payload)).json()["id"]
        resp = await client.post("/disk/swap", json={"target_dir": str(target)})
        assert resp.status_code == 200

    # Operator moves the old block directory away, then the service restarts.
    shutil.move(str(tmp_path / "blocks"), str(tmp_path / "blocks.moved"))

    app2 = make_app(tmp_path, capacity_bytes=100_000, chunk_size=16)
    async with make_async_client(app2) as client:
        dl = await client.get(f"/backups/{bid}/download")
        assert dl.status_code == 200
        assert dl.content == payload
        assert (await client.get("/storage")).json()["blocks_dir"] == str(
            target / "blocks"
        )


@pytest.mark.asyncio
async def test_migrate_twice_to_second_disk(tmp_path):
    d1 = tmp_path / "disk1"
    d2 = tmp_path / "disk2"
    d1.mkdir()
    d2.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    batches = [os.urandom(40) for _ in range(4)]
    ids = [(await _feed(store, b))["id"] for b in batches]

    await store.migrate_blocks(str(d1))
    assert store.blocks_dir == str(d1 / "blocks")
    # Traffic between swaps.
    extra = os.urandom(33)
    extra_id = (await _feed(store, extra))["id"]
    await store.migrate_blocks(str(d2))
    assert store.blocks_dir == str(d2 / "blocks")

    shutil.rmtree(tmp_path / "blocks", ignore_errors=True)
    shutil.rmtree(d1 / "blocks", ignore_errors=True)
    for bid, payload in zip(ids, batches):
        rec = store.get_backup(bid)
        assert b"".join(
            [await store.read_block(d) for d, _ in rec.blocks]
        ) == payload
    rec = store.get_backup(extra_id)
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == extra


@pytest.mark.asyncio
async def test_upload_fully_staged_then_commits_after_switch(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    payload = bytes((i * 17) % 256 for i in range(130))

    # Force the switch to happen after all chunks are staged but before the
    # real commit runs.
    real_commit = store._commit

    async def commit_then_switch(**kwargs):
        await store.migrate_blocks(str(target))
        return await real_commit(**kwargs)

    store._commit = commit_then_switch
    saved = await store.save_backup(_async_bytes(payload), filename="late.bin")
    record = store.get_backup(saved["id"])
    got = b"".join([await store.read_block(d) for d, _ in record.blocks])
    assert got == payload
    assert os.listdir(tmp_path / "tmp") == []


async def _async_bytes(data: bytes):
    yield data


@pytest.mark.asyncio
async def test_post_swap_staging_dir_is_on_new_disk(tmp_path):
    target = tmp_path / "newdisk"
    target.mkdir()
    store = BackupStore(str(tmp_path), 100_000, 16)
    await store.startup()
    assert os.path.abspath(store.active_tmp_dir) == os.path.abspath(
        str(tmp_path / "tmp")
    )
    await store.migrate_blocks(str(target))
    assert os.path.abspath(store.active_tmp_dir) == os.path.abspath(
        str(target / "tmp")
    )
    saved = await _feed(store, b"staging-location" * 3)
    rec = store.get_backup(saved["id"])
    assert b"".join(
        [await store.read_block(d) for d, _ in rec.blocks]
    ) == b"staging-location" * 3
    # Both staging roots are clean after the committed upload.
    assert os.listdir(tmp_path / "tmp") == []
    assert os.listdir(target / "tmp") == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key", ["target_blocks_dir", "new_blocks_directory", "blocks_path"]
)
async def test_http_explicit_blocks_directory_key_is_used_verbatim(
    tmp_path, key
):
    dest = tmp_path / f"dest-{key}"
    dest.mkdir()
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        await upload(client, b"explicit-key")
        resp = await client.post("/disk/swap", json={key: str(dest)})
        assert resp.status_code == 200, resp.text
        assert resp.json()["blocks_dir"] == str(dest)
        dl = await client.get("/backups")
        bid = dl.json()["backups"][0]["id"]
        content = await client.get(f"/backups/{bid}/download")
        assert content.content == b"explicit-key"


def test_compose_pre_mounts_second_disk():
    compose_path = os.path.join(
        os.path.dirname(os.path.dirname(__file__)), "docker-compose.yml"
    )
    text = open(compose_path, encoding="utf-8").read()
    # Original data volume plus a second pre-mounted disk.
    assert "backup-data:/data" in text
    assert ":/mnt/newdisk" in text or ":/data2" in text
    assert "BACKUP_NEW_DISK_DIR" in text or "BACKUP_MIGRATION_TARGET_DIR" in text
    # Two named volumes declared.
    assert "backup-new-disk:" in text
