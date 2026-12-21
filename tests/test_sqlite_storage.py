import hashlib
import sqlite3
from io import BytesIO

import pytest
from datasette.app import Datasette

from datasette_files import (
    CREATE_SQL,
    _drain_eager_thumbnails,
    create_file,
    get_file_for_actor,
)
from datasette_files.base import FileTooLarge, StorageCapabilities
from datasette_files.filesystem import FilesystemStorage
from datasette_files.storage import SQLiteStorage, configure_sources
from conftest import expected_disk_path


class ReadOnlyStorage(FilesystemStorage):
    storage_type = "read-only"
    capabilities = StorageCapabilities()

    async def configure(self, config, get_secret):
        pass


@pytest.fixture
def instances(tmp_path):
    opened = []

    async def start(config=None, internal=None):
        if internal is None:
            internal = tmp_path / f"internal-{len(opened)}.db"
        ds = Datasette(memory=True, internal=str(internal))
        opened.append(ds)
        db = ds.get_internal_database()
        await db.execute_write_script(CREATE_SQL)
        types = (SQLiteStorage, FilesystemStorage, ReadOnlyStorage)
        await configure_sources(ds, config or {}, {s.storage_type: s for s in types})
        return ds

    yield start
    for ds in opened:
        ds.close()


async def chunks(*data):
    for part in data:
        yield part


def filesystem(path):
    return {"storage": "filesystem", "config": {"root": str(path)}}


def root_instance(**kwargs):
    ds = Datasette(memory=True, **kwargs)
    ds.root_enabled = True  # Match the CLI's --root flag.
    return ds


@pytest.mark.asyncio
async def test_default_storage_private_to_each_instance(instances):
    a = (await instances())._files_state
    b = (await instances())._files_state
    assert a.default_source == "internal"
    assert a.uploadable == ["internal"]
    assert a.warning is None and b.warning is None
    a.tokens["abc"] = object()
    assert not b.tokens
    for state, data in ((a, b"one"), (b, b"two")):
        await state.sources["internal"].receive_upload(
            "photo.jpg", chunks(data), "image/jpeg"
        )
    assert await a.sources["internal"].read_file("photo.jpg") == b"one"
    assert await b.sources["internal"].read_file("photo.jpg") == b"two"


@pytest.mark.asyncio
@pytest.mark.parametrize("size", [0, 65536, 200000])
async def test_streaming_and_bounded_reads(instances, size, monkeypatch):
    state = (await instances())._files_state
    storage = state.sources["internal"]
    path = "ulid/object.txt"
    data = b"x" * size
    meta = await storage.receive_upload(
        path, chunks(data[:20], data[20:]), "text/plain"
    )
    assert meta.size == size
    assert meta.content_hash == "sha256:" + hashlib.sha256(data).hexdigest()
    assert (await storage.get_file_metadata(path)).size == size
    assert await storage.read_file(path) == data

    def no_full_read(*args):
        pytest.fail("A bounded operation called read_file")

    monkeypatch.setattr(storage, "read_file", no_full_read)
    assert await storage.read_bytes(path, 11) == data[:11]
    assert await storage.read_bytes(path, 0) == b""
    assert await storage.read_file_limited(path, size) == data
    if size:
        with pytest.raises(FileTooLarge):
            await storage.read_file_limited(path, size - 1)
    streamed = [chunk async for chunk in storage.stream_file(path)]
    assert all(0 < len(chunk) <= 65536 for chunk in streamed)
    assert b"".join(streamed) == data


@pytest.mark.asyncio
async def test_stage_rejects_oversize_and_cleans_up_on_failure(instances, monkeypatch):
    ds = await instances(
        {"sources": {"tiny": {"storage": "sqlite", "config": {"max_file_size": 3}}}}
    )
    storage = ds._files_state.sources["tiny"]
    staged = BytesIO()
    monkeypatch.setattr(
        "datasette_files.storage.tempfile.TemporaryFile", lambda: staged
    )
    with pytest.raises(FileTooLarge):
        await storage.stage("too-big", chunks(b"ok", b"no"), "text/plain")
    assert staged.closed
    assert await storage.get_file_metadata("too-big") is None

    async def interrupted():
        yield b"ok"
        raise ConnectionError("client disconnected")

    staged = BytesIO()
    with pytest.raises(ConnectionError):
        await storage.stage("partial", interrupted(), "text/plain")
    assert staged.closed
    assert await storage.get_file_metadata("partial") is None


@pytest.mark.asyncio
async def test_publish_and_delete_roll_back_with_catalog(instances):
    ds = await instances()
    db = ds.get_internal_database()
    storage = ds._files_state.sources["internal"]
    meta, staged = await storage.stage("file", chunks(b"binary"), "image/png")
    assert await storage.get_file_metadata("file") is None

    def publish(conn):
        storage.publish(conn, meta.path, staged, meta.size)

    def fail_publish(conn):
        publish(conn)
        raise RuntimeError("catalog error")

    def fail_delete(conn):
        storage.delete_in_transaction(conn, meta.path)
        raise RuntimeError("catalog error")

    with staged:
        with pytest.raises(RuntimeError, match="catalog error"):
            await db.execute_write_fn(fail_publish)
        assert await storage.get_file_metadata("file") is None
        await db.execute_write_fn(publish)
    with pytest.raises(RuntimeError, match="catalog error"):
        await db.execute_write_fn(fail_delete)
    assert await storage.read_file("file") == b"binary"
    await storage.delete_file("file")
    with pytest.raises(FileNotFoundError):
        await storage.read_file("file")
    with pytest.raises(FileNotFoundError):
        await storage.delete_file("file")


@pytest.mark.asyncio
async def test_switch_default_keeps_previous_blob_source(instances, tmp_path):
    database = tmp_path / "catalog.db"
    ds = await instances(internal=database)
    original = ds._files_state.sources["internal"]
    assert ds._files_state.warning is None
    await original.receive_upload("a", chunks(b"abc"), "text/plain")
    ds.close()
    config = {"sources": {"disk": filesystem(tmp_path / "new")}}
    ds = await instances(config, database)
    state = ds._files_state
    assert state.default_source == "disk"
    assert state.uploadable == ["disk"]
    assert not state.sources["internal"].capabilities.can_upload
    assert state.sources["internal"].source_id == original.source_id
    assert await state.sources["internal"].read_file("a") == b"abc"
    ds.close()
    with pytest.raises(ValueError, match="already contains files"):
        await instances(
            {"sources": {"internal": filesystem(tmp_path / "new")}}, database
        )
    ds = await instances(internal=database)
    assert ds._files_state.default_source == "internal"
    assert await ds._files_state.sources["internal"].read_file("a") == b"abc"


@pytest.mark.asyncio
async def test_slug_collision_preserves_existing_source(instances, tmp_path):
    catalog = tmp_path / "catalog.db"
    original = {"sources": {"internal": filesystem(tmp_path / "uploads")}}
    ds = await instances(original, catalog)
    old_id = ds._files_state.source_meta["internal"]["source_id"]
    ds.close()
    ds = await instances(internal=catalog)
    slug = ds._files_state.default_source
    assert slug != "internal"
    source = ds._files_state.sources[slug]
    assert source.source_id != old_id
    ds.close()
    ds = await instances(internal=catalog)
    assert ds._files_state.default_source == slug
    assert ds._files_state.sources[slug].source_id == source.source_id
    ds.close()
    ds = await instances(original, catalog)
    assert ds._files_state.source_meta["internal"]["source_id"] == old_id
    assert isinstance(ds._files_state.sources["internal"], FilesystemStorage)


@pytest.mark.asyncio
async def test_multiple_and_read_only_sources(instances, tmp_path, caplog):
    sources = {"reader": {"storage": "read-only"}}
    state = (await instances({"sources": sources}))._files_state
    assert state.default_source is None and not state.uploadable
    assert "Uploads are disabled" in state.warning
    assert state.warning in caplog.text
    sources["disk"] = filesystem(tmp_path / "disk")
    assert (await instances({"sources": sources}))._files_state.default_source == "disk"
    sources["other"] = filesystem(tmp_path / "other")
    state = (await instances({"sources": sources}))._files_state
    assert state.default_source is None
    assert set(state.uploadable) == {"disk", "other"}
    ds = await instances({"sources": sources, "default_source": "other"})
    assert ds._files_state.default_source == "other"
    for invalid in ("reader", "missing"):
        with pytest.raises(ValueError, match="default_source"):
            await instances({"sources": sources, "default_source": invalid})


@pytest.mark.asyncio
async def test_personal_upload_survives_restart_and_switch_to_disk(tmp_path):
    actor = {"id": "root"}
    internal = str(tmp_path / "internal.db")
    ds = root_instance(internal=internal)
    try:
        first = await create_file(
            ds, actor=actor, filename="note.txt", stream=chunks(b"original")
        )
        assert first.source_slug == "internal"
        assert first.folder_id
    finally:
        await _drain_eager_thumbnails()
        ds.close()

    uploads = tmp_path / "uploads"
    config = {
        "plugins": {"datasette-files": {"sources": {"disk": filesystem(uploads)}}}
    }
    ds = root_instance(internal=internal, config=config)
    try:
        second = await create_file(
            ds, actor=actor, filename="note.txt", stream=chunks(b"on disk")
        )
        assert second.id != first.id
        assert second.source_slug == "disk"
        assert second.folder_id == first.folder_id
        path = expected_disk_path(uploads, second.id, "note.txt")
        assert path.read_bytes() == b"on disk"
    finally:
        await _drain_eager_thumbnails()
        ds.close()

    ds = root_instance(internal=internal, config=config)
    try:
        for saved, data in ((first, b"original"), (second, b"on disk")):
            reopened = await get_file_for_actor(ds, actor=actor, file_id=saved.id)
            assert reopened.folder_id == first.folder_id
            assert await reopened.read() == data
        db = ds.get_internal_database()
        assert (
            await db.execute("SELECT count(*) FROM datasette_files_blobs")
        ).single_value() == 1
    finally:
        ds.close()


@pytest.mark.asyncio
async def test_catalog_rejection_leaves_no_blob(tmp_path):
    ds = root_instance(internal=str(tmp_path / "internal.db"))
    try:
        await ds.invoke_startup()
        db = ds.get_internal_database()
        await db.execute_write("""
            CREATE TRIGGER reject_file BEFORE INSERT ON datasette_files BEGIN
                SELECT RAISE(ABORT, 'catalog rejected file');
            END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="catalog rejected file"):
            await create_file(
                ds, actor={"id": "root"}, filename="x", stream=chunks(b"x")
            )
        for table in (
            "datasette_files",
            "datasette_files_blobs",
            "datasette_files_fts",
        ):
            assert not (await db.execute(f"SELECT 1 FROM {table}")).rows
    finally:
        ds.close()
