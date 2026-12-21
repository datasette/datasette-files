"""Per-instance storage configuration and the built-in internal SQLite source."""

import asyncio
import hashlib
import json
import logging
import sys
import tempfile
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from pathlib import Path
from weakref import WeakValueDictionary

from datasette import Forbidden

from .base import FileMetadata, FileTooLarge, Storage, StorageCapabilities

PERSISTENCE_REQUIRED = (
    "File uploads and other changes are disabled. Restart Datasette with "
    "--internal internal.db to keep your file catalog between restarts."
)
DEFAULT_MAX_FILE_SIZE = 100 * 1024 * 1024
_CHUNK_SIZE = 64 * 1024
_CREATE_BLOBS = """
CREATE TABLE IF NOT EXISTS datasette_files_blobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id INTEGER NOT NULL REFERENCES datasette_files_sources(id),
    path TEXT NOT NULL,
    content BLOB NOT NULL,
    UNIQUE(source_id, path)
)
"""


@dataclass
class FilesState:
    sources: dict[str, Storage] = field(default_factory=dict)
    source_meta: dict = field(default_factory=dict)
    tokens: dict = field(default_factory=dict)
    default_source: str | None = None
    uploadable: list[str] = field(default_factory=list)
    warning: str | None = None
    writes_enabled: bool = True
    _locks: WeakValueDictionary = field(default_factory=WeakValueDictionary)

    def file_lock(self, file_id):
        # External storage deletion spans an await outside the catalog transaction.
        return self._locks.setdefault(file_id, asyncio.Lock())

    def require_writable(self):
        if not self.writes_enabled:
            raise Forbidden(PERSISTENCE_REQUIRED)


class SQLiteStorage(Storage):
    """Store bytes in the same internal database as the file catalog."""

    storage_type = "sqlite"
    capabilities = StorageCapabilities(
        can_upload=True,
        can_delete=True,
        requires_proxy_download=True,
        max_file_size=DEFAULT_MAX_FILE_SIZE,
    )

    def __init__(self, db):
        self.db = db
        self.source_id = None  # Bound to the persisted source row at startup.
        self.capabilities = replace(type(self).capabilities)

    async def configure(self, config, get_secret=None):
        limit = int(config.get("max_file_size", DEFAULT_MAX_FILE_SIZE))
        if limit <= 0:
            raise ValueError("SQLite max_file_size must be positive")
        self.capabilities.max_file_size = limit

    async def stage(self, path, stream, content_type):
        """Spool privately without holding a SQLite transaction during upload."""
        digest = hashlib.sha256()
        size = 0
        with ExitStack() as cleanup:
            staged = cleanup.enter_context(tempfile.TemporaryFile())
            async for chunk in stream:
                size += len(chunk)
                if size > self.capabilities.max_file_size:
                    raise FileTooLarge.for_limit(self.capabilities.max_file_size)
                staged.write(chunk)
                digest.update(chunk)
            staged.seek(0)
            meta = FileMetadata(
                path=path,
                filename=path.rsplit("/", 1)[-1],
                content_type=content_type,
                content_hash="sha256:" + digest.hexdigest(),
                size=size,
            )
            cleanup.pop_all()  # The caller keeps it open until completion or expiry.
            return meta, staged

    def publish(self, conn, path, staged, size):
        """Called inside the transaction that publishes the catalog entry."""
        if staged.seek(0, 2) != size:
            raise ValueError("Staged upload size changed")
        staged.seek(0)
        rowid = conn.execute(
            """
            INSERT INTO datasette_files_blobs (source_id, path, content)
            VALUES (?, ?, zeroblob(?))
            """,
            (self.source_id, path, size),
        ).lastrowid
        if size:
            with conn.blobopen("datasette_files_blobs", "content", rowid) as blob:
                while chunk := staged.read(_CHUNK_SIZE):
                    blob.write(chunk)

    async def receive_upload(self, path, stream, content_type):
        """Storage API for direct writes. Browser uploads use stage and publish."""
        meta, staged = await self.stage(path, stream, content_type)
        with staged:
            await self.db.execute_write_fn(
                lambda conn: self.publish(conn, path, staged, meta.size)
            )
        return meta

    def delete_in_transaction(self, conn, path):
        deleted = conn.execute(
            "DELETE FROM datasette_files_blobs WHERE source_id = ? AND path = ?",
            (self.source_id, path),
        )
        if not deleted.rowcount:
            raise FileNotFoundError(path)

    async def delete_file(self, path):
        await self.db.execute_write_fn(
            lambda conn: self.delete_in_transaction(conn, path)
        )

    async def get_file_metadata(self, path):
        row = (
            await self.db.execute(
                """
                SELECT f.filename, f.content_type, f.content_hash, length(b.content) AS size
                FROM datasette_files_blobs b
                LEFT JOIN datasette_files f USING(source_id, path)
                WHERE b.source_id = ? AND b.path = ?
                """,
                (self.source_id, path),
            )
        ).first()
        if row is None:
            return None
        return FileMetadata(
            path=path,
            filename=row["filename"] or path.rsplit("/", 1)[-1],
            content_type=row["content_type"],
            content_hash=row["content_hash"],
            size=row["size"],
        )

    async def _read(self, path, offset=0, count=-1, limit=None):
        def read(conn):
            row = conn.execute(
                "SELECT id FROM datasette_files_blobs WHERE source_id = ? AND path = ?",
                (self.source_id, path),
            ).fetchone()
            if row is None:
                raise FileNotFoundError(path)
            with conn.blobopen(
                "datasette_files_blobs", "content", row[0], readonly=True
            ) as blob:
                if limit is not None and len(blob) > limit:
                    raise FileTooLarge.for_limit(limit)
                blob.seek(offset)
                return blob.read(count)

        return await self.db.execute_fn(read)

    async def read_file(self, path):
        return await self._read(path)

    async def read_bytes(self, path, num_bytes=2048):
        return await self._read(path, count=max(0, num_bytes))

    async def read_file_limited(self, path, max_bytes):
        return await self._read(path, limit=max_bytes)

    async def stream_file(self, path):
        # Release the BLOB handle and read transaction between network writes.
        offset = 0
        while chunk := await self._read(path, offset=offset, count=_CHUNK_SIZE):
            yield chunk
            offset += len(chunk)
            if len(chunk) < _CHUNK_SIZE:
                break


def _location(storage_type, config):
    """Detect changes to a live source without preventing credential rotation."""
    if storage_type == "filesystem" and config.get("root"):
        return storage_type, Path(config["root"]).resolve()
    if storage_type == "s3":
        return (
            storage_type,
            config.get("bucket"),
            config.get("prefix", "").rstrip("/"),
            config.get("endpoint_url"),
        )
    return (storage_type,)


def _register_sources(conn, definitions):
    """Assign stable source IDs. Never replace an existing source with live files."""
    conn.execute(_CREATE_BLOBS)
    rows = {
        row["slug"]: row
        for row in conn.execute("SELECT * FROM datasette_files_sources")
    }
    if not definitions:
        slug = "internal"
        suffix = 1
        while slug in rows:
            row = rows[slug]
            if row["storage_type"] == "sqlite" and json.loads(row["config"]).get(
                "_implicit"
            ):
                break
            suffix += 1
            slug = f"internal-{suffix}"
        definitions = {slug: {"storage": "sqlite", "config": {"_implicit": True}}}

    for slug, definition in definitions.items():
        storage_type = definition["storage"]
        config = definition.get("config", {})
        if slug in rows:
            old = rows[slug]
            old_config = json.loads(old["config"] or "{}")
            old_location = _location(old["storage_type"], old_config)
            if old["storage_type"] == storage_type == "sqlite" and old_config.get(
                "_implicit"
            ):
                config = {**config, "_implicit": True}
            if (
                old_location != _location(storage_type, config)
                and conn.execute(
                    """SELECT 1 FROM datasette_files WHERE source_id = ?
                       UNION ALL SELECT 1 FROM datasette_files_blobs WHERE source_id = ?
                       LIMIT 1""",
                    (old["id"], old["id"]),
                ).fetchone()
            ):
                raise ValueError(
                    f"Source {slug!r} already contains files. Use a new slug for the new storage."
                )
        conn.execute(
            """
            INSERT INTO datasette_files_sources (slug, storage_type, config)
            VALUES (?, ?, ?)
            ON CONFLICT(slug) DO UPDATE SET
                storage_type = excluded.storage_type, config = excluded.config
            """,
            (slug, storage_type, json.dumps(config)),
        )
    # Retain SQLite backends for reads after adding external storage.
    return [
        (row["id"], row["slug"], row["slug"] in definitions)
        for row in conn.execute("SELECT * FROM datasette_files_sources ORDER BY id")
        if row["slug"] in definitions or row["storage_type"] == "sqlite"
    ]


async def configure_sources(datasette, config, storage_types):
    db = datasette.get_internal_database()
    # Servers need a durable catalog even with external storage. Datasette Lite
    # deliberately keeps the entire demo in a temporary browser filesystem.
    temporary = db.is_temp_disk or db.is_memory or str(db.path) in ("", ":memory:")
    if temporary and sys.platform != "emscripten":
        logging.getLogger(__name__).warning(PERSISTENCE_REQUIRED)
        state = FilesState(writes_enabled=False, warning=PERSISTENCE_REQUIRED)
        datasette._files_state = state
        return state
    state = FilesState()
    definitions = config.get("sources") or {}
    for slug, definition in definitions.items():
        storage_type = definition.get("storage")
        if storage_type == "sqlite":
            storage = SQLiteStorage(db)
        elif storage_type in storage_types:
            storage = storage_types[storage_type]()
        else:
            raise ValueError(
                f"Unknown storage type {storage_type!r} for source {slug!r}. "
                f"Available: {list(storage_types)}"
            )
        await storage.configure(definition.get("config", {}), get_secret=None)
        state.sources[slug] = storage

    def register(conn):
        for source_id, slug, active in _register_sources(conn, definitions):
            if slug not in state.sources:
                state.sources[slug] = SQLiteStorage(db)
            storage = state.sources[slug]
            if isinstance(storage, SQLiteStorage):
                storage.source_id = source_id
                if not active:
                    storage.capabilities.can_upload = False
            if storage.capabilities.can_upload:
                state.uploadable.append(slug)
            state.source_meta[slug] = {
                "slug": slug,
                "storage_type": storage.storage_type,
                "source_id": source_id,
                "capabilities": storage.capabilities,
            }
        if "default_source" in config:
            default = config["default_source"]
            if default not in state.uploadable:
                raise ValueError(
                    f"default_source {default!r} is not a configured writable source"
                )
            state.default_source = default
        elif len(state.uploadable) == 1:
            state.default_source = state.uploadable[0]

    await db.execute_write_fn(register)

    if not state.uploadable:
        state.warning = "No writable file source is configured. Uploads are disabled."
        logging.getLogger(__name__).warning(state.warning)
    datasette._files_state = state
    return state
