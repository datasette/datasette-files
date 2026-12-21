import asyncio
import csv
from datetime import datetime, timezone
from functools import wraps
import hashlib
import io
import json
from pathlib import Path
import sqlite_utils
import string
from dataclasses import dataclass
from html import escape
from datasette import hookimpl, Response, NotFound, Forbidden
from datasette.column_types import ColumnType, SQLiteType
from datasette.utils import await_me_maybe
from markupsafe import Markup
from . import hookspecs
from .base import (
    DEFAULT_THUMBNAIL_CONCURRENCY,
    DEFAULT_THUMBNAIL_MAX_PIXELS,
    DEFAULT_THUMBNAIL_MAX_SOURCE_BYTES,
    DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES,
    DEFAULT_THUMBNAIL_TIMEOUT_SECONDS,
    FileTooLarge,
    StorageCapabilities as StorageCapabilities,
    ThumbnailGenerationError,
)
from .bulk_move import bulk_move
from .create_rows import rows_api
from .filesystem import FilesystemStorage

from .folders import (
    FileResource as FileResource,
    FileFolderResource as FileFolderResource,
    FileSourceResource as FileSourceResource,
    files_permission_resources_sql as files_permission_resources_sql,
    register_actions as register_actions,
    migrate_folders,
)
from .library import (
    FILE_ID_RE as _FILE_ID_RE,
    can_file,
    file_metadata,
    file_move,
    file_record as _get_file_record,
    files_index,
    folder_context,
    folder_mutation,
    folders_json,
    has_library_access,
    mapped_table_target,
    require_view,
    search_files,
    source_files,
    error as _error,
    post_only,
    move_origin,
    json_body,
)
from .metadata import ensure_metadata_schema
from .references import file_references
from .row_mappings import ensure_row_mappings
from .storage import PERSISTENCE_REQUIRED, SQLiteStorage, configure_sources
from .uploads import (
    create_file as create_file,
    upload_complete,
    upload_content,
    upload_page,
    upload_prepare,
)

# Cached "failed" thumbnail outcomes (read errors, generator crashes, timeouts)
# are retried after this many seconds; "skipped" outcomes are policy decisions
# and persist until the policy cache key changes.
_THUMBNAIL_FAILURE_RETRY_SECONDS = 300

# Built-in storage types (always available, no plugin needed)
BUILT_IN_STORAGE_TYPES = {"filesystem": FilesystemStorage, "sqlite": SQLiteStorage}


@dataclass
class ThumbnailSettings:
    max_source_bytes: int = DEFAULT_THUMBNAIL_MAX_SOURCE_BYTES
    max_pixels: int = DEFAULT_THUMBNAIL_MAX_PIXELS
    concurrency: int = DEFAULT_THUMBNAIL_CONCURRENCY
    timeout_seconds: float = DEFAULT_THUMBNAIL_TIMEOUT_SECONDS
    memory_limit_bytes: int = DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES
    eager: bool = True


@dataclass
class _ThumbnailState:
    """Per-instance thumbnail policy and concurrency limiter."""

    settings: ThumbnailSettings
    semaphore: asyncio.Semaphore
    generators: tuple = ()


# In-flight eager generation tasks, referenced so they are not garbage collected
_eager_thumbnail_tasks: set = set()


def _schedule_eager_thumbnail(datasette, file_id, row):
    """Generate a thumbnail in the background, without delaying the caller."""
    task = asyncio.create_task(_get_or_generate_thumbnail(datasette, file_id, row))
    _eager_thumbnail_tasks.add(task)

    def _done(task):
        _eager_thumbnail_tasks.discard(task)
        if not task.cancelled():
            task.exception()  # Thumbnail failures are never fatal to uploads

    task.add_done_callback(_done)


async def _drain_eager_thumbnails():
    """Wait for all in-flight eager generation to finish (used by tests)."""
    while _eager_thumbnail_tasks:
        await asyncio.wait(list(_eager_thumbnail_tasks))


def _thumbnail_state(datasette) -> _ThumbnailState:
    """Return this instance's thumbnail state, creating it on first use."""
    state = getattr(datasette, "_datasette_files_thumbnail_state", None)
    if state is None:
        config = datasette.plugin_config("datasette-files") or {}
        settings = _thumbnail_settings_from_config(config)
        state = _ThumbnailState(settings, asyncio.Semaphore(settings.concurrency))
        datasette._datasette_files_thumbnail_state = state
    return state


def _positive_number(config, key, default, converter):
    value = converter(config.get(key, default))
    if value <= 0:
        raise ValueError(f"{key} must be greater than zero")
    return value


def _thumbnail_settings_from_config(config):
    eager = config.get("thumbnail_eager", True)
    if isinstance(eager, str):
        eager = eager.lower() not in {"0", "false", "no", "off"}
    return ThumbnailSettings(
        max_source_bytes=_positive_number(
            config,
            "thumbnail_max_source_bytes",
            DEFAULT_THUMBNAIL_MAX_SOURCE_BYTES,
            int,
        ),
        max_pixels=_positive_number(
            config, "thumbnail_max_pixels", DEFAULT_THUMBNAIL_MAX_PIXELS, int
        ),
        concurrency=_positive_number(
            config,
            "thumbnail_concurrency",
            DEFAULT_THUMBNAIL_CONCURRENCY,
            int,
        ),
        timeout_seconds=_positive_number(
            config,
            "thumbnail_timeout_seconds",
            DEFAULT_THUMBNAIL_TIMEOUT_SECONDS,
            float,
        ),
        memory_limit_bytes=_positive_number(
            config,
            "thumbnail_process_memory_limit_bytes",
            DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES,
            int,
        ),
        eager=bool(eager),
    )


def _thumbnail_cache_key(settings, generators):
    generators = [
        [generator.name, str(getattr(generator, "version", "1"))]
        for generator in generators
    ]
    policy = {
        "max_source_bytes": settings.max_source_bytes,
        "max_pixels": settings.max_pixels,
        "timeout_seconds": settings.timeout_seconds,
        "memory_limit_bytes": settings.memory_limit_bytes,
        "generators": generators,
    }
    return hashlib.sha256(
        json.dumps(policy, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


# --- SVG file-type icon generation ---

_FILE_ICON_STYLES = {
    "CSV": {
        "badge": "#2E7D32",
        "bg": "#EEF7EE",
        "stroke": "#7AB87E",
        "fold": "#C4E0C5",
    },
    "PDF": {
        "badge": "#E05050",
        "bg": "#FDF0EE",
        "stroke": "#D4837A",
        "fold": "#F5C4C0",
    },
    "JSON": {
        "badge": "#F59E0B",
        "bg": "#FFFBEB",
        "stroke": "#D4A34A",
        "fold": "#FDE68A",
    },
    "GEOJSON": {
        "badge": "#F59E0B",
        "bg": "#FFFBEB",
        "stroke": "#D4A34A",
        "fold": "#FDE68A",
    },
    "XLS": {
        "badge": "#1D6F42",
        "bg": "#EDF5F0",
        "stroke": "#6DA88A",
        "fold": "#B7DAC5",
    },
    "XLSX": {
        "badge": "#1D6F42",
        "bg": "#EDF5F0",
        "stroke": "#6DA88A",
        "fold": "#B7DAC5",
    },
    "DOC": {
        "badge": "#2B579A",
        "bg": "#EEF1F7",
        "stroke": "#7B8FB8",
        "fold": "#BDC9E0",
    },
    "DOCX": {
        "badge": "#2B579A",
        "bg": "#EEF1F7",
        "stroke": "#7B8FB8",
        "fold": "#BDC9E0",
    },
    "ZIP": {
        "badge": "#7C3AED",
        "bg": "#F3EEFF",
        "stroke": "#A78BDB",
        "fold": "#D4BFFA",
    },
    "GZ": {"badge": "#7C3AED", "bg": "#F3EEFF", "stroke": "#A78BDB", "fold": "#D4BFFA"},
    "TAR": {
        "badge": "#7C3AED",
        "bg": "#F3EEFF",
        "stroke": "#A78BDB",
        "fold": "#D4BFFA",
    },
    "BZ2": {
        "badge": "#7C3AED",
        "bg": "#F3EEFF",
        "stroke": "#A78BDB",
        "fold": "#D4BFFA",
    },
    "7Z": {"badge": "#7C3AED", "bg": "#F3EEFF", "stroke": "#A78BDB", "fold": "#D4BFFA"},
    "RAR": {
        "badge": "#7C3AED",
        "bg": "#F3EEFF",
        "stroke": "#A78BDB",
        "fold": "#D4BFFA",
    },
    "MP4": {
        "badge": "#DC2626",
        "bg": "#FEF2F2",
        "stroke": "#D48A8A",
        "fold": "#FECACA",
    },
    "MOV": {
        "badge": "#DC2626",
        "bg": "#FEF2F2",
        "stroke": "#D48A8A",
        "fold": "#FECACA",
    },
    "AVI": {
        "badge": "#DC2626",
        "bg": "#FEF2F2",
        "stroke": "#D48A8A",
        "fold": "#FECACA",
    },
    "MKV": {
        "badge": "#DC2626",
        "bg": "#FEF2F2",
        "stroke": "#D48A8A",
        "fold": "#FECACA",
    },
    "WEBM": {
        "badge": "#DC2626",
        "bg": "#FEF2F2",
        "stroke": "#D48A8A",
        "fold": "#FECACA",
    },
    "MP3": {
        "badge": "#9333EA",
        "bg": "#FAF5FF",
        "stroke": "#B48AD8",
        "fold": "#DDD6FE",
    },
    "WAV": {
        "badge": "#9333EA",
        "bg": "#FAF5FF",
        "stroke": "#B48AD8",
        "fold": "#DDD6FE",
    },
    "OGG": {
        "badge": "#9333EA",
        "bg": "#FAF5FF",
        "stroke": "#B48AD8",
        "fold": "#DDD6FE",
    },
    "FLAC": {
        "badge": "#9333EA",
        "bg": "#FAF5FF",
        "stroke": "#B48AD8",
        "fold": "#DDD6FE",
    },
    "M4A": {
        "badge": "#9333EA",
        "bg": "#FAF5FF",
        "stroke": "#B48AD8",
        "fold": "#DDD6FE",
    },
}
_TEXT_EXTS = {"TXT", "MD", "RST"}
_TEXT_STYLE = {
    "badge": "#6B7280",
    "bg": "#F3F4F6",
    "stroke": "#9CA3AF",
    "fold": "#D1D5DB",
}
_DEFAULT_STYLE = {
    "badge": "#6B7280",
    "bg": "#F9FAFB",
    "stroke": "#9CA3AF",
    "fold": "#E5E7EB",
}

_SVG_ICON_TEMPLATE = '<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200" viewBox="-2 -2 410 310"><rect x="4" y="4" width="400" height="300" rx="12" fill="#00000008"/><path d="M0,12 Q0,0 12,0 L340,0 L400,60 L400,288 Q400,300 388,300 L12,300 Q0,300 0,288 Z" fill="{bg}" stroke="{stroke}" stroke-width="2"/><path d="M340,0 L340,48 Q340,60 352,60 L400,60" fill="{fold}" stroke="{stroke}" stroke-width="2"/><rect x="100" y="110" width="200" height="80" rx="10" fill="{badge}"/><text x="200" y="150" text-anchor="middle" font-family="system-ui,sans-serif" font-size="36" font-weight="500" fill="#FFFFFF" dominant-baseline="central">{label}</text></svg>'


def _generate_file_icon_svg(filename: str, content_type: str) -> str:
    ext = filename.rsplit(".", 1)[-1].upper() if "." in filename else "?"
    if content_type == "text/csv":
        ext = "CSV"
    elif content_type == "application/pdf":
        ext = "PDF"
    elif content_type == "application/json":
        ext = "JSON"

    style = _FILE_ICON_STYLES.get(ext)
    if not style:
        if ext in _TEXT_EXTS or (content_type and content_type.startswith("text/")):
            style = _TEXT_STYLE
        else:
            style = _DEFAULT_STYLE
    return _SVG_ICON_TEMPLATE.format(label=escape(ext), **style)


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS datasette_files_sources (
    id INTEGER PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    storage_type TEXT NOT NULL,
    label TEXT,
    config TEXT DEFAULT '{}',
    last_sync_token TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS datasette_files (
    id TEXT PRIMARY KEY,
    source_id INTEGER NOT NULL REFERENCES datasette_files_sources(id),
    path TEXT NOT NULL,
    filename TEXT NOT NULL,
    content_type TEXT,
    content_hash TEXT,
    size INTEGER,
    width INTEGER,
    height INTEGER,
    uploaded_by TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    metadata TEXT DEFAULT '{}',
    search_text TEXT DEFAULT '',
    metadata_text TEXT NOT NULL DEFAULT '',
    batch_id TEXT,
    UNIQUE(source_id, path)
);

CREATE TABLE IF NOT EXISTS _datasette_files_imports (
    id INTEGER PRIMARY KEY,
    file_id TEXT NOT NULL,
    import_type TEXT NOT NULL DEFAULT 'csv',
    database_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    row_count INTEGER NOT NULL DEFAULT 0,
    total_size INTEGER NOT NULL DEFAULT 0,
    bytes_read INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    started_at TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at TEXT,
    actor_id TEXT
);

CREATE TABLE IF NOT EXISTS datasette_files_thumbnails (
    file_id TEXT PRIMARY KEY,
    thumbnail BLOB NOT NULL,
    content_type TEXT NOT NULL DEFAULT 'image/png',
    width INTEGER,
    height INTEGER,
    generator TEXT,
    cache_key TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS datasette_files_thumbnail_failures (
    file_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    generator TEXT,
    cache_key TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""

FTS_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS datasette_files_fts USING fts5(
    id UNINDEXED,
    filename,
    content_type,
    search_text,
    metadata_text,
    content='datasette_files',
    content_rowid='rowid'
);
"""

FTS_TRIGGERS_SQL = """
CREATE TRIGGER IF NOT EXISTS datasette_files_ai AFTER INSERT ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text, metadata_text)
    VALUES (new.rowid, new.id, new.filename, new.content_type, new.search_text, new.metadata_text);
END;

CREATE TRIGGER IF NOT EXISTS datasette_files_ad AFTER DELETE ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(datasette_files_fts, rowid, id, filename, content_type, search_text, metadata_text)
    VALUES ('delete', old.rowid, old.id, old.filename, old.content_type, old.search_text, old.metadata_text);
END;

CREATE TRIGGER IF NOT EXISTS datasette_files_au AFTER UPDATE ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(datasette_files_fts, rowid, id, filename, content_type, search_text, metadata_text)
    VALUES ('delete', old.rowid, old.id, old.filename, old.content_type, old.search_text, old.metadata_text);
    INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text, metadata_text)
    VALUES (new.rowid, new.id, new.filename, new.content_type, new.search_text, new.metadata_text);
END;
"""


class FileColumnType(ColumnType):
    name = "file"
    description = "Link to a file"
    sqlite_types = (SQLiteType.TEXT,)

    async def render_cell(self, value, column, table, database, datasette, request):
        return _render_file_cell(datasette, value, column, table)


@hookimpl
def register_column_types():
    return [FileColumnType]


# --- Startup ---


async def _ensure_column(db, table, column, definition):
    """Add a column to an existing table if it is missing (migration helper)."""
    columns = (await db.execute(f"PRAGMA table_info({table})")).rows
    if column not in {row["name"] for row in columns}:
        await db.execute_write(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


@hookimpl
def startup(datasette):
    async def inner():
        db = datasette.get_internal_database()
        await db.execute_write_script(CREATE_SQL)

        # Migrate pre-existing databases
        await db.execute_write_fn(ensure_row_mappings)
        await _ensure_column(db, "datasette_files", "search_text", "TEXT DEFAULT ''")
        await _ensure_column(db, "datasette_files", "batch_id", "TEXT")
        await db.execute_write(
            "CREATE INDEX IF NOT EXISTS datasette_files_batch ON datasette_files(batch_id) WHERE batch_id IS NOT NULL"
        )
        await _ensure_column(db, "datasette_files_thumbnails", "cache_key", "TEXT")

        # Collect storage types from plugins
        storage_types = dict(BUILT_IN_STORAGE_TYPES)
        for hook in pm.hook.register_files_storage_types(datasette=datasette):
            result = await await_me_maybe(hook)
            if result:
                for cls in result:
                    storage_types[cls.storage_type] = cls

        # Read source definitions from plugin config
        config = datasette.plugin_config("datasette-files") or {}
        settings = _thumbnail_settings_from_config(config)
        datasette._datasette_files_thumbnail_state = _ThumbnailState(
            settings, asyncio.Semaphore(settings.concurrency)
        )
        columns = (await db.execute("PRAGMA table_info(datasette_files)")).rows
        legacy_ids = []
        if "folder_id" not in {row["name"] for row in columns}:
            legacy_ids = [
                r[0]
                for r in (
                    await db.execute("SELECT id FROM datasette_files_sources")
                ).rows
            ]
        await configure_sources(datasette, config, storage_types)
        await migrate_folders(datasette, legacy_source_ids=legacy_ids)
        await ensure_metadata_schema(datasette)

        # Drop and recreate FTS table + triggers to ensure schema matches
        # (safe because FTS is a secondary index rebuilt from content table)
        await db.execute_write_script("""
            DROP TRIGGER IF EXISTS datasette_files_ai;
            DROP TRIGGER IF EXISTS datasette_files_ad;
            DROP TRIGGER IF EXISTS datasette_files_au;
            DROP TABLE IF EXISTS datasette_files_fts;
            """)
        await db.execute_write_script(FTS_SQL)
        await db.execute_write_script(FTS_TRIGGERS_SQL)

        # Backfill FTS from content table
        await db.execute_write("""
            INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text, metadata_text)
            SELECT rowid, id, filename, content_type, search_text, metadata_text FROM datasette_files
            """)

        generators = []
        for hook in pm.hook.register_thumbnail_generators(datasette=datasette):
            generators.extend(await await_me_maybe(hook) or [])
        _thumbnail_state(datasette).generators = tuple(generators)

        # Adopt thumbnails from databases created before cache keys existed.
        # They were valid when generated; regenerating them under the current
        # limits could permanently replace working thumbnails with icons.
        await db.execute_write(
            "UPDATE datasette_files_thumbnails SET cache_key = ? WHERE cache_key IS NULL",
            [_thumbnail_cache_key(settings, generators)],
        )

    return inner


# --- Route handlers ---


_ALNUM = set(string.ascii_letters + string.digits)


def _ext_from_content_type(content_type: str) -> str:
    """Return a file extension (without dot) for common content types, or ''."""
    return {
        "image/jpeg": "jpg",
        "image/png": "png",
        "image/gif": "gif",
        "image/webp": "webp",
        "image/svg+xml": "svg",
        "image/bmp": "bmp",
        "image/tiff": "tiff",
        "text/plain": "txt",
        "text/html": "html",
        "text/css": "css",
        "text/csv": "csv",
        "text/tab-separated-values": "tsv",
        "application/pdf": "pdf",
        "application/json": "json",
        "application/zip": "zip",
        "application/gzip": "gz",
        "application/xml": "xml",
        "text/xml": "xml",
    }.get(content_type, "dat")


def _safe_download_filename(filename: str, content_type: str = "") -> str:
    """Sanitize filename for Content-Disposition: only a-zA-Z0-9 plus .ext."""
    if "." in filename:
        name, ext = filename.rsplit(".", 1)
        ext = "".join(c for c in ext if c in _ALNUM)
    else:
        name = filename
        ext = ""
    name = "".join(c for c in name if c in _ALNUM)
    if not name:
        name = "download"
    if not ext and content_type:
        ext = _ext_from_content_type(content_type)
    return f"{name}.{ext}" if ext else name


def _etag_for_bytes(content: bytes) -> str:
    return f'"{hashlib.md5(content).hexdigest()}"'


def _response_with_etag(request, body: bytes, content_type: str):
    etag = _etag_for_bytes(body)
    headers = {"ETag": etag, "Cache-Control": "private, no-cache"}
    if request.headers.get("if-none-match") == etag:
        return Response(body=b"", status=304, headers=headers)
    return Response(body=body, content_type=content_type, headers=headers)


async def file_delete(request, datasette):
    """POST /-/files/{file_id}/-/delete - delete a file."""
    if request.method != "POST":
        return post_only()
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    source_slug = row["source_slug"]

    if not await can_file(datasette, request.actor, row, "files-delete"):
        raise Forbidden("Permission denied: files-delete")

    if source_slug not in datasette._files_state.sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = datasette._files_state.sources[source_slug]

    if not storage.capabilities.can_delete:
        return _error("This storage backend does not support deletion")

    def remove(conn):
        if not conn.execute(
            "DELETE FROM datasette_files WHERE id = ? AND folder_id = ?",
            [file_id, row["folder_id"]],
        ).rowcount:
            return False
        if isinstance(storage, SQLiteStorage):
            storage.delete_in_transaction(conn, row["path"])
        conn.execute(
            "DELETE FROM datasette_files_thumbnails WHERE file_id = ?", [file_id]
        )
        conn.execute(
            "DELETE FROM datasette_files_thumbnail_failures WHERE file_id = ?",
            [file_id],
        )
        return True

    db = datasette.get_internal_database()
    async with datasette._files_state.file_lock(file_id):
        if not isinstance(storage, SQLiteStorage):
            current = await _get_file_record(datasette, file_id)
            if not current or current["folder_id"] != row["folder_id"]:
                return _error("The file has moved or been deleted.", 409)
            await storage.delete_file(row["path"])
        if not await db.execute_write_fn(remove):
            return _error("The file has moved or been deleted.", 409)
    return Response.json({"ok": True})


async def file_update(request, datasette):
    """POST /-/files/{file_id}/-/update - update file metadata."""
    if request.method != "POST":
        return post_only()
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    if not await can_file(datasette, request.actor, row, "files-edit"):
        raise Forbidden("Permission denied: files-edit")

    body = await json_body(request)
    if body is None:
        return _error("Invalid JSON")

    update = body.get("update")
    if not update or not isinstance(update, dict):
        return _error("update object is required")

    # Only allow editing search_text for now
    allowed_fields = {"search_text"}
    invalid_fields = set(update.keys()) - allowed_fields
    if invalid_fields:
        return _error(f"Cannot update fields: {', '.join(sorted(invalid_fields))}")

    db = datasette.get_internal_database()
    if not isinstance(update["search_text"], str):
        return _error("search_text must be a string")
    updated = await db.execute_write(
        "UPDATE datasette_files SET search_text = ? WHERE id = ? AND folder_id = ?",
        [update["search_text"], file_id, row["folder_id"]],
    )
    if not updated.rowcount:
        return _error("The file has moved or been deleted.", 409)

    # Re-fetch updated record
    row = await _get_file_record(datasette, file_id)

    return Response.json(
        {
            "ok": True,
            "file": (
                await file_metadata(datasette, request.actor, row)
                if row and await can_file(datasette, request.actor, row)
                else {"id": file_id}
            ),
        }
    )


def _parse_created_at(value):
    """Parse stored timestamps into UTC-aware datetimes.

    Accepts SQLite's default ``YYYY-MM-DD HH:MM:SS`` format plus common
    ISO 8601 variants such as ``T`` separators, fractional seconds, and
    explicit offsets.
    """
    if isinstance(value, datetime):
        dt = value
    else:
        normalized = value.replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError:
            dt = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class File:
    """Represents a file managed by datasette-files.

    Returned by :func:`get_file`. Provides metadata attributes and methods
    for reading file content.
    """

    def __init__(self, row, storage):
        self.id = row["id"]
        self.filename = row["filename"]
        self.content_type = row["content_type"]
        self.size = row["size"]
        self.source_slug = row["source_slug"]
        self.folder_id = dict(row).get("folder_id")
        self.owner_id = row["owner_id"]
        self.uploaded_by = row["uploaded_by"]
        self.created_at = _parse_created_at(row["created_at"])
        self.metadata = json.loads(row["metadata"] or "{}")
        self._storage = storage
        self._path = row["path"]

    async def read(self, max_bytes=None):
        """Read file content as bytes.

        Args:
            max_bytes: If set, read at most this many bytes from the start
                of the file. Useful to avoid loading very large files into
                memory.

        Returns:
            The file content as bytes.
        """
        if max_bytes is not None:
            return await self._storage.read_bytes(self._path, max_bytes)
        return await self._storage.read_file(self._path)

    def open(self):
        """Open the file for streaming reads.

        Returns an async context manager that yields an async iterator
        of bytes chunks::

            async with file.open() as stream:
                async for chunk in stream:
                    process(chunk)
        """
        return _FileStream(self._storage, self._path)


class _FileStream:
    def __init__(self, storage, path):
        self._storage = storage
        self._path = path
        self._iterator = None

    async def __aenter__(self):
        self._iterator = self._storage.stream_file(self._path)
        return self

    async def __aexit__(self, *exc):
        if self._iterator and hasattr(self._iterator, "aclose"):
            await self._iterator.aclose()

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._iterator is None:
            raise StopAsyncIteration
        return await self._iterator.__anext__()


async def get_file(datasette, file_id):
    """Look up a file by its ID and return a :class:`File` object.

    Args:
        datasette: The Datasette instance.
        file_id: The file ID (e.g. ``"df-01j5a3b4c5d6e7f8g9h0jkmnpq"``).

    Returns:
        A :class:`File` object, or ``None`` if the file was not found.
    """
    row = await _get_file_record(datasette, file_id)
    if row is None:
        return None
    source_slug = row["source_slug"]
    if source_slug not in datasette._files_state.sources:
        return None
    return File(row, datasette._files_state.sources[source_slug])


async def get_file_for_actor(datasette, *, actor, file_id):
    """Return an authorized File, or None for an unknown or inaccessible ID."""
    if not hasattr(datasette, "_files_state"):
        await datasette.invoke_startup()
    row = await _get_file_record(datasette, file_id)
    if row is None or not await can_file(datasette, actor, row):
        return None
    storage = datasette._files_state.sources.get(row["source_slug"])
    if storage:
        return File(await file_metadata(datasette, actor, row), storage)


async def file_info(request, datasette):
    """GET /-/files/{file_id} - HTML info page about a file."""
    if request.method != "GET":
        return Response.text("Method not allowed", status=405, headers={"Allow": "GET"})

    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    file_dict = await file_metadata(datasette, request.actor, row)

    source_slug = row["source_slug"]
    preview_bytes = b""
    if source_slug in datasette._files_state.sources:
        try:
            preview_bytes = await datasette._files_state.sources[
                source_slug
            ].read_bytes(row["path"])
        except Exception:
            pass

    # Collect file actions from plugins
    async def get_file_actions():
        links = []
        for hook in pm.hook.file_actions(
            datasette=datasette,
            actor=request.actor,
            file=file_dict,
            preview_bytes=preview_bytes,
        ):
            extra_links = await await_me_maybe(hook)
            if extra_links:
                links.extend(extra_links)
        return links

    return Response.html(
        await datasette.render_template(
            "file_info.html",
            {
                "file": file_dict,
                "file_actions": get_file_actions,
                **await folder_context(datasette, request.actor),
                "can_move": await can_file(datasette, request.actor, row, "files-move"),
                "expected_folder_id": move_origin(datasette, row, file_dict),
                "storage_type": datasette._files_state.source_meta.get(
                    source_slug, {}
                ).get("storage_type"),
            },
            request=request,
        )
    )


async def file_json(request, datasette):
    """GET /-/files/{file_id}.json - file metadata as JSON."""
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    metadata = await file_metadata(datasette, request.actor, row)
    if "folder_id" not in metadata and await can_file(
        datasette, request.actor, row, "files-move"
    ):
        metadata["expected_folder_id"] = move_origin(datasette, row, metadata)
    return Response.json(metadata)


class _StreamingFileResponse:
    """ASGI response that streams file content in chunks via storage.stream_file()."""

    def __init__(self, storage, path, content_type, filename, size=None):
        self.storage = storage
        self.path = path
        self.content_type = content_type
        self.filename = filename
        self.size = size

    async def asgi_send(self, send):
        disposition = f'attachment; filename="{_safe_download_filename(self.filename, self.content_type)}"'
        headers = {
            "content-type": self.content_type,
            "content-disposition": disposition,
            "cache-control": "private, no-store",
            "x-content-type-options": "nosniff",
        }
        if self.size is not None:
            headers["content-length"] = str(self.size)
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    [k.encode("latin1"), v.encode("latin1")] for k, v in headers.items()
                ],
            }
        )
        async for chunk in self.storage.stream_file(self.path):
            await send({"type": "http.response.body", "body": chunk, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})


async def file_thumbnail(request, datasette):
    """GET /-/files/{file_id}/thumbnail - return thumbnail or file-type icon."""
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    content_type = row["content_type"] or ""

    result = await _get_or_generate_thumbnail(datasette, file_id, row)
    if result:
        return _response_with_etag(request, result.thumb_bytes, result.content_type)

    # For non-image files (or if generation failed), return SVG icon
    svg = _generate_file_icon_svg(row["filename"], content_type).encode("utf-8")
    return _response_with_etag(request, svg, "image/svg+xml")


async def _get_or_generate_thumbnail(datasette, file_id, row):
    """Return ThumbnailResult or None. Checks cache, generates on miss."""
    from .base import ThumbnailResult

    db = datasette.get_internal_database()
    state = _thumbnail_state(datasette)
    settings = state.settings
    generators = state.generators
    cache_key = _thumbnail_cache_key(settings, generators)

    async def cache_state():
        """Return (hit, result): (True, ThumbnailResult) for a cached thumbnail,
        (True, None) for a cached failure, (False, None) on a miss."""
        rows = (
            await db.execute(
                """
                SELECT 'thumbnail' AS kind, thumbnail, content_type, width, height,
                       cache_key, NULL AS status, NULL AS age_seconds
                FROM datasette_files_thumbnails WHERE file_id = :file_id
                UNION ALL
                SELECT 'failure', NULL, NULL, NULL, NULL, cache_key, status,
                       (julianday('now') - julianday(created_at)) * 86400
                FROM datasette_files_thumbnail_failures WHERE file_id = :file_id
                """,
                {"file_id": file_id},
            )
        ).rows
        for cached in rows:
            if cached["kind"] == "thumbnail":
                if cached["cache_key"] == cache_key:
                    return True, ThumbnailResult(
                        thumb_bytes=cached["thumbnail"],
                        content_type=cached["content_type"],
                        width=cached["width"],
                        height=cached["height"],
                    )
                await db.execute_write(
                    "DELETE FROM datasette_files_thumbnails WHERE file_id = ?",
                    [file_id],
                )
            else:
                retryable = cached["status"] == "failed" and (
                    cached["age_seconds"] is None
                    or cached["age_seconds"] > _THUMBNAIL_FAILURE_RETRY_SECONDS
                )
                if cached["cache_key"] == cache_key and not retryable:
                    return True, None
                await db.execute_write(
                    "DELETE FROM datasette_files_thumbnail_failures WHERE file_id = ?",
                    [file_id],
                )
        return False, None

    async def cache_failure(status, reason, generator=None):
        await db.execute_write(
            """INSERT OR REPLACE INTO datasette_files_thumbnail_failures
               (file_id, status, reason, generator, cache_key, created_at)
                   SELECT ?, ?, ?, ?, ?, datetime('now')
                   WHERE EXISTS (SELECT 1 FROM datasette_files WHERE id = ?)""",
            [file_id, status, reason, generator, cache_key, file_id],
        )

    hit, cached_result = await cache_state()
    if hit:
        return cached_result

    content_type = row["content_type"] or ""
    filename = row["filename"]
    source_slug = row["source_slug"]

    if source_slug not in datasette._files_state.sources:
        # A missing source is a configuration state, not a property of the file:
        # detecting it costs nothing and it may come back, so never cache it.
        return None

    storage = datasette._files_state.sources[source_slug]

    matching_generators = []
    for generator in generators:
        try:
            if await asyncio.wait_for(
                generator.can_generate(content_type, filename),
                timeout=settings.timeout_seconds,
            ):
                matching_generators.append(generator)
        except Exception:
            continue

    if not matching_generators:
        await cache_failure("skipped", "unsupported")
        return None

    if row["size"] is not None and row["size"] > settings.max_source_bytes:
        await cache_failure("skipped", "too_large")
        return None

    async with state.semaphore:
        # A concurrent request for this file may have populated a cache while this
        # request was waiting for the single generation slot.
        hit, cached_result = await cache_state()
        if hit:
            return cached_result

        try:
            file_bytes = await storage.read_file_limited(
                row["path"], settings.max_source_bytes
            )
        except FileTooLarge:
            await cache_failure("skipped", "too_large")
            return None
        except Exception:
            await cache_failure("failed", "read_failed")
            return None

        last_reason = "generation_failed"
        last_skipped = False
        last_generator = None
        for generator in matching_generators:
            last_generator = generator.name
            try:
                result = await asyncio.wait_for(
                    generator.generate(
                        file_bytes,
                        content_type,
                        filename,
                        max_width=200,
                        max_height=200,
                    ),
                    timeout=settings.timeout_seconds,
                )
                if result:
                    await db.execute_write(
                        """INSERT OR REPLACE INTO datasette_files_thumbnails
                           (file_id, thumbnail, content_type, width, height, generator, cache_key)
                           SELECT ?, ?, ?, ?, ?, ?, ?
                           WHERE EXISTS (SELECT 1 FROM datasette_files WHERE id = ?)""",
                        [
                            file_id,
                            result.thumb_bytes,
                            result.content_type,
                            result.width,
                            result.height,
                            generator.name,
                            cache_key,
                            file_id,
                        ],
                    )
                    await db.execute_write(
                        "DELETE FROM datasette_files_thumbnail_failures WHERE file_id = ?",
                        [file_id],
                    )
                    return result
            except asyncio.TimeoutError:
                last_reason = "timeout"
                last_skipped = False
            except ThumbnailGenerationError as ex:
                last_reason = ex.reason
                last_skipped = ex.skipped
            except Exception:
                last_reason = "generation_failed"
                last_skipped = False

        await cache_failure(
            "skipped" if last_skipped else "failed", last_reason, last_generator
        )

    return None


async def file_download(request, datasette):
    """GET /-/files/{file_id}/download - download the file."""
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    source_slug = row["source_slug"]
    if source_slug not in datasette._files_state.sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = datasette._files_state.sources[source_slug]

    # If the storage can generate signed URLs, redirect
    if storage.capabilities.can_generate_signed_urls:
        url = await storage.download_url(row["path"])
        return Response.redirect(url, status=302)

    # Stream the file content without loading it all into memory
    content_type = row["content_type"] or "application/octet-stream"
    return _StreamingFileResponse(
        storage=storage,
        path=row["path"],
        content_type=content_type,
        filename=row["filename"],
        size=row["size"],
    )


async def batch_json(request, datasette):
    """GET /-/files/batch.json?id=df-abc&id=df-def - bulk file metadata."""
    ids = request.args.getlist("id")
    # Filter to valid file IDs only
    ids = [i for i in ids if _FILE_ID_RE.match(i)]
    if not ids:
        return Response.json({"files": {}})

    allowed = await datasette.allowed_resources_sql(
        action="files-view", actor=request.actor
    )
    params = {f"df_id_{i}": fid for i, fid in enumerate(ids)}
    placeholders = ",".join(":" + key for key in params)
    db = datasette.get_internal_database()
    rows = (
        await db.execute(
            f"""
        SELECT f.id, f.filename, f.content_type, f.size, f.width, f.height
        FROM datasette_files f
        JOIN ({allowed.sql}) a ON a.parent = f.folder_id AND a.child = f.id
        WHERE f.id IN ({placeholders})
        """,
            {**allowed.params, **params},
        )
    ).rows
    files = {}
    for row in rows:
        file_id = row["id"]
        files[file_id] = {
            "id": file_id,
            "filename": row["filename"],
            "content_type": row["content_type"],
            "size": row["size"],
            "width": row["width"],
            "height": row["height"],
            "download_url": datasette.urls.path(f"/-/files/{file_id}/download"),
            "thumbnail_url": datasette.urls.path(f"/-/files/{file_id}/thumbnail"),
            "info_url": datasette.urls.path(f"/-/files/{file_id}"),
        }

    return Response.json({"files": files})


async def sources_json(request, datasette):
    """GET /-/files/sources.json - list all configured sources."""
    sources = []
    for slug, meta in datasette._files_state.source_meta.items():
        caps = meta["capabilities"]
        sources.append(
            {
                "slug": slug,
                "storage_type": meta["storage_type"],
                "capabilities": {
                    "can_upload": caps.can_upload,
                    "can_delete": caps.can_delete,
                    "can_list": caps.can_list,
                    "can_generate_signed_urls": caps.can_generate_signed_urls,
                    "requires_proxy_download": caps.requires_proxy_download,
                },
            }
        )
    return Response.json({"sources": sources})


def _guard_writes(view):
    # Check before reading upload bodies or starting background jobs. Even
    # row previews can persist metadata and update the search index.
    @wraps(view)
    async def guarded(request, datasette):
        if request.method == "POST" and not datasette._files_state.writes_enabled:
            return Response.json(
                {
                    "ok": False,
                    "error": PERSISTENCE_REQUIRED,
                    "errors": [PERSISTENCE_REQUIRED],
                },
                status=503,
            )
        return await view(request, datasette)

    return guarded


@hookimpl
def register_routes():
    routes = [
        (
            r"^/-/files/rows/-/(?P<operation>prepare|preview|metadata|create|mapping|add)$",
            rows_api,
        ),
        (r"^/-/files/search\.json$", search_files),
        (r"^/-/files/search$", search_files),
        (r"^/-/files/batch\.json$", batch_json),
        (r"^/-/files/sources\.json$", sources_json),
        (r"^/-/files/folders\.json$", folders_json),
        (r"^/-/files/folders/-/create$", folder_mutation),
        (r"^/-/files/folders/(?P<folder_id>[^/]+)/-/rename$", folder_mutation),
        (r"^/-/files/-/move(?:/(?P<prepare>prepare))?$", bulk_move),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/-/move$", file_move),
        (r"^/-/files/upload/-/prepare$", upload_prepare),
        # Source-specific upload API (prepare/upload/complete)
        (r"^/-/files/upload/(?P<source_slug>[^/]+)/-/prepare$", upload_prepare),
        (r"^/-/files/upload/(?P<source_slug>[^/]+)/-/upload$", upload_content),
        (r"^/-/files/upload/(?P<source_slug>[^/]+)/-/complete$", upload_complete),
        (r"^/-/files/upload/(?P<source_slug>[^/]+)$", upload_page),
        (
            r"^/-/files/import/(?P<file_id>df-[a-z0-9]+)/(?P<import_id>\d+)\.json$",
            import_progress_view,
        ),
        (
            r"^/-/files/import/(?P<file_id>df-[a-z0-9]+)/(?P<import_id>\d+)$",
            import_progress_view,
        ),
        (r"^/-/files/import/(?P<file_id>df-[a-z0-9]+)$", import_file_view),
        # File operations (delete, update)
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/-/delete$", file_delete),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/-/update$", file_update),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)\.json$", file_json),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/references\.json$", file_references),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/thumbnail$", file_thumbnail),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/download$", file_download),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)$", file_info),
        (r"^/-/files/source/(?P<source_slug>[^/]+)$", source_files),
        (r"^/-/files$", files_index),
    ]
    return [(pattern, _guard_writes(view)) for pattern, view in routes]


def _render_file_cell(datasette, value, column, table):
    if not isinstance(value, str) or not _FILE_ID_RE.match(value):
        return None
    url = datasette.urls.path(f"/-/files/{value}")
    return Markup(
        '<datasette-file file-id="{v}">'
        '<a href="{url}">{v}</a>'
        "</datasette-file>".format(v=value, url=url)
    )


def _static_plugin_url(filename, cache_key_filenames=None):
    static_dir = Path(__file__).parent / "static"
    cache_key_filenames = cache_key_filenames or [filename]
    cache_key = max(
        (static_dir / cache_key_filename).stat().st_mtime_ns
        for cache_key_filename in cache_key_filenames
    )
    return f"/-/static-plugins/datasette_files/{filename}?{cache_key}"


@hookimpl
async def extra_js_urls(
    template, database, table, columns, view_name, request, datasette
):
    urls = []
    if view_name in ("table", "row", "database"):
        urls.append(
            {
                "url": _static_plugin_url("datasette-file-cell.js"),
                "module": True,
            }
        )
    if view_name == "table" and database and table:
        column_types = await datasette.get_column_types(database, table)
        if any(
            column_type.name == FileColumnType.name
            for column_type in column_types.values()
        ):
            urls.append(
                {
                    "url": _static_plugin_url("add-files.js"),
                    "module": True,
                }
            )
            urls.append(
                {
                    "url": _static_plugin_url(
                        "datasette-file-field.js",
                        [
                            "datasette-file-field.js",
                            "datasette-file-picker.js",
                        ],
                    ),
                    "module": True,
                }
            )
    return urls


def _parse_csv_preview(content_bytes, max_rows=10):
    """Parse CSV content and return (columns, rows, dialect).

    Uses csv.Sniffer to detect delimiter. First row is used as headers.
    """
    text = content_bytes.decode("utf-8", errors="replace")
    try:
        dialect = csv.Sniffer().sniff(text[:8192])
    except csv.Error:
        dialect = csv.excel
    reader = csv.reader(io.StringIO(text), dialect)
    columns = next(reader, None)
    if columns is None:
        return [], [], dialect
    rows = []
    for row in reader:
        rows.append(row)
        if len(rows) >= max_rows:
            break
    return columns, rows, dialect


async def _run_csv_import(
    datasette, import_id, storage, file_path, target_db, table_name
):
    """Run CSV import as a background task, updating progress in _datasette_files_imports."""
    from sqlite_utils.utils import TypeTracker as _TypeTracker

    internal_db = datasette.get_internal_database()

    try:
        # Mark as running
        await internal_db.execute_write(
            "UPDATE _datasette_files_imports SET status = 'running' WHERE id = :id",
            {"id": import_id},
        )

        # Read file content
        content = await storage.read_file(file_path)
        total_size = len(content)
        text = content.decode("utf-8", errors="replace")

        # Sniff delimiter
        try:
            dialect = csv.Sniffer().sniff(text[:8192])
        except csv.Error:
            dialect = csv.excel

        reader = csv.reader(io.StringIO(text), dialect)
        columns = next(reader, None)
        if columns is None:
            await internal_db.execute_write(
                "UPDATE _datasette_files_imports SET status = 'error', error = 'No columns found', finished_at = datetime('now') WHERE id = :id",
                {"id": import_id},
            )
            return

        # Collect all rows through TypeTracker
        tracker = _TypeTracker()
        batch = []
        batch_size = 500
        row_count = 0
        bytes_read = 0

        for row_values in reader:
            if not row_values:
                continue
            row_dict = dict(zip(columns, row_values))
            batch.append(row_dict)
            # Estimate bytes read from row content
            bytes_read += sum(len(v) for v in row_values) + len(row_values)
            row_count += 1

            if len(batch) >= batch_size:
                wrapped = list(tracker.wrap(batch))
                await target_db.execute_write_fn(
                    lambda conn, rows=wrapped: sqlite_utils.Database(conn)[
                        table_name
                    ].insert_all(rows)
                )
                await internal_db.execute_write(
                    "UPDATE _datasette_files_imports SET row_count = :row_count, bytes_read = :bytes_read WHERE id = :id",
                    {
                        "id": import_id,
                        "row_count": row_count,
                        "bytes_read": min(bytes_read, total_size),
                    },
                )
                batch = []

        # Insert remaining rows
        if batch:
            wrapped = list(tracker.wrap(batch))
            await target_db.execute_write_fn(
                lambda conn, rows=wrapped: sqlite_utils.Database(conn)[
                    table_name
                ].insert_all(rows)
            )

        # Apply detected types via transform
        detected_types = tracker.types
        if detected_types:
            await target_db.execute_write_fn(
                lambda conn: sqlite_utils.Database(conn)[table_name].transform(
                    types=detected_types
                )
            )

        # Mark as finished
        await internal_db.execute_write(
            """UPDATE _datasette_files_imports
               SET status = 'finished', row_count = :row_count,
                   bytes_read = :total_size, finished_at = datetime('now')
               WHERE id = :id""",
            {"id": import_id, "row_count": row_count, "total_size": total_size},
        )

    except Exception as e:
        await internal_db.execute_write(
            """UPDATE _datasette_files_imports
               SET status = 'error', error = :error, finished_at = datetime('now')
               WHERE id = :id""",
            {"id": import_id, "error": str(e)},
        )


async def import_file_view(request, datasette):
    """GET/POST /-/files/import/{file_id} - import a file as a database table."""
    if request.method not in ("GET", "POST"):
        return Response.text(
            "Method not allowed", status=405, headers={"Allow": "GET, POST"}
        )
    file_id = request.url_vars["file_id"]
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    source_slug = row["source_slug"]
    if source_slug not in datasette._files_state.sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = datasette._files_state.sources[source_slug]
    file_dict = await file_metadata(datasette, request.actor, row)

    if request.method == "GET":
        preview_bytes = await storage.read_bytes(row["path"], 64 * 1024)
        columns, preview_rows, dialect = _parse_csv_preview(preview_bytes)
        has_more_rows = preview_bytes.count(b"\n") > len(preview_rows) + 1 or (
            row["size"] or 0
        ) > len(preview_bytes)

        # Default table name from filename without extension
        filename = row["filename"]
        default_table_name = filename.rsplit(".", 1)[0] if "." in filename else filename

        # Filter before choosing a default, including the single hidden input.
        allowed = await datasette.allowed_resources_sql(
            action="view-database", actor=request.actor
        )
        visible = {
            record["parent"]
            for record in (
                await datasette.get_internal_database().execute(
                    allowed.sql, allowed.params
                )
            ).rows
        }
        databases = []
        memory_databases = []
        for name, db in datasette.databases.items():
            if name not in visible or name == "_internal":
                continue
            if db.is_memory:
                memory_databases.append(name)
            elif db.is_mutable:
                databases.append(name)

        return Response.html(
            await datasette.render_template(
                "files_import.html",
                {
                    "file": file_dict,
                    "columns": columns,
                    "preview_rows": preview_rows,
                    "has_more_rows": has_more_rows,
                    "default_table_name": default_table_name,
                    "databases": databases or memory_databases,
                },
                request=request,
            )
        )

    # POST: start the import
    form = await request.post_vars()
    table_name = form.get("table_name", "").strip()
    database_name = form.get("database_name", "").strip()

    if not table_name:
        return Response.json({"error": "table_name is required"}, status=400)
    if not database_name:
        return Response.json({"error": "database_name is required"}, status=400)

    from datasette.resources import DatabaseResource, TableResource

    resource = DatabaseResource(database=database_name)
    if (
        database_name == "_internal"
        or database_name not in datasette.databases
        or not await datasette.allowed(
            action="view-database", resource=resource, actor=request.actor
        )
    ):
        return Response.json(
            {"error": f"Database not found: {database_name}"}, status=400
        )
    target_db = datasette.get_database(database_name)

    # Check create-table permission
    if not await datasette.allowed(
        action="create-table",
        resource=resource,
        actor=request.actor,
    ):
        return Response.json({"error": "Permission denied: create-table"}, status=403)

    # Check insert-row permission
    if not await datasette.allowed(
        action="insert-row",
        resource=resource,
        actor=request.actor,
    ):
        return Response.json({"error": "Permission denied: insert-row"}, status=403)

    if not await datasette.allowed(
        action="view-table",
        resource=TableResource(database_name, table_name),
        actor=request.actor,
    ):
        return Response.json({"error": "Permission denied: view-table"}, status=403)

    # Check table does not already exist
    table_names = await target_db.table_names()
    if table_name in table_names:
        return Response.json(
            {"error": f"Table already exists: {table_name}"}, status=400
        )

    # Create import job record
    internal_db = datasette.get_internal_database()
    file_size = row["size"] or 0
    actor_id = (request.actor or {}).get("id")

    result = await internal_db.execute_write(
        """
        INSERT INTO _datasette_files_imports
            (file_id, import_type, database_name, table_name, status, total_size, actor_id)
        VALUES
            (:file_id, 'csv', :database_name, :table_name, 'pending', :total_size, :actor_id)
        """,
        {
            "file_id": file_id,
            "database_name": database_name,
            "table_name": table_name,
            "total_size": file_size,
            "actor_id": actor_id,
        },
    )
    import_id = result.lastrowid

    # Launch async import task
    asyncio.create_task(
        _run_csv_import(
            datasette, import_id, storage, row["path"], target_db, table_name
        )
    )

    return Response.redirect(
        datasette.urls.path(f"/-/files/import/{file_id}/{import_id}")
    )


async def import_progress_view(request, datasette):
    """GET /-/files/import/{file_id}/{import_id}[.json] - import progress page or JSON."""
    file_id = request.url_vars["file_id"]
    import_id = request.url_vars["import_id"]

    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")

    await require_view(datasette, request, row)

    internal_db = datasette.get_internal_database()
    job_row = (
        await internal_db.execute(
            "SELECT * FROM _datasette_files_imports WHERE id = :id AND file_id = :file_id",
            {"id": import_id, "file_id": file_id},
        )
    ).first()

    if job_row is None:
        raise NotFound(f"Import job not found: {import_id}")

    from datasette.resources import DatabaseResource, TableResource

    job = dict(job_row)
    database_name, table_name = job["database_name"], job["table_name"]
    if (
        database_name == "_internal"
        or database_name not in datasette.databases
        or not await datasette.allowed(
            action="view-database",
            resource=DatabaseResource(database_name),
            actor=request.actor,
        )
        or not await datasette.allowed(
            action="view-table",
            resource=TableResource(database_name, table_name),
            actor=request.actor,
        )
    ):
        raise Forbidden("Permission denied viewing import progress")

    is_json = request.path.endswith(".json")
    if is_json:
        table_url = datasette.urls.table(database_name, table_name)
        return Response.json(
            {
                "id": job["id"],
                "file_id": job["file_id"],
                "import_type": job["import_type"],
                "database_name": job["database_name"],
                "table_name": job["table_name"],
                "status": job["status"],
                "row_count": job["row_count"],
                "total_size": job["total_size"],
                "bytes_read": job["bytes_read"],
                "error": job["error"],
                "started_at": job["started_at"],
                "finished_at": job["finished_at"],
                "table_url": table_url,
            }
        )

    return Response.html(
        await datasette.render_template(
            "files_import_progress.html",
            {
                "file": (
                    await file_metadata(datasette, request.actor, row)
                    if await can_file(datasette, request.actor, row)
                    else {"id": file_id}
                ),
                "job": job,
            },
            request=request,
        )
    )


@hookimpl
def file_actions(datasette, actor, file, preview_bytes):
    """Suggest CSV/TSV import for files that look like CSV or TSV."""
    filename = file.get("filename", "")
    content_type = file.get("content_type", "")
    if content_type in ("text/csv", "text/tab-separated-values") or filename.endswith(
        (".csv", ".tsv")
    ):
        return [
            {
                "href": datasette.urls.path(f"/-/files/import/{file['id']}"),
                "label": "Import as table",
                "description": "Import this CSV file as a database table",
            },
        ]
    return []


@hookimpl
async def table_actions(datasette, actor, database, table):
    target = await mapped_table_target(datasette, actor, database, table)
    if not target:
        return []
    return [
        {
            "href": datasette.urls.path("/-/files") + "?" + target["query"],
            "label": "Add files to this table",
            "description": "Upload files or choose existing files using this table’s saved mappings.",
        }
    ]


@hookimpl
async def menu_links(datasette, actor):
    if await has_library_access(datasette, actor):
        return [{"href": datasette.urls.path("/-/files"), "label": "Manage files"}]
    return []


@hookimpl
def register_thumbnail_generators(datasette):
    from .pillow_thumbnails import PillowThumbnailGenerator

    config = datasette.plugin_config("datasette-files") if datasette else {}
    settings = _thumbnail_settings_from_config(config or {})
    return [
        PillowThumbnailGenerator(
            max_pixels=settings.max_pixels,
            memory_limit_bytes=settings.memory_limit_bytes,
        )
    ]


# Importing the manager can trigger entry-point discovery. Define all hooks
# first so scripts can import create_file before importing datasette.app.
from datasette.plugins import pm  # noqa: E402

pm.add_hookspecs(hookspecs)
