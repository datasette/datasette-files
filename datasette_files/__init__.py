import asyncio
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import re
import sqlite_utils
import string
import time
from dataclasses import dataclass
from html import escape
from typing import Optional
from datasette import hookimpl, Response, NotFound, Forbidden
from datasette.events import Event
from datasette.column_types import ColumnType, SQLiteType
from datasette.permissions import Action, PermissionSQL, Resource
from datasette.plugins import pm
from datasette.utils import await_me_maybe, tilde_encode, urlsafe_components
from markupsafe import Markup
from ulid import ULID
from . import hookspecs
from .base import (
    DEFAULT_THUMBNAIL_CONCURRENCY,
    DEFAULT_THUMBNAIL_MAX_PIXELS,
    DEFAULT_THUMBNAIL_MAX_SOURCE_BYTES,
    DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES,
    DEFAULT_THUMBNAIL_TIMEOUT_SECONDS,
    FileMetadata,
    FileTooLarge,
    StorageCapabilities as StorageCapabilities,
    ThumbnailGenerationError,
)
from .filesystem import FilesystemStorage

_FILE_ID_RE = re.compile(r"^df-[a-z0-9]{26}$")


@dataclass
class UploadToken:
    source_slug: str
    filename: str
    content_type: str
    size: Optional[int]
    path: str
    file_id: str
    created_at: float
    used: bool = False
    content_received: bool = False
    actor: Optional[dict] = None
    state: str = "private"
    file_meta: Optional[FileMetadata] = None
    actual_size: Optional[int] = None


# Upload token store: {token_string: UploadToken}
_upload_tokens: dict[str, UploadToken] = {}
_UPLOAD_TOKEN_TTL = 3600  # 1 hour
_DEFAULT_MAX_FILE_SIZE = 100 * 1024 * 1024  # 100 MB
_MAX_FILENAME_BYTES = 255
# Cached "failed" thumbnail outcomes (read errors, generator crashes, timeouts)
# are retried after this many seconds; "skipped" outcomes are policy decisions
# and persist until the policy cache key changes.
_THUMBNAIL_FAILURE_RETRY_SECONDS = 300

pm.add_hookspecs(hookspecs)

# Built-in storage types (always available, no plugin needed)
BUILT_IN_STORAGE_TYPES = {"filesystem": FilesystemStorage}

# Registry of configured source instances: {slug: storage_instance}
_sources = {}
# Registry of source metadata: {slug: {slug, storage_type, source_id, ...}}
_source_meta = {}
# The storage backend that sources created at runtime live in, if the
# operator has configured one: {"storage": instance, "storage_type": name}
_runtime_storage = {}

# Registry of thumbnail generators (populated in startup)
_thumbnail_generators: list = []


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


def _thumbnail_cache_key(settings):
    generators = [
        [generator.name, str(getattr(generator, "version", "1"))]
        for generator in _thumbnail_generators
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
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    -- Who manages this source. NULL for sources defined in datasette.yaml.
    owner_id TEXT,
    -- Who a 'shared' file in this source is shared with:
    -- 'collaborators', 'members' (any signed-in user) or 'public'.
    audience TEXT NOT NULL DEFAULT 'members',
    -- State given to new uploads: 'private' or 'shared'.
    default_state TEXT NOT NULL DEFAULT 'private',
    -- Prepended to file paths, for sources that share one storage backend.
    path_prefix TEXT NOT NULL DEFAULT '',
    -- 1 if created through the UI/API rather than datasette.yaml.
    is_runtime INTEGER NOT NULL DEFAULT 0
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
    -- The actor who controls this file. Starts as the uploader, can be
    -- transferred. NULL means no owner: managed by the source owner and admins.
    owner_id TEXT,
    -- 'private' (owner only) or 'shared' (the source's audience).
    state TEXT NOT NULL DEFAULT 'private',
    UNIQUE(source_id, path)
);

CREATE TABLE IF NOT EXISTS datasette_files_audit (
    id INTEGER PRIMARY KEY,
    file_id TEXT NOT NULL,
    -- 'transferred' or 'state_changed'
    operation TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    operation_by TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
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
    content='datasette_files',
    content_rowid='rowid'
);
"""

FTS_TRIGGERS_SQL = """
CREATE TRIGGER IF NOT EXISTS datasette_files_ai AFTER INSERT ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text)
    VALUES (new.rowid, new.id, new.filename, new.content_type, new.search_text);
END;

CREATE TRIGGER IF NOT EXISTS datasette_files_ad AFTER DELETE ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(datasette_files_fts, rowid, id, filename, content_type, search_text)
    VALUES ('delete', old.rowid, old.id, old.filename, old.content_type, old.search_text);
END;

CREATE TRIGGER IF NOT EXISTS datasette_files_au AFTER UPDATE ON datasette_files BEGIN
    INSERT INTO datasette_files_fts(datasette_files_fts, rowid, id, filename, content_type, search_text)
    VALUES ('delete', old.rowid, old.id, old.filename, old.content_type, old.search_text);
    INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text)
    VALUES (new.rowid, new.id, new.filename, new.content_type, new.search_text);
END;
"""


class FileColumnType(ColumnType):
    name = "file"
    description = "Link to a file"
    sqlite_types = (SQLiteType.TEXT,)

    async def render_cell(self, value, column, table, database, datasette, request):
        return _render_file_cell(datasette, value, column, table)


# --- Ownership and sharing vocabulary ---

STATE_PRIVATE = "private"
STATE_SHARED = "shared"
FILE_STATES = (STATE_PRIVATE, STATE_SHARED)

AUDIENCE_COLLABORATORS = "collaborators"
AUDIENCE_MEMBERS = "members"
AUDIENCE_PUBLIC = "public"
SOURCE_AUDIENCES = (AUDIENCE_COLLABORATORS, AUDIENCE_MEMBERS, AUDIENCE_PUBLIC)

_SOURCE_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")


def _public_allowed(datasette):
    """Whether this instance lets sources be shared with logged-out visitors.

    Set by the operator in datasette.yaml only. It defaults to off, in which
    case no file is ever served to a logged-out visitor.
    """
    config = datasette.plugin_config("datasette-files") or {}
    return bool(config.get("allow_public_sources"))


def _actor_id(actor):
    if not actor:
        return None
    actor_id = actor.get("id")
    return None if actor_id is None else str(actor_id)


# --- Resource and Action definitions ---


class FileSourceResource(Resource):
    """A file source in datasette-files."""

    name = "file-source"
    parent_class = None  # Top-level resource

    def __init__(self, source_slug: str):
        super().__init__(parent=source_slug, child=None)

    @classmethod
    async def resources_sql(cls, datasette, actor=None) -> str:
        return "SELECT slug AS parent, NULL AS child FROM datasette_files_sources"


class FileResource(Resource):
    """An individual file within a source."""

    name = "file"
    parent_class = FileSourceResource

    def __init__(self, source_slug: str, file_id: str):
        super().__init__(parent=source_slug, child=file_id)

    @classmethod
    async def resources_sql(cls, datasette, actor=None) -> str:
        return """
            SELECT s.slug AS parent, f.id AS child
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
        """


@hookimpl
def register_actions():
    return [
        Action(
            name="files-browse",
            abbr="fb",
            description="See the shared files in a source",
            resource_class=FileSourceResource,
        ),
        Action(
            name="files-upload",
            abbr="fu",
            description="Upload files to a source",
            resource_class=FileSourceResource,
        ),
        Action(
            name="files-manage",
            abbr="fm",
            description="Change a source's settings and who it is shared with",
            resource_class=FileSourceResource,
        ),
        Action(
            name="files-edit",
            abbr="fe",
            description="Edit a file's metadata and sharing state",
            resource_class=FileResource,
        ),
        Action(
            name="files-delete",
            abbr="fd",
            description="Delete files",
            resource_class=FileResource,
        ),
        Action(
            name="files-create-source",
            abbr="fcs",
            description="Create new file sources",
        ),
        Action(
            name="files-admin",
            abbr="fa",
            description="See and manage every file, and reassign ownership",
        ),
    ]


@hookimpl
def register_column_types(datasette):
    return [FileColumnType]


_SOURCE_ACTIONS = ("files-browse", "files-upload", "files-manage")
_FILE_ACTIONS = ("files-edit", "files-delete")


@hookimpl(specname="permission_resources_sql")
def files_permission_resources_sql(datasette, actor, action):
    """Rules from datasette.yaml.

    Nothing is granted by config unless it is written there. The preferred
    place is a ``permissions:`` block on the source itself (see below).
    The root ``permissions:`` block is also read, in two patterns:

    Global (every source, including ones created later in the UI):
        permissions:
          files-upload: true

    Per-source:
        permissions:
          files-upload:
            my-source:
              allow: true
            secret-source:
              allow:
                id: alice
    """
    if action not in _SOURCE_ACTIONS + _FILE_ACTIONS:
        return None

    from datasette.utils import actor_matches_allow

    config = datasette.config or {}
    rules = []
    params = {}

    # A source can carry its own permissions block, the same way a database
    # or table does in datasette.yaml:
    #
    #     sources:
    #       my-source:
    #         permissions:
    #           files-upload:
    #             id: alice
    plugin_config = datasette.plugin_config("datasette-files") or {}
    for source_slug, source_def in (plugin_config.get("sources") or {}).items():
        source_permissions = (source_def or {}).get("permissions") or {}
        if action not in source_permissions:
            continue
        allowed = actor_matches_allow(actor, source_permissions[action])
        i = len(rules)
        rules.append(
            f"SELECT :dfp_parent_{i} AS parent, NULL AS child, :dfp_allow_{i} AS allow, :dfp_reason_{i} AS reason"
        )
        params[f"dfp_parent_{i}"] = source_slug
        params[f"dfp_allow_{i}"] = 1 if allowed else 0
        params[f"dfp_reason_{i}"] = (
            f"datasette-files source config {'allow' if allowed else 'deny'} for {action} on {source_slug}"
        )

    permissions_config = config.get("permissions") or {}
    action_config = permissions_config.get(action)

    # Check if this is a simple allow block (global) or a per-source dict
    if action_config is None:
        pass
    elif isinstance(action_config, bool) or (
        isinstance(action_config, dict)
        and ("id" in action_config or "unauthenticated" in action_config)
    ):
        # Global allow block: applies to all sources
        allowed = actor_matches_allow(actor, action_config)
        i = len(rules)
        rules.append(
            f"SELECT NULL AS parent, NULL AS child, :dfp_allow_{i} AS allow, :dfp_reason_{i} AS reason"
        )
        params[f"dfp_allow_{i}"] = 1 if allowed else 0
        params[f"dfp_reason_{i}"] = (
            f"datasette-files config {'allow' if allowed else 'deny'} for {action}"
        )
    elif isinstance(action_config, dict):
        # Per-source permissions: {source_slug: allow_block, ...}
        for source_slug, source_allow_block in action_config.items():
            # source_allow_block can be a simple allow block or {"allow": ...}
            if isinstance(source_allow_block, dict) and "allow" in source_allow_block:
                allow_block = source_allow_block["allow"]
            else:
                allow_block = source_allow_block
            allowed = actor_matches_allow(actor, allow_block)
            i = len(rules)
            rules.append(
                f"SELECT :dfp_parent_{i} AS parent, NULL AS child, :dfp_allow_{i} AS allow, :dfp_reason_{i} AS reason"
            )
            params[f"dfp_parent_{i}"] = source_slug
            params[f"dfp_allow_{i}"] = 1 if allowed else 0
            params[f"dfp_reason_{i}"] = (
                f"datasette-files config {'allow' if allowed else 'deny'} for {action} on {source_slug}"
            )

    if not rules:
        return None

    return PermissionSQL(
        sql="\nUNION ALL\n".join(rules),
        params=params,
    )


@hookimpl(specname="permission_resources_sql")
def files_ownership_permissions_sql(datasette, actor, action):
    """Rules that come from ownership and from a source's audience.

    These only ever apply to signed-in actors. Logged-out visitors are
    handled separately by :func:`_visibility`, which never consults the
    permission system for them.

    * The owner of a source may browse it, upload to it and manage it.
    * A source whose audience is ``members`` (or ``public``) may be browsed
      by any signed-in actor.
    * The owner of a file may edit and delete it.
    * A file with no owner may be edited and deleted by its source's owner.
    """
    actor_id = _actor_id(actor)
    if actor_id is None:
        return None

    if action in _SOURCE_ACTIONS:
        rules = [
            PermissionSQL(
                sql="""
                    SELECT slug AS parent, NULL AS child, 1 AS allow,
                           'source owner' AS reason
                    FROM datasette_files_sources
                    WHERE owner_id = :dfown_actor_id
                """,
                params={"dfown_actor_id": actor_id},
            )
        ]
        if action == "files-browse":
            rules.append(
                PermissionSQL(
                    sql="""
                        SELECT slug AS parent, NULL AS child, 1 AS allow,
                               'source audience: ' || audience AS reason
                        FROM datasette_files_sources
                        WHERE audience IN ('members', 'public')
                    """,
                )
            )
        return rules

    if action in _FILE_ACTIONS:
        return PermissionSQL(
            sql="""
                SELECT s.slug AS parent, f.id AS child, 1 AS allow,
                       'file owner' AS reason
                FROM datasette_files f
                JOIN datasette_files_sources s ON f.source_id = s.id
                WHERE f.owner_id = :dfown_actor_id
                UNION ALL
                SELECT s.slug AS parent, f.id AS child, 1 AS allow,
                       'owner of the source, for a file with no owner' AS reason
                FROM datasette_files f
                JOIN datasette_files_sources s ON f.source_id = s.id
                WHERE f.owner_id IS NULL AND s.owner_id = :dfown_actor_id
            """,
            params={"dfown_actor_id": actor_id},
        )

    return None


@hookimpl(optionalhook=True)
def datasette_acl_roles(datasette):
    """Let datasette-acl share a source with named people and groups.

    Viewer sees the source's shared files, Editor can also upload, and
    Manager can also change the source's settings and collaborators.
    """
    try:
        from datasette_acl.roles import standard_roles
    except ImportError:
        return []
    return standard_roles(
        FileSourceResource.name,
        view="files-browse",
        edit="files-upload",
        manage="files-manage",
        descriptions={
            "Viewer": "Can see the shared files in this source",
            "Editor": "Can also upload files to this source",
            "Manager": "Can also change its settings and who it is shared with",
        },
    )


# --- The access rule ---
#
# Every endpoint that shows a file, or anything derived from one, goes
# through _visibility(). There is no other place that decides who may see
# a file.


async def _is_admin(datasette, actor):
    """Holders of files-admin see and manage every file."""
    if _actor_id(actor) is None:
        return False
    return await datasette.allowed(action="files-admin", actor=actor)


async def _allowed_source_slugs(datasette, actor, action):
    """Slugs of the sources on which a signed-in actor holds ``action``."""
    if _actor_id(actor) is None:
        return []
    db = datasette.get_internal_database()
    resources_sql = await datasette.allowed_resources_sql(action=action, actor=actor)
    rows = (await db.execute(resources_sql.sql, resources_sql.params)).rows
    return [row["parent"] for row in rows]


def _slug_params(prefix, slugs):
    """Return (placeholders, params) for an ``IN (...)`` list of slugs."""
    params = {f"{prefix}{i}": slug for i, slug in enumerate(slugs)}
    placeholders = ", ".join(f":{key}" for key in params)
    return placeholders, params


async def _visibility(datasette, actor):
    """Return ``(sql, params)`` selecting the files ``actor`` may view.

    ``sql`` is a boolean expression over the aliases ``f``
    (datasette_files) and ``s`` (datasette_files_sources).

    The rule:

    * A logged-out visitor sees a file only if it is shared, its source's
      audience is ``public`` and the operator has set
      ``allow_public_sources``. Nothing else - no permission grant, config
      block or plugin - can show a file to a logged-out visitor.
    * A files-admin sees every file.
    * Otherwise a signed-in actor sees the files they own, the files with
      no owner in sources they own, and the shared files in sources they
      hold ``files-browse`` on.
    """
    actor_id = _actor_id(actor)
    if actor_id is None:
        if _public_allowed(datasette):
            return "(f.state = 'shared' AND s.audience = 'public')", {}
        return "0", {}

    if await _is_admin(datasette, actor):
        return "1", {}

    params = {"_vis_actor": actor_id}
    clauses = [
        "f.owner_id = :_vis_actor",
        "(f.owner_id IS NULL AND s.owner_id = :_vis_actor)",
    ]
    slugs = await _allowed_source_slugs(datasette, actor, "files-browse")
    if slugs:
        placeholders, slug_params = _slug_params("_vis_slug_", slugs)
        params.update(slug_params)
        clauses.append(f"(f.state = 'shared' AND s.slug IN ({placeholders}))")
    return "(" + " OR ".join(clauses) + ")", params


_FILE_ROW_COLUMNS = """
    f.*, s.slug AS source_slug, s.audience AS source_audience,
    s.owner_id AS source_owner_id, s.label AS source_label
"""


async def _get_viewable_file(datasette, actor, file_id):
    """Return the file's row if ``actor`` may view it, else None."""
    vis_sql, params = await _visibility(datasette, actor)
    params = dict(params, _vis_file_id=file_id)
    db = datasette.get_internal_database()
    return (
        await db.execute(
            f"""
            SELECT {_FILE_ROW_COLUMNS}
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE f.id = :_vis_file_id AND {vis_sql}
            """,
            params,
        )
    ).first()


NOT_SHARED_MESSAGE = "This file has not been shared with you"


async def _require_viewable_file(datasette, request, file_id=None):
    """Return the row for the file in this request, or raise.

    A file that exists but that the actor may not view is Forbidden; one
    that does not exist is NotFound. Telling those apart lets a table say
    "not shared with you" instead of something vaguer. It reveals only
    that an ID is in use - never the file's name, owner or contents - and
    IDs cannot be guessed.
    """
    if file_id is None:
        file_id = request.url_vars["file_id"]
    row = await _get_viewable_file(datasette, request.actor, file_id)
    if row is None:
        if await _get_file_record(datasette, file_id) is None:
            raise NotFound(f"File not found: {file_id}")
        if _actor_id(request.actor) is None:
            raise Forbidden("Sign in to view this file")
        raise Forbidden(NOT_SHARED_MESSAGE)
    return row


async def _can_edit_file(datasette, actor, row):
    if _actor_id(actor) is None:
        return False
    if await _is_admin(datasette, actor):
        return True
    return await datasette.allowed(
        action="files-edit",
        resource=FileResource(row["source_slug"], row["id"]),
        actor=actor,
    )


async def _can_delete_file(datasette, actor, row):
    if _actor_id(actor) is None:
        return False
    if await _is_admin(datasette, actor):
        return True
    return await datasette.allowed(
        action="files-delete",
        resource=FileResource(row["source_slug"], row["id"]),
        actor=actor,
    )


async def _can_transfer_file(datasette, actor, row):
    """Only a file's owner, or a files-admin, may hand it to someone else."""
    actor_id = _actor_id(actor)
    if actor_id is None:
        return False
    if row["owner_id"] is not None and row["owner_id"] == actor_id:
        return True
    return await _is_admin(datasette, actor)


async def _source_access(datasette, actor):
    """Return ``{slug: {"browse": bool, "upload": bool, "manage": bool}}``
    for every source a signed-in actor can do anything with."""
    access = {}
    if _actor_id(actor) is None:
        return access
    is_admin = await _is_admin(datasette, actor)
    for key, action in (
        ("browse", "files-browse"),
        ("upload", "files-upload"),
        ("manage", "files-manage"),
    ):
        for slug in await _allowed_source_slugs(datasette, actor, action):
            access.setdefault(
                slug, {"browse": False, "upload": False, "manage": False}
            )[key] = True
    if is_admin:
        db = datasette.get_internal_database()
        for row in (await db.execute("SELECT slug FROM datasette_files_sources")).rows:
            entry = access.setdefault(
                row["slug"], {"browse": False, "upload": False, "manage": False}
            )
            entry["browse"] = True
            entry["manage"] = True
    # Only sources that are live in this process can be used
    return {slug: entry for slug, entry in access.items() if slug in _sources}


def _audience_description(datasette, audience):
    """Who a shared file reaches, in words, for a source with this audience."""
    if audience == AUDIENCE_PUBLIC and _public_allowed(datasette):
        return "anyone, including logged-out visitors"
    if audience == AUDIENCE_COLLABORATORS:
        return "this source's collaborators"
    return "all signed-in members"


async def _record_audit(datasette, file_id, operation, old_value, new_value, actor):
    await datasette.get_internal_database().execute_write(
        """
        INSERT INTO datasette_files_audit
            (file_id, operation, old_value, new_value, operation_by)
        VALUES (?, ?, ?, ?, ?)
        """,
        [file_id, operation, old_value, new_value, _actor_id(actor)],
    )


async def _set_file_state(datasette, row, new_state, actor):
    """Change a file's state, recording it. Returns True if it changed."""
    if new_state not in FILE_STATES:
        raise ValueError(f"state must be one of: {', '.join(FILE_STATES)}")
    old_state = row["state"]
    if old_state == new_state:
        return False
    await datasette.get_internal_database().execute_write(
        "UPDATE datasette_files SET state = ? WHERE id = ?", [new_state, row["id"]]
    )
    await _record_audit(
        datasette, row["id"], "state_changed", old_state, new_state, actor
    )
    await datasette.track_event(
        FileStateChangedEvent(
            actor=actor, file_id=row["id"], old_state=old_state, new_state=new_state
        )
    )
    return True


async def _transfer_file(datasette, row, new_owner_id, actor):
    """Give a file to a new owner (or to nobody), recording it."""
    old_owner_id = row["owner_id"]
    if old_owner_id == new_owner_id:
        return False
    await datasette.get_internal_database().execute_write(
        "UPDATE datasette_files SET owner_id = ? WHERE id = ?",
        [new_owner_id, row["id"]],
    )
    await _record_audit(
        datasette, row["id"], "transferred", old_owner_id, new_owner_id, actor
    )
    await datasette.track_event(
        FileTransferredEvent(
            actor=actor,
            file_id=row["id"],
            old_owner_id=old_owner_id,
            new_owner_id=new_owner_id,
        )
    )
    return True


@dataclass
class FileStateChangedEvent(Event):
    """
    Event name: ``files-state-changed``

    A file was switched between private and shared.

    :ivar file_id: The ID of the file.
    :ivar old_state: The state it had before.
    :ivar new_state: The state it has now.
    """

    name = "files-state-changed"
    file_id: str
    old_state: str
    new_state: str


@dataclass
class FileTransferredEvent(Event):
    """
    Event name: ``files-transferred``

    Ownership of a file moved from one actor to another.

    :ivar file_id: The ID of the file.
    :ivar old_owner_id: The previous owner, or None if it had no owner.
    :ivar new_owner_id: The new owner, or None if it now has no owner.
    """

    name = "files-transferred"
    file_id: str
    old_owner_id: Optional[str]
    new_owner_id: Optional[str]


@hookimpl
def register_events(datasette):
    return [FileStateChangedEvent, FileTransferredEvent]


# --- Helpers ---


def _sanitize_filename(filename):
    """Remove path separators and other dangerous characters from a filename."""
    # Strip directory components
    filename = filename.replace("/", "_").replace("\\", "_")
    # Remove null bytes
    filename = filename.replace("\x00", "")
    filename = filename or "unnamed"

    if len(filename.encode("utf-8")) <= _MAX_FILENAME_BYTES:
        return filename

    stem, dot, ext = filename.rpartition(".")
    if dot and stem:
        ext = ext.encode("utf-8")[: _MAX_FILENAME_BYTES - 1].decode(
            "utf-8", errors="ignore"
        )
        stem_budget = _MAX_FILENAME_BYTES - len(ext.encode("utf-8")) - 1
        if stem_budget > 0:
            stem = stem.encode("utf-8")[:stem_budget].decode("utf-8", errors="ignore")
            filename = f"{stem}.{ext}"
        else:
            filename = filename.encode("utf-8")[:_MAX_FILENAME_BYTES].decode(
                "utf-8", errors="ignore"
            )
    else:
        filename = filename.encode("utf-8")[:_MAX_FILENAME_BYTES].decode(
            "utf-8", errors="ignore"
        )

    return filename or "unnamed"


# --- Startup ---


async def _ensure_column(db, table, column, definition):
    """Add a column to an existing table if it is missing (migration helper)."""
    columns = (await db.execute(f"PRAGMA table_info({table})")).rows
    if column not in {row["name"] for row in columns}:
        await db.execute_write(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
        return True
    return False


def _source_settings_from_config(slug, source_def):
    """Read and validate the sharing settings of a source in datasette.yaml."""
    audience = source_def.get("audience", AUDIENCE_MEMBERS)
    if audience not in SOURCE_AUDIENCES:
        raise ValueError(
            f"Unknown audience '{audience}' for source '{slug}'. "
            f"Available: {list(SOURCE_AUDIENCES)}"
        )
    default_state = source_def.get("default_state", STATE_PRIVATE)
    if default_state not in FILE_STATES:
        raise ValueError(
            f"Unknown default_state '{default_state}' for source '{slug}'. "
            f"Available: {list(FILE_STATES)}"
        )
    return audience, default_state


def _register_source(row, storage):
    """Make a source usable in this process."""
    _sources[row["slug"]] = storage
    _source_meta[row["slug"]] = {
        "slug": row["slug"],
        "storage_type": row["storage_type"],
        "source_id": row["id"],
        "capabilities": storage.capabilities,
        "path_prefix": row["path_prefix"] or "",
    }


async def _source_row(datasette, slug):
    return (
        await datasette.get_internal_database().execute(
            "SELECT * FROM datasette_files_sources WHERE slug = ?", [slug]
        )
    ).first()


@hookimpl
def startup(datasette):
    async def inner():
        db = datasette.get_internal_database()
        await db.execute_write_script(CREATE_SQL)

        # Migrate pre-existing databases
        await _ensure_column(db, "datasette_files", "search_text", "TEXT DEFAULT ''")
        await _ensure_column(db, "datasette_files_thumbnails", "cache_key", "TEXT")
        # Ownership and sharing. Files that existed before these columns
        # become private files owned by whoever uploaded them.
        if await _ensure_column(db, "datasette_files", "owner_id", "TEXT"):
            await db.execute_write("UPDATE datasette_files SET owner_id = uploaded_by")
        await _ensure_column(
            db, "datasette_files", "state", "TEXT NOT NULL DEFAULT 'private'"
        )
        await _ensure_column(db, "datasette_files_sources", "owner_id", "TEXT")
        await _ensure_column(
            db, "datasette_files_sources", "audience", "TEXT NOT NULL DEFAULT 'members'"
        )
        await _ensure_column(
            db,
            "datasette_files_sources",
            "default_state",
            "TEXT NOT NULL DEFAULT 'private'",
        )
        await _ensure_column(
            db, "datasette_files_sources", "path_prefix", "TEXT NOT NULL DEFAULT ''"
        )
        await _ensure_column(
            db, "datasette_files_sources", "is_runtime", "INTEGER NOT NULL DEFAULT 0"
        )
        await db.execute_write_script("""
            CREATE INDEX IF NOT EXISTS datasette_files_owner
                ON datasette_files(owner_id, state);
            CREATE INDEX IF NOT EXISTS datasette_files_audit_file
                ON datasette_files_audit(file_id);
            """)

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
            INSERT INTO datasette_files_fts(rowid, id, filename, content_type, search_text)
            SELECT rowid, id, filename, content_type, search_text FROM datasette_files
            """)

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
        sources_config = config.get("sources") or {}

        # Sources belong to one Datasette instance; forget any registered by
        # an earlier instance in this process.
        _sources.clear()
        _source_meta.clear()
        _runtime_storage.clear()

        for slug, source_def in sources_config.items():
            storage_type_name = source_def.get("storage")
            if storage_type_name not in storage_types:
                raise ValueError(
                    f"Unknown storage type '{storage_type_name}' for source '{slug}'. "
                    f"Available: {list(storage_types.keys())}"
                )

            storage_cls = storage_types[storage_type_name]
            storage = storage_cls()

            source_config = source_def.get("config", {})
            await storage.configure(source_config, get_secret=None)
            audience, default_state = _source_settings_from_config(slug, source_def)

            # Upsert source row. datasette.yaml is the authority for the
            # settings of the sources it defines, so they are reset here on
            # every start.
            await db.execute_write(
                """
                INSERT INTO datasette_files_sources
                    (slug, storage_type, config, label, audience, default_state,
                     path_prefix, is_runtime)
                VALUES
                    (:slug, :storage_type, :config, :label, :audience,
                     :default_state, '', 0)
                ON CONFLICT(slug) DO UPDATE SET
                    storage_type = :storage_type,
                    config = :config,
                    label = :label,
                    audience = :audience,
                    default_state = :default_state,
                    path_prefix = '',
                    is_runtime = 0
                """,
                {
                    "slug": slug,
                    "storage_type": storage_type_name,
                    "config": json.dumps(source_config),
                    "label": source_def.get("label"),
                    "audience": audience,
                    "default_state": default_state,
                },
            )
            _register_source(await _source_row(datasette, slug), storage)

        # Sources created through the UI all live inside one storage backend
        # that the operator configures, each under its own path prefix.
        runtime_def = config.get("new_source_storage")
        if runtime_def:
            storage_type_name = runtime_def.get("storage")
            if storage_type_name not in storage_types:
                raise ValueError(
                    f"Unknown storage type '{storage_type_name}' for "
                    f"new_source_storage. Available: {list(storage_types.keys())}"
                )
            runtime_storage = storage_types[storage_type_name]()
            await runtime_storage.configure(
                runtime_def.get("config", {}), get_secret=None
            )
            _runtime_storage["storage"] = runtime_storage
            _runtime_storage["storage_type"] = storage_type_name
            for row in (
                await db.execute(
                    "SELECT * FROM datasette_files_sources WHERE is_runtime = 1"
                )
            ).rows:
                if row["slug"] not in _sources:
                    _register_source(row, runtime_storage)

        # Collect thumbnail generators
        _thumbnail_generators.clear()
        for hook in pm.hook.register_thumbnail_generators(datasette=datasette):
            result = await await_me_maybe(hook)
            if result:
                for gen in result:
                    _thumbnail_generators.append(gen)

        # Adopt thumbnails from databases created before cache keys existed.
        # They were valid when generated; regenerating them under the current
        # limits could permanently replace working thumbnails with icons.
        await db.execute_write(
            "UPDATE datasette_files_thumbnails SET cache_key = ? WHERE cache_key IS NULL",
            [_thumbnail_cache_key(settings)],
        )

    return inner


# --- Route handlers ---


async def upload_page(request, datasette):
    """GET /-/files/upload/{source_slug} - dedicated upload page."""
    source_slug = request.url_vars["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    if request.method != "GET":
        return Response.text("Method not allowed", status=405, headers={"Allow": "GET"})

    if not await _can_upload(datasette, request.actor, source_slug):
        raise Forbidden("Permission denied: files-upload on source " + source_slug)

    source = await _source_row(datasette, source_slug)
    return Response.html(
        await datasette.render_template(
            "files_upload.html",
            {
                "source_slug": source_slug,
                "source": dict(source),
                "audience_description": _audience_description(
                    datasette, source["audience"]
                ),
            },
            request=request,
        )
    )


def _clean_expired_tokens():
    """Remove expired upload tokens."""
    now = time.time()
    expired = [
        t for t, v in _upload_tokens.items() if now - v.created_at > _UPLOAD_TOKEN_TTL
    ]
    for t in expired:
        del _upload_tokens[t]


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


def _error(message, status=400):
    return Response.json({"ok": False, "errors": [message]}, status=status)


def _etag_for_bytes(content: bytes) -> str:
    return f'"{hashlib.md5(content).hexdigest()}"'


def _response_with_etag(request, body: bytes, content_type: str):
    etag = _etag_for_bytes(body)
    # A browser may keep its own copy but must check back before using it.
    # That re-runs the access check, so a file made private stops showing
    # at once, while an unchanged thumbnail costs only a 304.
    headers = {"ETag": etag, "Cache-Control": "private, no-cache"}
    if request.headers.get("if-none-match") == etag:
        return Response(body=b"", status=304, headers=headers)
    return Response(body=body, content_type=content_type, headers=headers)


async def _can_upload(datasette, actor, source_slug):
    """Uploading needs files-upload on the source, and a signed-in actor.

    Every uploaded file has an owner, so a logged-out visitor can never
    upload - even where files-upload has been granted to everyone.
    """
    if _actor_id(actor) is None:
        return False
    return await datasette.allowed(
        action="files-upload",
        resource=FileSourceResource(source_slug),
        actor=actor,
    )


async def _check_upload_permission_json(datasette, request, source_slug):
    """Check files-upload permission, return error Response or None."""
    if not await _can_upload(datasette, request.actor, source_slug):
        return _error("Permission denied", status=403)
    return None


async def upload_prepare(request, datasette):
    """POST /-/files/upload/{source_slug}/-/prepare - get upload instructions."""
    source_slug = request.url_vars["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    error = await _check_upload_permission_json(datasette, request, source_slug)
    if error:
        return error

    try:
        body = json.loads(await request.post_body())
    except (json.JSONDecodeError, ValueError):
        return _error("Invalid JSON")

    filename = body.get("filename")
    if not filename:
        return _error("filename is required")

    content_type = body.get("content_type", "application/octet-stream")
    size = body.get("size")

    # New files take the source's default state unless the uploader chooses
    source = await _source_row(datasette, source_slug)
    state = body.get("state") or source["default_state"]
    if state not in FILE_STATES:
        return _error(f"state must be one of: {', '.join(FILE_STATES)}")

    filename = _sanitize_filename(filename)

    # Generate file ID and storage path
    file_id = _new_file_id()
    path = _storage_path(source_slug, file_id, filename)

    # Generate upload token
    _clean_expired_tokens()
    token = "tok_" + str(ULID()).lower()
    _upload_tokens[token] = UploadToken(
        source_slug=source_slug,
        filename=filename,
        content_type=content_type,
        size=size,
        path=path,
        file_id=file_id,
        created_at=time.time(),
        actor=request.actor,
        state=state,
    )

    # Build upload URL - for filesystem, it points to our upload endpoint
    upload_url = datasette.urls.path(f"/-/files/upload/{source_slug}/-/upload")

    return Response.json(
        {
            "ok": True,
            "upload_token": token,
            "upload_url": upload_url,
            "upload_method": "POST",
            "upload_headers": {},
            "upload_fields": {
                "upload_token": token,
            },
        }
    )


async def upload_content(request, datasette):
    """POST /-/files/upload/{source_slug}/-/upload - receive file bytes"""
    source_slug = request.url_vars["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = _sources[source_slug]

    # Parse multipart form — use storage's max_file_size if configured,
    # otherwise use the default limit.
    max_size = storage.capabilities.max_file_size or _DEFAULT_MAX_FILE_SIZE
    form = await request.form(
        files=True,
        max_file_size=max_size,
        max_request_size=max_size + 1024 * 1024,  # file + form overhead
    )
    try:
        token_value = form.get("upload_token")
        if not token_value or (hasattr(token_value, "read") and not token_value):
            # Try string value
            pass
        if hasattr(token_value, "read"):
            token_value = None

        if not token_value:
            return _error("upload_token is required")

        token_data = _upload_tokens.get(token_value)
        if not token_data:
            return _error("Invalid or expired upload token")

        if token_data.source_slug != source_slug:
            return _error("Token does not match this source")

        if token_data.content_received:
            return _error("Content already uploaded for this token")

        uploaded = form.get("file")
        if uploaded is None or not hasattr(uploaded, "read"):
            return _error("No file provided")

        content_type = token_data.content_type
        path = token_data.path

        # Stream file chunks to the storage backend
        async def _upload_chunks(uploaded_file, chunk_size=65536):
            while True:
                chunk = await uploaded_file.read(chunk_size)
                if not chunk:
                    break
                yield chunk

        file_meta = await storage.receive_upload(
            path, _upload_chunks(uploaded), content_type
        )

        # Save metadata on the token for the complete step
        token_data.content_received = True
        token_data.file_meta = file_meta
        token_data.actual_size = file_meta.size

        return Response.json({"ok": True})
    finally:
        await form.aclose()


async def upload_complete(request, datasette):
    """POST /-/files/upload/{source_slug}/-/complete - finalize upload and register file."""
    source_slug = request.url_vars["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    error = await _check_upload_permission_json(datasette, request, source_slug)
    if error:
        return error

    meta = _source_meta[source_slug]

    try:
        body = json.loads(await request.post_body())
    except (json.JSONDecodeError, ValueError):
        return _error("Invalid JSON")

    token_value = body.get("upload_token")
    if not token_value:
        return _error("upload_token is required")

    token_data = _upload_tokens.get(token_value)
    if not token_data:
        return _error("Invalid or expired upload token")

    if token_data.source_slug != source_slug:
        return _error("Token does not match this source")

    if not token_data.content_received:
        return _error("File content has not been uploaded yet")

    if token_data.used:
        return _error("This upload token has already been used")

    # Mark token as used
    token_data.used = True

    file_id = token_data.file_id
    file_meta = token_data.file_meta
    filename = token_data.filename
    content_type = token_data.content_type
    path = token_data.path
    actor = token_data.actor

    # Record in internal database. The uploader is the file's first owner.
    await _insert_file_record(
        datasette,
        file_id=file_id,
        source_id=meta["source_id"],
        path=path,
        filename=filename,
        content_type=file_meta.content_type or content_type,
        content_hash=file_meta.content_hash,
        size=file_meta.size or token_data.actual_size,
        uploaded_by=_actor_id(actor),
        owner_id=_actor_id(actor),
        state=token_data.state,
    )

    # Clean up token
    del _upload_tokens[token_value]

    # Fetch the created record for the response
    row = await _get_file_record(datasette, file_id)

    # Eager generation happens in the background: the upload response must not
    # queue behind the shared generation slot.
    if _thumbnail_state(datasette).settings.eager:
        _schedule_eager_thumbnail(datasette, file_id, row)

    return Response.json(
        {
            "ok": True,
            "file": {
                "id": file_id,
                "filename": row["filename"],
                "content_type": row["content_type"],
                "content_hash": row["content_hash"],
                "size": row["size"],
                "width": row["width"],
                "height": row["height"],
                "source_slug": row["source_slug"],
                "uploaded_by": row["uploaded_by"],
                "owner_id": row["owner_id"],
                "state": row["state"],
                "created_at": row["created_at"],
                "url": datasette.urls.path(f"/-/files/{file_id}"),
                "download_url": datasette.urls.path(f"/-/files/{file_id}/download"),
                "thumbnail_url": datasette.urls.path(f"/-/files/{file_id}/thumbnail"),
            },
        },
        status=201,
    )


async def file_delete(request, datasette):
    """POST /-/files/{file_id}/-/delete - delete a file."""
    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]
    source_slug = row["source_slug"]

    if not await _can_delete_file(datasette, request.actor, row):
        raise Forbidden("Permission denied: files-delete on " + file_id)

    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = _sources[source_slug]

    if not storage.capabilities.can_delete:
        return _error("This storage backend does not support deletion")

    # Delete from storage backend
    await storage.delete_file(row["path"])

    # Delete from internal database
    db = datasette.get_internal_database()
    await db.execute_write(
        "DELETE FROM datasette_files_thumbnails WHERE file_id = ?", [file_id]
    )
    await db.execute_write(
        "DELETE FROM datasette_files_thumbnail_failures WHERE file_id = ?", [file_id]
    )
    await db.execute_write("DELETE FROM datasette_files WHERE id = ?", [file_id])

    return Response.json({"ok": True})


async def file_update(request, datasette):
    """POST /-/files/{file_id}/-/update - update file metadata."""
    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]

    if not await _can_edit_file(datasette, request.actor, row):
        raise Forbidden("Permission denied: files-edit on " + file_id)

    try:
        body = json.loads(await request.post_body())
    except (json.JSONDecodeError, ValueError):
        return _error("Invalid JSON")

    update = body.get("update")
    if not update or not isinstance(update, dict):
        return _error("update object is required")

    allowed_fields = {"search_text", "state"}
    invalid_fields = set(update.keys()) - allowed_fields
    if invalid_fields:
        return _error(f"Cannot update fields: {', '.join(sorted(invalid_fields))}")

    if not update:
        return _error("No valid fields to update")

    if "state" in update and update["state"] not in FILE_STATES:
        return _error(f"state must be one of: {', '.join(FILE_STATES)}")

    db = datasette.get_internal_database()
    if "search_text" in update:
        await db.execute_write(
            "UPDATE datasette_files SET search_text = :search_text WHERE id = :id",
            {"search_text": update["search_text"], "id": file_id},
        )
    if "state" in update:
        await _set_file_state(datasette, row, update["state"], request.actor)

    # Re-fetch updated record
    row = await _get_file_record(datasette, file_id)

    return Response.json(
        {
            "ok": True,
            "file": dict(row),
        }
    )


async def file_transfer(request, datasette):
    """POST /-/files/{file_id}/-/transfer - give a file to another owner."""
    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]

    if not await _can_transfer_file(datasette, request.actor, row):
        raise Forbidden("Permission denied: only the owner can transfer " + file_id)

    try:
        body = json.loads(await request.post_body())
    except (json.JSONDecodeError, ValueError):
        return _error("Invalid JSON")
    if not isinstance(body, dict) or "owner_id" not in body:
        return _error("owner_id is required")

    new_owner_id = body["owner_id"]
    if new_owner_id is None:
        # Leaving a file with no owner hands it to the admins
        if not await _is_admin(datasette, request.actor):
            return _error("Only a files admin can leave a file with no owner", 403)
    elif not isinstance(new_owner_id, str) or not new_owner_id.strip():
        return _error("owner_id must be an actor ID, or null")
    else:
        new_owner_id = new_owner_id.strip()

    await _transfer_file(datasette, row, new_owner_id, request.actor)
    return Response.json(
        {"ok": True, "file": dict(await _get_file_record(datasette, file_id))}
    )


def _new_file_id():
    return "df-" + str(ULID()).lower()


def _storage_path(source_slug, file_id, filename):
    """Where a new file's bytes go inside its source's storage backend."""
    prefix = _source_meta[source_slug].get("path_prefix") or ""
    return f"{prefix}{file_id[3:]}/{filename}"


async def _insert_file_record(
    datasette,
    *,
    file_id,
    source_id,
    path,
    filename,
    content_type,
    content_hash,
    size,
    uploaded_by,
    owner_id,
    state,
    search_text="",
):
    await datasette.get_internal_database().execute_write(
        """
        INSERT INTO datasette_files
            (id, source_id, path, filename, content_type, content_hash, size,
             uploaded_by, owner_id, state, search_text)
        VALUES
            (:id, :source_id, :path, :filename, :content_type, :content_hash,
             :size, :uploaded_by, :owner_id, :state, :search_text)
        """,
        {
            "id": file_id,
            "source_id": source_id,
            "path": path,
            "filename": filename,
            "content_type": content_type,
            "content_hash": content_hash,
            "size": size,
            "uploaded_by": uploaded_by,
            "owner_id": owner_id,
            "state": state,
            "search_text": search_text or "",
        },
    )


async def _get_file_record(datasette, file_id):
    """Look up a file record, with no permission check.

    For code that has already established access, or that is acting for
    the plugin rather than for a visitor. Views use _require_viewable_file.
    """
    db = datasette.get_internal_database()
    row = (
        await db.execute(
            f"""
            SELECT {_FILE_ROW_COLUMNS}
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE f.id = ?
            """,
            [file_id],
        )
    ).first()
    return row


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
        self.uploaded_by = row["uploaded_by"]
        self.owner_id = row["owner_id"]
        self.state = row["state"]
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
    if source_slug not in _sources:
        return None
    return File(row, _sources[source_slug])


async def can_view_file(datasette, actor, file_id):
    """Whether ``actor`` may view the file with this ID.

    Uses the same rule as every datasette-files endpoint. Returns False
    for a file that does not exist.
    """
    return await _get_viewable_file(datasette, actor, file_id) is not None


async def get_file_for_actor(datasette, actor, file_id):
    """Like :func:`get_file`, but returns ``None`` unless ``actor`` may
    view the file. Use this whenever the ID came from a visitor."""
    row = await _get_viewable_file(datasette, actor, file_id)
    if row is None or row["source_slug"] not in _sources:
        return None
    return File(row, _sources[row["source_slug"]])


async def create_file(
    datasette,
    *,
    source,
    filename,
    content,
    owner_id,
    state,
    content_type=None,
    search_text="",
):
    """Store ``content`` as a new file and return it as a :class:`File`.

    ``owner_id`` and ``state`` have no defaults: code that creates a file
    has to decide who controls it and who can see it.

    Args:
        datasette: The Datasette instance.
        source: Slug of the source to store the file in.
        filename: Name for the file. Path separators are removed.
        content: The file's bytes.
        owner_id: Actor ID of the owner, or ``None`` for a file with no
            owner (managed by the source's owner and by files admins).
        state: ``"private"`` (owner only) or ``"shared"`` (the source's
            audience).
        content_type: MIME type. Defaults to ``application/octet-stream``.
        search_text: Optional text to index for search.
    """
    if state not in FILE_STATES:
        raise ValueError(f"state must be one of: {', '.join(FILE_STATES)}")
    if source not in _sources:
        raise ValueError(f"Unknown source: {source}")
    if not isinstance(content, (bytes, bytearray)):
        raise TypeError("content must be bytes")
    storage = _sources[source]
    if not storage.capabilities.can_upload:
        raise ValueError(f"Source {source} does not accept uploads")

    filename = _sanitize_filename(filename)
    content_type = content_type or "application/octet-stream"
    file_id = _new_file_id()
    path = _storage_path(source, file_id, filename)

    async def chunks():
        yield bytes(content)

    file_meta = await storage.receive_upload(path, chunks(), content_type)
    await _insert_file_record(
        datasette,
        file_id=file_id,
        source_id=_source_meta[source]["source_id"],
        path=path,
        filename=filename,
        content_type=file_meta.content_type or content_type,
        content_hash=file_meta.content_hash,
        size=file_meta.size if file_meta.size is not None else len(content),
        uploaded_by=owner_id,
        owner_id=owner_id,
        state=state,
        search_text=search_text,
    )
    row = await _get_file_record(datasette, file_id)
    if _thumbnail_state(datasette).settings.eager:
        _schedule_eager_thumbnail(datasette, file_id, row)
    return File(row, storage)


async def set_file_state(datasette, file_id, state, *, actor=None):
    """Switch a file between ``"private"`` and ``"shared"``.

    No permission check is made: ``actor`` is only recorded as who did it.
    Returns True if the state changed.
    """
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise ValueError(f"File not found: {file_id}")
    return await _set_file_state(datasette, row, state, actor)


async def transfer_file(datasette, file_id, owner_id, *, actor=None):
    """Give a file to a new owner, or to nobody if ``owner_id`` is None.

    No permission check is made: ``actor`` is only recorded as who did it.
    Returns True if the owner changed.
    """
    row = await _get_file_record(datasette, file_id)
    if row is None:
        raise ValueError(f"File not found: {file_id}")
    return await _transfer_file(datasette, row, owner_id, actor)


async def file_info(request, datasette):
    """GET /-/files/{file_id} - HTML info page about a file."""
    if request.method != "GET":
        return Response.text("Method not allowed", status=405, headers={"Allow": "GET"})

    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]

    file_dict = dict(row)

    source_slug = row["source_slug"]
    preview_bytes = b""
    if source_slug in _sources:
        try:
            preview_bytes = await _sources[source_slug].read_bytes(row["path"])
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

    actor_id = _actor_id(request.actor)
    can_edit = await _can_edit_file(datasette, request.actor, row)
    history = []
    if can_edit:
        history = [
            dict(r)
            for r in (
                await datasette.get_internal_database().execute(
                    "SELECT * FROM datasette_files_audit WHERE file_id = ? "
                    "ORDER BY id DESC LIMIT 50",
                    [file_id],
                )
            ).rows
        ]

    return Response.html(
        await datasette.render_template(
            "file_info.html",
            {
                "file": file_dict,
                "file_actions": get_file_actions,
                "is_owner": actor_id is not None and row["owner_id"] == actor_id,
                "can_edit": can_edit,
                "can_delete": await _can_delete_file(datasette, request.actor, row),
                "can_transfer": await _can_transfer_file(datasette, request.actor, row),
                "is_admin": await _is_admin(datasette, request.actor),
                "audience_description": _audience_description(
                    datasette, row["source_audience"]
                ),
                "history": history,
            },
            request=request,
        )
    )


async def file_json(request, datasette):
    """GET /-/files/{file_id}.json - file metadata as JSON."""
    row = await _require_viewable_file(datasette, request)
    return Response.json(dict(row))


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
    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]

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
    cache_key = _thumbnail_cache_key(settings)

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
               VALUES (?, ?, ?, ?, ?, datetime('now'))""",
            [file_id, status, reason, generator, cache_key],
        )

    hit, cached_result = await cache_state()
    if hit:
        return cached_result

    content_type = row["content_type"] or ""
    filename = row["filename"]
    source_slug = row["source_slug"]

    if source_slug not in _sources:
        # A missing source is a configuration state, not a property of the file:
        # detecting it costs nothing and it may come back, so never cache it.
        return None

    storage = _sources[source_slug]

    matching_generators = []
    for generator in _thumbnail_generators:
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
                           VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        [
                            file_id,
                            result.thumb_bytes,
                            result.content_type,
                            result.width,
                            result.height,
                            generator.name,
                            cache_key,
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
    row = await _require_viewable_file(datasette, request)

    source_slug = row["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = _sources[source_slug]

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
        return Response.json({"files": {}, "not_shared": []})

    # One query answers for every ID. Files the actor may not view are left
    # out of "files" and listed, by ID alone, in "not_shared". An ID in
    # neither does not exist.
    ids = ids[:BATCH_MAX_IDS]
    vis_sql, params = await _visibility(datasette, request.actor)
    id_params = {f"_batch_id_{i}": file_id for i, file_id in enumerate(ids)}
    placeholders = ", ".join(f":{key}" for key in id_params)
    db = datasette.get_internal_database()
    rows = (
        await db.execute(
            f"""
            SELECT f.id, f.filename, f.content_type, f.size, f.width, f.height,
                   f.state, f.owner_id, s.slug as source_slug
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE f.id IN ({placeholders}) AND {vis_sql}
            """,
            dict(params, **id_params),
        )
    ).rows

    actor_id = _actor_id(request.actor)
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
            "state": row["state"],
            "is_owner": actor_id is not None and row["owner_id"] == actor_id,
            "download_url": datasette.urls.path(f"/-/files/{file_id}/download"),
            "thumbnail_url": datasette.urls.path(f"/-/files/{file_id}/thumbnail"),
            "info_url": datasette.urls.path(f"/-/files/{file_id}"),
        }

    not_shared = []
    hidden_ids = [file_id for file_id in ids if file_id not in files]
    if hidden_ids:
        hidden_params = {f"_hid_{i}": file_id for i, file_id in enumerate(hidden_ids)}
        existing = {
            row["id"]
            for row in (
                await db.execute(
                    "SELECT id FROM datasette_files WHERE id IN ({})".format(
                        ", ".join(f":{key}" for key in hidden_params)
                    ),
                    hidden_params,
                )
            ).rows
        }
        not_shared = [file_id for file_id in hidden_ids if file_id in existing]

    return Response.json(
        {"files": files, "not_shared": not_shared},
        headers={"Cache-Control": "private, no-store"},
    )


async def sources_json(request, datasette):
    """GET /-/files/sources.json - list all configured sources."""
    access = await _source_access(datasette, request.actor)
    db = datasette.get_internal_database()
    settings = {
        row["slug"]: row
        for row in (await db.execute("SELECT * FROM datasette_files_sources")).rows
    }
    sources = []
    for slug, entry in sorted(access.items()):
        meta = _source_meta[slug]
        caps = meta["capabilities"]
        row = settings[slug]
        sources.append(
            {
                "slug": slug,
                "label": row["label"],
                "storage_type": meta["storage_type"],
                "audience": row["audience"],
                "audience_description": _audience_description(
                    datasette, row["audience"]
                ),
                "default_state": row["default_state"],
                "can_browse": entry["browse"],
                "can_upload": entry["upload"] and caps.can_upload,
                "can_manage": entry["manage"],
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


PAGE_SIZE = 20
BATCH_MAX_IDS = 100


def _require_signed_in(request):
    """Listing and searching files is never open to logged-out visitors."""
    if _actor_id(request.actor) is None:
        raise Forbidden("Sign in to browse files")


_LIST_COLUMNS = """
    f.id, f.filename, f.content_type, f.size, f.width, f.height,
    f.created_at, f.uploaded_by, f.owner_id, f.state, s.slug as source_slug
"""


async def _list_files(
    db, vis_sql, vis_params, source_filter=None, offset=0, limit=PAGE_SIZE
):
    """List recent files the actor may view, with pagination."""
    where_source = "AND s.slug = :source_filter" if source_filter else ""
    params = dict(vis_params)
    if source_filter:
        params["source_filter"] = source_filter

    count_sql = f"""
        SELECT COUNT(*) as count
        FROM datasette_files f
        JOIN datasette_files_sources s ON f.source_id = s.id
        WHERE {vis_sql}
        {where_source}
    """
    total = (await db.execute(count_sql, params)).first()["count"]

    list_sql = f"""
        SELECT {_LIST_COLUMNS}
        FROM datasette_files f
        JOIN datasette_files_sources s ON f.source_id = s.id
        WHERE {vis_sql}
        {where_source}
        ORDER BY f.created_at DESC, f.id DESC
        LIMIT :_limit OFFSET :_offset
    """
    params["_limit"] = limit
    params["_offset"] = offset
    files = [dict(row) for row in (await db.execute(list_sql, params)).rows]
    return files, total


async def search_files(request, datasette):
    """GET /-/files/search - search the files the actor may view."""
    _require_signed_in(request)
    q = request.args.get("q", "").strip()
    source_filter = request.args.get("source", "").strip()

    db = datasette.get_internal_database()

    next_arg = request.args.get("_next")

    # The same rule that guards a single file decides what is listed here
    vis_sql, vis_params = await _visibility(datasette, request.actor)
    source_where = "AND s.slug = :source_filter" if source_filter else ""

    total = 0
    next_value = None
    if q and _FILE_ID_RE.match(q):
        search_sql = f"""
            SELECT {_LIST_COLUMNS}
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE f.id = :file_id
            AND {vis_sql}
            {source_where}
            LIMIT 1
        """
        params = dict(vis_params, file_id=q)
        if source_filter:
            params["source_filter"] = source_filter
        files = [dict(row) for row in (await db.execute(search_sql, params)).rows]
        total = len(files)
    elif q:
        # Build prefix query: append * to each term for prefix matching, OR between terms
        terms = ['"{}"*'.format(term.replace('"', '""')) for term in q.split() if term]
        fts_q = " OR ".join(terms) if len(terms) > 1 else terms[0] if terms else q
        count_sql = f"""
            SELECT COUNT(*) as count
            FROM datasette_files_fts fts
            JOIN datasette_files f ON fts.id = f.id
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE datasette_files_fts MATCH :q
            AND {vis_sql}
            {source_where}
        """
        next_where = ""
        if next_arg:
            try:
                components = urlsafe_components(next_arg)
                if len(components) == 2:
                    params_rank = float(components[0])
                    next_where = """
                        AND (
                            fts.rank > :_next_rank
                            OR (fts.rank = :_next_rank AND f.id > :_next_id)
                        )
                    """
            except (TypeError, ValueError):
                pass

        search_sql = f"""
            SELECT {_LIST_COLUMNS},
                   fts.rank AS _rank
            FROM datasette_files_fts fts
            JOIN datasette_files f ON fts.id = f.id
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE datasette_files_fts MATCH :q
            AND {vis_sql}
            {source_where}
            {next_where}
            ORDER BY fts.rank, f.id
            LIMIT :_limit
        """
        params = dict(vis_params, q=fts_q)
        if source_filter:
            params["source_filter"] = source_filter
        total = (await db.execute(count_sql, params)).first()["count"]
        if next_where:
            params["_next_rank"] = params_rank
            params["_next_id"] = components[1]
        params["_limit"] = PAGE_SIZE + 1
        files = [dict(row) for row in (await db.execute(search_sql, params)).rows]
        if len(files) > PAGE_SIZE:
            files = files[:PAGE_SIZE]
            next_value = "{},{}".format(
                tilde_encode(str(files[-1]["_rank"])),
                tilde_encode(files[-1]["id"]),
            )
        for file in files:
            file.pop("_rank")
    else:
        next_where = ""
        params = dict(vis_params)
        if source_filter:
            params["source_filter"] = source_filter
        count_sql = f"""
            SELECT COUNT(*) as count
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE {vis_sql}
            {source_where}
        """
        total = (await db.execute(count_sql, params)).first()["count"]
        if next_arg:
            try:
                components = urlsafe_components(next_arg)
                if len(components) == 2:
                    next_where = """
                        AND (
                            f.created_at < :_next_created_at
                            OR (f.created_at = :_next_created_at AND f.id < :_next_id)
                        )
                    """
                    params["_next_created_at"] = components[0]
                    params["_next_id"] = components[1]
            except ValueError:
                pass

        search_sql = f"""
            SELECT {_LIST_COLUMNS}
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE {vis_sql}
            {source_where}
            {next_where}
            ORDER BY f.created_at DESC, f.id DESC
            LIMIT :_limit
        """
        params["_limit"] = PAGE_SIZE + 1
        files = [dict(row) for row in (await db.execute(search_sql, params)).rows]
        if len(files) > PAGE_SIZE:
            files = files[:PAGE_SIZE]
            next_value = "{},{}".format(
                tilde_encode(files[-1]["created_at"]),
                tilde_encode(files[-1]["id"]),
            )

    # Sources the actor can do anything with, for the source filter
    browsable_sources = sorted(await _source_access(datasette, request.actor))

    is_json = request.path.endswith(".json")
    if is_json:
        return Response.json(
            {
                "q": q,
                "source": source_filter,
                "files": files,
                "sources": browsable_sources,
                "total": total,
                "next": next_value,
            },
            headers={"Cache-Control": "private, no-store"},
        )

    return Response.html(
        await datasette.render_template(
            "files_search.html",
            {
                "q": q,
                "source_filter": source_filter,
                "files": files,
                "sources": browsable_sources,
                "show_source": True,
                "total": total,
                "next": next_value,
                "actor_id": _actor_id(request.actor),
            },
            request=request,
        )
    )


async def source_files(request, datasette):
    """GET /-/files/source/{source_slug} - the files in a source the actor may view."""
    _require_signed_in(request)
    source_slug = request.url_vars["source_slug"]
    access = (await _source_access(datasette, request.actor)).get(source_slug)
    if access is None:
        # Unknown, or nothing this actor can do with it: indistinguishable
        raise NotFound(f"Source not found: {source_slug}")

    source = await _source_row(datasette, source_slug)
    db = datasette.get_internal_database()
    try:
        page = int(request.args.get("page", "1"))
    except ValueError:
        page = 1
    if page < 1:
        page = 1
    offset = (page - 1) * PAGE_SIZE

    vis_sql, vis_params = await _visibility(datasette, request.actor)
    files, total = await _list_files(
        db,
        vis_sql,
        vis_params,
        source_filter=source_slug,
        offset=offset,
        limit=PAGE_SIZE,
    )
    total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)

    return Response.html(
        await datasette.render_template(
            "files_source.html",
            {
                "source_slug": source_slug,
                "source": dict(source),
                "audience_description": _audience_description(
                    datasette, source["audience"]
                ),
                "files": files,
                "can_upload": access["upload"]
                and _sources[source_slug].capabilities.can_upload,
                "can_manage": access["manage"],
                "page": page,
                "total_pages": total_pages,
                "total": total,
                "actor_id": _actor_id(request.actor),
            },
            request=request,
        )
    )


async def _can_create_source(datasette, actor):
    """Creating a source needs files-create-source, and somewhere to put it."""
    if _actor_id(actor) is None or "storage" not in _runtime_storage:
        return False
    return await datasette.allowed(action="files-create-source", actor=actor)


async def files_index(request, datasette):
    """GET /-/files - the sources this actor can use, with file counts."""
    _require_signed_in(request)
    db = datasette.get_internal_database()

    access = await _source_access(datasette, request.actor)
    vis_sql, vis_params = await _visibility(datasette, request.actor)

    # Counts are of the files this actor can see, not of everything stored
    counts = {
        row["slug"]: row["file_count"]
        for row in (
            await db.execute(
                f"""
                SELECT s.slug, COUNT(f.id) as file_count
                FROM datasette_files f
                JOIN datasette_files_sources s ON f.source_id = s.id
                WHERE {vis_sql}
                GROUP BY s.slug
                """,
                vis_params,
            )
        ).rows
    }
    settings = {
        row["slug"]: row
        for row in (await db.execute("SELECT * FROM datasette_files_sources")).rows
    }
    sources = [
        {
            "slug": slug,
            "label": settings[slug]["label"],
            "owner_id": settings[slug]["owner_id"],
            "audience": settings[slug]["audience"],
            "audience_description": _audience_description(
                datasette, settings[slug]["audience"]
            ),
            "file_count": counts.get(slug, 0),
            "can_manage": entry["manage"],
        }
        for slug, entry in sorted(access.items())
    ]

    return Response.html(
        await datasette.render_template(
            "files_index.html",
            {
                "sources": sources,
                "can_create_source": await _can_create_source(datasette, request.actor),
                "is_admin": await _is_admin(datasette, request.actor),
            },
            request=request,
        )
    )


# --- Sources created at runtime ---


def _validate_source_settings(datasette, audience, default_state):
    """Return an error message for bad source settings, or None."""
    if audience not in SOURCE_AUDIENCES:
        return f"audience must be one of: {', '.join(SOURCE_AUDIENCES)}"
    if audience == AUDIENCE_PUBLIC and not _public_allowed(datasette):
        return "This Datasette does not allow sources to be public"
    if default_state not in FILE_STATES:
        return f"default_state must be one of: {', '.join(FILE_STATES)}"
    return None


async def create_source(
    datasette,
    *,
    slug,
    owner_id,
    label=None,
    audience=AUDIENCE_COLLABORATORS,
    default_state=STATE_PRIVATE,
):
    """Create a source inside the operator's ``new_source_storage``.

    The source's files are kept under their own path prefix in that
    storage backend. Raises ValueError if the settings are invalid, the
    slug is taken, or no ``new_source_storage`` is configured.
    """
    if "storage" not in _runtime_storage:
        raise ValueError("Creating sources is not enabled: no new_source_storage")
    if not isinstance(slug, str) or not _SOURCE_SLUG_RE.match(slug):
        raise ValueError(
            "slug must be lowercase letters, numbers and hyphens, "
            "starting with a letter or number"
        )
    error = _validate_source_settings(datasette, audience, default_state)
    if error:
        raise ValueError(error)
    if await _source_row(datasette, slug) is not None:
        # Slugs are never reused: permissions are keyed by slug, so a new
        # source must not inherit what an old one was granted.
        raise ValueError(f"A source called {slug} already exists")

    await datasette.get_internal_database().execute_write(
        """
        INSERT INTO datasette_files_sources
            (slug, storage_type, config, label, owner_id, audience,
             default_state, path_prefix, is_runtime)
        VALUES
            (:slug, :storage_type, '{}', :label, :owner_id, :audience,
             :default_state, :path_prefix, 1)
        """,
        {
            "slug": slug,
            "storage_type": _runtime_storage["storage_type"],
            "label": label or None,
            "owner_id": owner_id,
            "audience": audience,
            "default_state": default_state,
            "path_prefix": f"{slug}/",
        },
    )
    row = await _source_row(datasette, slug)
    _register_source(row, _runtime_storage["storage"])
    return dict(row)


async def _request_fields(request):
    """Read a POST body as JSON or as a form, returning (dict, is_json)."""
    content_type = request.headers.get("content-type", "")
    if "application/json" in content_type:
        try:
            body = json.loads(await request.post_body())
        except (json.JSONDecodeError, ValueError):
            return None, True
        return (body if isinstance(body, dict) else None), True
    return dict(await request.post_vars()), False


async def create_source_view(request, datasette):
    """GET/POST /-/files/-/create-source - make a new source."""
    if not await _can_create_source(datasette, request.actor):
        raise Forbidden("Permission denied: files-create-source")

    context = {
        "audiences": _audience_choices(datasette),
        "states": FILE_STATES,
        "values": {
            "slug": "",
            "label": "",
            "audience": AUDIENCE_COLLABORATORS,
            "default_state": STATE_SHARED,
        },
        "error": None,
    }
    if request.method == "POST":
        fields, is_json = await _request_fields(request)
        if fields is None:
            return _error("Invalid JSON")
        values = {
            "slug": str(fields.get("slug") or "").strip(),
            "label": str(fields.get("label") or "").strip(),
            "audience": fields.get("audience") or AUDIENCE_COLLABORATORS,
            "default_state": fields.get("default_state") or STATE_PRIVATE,
        }
        try:
            source = await create_source(
                datasette, owner_id=_actor_id(request.actor), **values
            )
        except ValueError as ex:
            if is_json:
                return _error(str(ex))
            context["values"] = values
            context["error"] = str(ex)
        else:
            if is_json:
                return Response.json({"ok": True, "source": source}, status=201)
            return Response.redirect(
                datasette.urls.path(f"/-/files/source/{source['slug']}")
            )
    elif request.method != "GET":
        return Response.text(
            "Method not allowed", status=405, headers={"Allow": "GET, POST"}
        )

    return Response.html(
        await datasette.render_template(
            "files_create_source.html", context, request=request
        )
    )


def _audience_choices(datasette):
    choices = [
        (AUDIENCE_COLLABORATORS, "Collaborators - only people added to this source"),
        (AUDIENCE_MEMBERS, "Members - every signed-in user"),
    ]
    if _public_allowed(datasette):
        choices.append(
            (AUDIENCE_PUBLIC, "Public - anyone, including logged-out visitors")
        )
    return choices


async def source_settings_view(request, datasette):
    """GET/POST /-/files/source/{source_slug}/-/settings - manage a source."""
    _require_signed_in(request)
    source_slug = request.url_vars["source_slug"]
    access = (await _source_access(datasette, request.actor)).get(source_slug)
    if access is None:
        raise NotFound(f"Source not found: {source_slug}")
    if not access["manage"]:
        raise Forbidden("Permission denied: files-manage on source " + source_slug)

    source = await _source_row(datasette, source_slug)
    is_admin = await _is_admin(datasette, request.actor)
    # datasette.yaml is the authority for sources it defines
    editable = bool(source["is_runtime"])
    error = None

    if request.method == "POST":
        fields, is_json = await _request_fields(request)
        if fields is None:
            return _error("Invalid JSON")
        if not editable:
            error = "This source is defined in datasette.yaml and is changed there"
        else:
            audience = fields.get("audience") or source["audience"]
            default_state = fields.get("default_state") or source["default_state"]
            label = str(fields.get("label") or "").strip() or None
            owner_id = source["owner_id"]
            if "owner_id" in fields:
                new_owner = str(fields.get("owner_id") or "").strip() or None
                if new_owner != owner_id:
                    # Only the source's owner or an admin hands it on
                    if owner_id != _actor_id(request.actor) and not is_admin:
                        error = "Only the source's owner can transfer it"
                    elif new_owner is None and not is_admin:
                        error = "Only a files admin can leave a source with no owner"
                    else:
                        owner_id = new_owner
            error = error or _validate_source_settings(
                datasette, audience, default_state
            )
            if not error:
                await datasette.get_internal_database().execute_write(
                    """
                    UPDATE datasette_files_sources
                    SET label = ?, audience = ?, default_state = ?, owner_id = ?
                    WHERE slug = ?
                    """,
                    [label, audience, default_state, owner_id, source_slug],
                )
        if is_json:
            if error:
                return _error(error)
            return Response.json(
                {"ok": True, "source": dict(await _source_row(datasette, source_slug))}
            )
        if not error:
            datasette.add_message(request, "Source settings saved")
            return Response.redirect(
                datasette.urls.path(f"/-/files/source/{source_slug}/-/settings")
            )
    elif request.method != "GET":
        return Response.text(
            "Method not allowed", status=405, headers={"Allow": "GET, POST"}
        )

    db = datasette.get_internal_database()
    shared_count = (
        await db.execute(
            "SELECT COUNT(*) AS c FROM datasette_files WHERE source_id = ? "
            "AND state = 'shared'",
            [source["id"]],
        )
    ).first()["c"]

    acl_url = None
    if _acl_installed():
        acl_url = datasette.urls.path(
            f"/-/acl/resource/{FileSourceResource.name}/{tilde_encode(source_slug)}"
        )

    return Response.html(
        await datasette.render_template(
            "files_source_settings.html",
            {
                "source": dict(source),
                "source_slug": source_slug,
                "editable": editable,
                "audiences": _audience_choices(datasette),
                "states": FILE_STATES,
                "audience_description": _audience_description(
                    datasette, source["audience"]
                ),
                "shared_count": shared_count,
                "acl_url": acl_url,
                "can_transfer": is_admin
                or source["owner_id"] == _actor_id(request.actor),
                "error": error,
            },
            request=request,
        )
    )


def _acl_installed():
    try:
        import datasette_acl  # noqa: F401
    except ImportError:
        return False
    return True


# --- Files admin: who owns what ---


async def _owner_counts(datasette):
    rows = (await datasette.get_internal_database().execute("""
            SELECT owner_id,
                   COUNT(*) AS total,
                   SUM(state = 'private') AS private,
                   SUM(state = 'shared') AS shared,
                   COALESCE(SUM(size), 0) AS total_size,
                   MAX(created_at) AS latest
            FROM datasette_files
            GROUP BY owner_id
            ORDER BY owner_id IS NULL, owner_id
            """)).rows
    return [dict(row) for row in rows]


async def owners_view(request, datasette):
    """GET /-/files/owners[.json] - file counts per owner, for files admins."""
    if not await _is_admin(datasette, request.actor):
        raise Forbidden("Permission denied: files-admin")
    if request.method != "GET":
        return Response.text("Method not allowed", status=405, headers={"Allow": "GET"})

    owners = await _owner_counts(datasette)
    if request.path.endswith(".json"):
        return Response.json({"owners": owners})

    actor_ids = [o["owner_id"] for o in owners if o["owner_id"] is not None]
    actors = await datasette.actors_from_ids(actor_ids) if actor_ids else {}
    for owner in owners:
        actor = actors.get(owner["owner_id"]) or {}
        owner["name"] = actor.get("name") or actor.get("username")

    recent = [dict(row) for row in (await datasette.get_internal_database().execute("""
                SELECT a.*, f.filename
                FROM datasette_files_audit a
                LEFT JOIN datasette_files f ON f.id = a.file_id
                ORDER BY a.id DESC LIMIT 30
                """)).rows]
    return Response.html(
        await datasette.render_template(
            "files_owners.html",
            {"owners": owners, "recent": recent},
            request=request,
        )
    )


async def reassign_files(datasette, *, from_owner_id, to_owner_id, actor=None):
    """Move every file owned by one actor to another (None means no owner).

    Each move is recorded. Returns the number of files reassigned.
    """
    if from_owner_id == to_owner_id:
        return 0
    db = datasette.get_internal_database()
    rows = (
        await db.execute(
            f"""
            SELECT {_FILE_ROW_COLUMNS}
            FROM datasette_files f
            JOIN datasette_files_sources s ON f.source_id = s.id
            WHERE f.owner_id IS :from_owner_id
            """,
            {"from_owner_id": from_owner_id},
        )
    ).rows
    for row in rows:
        await _transfer_file(datasette, row, to_owner_id, actor)
    return len(rows)


async def owners_reassign_view(request, datasette):
    """POST /-/files/owners/-/reassign - bulk transfer of one owner's files."""
    if not await _is_admin(datasette, request.actor):
        raise Forbidden("Permission denied: files-admin")
    if request.method != "POST":
        return Response.text(
            "Method not allowed", status=405, headers={"Allow": "POST"}
        )

    fields, is_json = await _request_fields(request)
    if fields is None:
        return _error("Invalid JSON")

    def owner_value(key):
        value = fields.get(key)
        if value is None:
            return None
        return str(value).strip() or None

    from_owner_id = owner_value("from_owner_id")
    to_owner_id = owner_value("to_owner_id")
    if from_owner_id == to_owner_id:
        message = "Choose two different owners"
        if is_json:
            return _error(message)
        datasette.add_message(request, message, datasette.ERROR)
        return Response.redirect(datasette.urls.path("/-/files/owners"))

    moved = await reassign_files(
        datasette,
        from_owner_id=from_owner_id,
        to_owner_id=to_owner_id,
        actor=request.actor,
    )
    if is_json:
        return Response.json({"ok": True, "reassigned": moved})
    datasette.add_message(
        request,
        "Reassigned {} file{} from {} to {}".format(
            moved,
            "" if moved == 1 else "s",
            from_owner_id or "no owner",
            to_owner_id or "no owner",
        ),
    )
    return Response.redirect(datasette.urls.path("/-/files/owners"))


@hookimpl
def register_routes():
    return [
        (r"^/-/files/search\.json$", search_files),
        (r"^/-/files/search$", search_files),
        (r"^/-/files/batch\.json$", batch_json),
        (r"^/-/files/sources\.json$", sources_json),
        (r"^/-/files/owners/-/reassign$", owners_reassign_view),
        (r"^/-/files/owners\.json$", owners_view),
        (r"^/-/files/owners$", owners_view),
        (r"^/-/files/-/create-source$", create_source_view),
        # New unified upload API (prepare/upload/complete)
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
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/-/transfer$", file_transfer),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)\.json$", file_json),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/thumbnail$", file_thumbnail),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)/download$", file_download),
        (r"^/-/files/(?P<file_id>df-[a-z0-9]+)$", file_info),
        (
            r"^/-/files/source/(?P<source_slug>[^/]+)/-/settings$",
            source_settings_view,
        ),
        (r"^/-/files/source/(?P<source_slug>[^/]+)$", source_files),
        (r"^/-/files$", files_index),
    ]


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
    row = await _require_viewable_file(datasette, request)
    file_id = row["id"]

    source_slug = row["source_slug"]
    if source_slug not in _sources:
        raise NotFound(f"Source not found: {source_slug}")

    storage = _sources[source_slug]
    file_dict = dict(row)

    if request.method == "GET":
        # Read file content for preview
        content = await storage.read_file(row["path"])
        # Use up to 64KB for preview/sniffing
        preview_bytes = content[: 64 * 1024]
        columns, preview_rows, dialect = _parse_csv_preview(preview_bytes)

        # Check if there are more rows than shown
        total_lines = content.count(b"\n")
        has_more_rows = total_lines > len(preview_rows) + 1

        # Default table name from filename without extension
        filename = row["filename"]
        default_table_name = filename.rsplit(".", 1)[0] if "." in filename else filename

        # Get writable databases
        databases = [
            db_name
            for db_name in datasette.databases
            if db_name != "_internal" and not datasette.get_database(db_name).is_memory
        ]
        if not databases:
            # Fallback to memory databases if no file-based DBs
            databases = [
                db_name for db_name in datasette.databases if db_name != "_internal"
            ]

        return Response.html(
            await datasette.render_template(
                "files_import.html",
                {
                    "file": file_dict,
                    "columns": columns,
                    "preview_rows": preview_rows,
                    "has_more_rows": has_more_rows,
                    "default_table_name": default_table_name,
                    "databases": databases,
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

    # Verify target database exists
    try:
        target_db = datasette.get_database(database_name)
    except KeyError:
        return Response.json(
            {"error": f"Database not found: {database_name}"}, status=400
        )

    # Check create-table permission
    from datasette.resources import DatabaseResource

    if not await datasette.allowed(
        action="create-table",
        resource=DatabaseResource(database=database_name),
        actor=request.actor,
    ):
        return Response.json({"error": "Permission denied: create-table"}, status=403)

    # Check insert-row permission
    if not await datasette.allowed(
        action="insert-row",
        resource=DatabaseResource(database=database_name),
        actor=request.actor,
    ):
        return Response.json({"error": "Permission denied: insert-row"}, status=403)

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

    row = await _require_viewable_file(datasette, request)

    internal_db = datasette.get_internal_database()
    job_row = (
        await internal_db.execute(
            "SELECT * FROM _datasette_files_imports WHERE id = :id AND file_id = :file_id",
            {"id": import_id, "file_id": file_id},
        )
    ).first()

    if job_row is None:
        raise NotFound(f"Import job not found: {import_id}")

    job = dict(job_row)

    is_json = request.path.endswith(".json")
    if is_json:
        table_url = f"/{job['database_name']}/{job['table_name']}"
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
                "file": dict(row),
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
async def homepage_actions(datasette, actor, request):
    # Any signed-in user may have files of their own, or shared with them
    if _actor_id(actor) is not None and _sources:
        return [
            {
                "href": datasette.urls.path("/-/files"),
                "label": "Manage files",
                "description": "Browse and manage uploaded files",
            }
        ]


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
