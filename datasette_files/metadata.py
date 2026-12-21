"""Opt-in metadata extraction and caching for Datasette Files."""

import asyncio
import hashlib
import io
import json
import logging
import math
import mimetypes
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from datasette.utils import await_me_maybe

from .base import DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES, FileTooLarge, Storage
from .library import file_record

MAX_SOURCE_BYTES = 16 * 1024 * 1024
MAX_RESULT_BYTES = 64 * 1024
EXTRACT_TIMEOUT = 30
logger = logging.getLogger(__name__)
RESERVED_KEYS = {
    "file_id",
    "content_hash",
    "content_type",
    "created_at",
    "uploaded_by",
    "search_text",
    "metadata_text",
    "source_slug",
    "batch_id",
    "folder_id",
    "folder_name",
    "owner_id",
    "source_id",
    "download_url",
    "thumbnail_url",
}


@dataclass(frozen=True)
class MetadataExtractor:
    """Register once per Datasette instance. Keys are scoped to the extractor."""

    name: str
    fields: dict
    extract: Callable
    version: str = "1"
    content_types: tuple[str, ...] = ()
    search_fields: tuple[str, ...] = ()
    external: bool = False
    on_upload: bool = False


def _exif_value(value):
    """Keep small, portable values. Skip opaque binary data and non-finite numbers."""
    if isinstance(value, str):
        return value.rstrip("\x00").strip()[:1024]
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return value
    if isinstance(value, (list, tuple)) and len(value) <= 16:
        return [_exif_value(v) for v in value]
    if isinstance(value, (bytes, dict)):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (ValueError, TypeError, ArithmeticError):
        return None


def _coordinate(dms, ref, directions, limit):
    if ref not in directions or not isinstance(dms, list) or len(dms) != 3:
        return None
    if not all(isinstance(x, (int, float)) and x >= 0 for x in dms):
        return None
    degrees, minutes, seconds = dms
    value = degrees + minutes / 60 + seconds / 3600
    if minutes < 60 and seconds < 60 and value <= limit:
        return value if ref == directions[0] else -value


def _exif_data(content):
    from PIL import ExifTags, Image

    with Image.open(
        io.BytesIO(content), formats=["JPEG", "TIFF", "PNG", "WEBP", "GIF", "BMP"]
    ) as image:
        result = {"width": image.width, "height": image.height}
        exif = image.getexif()
        tags = {}
        for source in (exif, exif.get_ifd(34665)):
            for tag, value in source.items():
                name = ExifTags.TAGS.get(tag)
                if name and tag not in (34665, 34853, 37500):
                    value = _exif_value(value)
                    if value is not None:
                        tags[name] = value
        gps = {}
        for tag, value in exif.get_ifd(34853).items():
            name = ExifTags.GPSTAGS.get(tag)
            if name and (safe := _exif_value(value)) is not None:
                gps[name] = safe
    if gps:
        tags["GPSInfo"] = gps
        result["latitude"] = _coordinate(
            gps.get("GPSLatitude"), gps.get("GPSLatitudeRef"), ("N", "S"), 90
        )
        result["longitude"] = _coordinate(
            gps.get("GPSLongitude"), gps.get("GPSLongitudeRef"), ("E", "W"), 180
        )
    for key, tag in (("make", "Make"), ("model", "Model"), ("lens_model", "LensModel")):
        if isinstance(tags.get(tag), str):
            result[key] = tags[tag]
    if tags.get("Orientation") in range(1, 9):
        result["orientation"] = int(tags["Orientation"])
    try:
        taken = datetime.strptime(tags["DateTimeOriginal"], "%Y:%m:%d %H:%M:%S")
    except (KeyError, TypeError, ValueError):
        pass
    else:
        offset = tags.get("OffsetTimeOriginal")
        if not isinstance(offset, str) or not re.fullmatch(
            r"[+-](?:[01]\d|2[0-3]):[0-5]\d", offset
        ):
            offset = ""
        result["datetime_original"] = taken.isoformat() + offset
    if tags:
        encoded = json.dumps(tags, ensure_ascii=False, sort_keys=True)
        if len(encoded.encode()) <= MAX_RESULT_BYTES // 2:
            result["json"] = encoded
    return result


async def _exif(file_bytes, **kwargs):
    if sys.platform == "emscripten":
        # Datasette Lite already runs in a web worker and cannot spawn processes.
        await asyncio.sleep(0)
        return _exif_data(file_bytes)

    # The subprocess can be killed on timeout even when a codec is in native code.
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "datasette_files.metadata",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        stdout, _ = await process.communicate(file_bytes)
    except asyncio.CancelledError:
        if process.returncode is None:
            process.kill()
        await process.wait()
        raise
    if process.returncode:
        raise ValueError("Invalid image")
    return json.loads(stdout)


EXIF = MetadataExtractor(
    name="exif",
    fields={
        "width": {"type": "INTEGER", "label": "Width (pixels)"},
        "height": {"type": "INTEGER", "label": "Height (pixels)"},
        "datetime_original": {
            "type": "TEXT",
            "label": "Date taken",
            "description": "Camera time in ISO 8601 format with the UTC offset when recorded.",
        },
        "latitude": {"type": "REAL", "label": "Latitude"},
        "longitude": {"type": "REAL", "label": "Longitude"},
        "make": {"type": "TEXT", "label": "Camera make"},
        "model": {"type": "TEXT", "label": "Camera model"},
        "lens_model": {"type": "TEXT", "label": "Lens model"},
        "orientation": {"type": "INTEGER", "label": "Orientation"},
        "json": {
            "type": "TEXT",
            "label": "EXIF JSON",
            "description": "Includes GPS and other potentially sensitive camera metadata.",
        },
    },
    extract=_exif,
    content_types=(
        "image/jpeg",
        "image/tiff",
        "image/png",
        "image/webp",
        "image/gif",
        "image/bmp",
    ),
)


def _validate(extractor, existing):
    if not isinstance(extractor, MetadataExtractor) or not callable(extractor.extract):
        raise TypeError("Expected a MetadataExtractor")
    if type(extractor.external) is not bool or type(extractor.on_upload) is not bool:
        raise ValueError("Expected boolean extractor flags")
    identifier = r"[a-z][a-z0-9_]{0,62}"
    if not re.fullmatch(identifier, extractor.name) or extractor.name in existing:
        raise ValueError("Invalid or duplicate extractor name")
    if (
        not extractor.fields
        or not isinstance(extractor.version, str)
        or not extractor.version
    ):
        raise ValueError("An extractor needs fields and a version")
    used = {f"{e.name}_{key}" for e in existing.values() for key in e.fields}
    for key, field in extractor.fields.items():
        if (
            not re.fullmatch(identifier, key)
            or f"{extractor.name}_{key}" in used | RESERVED_KEYS
        ):
            raise ValueError("Invalid or duplicate field key")
        if (
            not isinstance(field.get("description", ""), str)
            or not isinstance(field["label"], str)
            or field["type"]
            not in (
                "TEXT",
                "INTEGER",
                "REAL",
            )
        ):
            raise ValueError("Invalid label or column type")
    for key in extractor.search_fields:
        if extractor.fields[key]["type"] != "TEXT":
            raise ValueError("Searchable fields must be TEXT")


async def _registry(datasette):
    from datasette.plugins import pm

    extractors = {"exif": EXIF}
    # Isolate registration errors so one faulty plugin cannot disable the rest.
    hooks = pm.hook.register_files_metadata_extractors.get_hookimpls()
    plugins = dict.fromkeys(impl.plugin for impl in hooks)
    for plugin in plugins:
        call = pm.subset_hook_caller(
            "register_files_metadata_extractors",
            remove_plugins=plugins.keys() - {plugin},
        )
        try:
            for hook in call(datasette=datasette):
                for extractor in await await_me_maybe(hook) or ():
                    try:
                        _validate(extractor, extractors)
                    except (ValueError, TypeError, KeyError, AttributeError):
                        logger.warning(
                            "Ignoring invalid file metadata extractor from %s",
                            pm.get_name(plugin),
                        )
                        continue
                    extractors[extractor.name] = extractor
        except (
            Exception
        ):  # noqa: BLE001 - third-party registration failures are isolated
            logger.warning(
                "File metadata registration failed for %s", pm.get_name(plugin)
            )
    return extractors


_REFRESH = """
UPDATE datasette_files SET metadata_text = COALESCE((
    SELECT group_concat(search_text, char(10)) FROM datasette_files_metadata
    WHERE file_id = datasette_files.id AND search_text != ''
), '') WHERE id = ?
"""


async def ensure_metadata_schema(datasette):
    state = datasette._files_state
    state.extractors = await _registry(datasette)
    state.metadata_limit = asyncio.Semaphore(1)
    versions = {name: e.version for name, e in state.extractors.items()}

    def setup(conn):
        columns = {r[1] for r in conn.execute("PRAGMA table_info(datasette_files)")}
        if "metadata_text" not in columns:
            conn.execute(
                "ALTER TABLE datasette_files ADD COLUMN metadata_text TEXT NOT NULL DEFAULT ''"
            )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS datasette_files_metadata (
                file_id TEXT NOT NULL REFERENCES datasette_files(id) ON DELETE CASCADE,
                extractor TEXT NOT NULL,
                version TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                data TEXT NOT NULL,
                search_text TEXT NOT NULL,
                PRIMARY KEY (file_id, extractor)
            )
        """)
        # SQLite connections may have foreign key enforcement disabled.
        conn.execute("""
            CREATE TRIGGER IF NOT EXISTS datasette_files_metadata_delete
            AFTER DELETE ON datasette_files BEGIN
                DELETE FROM datasette_files_metadata WHERE file_id = old.id;
            END
        """)
        conn.execute("""
            CREATE TRIGGER IF NOT EXISTS datasette_files_metadata_changed
            AFTER UPDATE OF content_hash ON datasette_files
            WHEN new.content_hash IS NOT old.content_hash BEGIN
                DELETE FROM datasette_files_metadata WHERE file_id = old.id;
                UPDATE datasette_files SET metadata_text = '' WHERE id = old.id;
            END
        """)
        # Don't leave stale indexed text after an extractor is upgraded or removed.
        for name, version in conn.execute(
            "SELECT DISTINCT extractor, version FROM datasette_files_metadata"
        ).fetchall():
            if versions.get(name) != version:
                ids = conn.execute(
                    "SELECT file_id FROM datasette_files_metadata WHERE extractor = ? AND version = ?",
                    [name, version],
                ).fetchall()
                conn.execute(
                    "DELETE FROM datasette_files_metadata WHERE extractor = ? AND version = ?",
                    [name, version],
                )
                conn.executemany(_REFRESH, ids)

    await datasette.get_internal_database().execute_write_fn(setup)


async def metadata_fields(datasette):
    return [
        {
            **{k: field[k] for k in ("label", "type", "description") if k in field},
            "key": f"{extractor.name}_{key}",
            "extractor": extractor.name,
            "external": extractor.external,
        }
        for extractor in datasette._files_state.extractors.values()
        for key, field in extractor.fields.items()
    ]


def _normalize(extractor, values):
    """Bound cache rows and return only the declared SQLite-compatible fields."""
    if not isinstance(values, dict):
        raise TypeError("Expected a dict")
    result = {}
    search = []
    for key, field in extractor.fields.items():
        value = values.get(key)
        if value is None:
            continue
        expected = field["type"]
        if expected == "TEXT":
            if isinstance(value, list) and all(isinstance(tag, str) for tag in value):
                value = ", ".join(value)
            if not isinstance(value, str):
                raise ValueError("Expected text")
        elif expected == "INTEGER":
            if type(value) is not int or not -(2**63) <= value < 2**63:
                raise ValueError("Expected a SQLite integer")
        elif type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError("Expected a finite number")
        else:
            value = float(value)
        result[f"{extractor.name}_{key}"] = value
        if key in extractor.search_fields:
            search.append(value)
    data = json.dumps(result, ensure_ascii=False)
    if len(data.encode()) > MAX_RESULT_BYTES:
        raise ValueError("Extractor returned too much data")
    return result, data, "\n".join(search)


async def _store(db, row, extractor, digest, data, search):
    def store(conn):
        saved = conn.execute(
            """
            INSERT INTO datasette_files_metadata
                (file_id, extractor, version, content_hash, data, search_text)
            SELECT id, ?, ?, ?, ?, ? FROM datasette_files
            WHERE id = ? AND content_hash IS ? AND folder_id = ?
            ON CONFLICT(file_id, extractor) DO UPDATE SET
                version = excluded.version, content_hash = excluded.content_hash,
                data = excluded.data, search_text = excluded.search_text
            """,
            (
                extractor.name,
                extractor.version,
                digest,
                data,
                search,
                row["id"],
                row["content_hash"],
                row["folder_id"],
            ),
        )
        if not saved.rowcount:
            raise ValueError("File changed")
        if extractor.search_fields:
            conn.execute(_REFRESH, [row["id"]])

    await db.execute_write_fn(store)


async def extract_metadata(datasette, row, extractors, actor, *, cache_only=False):
    """Run selected extractors on an authorized file. No default or wildcard selection."""
    state = datasette._files_state
    db = datasette.get_internal_database()
    warnings = []
    result = {}
    if not extractors:
        return result, warnings
    mime = (row["content_type"] or "").partition(";")[0].strip().lower()
    async with state.metadata_limit:
        content = None
        digest = row["content_hash"]
        for name in dict.fromkeys(extractors):
            extractor = state.extractors.get(name)
            if extractor is None:
                warnings.append("Unknown metadata extractor")
                continue
            kind = mime
            if extractor is EXIF and mime in ("", "application/octet-stream"):
                kind = mimetypes.guess_type(row["filename"])[0]
            if extractor.content_types and kind not in extractor.content_types:
                continue
            try:
                async with asyncio.timeout(EXTRACT_TIMEOUT):
                    cached = (
                        await db.execute(
                            """SELECT m.content_hash, m.data FROM datasette_files f
                            LEFT JOIN datasette_files_metadata m
                              ON m.file_id = f.id AND m.extractor = ? AND m.version = ?
                            WHERE f.id = ? AND f.folder_id = ? AND f.content_hash IS ?""",
                            [
                                name,
                                extractor.version,
                                row["id"],
                                row["folder_id"],
                                row["content_hash"],
                            ],
                        )
                    ).first()
                    if cached is None:
                        return {}, ["File changed or is no longer available"]
                    if digest and cached["content_hash"] == digest:
                        result.update(json.loads(cached["data"]))
                        continue
                    if cache_only and (digest or not cached["content_hash"]):
                        warnings.append(
                            f"{name}: no cached result, leaving fields empty"
                        )
                        continue
                    if content is None:
                        if (row["size"] or 0) > MAX_SOURCE_BYTES:
                            raise FileTooLarge.for_limit(MAX_SOURCE_BYTES)
                        storage = state.sources[row["source_slug"]]
                        if type(storage).read_file_limited is Storage.read_file_limited:
                            # The legacy adapter may perform an unbounded read.
                            raise ValueError("Backend needs bounded reads")
                        raw = await storage.read_file_limited(
                            row["path"], MAX_SOURCE_BYTES
                        )
                        if len(raw) > MAX_SOURCE_BYTES:
                            raise FileTooLarge.for_limit(MAX_SOURCE_BYTES)
                        content = raw
                        if not digest:
                            digest = "sha256:" + hashlib.sha256(content).hexdigest()
                            if cached["content_hash"] == digest:
                                result.update(json.loads(cached["data"]))
                                continue
                    if cache_only:
                        warnings.append(
                            f"{name}: no cached result, leaving fields empty"
                        )
                        continue
                    values = await extractor.extract(
                        file_bytes=content,
                        filename=row["filename"],
                        content_type=mime,
                        actor=actor,
                    )
                    fields, data, search = _normalize(extractor, values)
                    await _store(db, row, extractor, digest, data, search)
                    result.update(fields)
            except FileTooLarge:
                warnings.append(f"{name}: file exceeds the metadata read limit")
            except TimeoutError:
                warnings.append(f"{name}: metadata extraction timed out")
            except Exception:  # noqa: BLE001 - continue processing other extractors
                # Provider errors may contain file contents, API secrets or private paths.
                warnings.append(f"{name}: metadata extraction failed")
    return result, warnings


async def extract_on_upload(datasette, file_id, actor):
    """A committed upload succeeds even if an opt-in extractor fails."""
    try:
        config = datasette.plugin_config("datasette-files") or {}
        approved = config.get("metadata_on_upload", [])
        names = [
            e.name
            for e in datasette._files_state.extractors.values()
            if e.on_upload
            and (not e.external or (isinstance(approved, list) and e.name in approved))
        ]
        if names:
            row = await file_record(datasette, file_id)
            if row:
                _, warnings = await extract_metadata(datasette, row, names, actor)
                for warning in warnings:
                    logger.warning("Upload metadata for %s: %s", file_id, warning)
    except Exception:  # noqa: BLE001 - upload has already committed
        logger.warning("Upload metadata unavailable for %s", file_id)


if __name__ == "__main__":
    from .pillow_worker import _set_memory_limit

    _set_memory_limit(DEFAULT_THUMBNAIL_MEMORY_LIMIT_BYTES)
    print(json.dumps(_exif_data(sys.stdin.buffer.read(MAX_SOURCE_BYTES))))
