"""Common authorization, staging and publication for HTTP and plugin uploads."""

import asyncio
from dataclasses import dataclass
import hashlib
import re
import secrets
import time
from typing import BinaryIO

from datasette import Forbidden, NotFound, Response
from ulid import ULID

from .base import FileMetadata, FileTooLarge
from .filesystem import FilesystemStorage
from .folders import legacy_folder_id, personal_folder_id
from .library import can_folder, error, file_record, folder_record, json_body, post_only
from .metadata import extract_on_upload
from .storage import DEFAULT_MAX_FILE_SIZE, SQLiteStorage

_UPLOAD_TOKEN_TTL = 3600
_MAX_FILENAME_BYTES = 255


def _sanitize_filename(filename):
    """Remove path separators and other dangerous characters from a filename."""
    # Strip directory components
    filename = filename.replace("/", "_").replace("\\", "_")
    # Remove null bytes
    filename = filename.replace("\x00", "")
    return _truncate_filename(filename or "unnamed", _MAX_FILENAME_BYTES)


def _truncate_filename(filename, max_bytes):
    """Keep the extension when it fits and never split a UTF-8 character."""
    encoded = filename.encode("utf-8")
    if len(encoded) <= max_bytes:
        return filename

    stem, dot, ext = filename.rpartition(".")
    if dot and stem:
        stem_budget = max_bytes - len(ext.encode("utf-8")) - 1
        if stem_budget > 0:
            stem = stem.encode("utf-8")[:stem_budget].decode("utf-8", errors="ignore")
            return f"{stem}.{ext}"
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def _storage_path(storage, file_id, filename):
    ulid = file_id.removeprefix("df-")
    if isinstance(storage, FilesystemStorage):
        # Hash the ID so uploads made close together spread across directories.
        directory = hashlib.sha256(file_id.encode()).hexdigest()[:2]
        prefix = f"{ulid}-"
        name = _truncate_filename(filename, _MAX_FILENAME_BYTES - len(prefix))
        return f"{directory}/{prefix}{name}"
    return f"{ulid}/{filename}"


@dataclass
class Upload:
    source: str
    folder_id: str
    file_id: str
    filename: str
    path: str
    content_type: str
    actor_id: str | None
    legacy: bool
    expires: float
    batch_id: str | None = None
    meta: FileMetadata | None = None
    staged: BinaryIO | None = None
    busy: bool = False
    timer: asyncio.TimerHandle | None = None

    def close(self):
        if self.timer:
            self.timer.cancel()
        if self.staged is not None:
            self.staged.close()

    async def receive(self, ds, stream):
        storage = ds._files_state.sources[self.source]
        if isinstance(storage, SQLiteStorage):
            self.meta, self.staged = await storage.stage(
                self.path, stream, self.content_type
            )
        else:
            self.meta = await storage.receive_upload(
                self.path, stream, self.content_type
            )

    async def publish(self, ds, actor):
        if not await can_folder(ds, actor, self.folder_id, "files-add-to-folder"):
            raise Forbidden("Permission denied: files-add-to-folder")
        state = ds._files_state
        storage = state.sources[self.source]
        source_id = state.source_meta[self.source]["source_id"]
        # A legacy grant must not gain owner rights by changing upload URLs.
        owner = None if self.legacy else self.actor_id

        def save(conn):
            if self.staged is not None:
                storage.publish(conn, self.path, self.staged, self.meta.size)
            conn.execute(
                """INSERT INTO datasette_files
                    (id, folder_id, owner_id, source_id, path, filename,
                     content_type, content_hash, size, uploaded_by, batch_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    self.file_id,
                    self.folder_id,
                    owner,
                    source_id,
                    self.path,
                    self.filename,
                    self.meta.content_type or self.content_type,
                    self.meta.content_hash,
                    self.meta.size,
                    self.actor_id,
                    self.batch_id,
                ),
            )

        await ds.get_internal_database().execute_write_fn(save)
        await extract_on_upload(ds, self.file_id, actor)
        row = await file_record(ds, self.file_id)
        from . import _schedule_eager_thumbnail, _thumbnail_state

        if _thumbnail_state(ds).settings.eager:
            _schedule_eager_thumbnail(ds, self.file_id, row)
        return row


async def _prepare(
    ds,
    actor,
    *,
    filename,
    content_type,
    folder_id,
    source_slug,
    legacy=False,
    size=None,
    batch_key=None,
):
    state = ds._files_state
    state.require_writable()
    if folder_id is None:
        if legacy:
            folder_id = await legacy_folder_id(ds, source_slug)
            if not folder_id:
                raise Forbidden("Permission denied: files-upload")
        else:
            folder_id = await personal_folder_id(ds, actor)
            if not folder_id:
                raise Forbidden("Choose a folder you have permission to upload to")
    folder = await folder_record(ds, folder_id) if isinstance(folder_id, str) else None
    if not folder or not await can_folder(ds, actor, folder_id, "files-add-to-folder"):
        raise Forbidden("Permission denied: files-add-to-folder")
    mapped = folder["legacy_source_id"] is not None
    if mapped:
        if source_slug is not None and source_slug != folder["legacy_slug"]:
            raise Forbidden("Use this folder's original storage source")
        source_slug = folder["legacy_slug"]
    if source_slug is None:
        source_slug = state.default_source
    if source_slug is None:
        raise ValueError(
            "Choose a writable storage source"
            if state.uploadable
            else "No writable storage source"
        )
    if not isinstance(source_slug, str) or source_slug not in state.uploadable:
        raise ValueError("Unknown or read-only storage source")
    if not isinstance(filename, str) or not filename:
        raise ValueError("filename is required")
    if not isinstance(content_type, str) or any(
        ord(c) < 32 or ord(c) > 126 for c in content_type
    ):
        raise ValueError("Invalid content type")
    storage = state.sources[source_slug]
    maximum = storage.capabilities.max_file_size or DEFAULT_MAX_FILE_SIZE
    if size is not None:
        if type(size) is not int or size < 0:
            raise ValueError("Invalid file size")
        if not legacy and size > maximum:
            raise FileTooLarge.for_limit(maximum)
    actor_id = (actor or {}).get("id")
    batch_id = None
    if batch_key is not None:
        if not isinstance(batch_key, str) or not re.fullmatch(
            "[0-9a-f]{32}", batch_key
        ):
            raise ValueError("Expected a 32-character hexadecimal batch key")
        # A link to a batch should not let another uploader append files to it.
        batch_id = hashlib.sha256(f"{actor_id}:{batch_key}".encode()).hexdigest()[:32]
    file_id = "df-" + str(ULID()).lower()
    filename = _sanitize_filename(filename)
    return Upload(
        source_slug,
        folder_id,
        file_id,
        filename,
        _storage_path(storage, file_id, filename),
        content_type or "application/octet-stream",
        actor_id if actor_id != "" else None,
        mapped,
        time.monotonic() + _UPLOAD_TOKEN_TTL,
        batch_id=batch_id,
    )


async def create_file(
    datasette,
    *,
    actor,
    filename,
    stream,
    content_type="application/octet-stream",
    folder_id=None,
    source_slug=None,
    batch_key=None,
):
    """Store an async stream of bytes using the same rules as a browser upload."""
    from . import File

    if not hasattr(datasette, "_files_state"):
        await datasette.invoke_startup()
    upload = await _prepare(
        datasette,
        actor,
        filename=filename,
        content_type=content_type,
        folder_id=folder_id,
        source_slug=source_slug,
        batch_key=batch_key,
    )
    storage = datasette._files_state.sources[upload.source]
    limit = storage.capabilities.max_file_size or DEFAULT_MAX_FILE_SIZE

    async def limited_stream():
        total = 0
        async for chunk in stream:
            total += len(chunk)
            if total > limit:
                raise FileTooLarge.for_limit(limit)
            yield chunk

    try:
        await upload.receive(datasette, limited_stream())
        row = await upload.publish(datasette, actor)
        return File(row, storage)
    finally:
        upload.close()


async def upload_page(request, datasette):
    source = request.url_vars["source_slug"]
    state = datasette._files_state
    if source not in state.sources:
        raise NotFound(f"Source not found: {source}")
    if request.method != "GET":
        return Response.text("Method not allowed", status=405, headers={"Allow": "GET"})
    folder = await legacy_folder_id(datasette, source)
    if not folder or not await can_folder(
        datasette, request.actor, folder, "files-add-to-folder"
    ):
        raise Forbidden("Permission denied: files-upload")
    return Response.html(
        await datasette.render_template(
            "files_upload.html",
            {"source_slug": source, "warning": state.warning},
            request=request,
        )
    )


def _expire(tokens, token):
    upload = tokens.pop(token, None)
    if upload and not upload.busy:
        upload.close()


async def upload_prepare(request, datasette):
    if request.method != "POST":
        return post_only()
    state = datasette._files_state
    legacy_slug = request.url_vars.get("source_slug")
    if legacy_slug and legacy_slug not in state.sources:
        return error("Source not found", 404)
    body = await json_body(request)
    if body is None:
        return error("Invalid JSON")
    try:
        upload = await _prepare(
            datasette,
            request.actor,
            filename=body.get("filename"),
            size=body.get("size"),
            content_type=body.get("content_type", "application/octet-stream"),
            source_slug=legacy_slug or body.get("source_slug"),
            folder_id=body.get("folder_id"),
            legacy=bool(legacy_slug and body.get("folder_id") is None),
            batch_key=body.get("batch_key"),
        )
    except Forbidden as ex:
        return error(str(ex), 403)
    except FileTooLarge as ex:
        return error(str(ex), 413)
    except ValueError as ex:
        return error(str(ex))
    token = secrets.token_urlsafe(32)
    state.tokens[token] = upload
    upload.timer = asyncio.get_running_loop().call_later(
        _UPLOAD_TOKEN_TTL, _expire, state.tokens, token
    )
    base = datasette.urls.path(f"/-/files/upload/{upload.source}/-/")
    return Response.json(
        {
            "ok": True,
            "upload_token": token,
            "upload_url": base + "upload",
            "complete_url": base + "complete",
            "upload_method": "POST",
            "upload_headers": {},
            "upload_fields": {"upload_token": token},
        }
    )


def _claim(state, token, request):
    upload = state.tokens.get(token) if isinstance(token, str) else None
    if not upload or upload.busy or upload.source != request.url_vars["source_slug"]:
        return None
    if upload.expires <= time.monotonic():
        _expire(state.tokens, token)
        return None
    if upload.actor_id != (request.actor or {}).get("id"):
        return None
    upload.busy = True
    return upload


async def upload_content(request, datasette):
    if request.method != "POST":
        return post_only()
    state = datasette._files_state
    source = request.url_vars["source_slug"]
    if source not in state.sources:
        return error("Source not found", 404)
    max_size = state.sources[source].capabilities.max_file_size or DEFAULT_MAX_FILE_SIZE
    form = await request.form(
        files=True, max_file_size=max_size, max_request_size=max_size + 1024 * 1024
    )
    upload = None
    try:
        token = form.get("upload_token")
        upload = _claim(state, token, request)
        if not upload:
            return error("Invalid or expired upload token")
        if upload.meta is not None:
            return error("Content already uploaded for this token")
        uploaded = form.get("file")
        if not hasattr(uploaded, "read"):
            return error("No file provided")
        if not await can_folder(
            datasette, request.actor, upload.folder_id, "files-add-to-folder"
        ):
            return error("Permission denied: files-add-to-folder", 403)

        async def chunks():
            while chunk := await uploaded.read(65536):
                yield chunk

        await upload.receive(datasette, chunks())
        return Response.json({"ok": True})
    except FileTooLarge as ex:
        return error(str(ex), 413)
    finally:
        if upload:
            upload.busy = False
            if token not in state.tokens:
                upload.close()
        await form.aclose()


async def upload_complete(request, datasette):
    if request.method != "POST":
        return post_only()
    state = datasette._files_state
    body = await json_body(request)
    if body is None:
        return error("Invalid JSON")
    token = body.get("upload_token")
    upload = _claim(state, token, request)
    if not upload:
        return error("Invalid or expired upload token")
    if upload.meta is None:
        upload.busy = False
        return error("File content has not been uploaded yet")
    state.tokens.pop(token)
    try:
        row = await upload.publish(datasette, request.actor)
    except Forbidden as ex:
        return error(str(ex), 403)
    finally:
        upload.close()
    result = {
        k: row[k]
        for k in (
            "id",
            "filename",
            "content_type",
            "content_hash",
            "size",
            "width",
            "height",
            "source_slug",
            "uploaded_by",
            "created_at",
        )
    }
    if await can_folder(datasette, request.actor, upload.folder_id):
        result["folder_id"] = upload.folder_id
    if upload.batch_id:
        result["batch_id"] = upload.batch_id
    result["url"] = datasette.urls.path(f"/-/files/{upload.file_id}")
    for key in ("download", "thumbnail"):
        result[key + "_url"] = result["url"] + "/" + key
    return Response.json({"ok": True, "file": result}, status=201)
