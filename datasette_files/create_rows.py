"""Turn an authorized snapshot of a file selection into typed table rows."""

import json
import sqlite3
from contextlib import contextmanager

from datasette import Forbidden, Response
from datasette import permissions

from .library import FILE_ID_RE, _visible_files, json_body, post_only
from .metadata import extract_metadata, metadata_fields
from .row_destinations import destinations, write_rows

MAX_FILES = 10_000
PREVIEW_SIZE = 5

FILE_FIELDS = (
    ("file_id", "File", "TEXT"),
    ("filename", "Original filename", "TEXT"),
    ("size", "Size (bytes)", "INTEGER"),
    ("content_type", "Content type", "TEXT"),
    ("content_hash", "SHA-256 content hash", "TEXT"),
    ("created_at", "Uploaded at", "TEXT"),
    ("uploaded_by", "Uploaded by", "TEXT"),
    ("source_slug", "Storage source", "TEXT"),
    ("batch_id", "Upload batch", "TEXT"),
    ("search_text", "Search text", "TEXT"),
    ("metadata_text", "Search text from plugins", "TEXT"),
)
IMAGE_FIELDS = {"exif_width": "width", "exif_height": "height"}


@contextmanager
def _fresh_permissions():
    # The request's first check can predate several minutes of extraction.
    # Datasette caches allowed() decisions for the lifetime of the request.
    cache = getattr(permissions, "_permission_check_cache", None)
    if cache is None:
        yield
        return
    token = cache.set({})
    try:
        yield
    finally:
        cache.reset(token)


async def _fields(ds):
    fields = {
        key: dict(key=key, label=label, type=kind) for key, label, kind in FILE_FIELDS
    }
    for field in await metadata_fields(ds):
        key = IMAGE_FIELDS.get(field["key"], field["key"])
        fields[key] = {**field, "key": key}
    return fields


async def _remember(ds, actor, target, mappings):
    actor_id = (actor or {}).get("id")
    if actor_id in (None, ""):
        return
    # Store just the correspondence. A constant can include private information
    # and permission to run an external extractor applies only to this import.
    pairs = [{"key": m["key"], "column": m["column"]} for m in mappings]
    await ds.get_internal_database().execute_write(
        """INSERT INTO datasette_files_row_mappings
            (actor_id, database_name, table_name, mappings) VALUES (?, ?, ?, ?)
            ON CONFLICT(actor_id, database_name, table_name) DO UPDATE
            SET mappings = excluded.mappings""",
        [str(actor_id), target["database"], target["table"], json.dumps(pairs)],
    )


async def _suggestions(ds, actor, fields):
    choices = await destinations(ds, actor)
    actor_id = (actor or {}).get("id")
    saved = {}
    if actor_id not in (None, ""):
        results = await ds.get_internal_database().execute(
            """SELECT database_name, table_name, mappings
            FROM datasette_files_row_mappings WHERE actor_id = ?""",
            [str(actor_id)],
        )
        saved = {(db, table): data for db, table, data in results.rows}
    for db in choices:
        for table in db["tables"]:
            columns = {c["name"]: c for c in table["columns"]}
            previous = saved.get((db["name"], table["name"]))
            if previous:
                # Never silently recreate an old column or remap a file as text.
                pairs = []
                for pair in json.loads(previous):
                    key = pair["key"]
                    column = columns.get(pair["column"])
                    if (
                        column
                        and column["file"] == (key == "file_id")
                        and (key == "constant" or key in fields)
                    ):
                        pairs.append(pair)
                table.update(mapping_source="saved", mappings=pairs)
                continue

            # Tables populated before history was available often still have
            # the default column names. Only infer built-in, local fields.
            file = next((c for c in columns.values() if c["file"]), None)
            pairs = [{"key": "file_id", "column": file["name"]}] if file else []
            for name, column in columns.items():
                key = name.lower()
                if (
                    not column["file"]
                    and not column["pk"]
                    and key != "file_id"
                    and key in fields
                    and fields[key].get("extractor") in (None, "exif")
                ):
                    pairs.append({"key": key, "column": name})
            table.update(mapping_source="suggested", mappings=pairs)
    return choices


def _ids(value):
    if not isinstance(value, list) or any(
        not isinstance(fid, str) or not FILE_ID_RE.fullmatch(fid) for fid in value
    ):
        raise ValueError("Invalid file selection.")
    if len(value) > MAX_FILES:
        raise ValueError(f"Select up to {MAX_FILES:,} files at a time.")
    return list(dict.fromkeys(value))


async def _selection(ds, actor, selection):
    if not isinstance(selection, dict):
        raise ValueError("Choose files to add.")
    if selection.get("all") is not True:
        return _ids(selection.get("ids"))
    filters = {}
    for name in ("q", "folder_id", "source", "batch_id"):
        value = selection.get(name, "")
        if not isinstance(value, str):
            raise ValueError("Invalid file filter.")
        filters[name] = value.strip()
    excluded = set(_ids(selection.get("exclude_ids", [])))
    ids, _, _ = await _visible_files(
        ds, actor, **filters, ids_only_limit=MAX_FILES + len(excluded) + 1
    )
    return _ids([fid for fid in ids if fid not in excluded])


async def _files(ds, actor, ids, action="files-view"):
    """Verify the whole selection in one query. Never silently drop inaccessible files."""
    if not ids:
        raise ValueError("No files selected.")
    allowed = await ds.allowed_resources_sql(actor=actor, action=action)
    result = await ds.get_internal_database().execute(
        f"""SELECT f.*, s.slug AS source_slug FROM datasette_files f
        JOIN datasette_files_sources s ON s.id = f.source_id
        JOIN ({allowed.sql}) a ON a.parent = f.folder_id AND a.child = f.id
        WHERE f.id IN (SELECT value FROM json_each(:df_ids))""",
        {**allowed.params, "df_ids": json.dumps(ids)},
    )
    by_id = {row["id"]: dict(row) for row in result.rows}
    if len(by_id) != len(ids):
        if action == "files-edit":
            raise Forbidden(
                "You need permission to edit files to run external extractors."
            )
        raise Forbidden(
            "One or more files are no longer available. Refresh your selection."
        )
    return [by_id[fid] for fid in ids]


def _mappings(body, fields):
    mappings = body.get("mappings")
    if not isinstance(mappings, list) or not 1 <= len(mappings) <= 100:
        raise ValueError("Choose between 1 and 100 columns.")
    result = []
    for item in mappings:
        if not isinstance(item, dict) or not isinstance(item.get("column"), str):
            raise ValueError("Invalid column mapping.")
        key = item.get("key")
        if key == "constant":
            value = item.get("value")
            if not isinstance(value, str) or len(value) > 4096:
                raise ValueError("Enter a constant value of up to 4,096 characters.")
            result.append(
                dict(key=key, column=item["column"], type="TEXT", value=value)
            )
        elif isinstance(key, str) and key in fields:
            result.append(
                dict(key=key, column=item["column"], type=fields[key]["type"])
            )
        else:
            raise ValueError("Choose a valid file field.")
    return result


def _values(file, mappings):
    return {
        m["column"]: (
            file["id"]
            if m["key"] == "file_id"
            else m["value"] if m["key"] == "constant" else file.get(m["key"])
        )
        for m in mappings
    }


async def _enrich(ds, actor, files, fields, keys, external, *, cache_only=False):
    if not isinstance(keys, list) or any(
        not isinstance(k, str) or k not in fields for k in keys
    ):
        raise ValueError("Unknown metadata field.")
    extractors = list(
        dict.fromkeys(
            fields[k]["extractor"] for k in keys if fields[k].get("extractor")
        )
    )
    if not extractors or not files:
        return []
    if any(fields[k].get("external") for k in keys):
        if external is not True:
            raise Forbidden(
                "Confirm that these files may be sent to an external service."
            )
        await _files(ds, actor, [f["id"] for f in files], action="files-edit")
    warnings = []
    for file in files:
        metadata, messages = await extract_metadata(
            ds, file, extractors, actor, cache_only=cache_only
        )
        for key, value in metadata.items():
            column = IMAGE_FIELDS.get(key, key)
            if column in keys:
                file[column] = value
        if messages:
            warnings.extend(f"{file['filename']} · {message}" for message in messages)
    if "metadata_text" in keys:
        # A selected plugin may just have published a description or tags.
        for updated, file in zip(
            await _files(ds, actor, [f["id"] for f in files]), files
        ):
            file["metadata_text"] = updated["metadata_text"]
    return warnings


async def _handle(ds, actor, operation, body):
    fields = await _fields(ds)
    if operation == "prepare":
        ids = await _selection(ds, actor, body.get("selection"))
        await _files(ds, actor, ids)
        return dict(
            ids=ids,
            fields=list(fields.values()),
            destinations=await _suggestions(ds, actor, fields),
        )

    ids = _ids(body.get("ids"))
    files = await _files(ds, actor, ids)
    external = body.get("external")
    if operation == "metadata":
        if len(ids) > 20:
            raise ValueError("Process metadata in groups of up to 20 files.")
        warnings = await _enrich(ds, actor, files, fields, body.get("keys"), external)
        return dict(warnings=warnings)

    target = body.get("target")
    mappings = _mappings(body, fields)
    keys = [m["key"] for m in mappings if m["key"] != "constant"]
    skip = body.get("skip_duplicates", True)
    if not isinstance(skip, bool):
        raise ValueError("Invalid duplicate policy.")
    # Validate the destination and compute duplicates before doing any file I/O.
    preview = operation == "preview"
    needs_metadata = any(fields[k].get("extractor") for k in keys)
    result = await write_rows(
        ds,
        actor,
        target,
        mappings,
        [_values(file, mappings) for file in files],
        skip,
        dry_run=preview or needs_metadata,
    )
    duplicates = set(result["duplicate_ids"]) if skip else set()
    sample = files[:PREVIEW_SIZE] if preview else files
    pending = [file for file in sample if file["id"] not in duplicates]
    warnings = []
    if needs_metadata and pending:
        warnings = await _enrich(
            ds,
            actor,
            pending,
            fields,
            keys,
            external,
            cache_only=not preview and body.get("cache_only") is True,
        )
        if not preview:
            # Recheck access, schema and hashes inside the write path. A file
            # excluded during preflight must never be inserted without metadata.
            with _fresh_permissions():
                result = await write_rows(
                    ds,
                    actor,
                    target,
                    mappings,
                    [_values(file, mappings) for file in pending],
                    skip,
                )
            result["skipped"] += len(duplicates)
            result["duplicate_ids"].extend(duplicates)
    if preview:
        result["preview"] = [
            dict(
                id=file["id"],
                filename=file["filename"],
                thumbnail_url=ds.urls.path(f"/-/files/{file['id']}/thumbnail"),
                values=list(_values(file, mappings).values()),
            )
            for file in sample
        ]
    if result.get("warning"):
        warnings.append(result.pop("warning"))
    if not preview and result["inserted"]:
        try:
            await _remember(ds, actor, target, mappings)
        except sqlite3.Error:
            # The destination database has already committed.
            warnings.append("Rows saved, but these mappings could not be remembered.")
    result["warnings"] = warnings
    return result


async def rows_api(request, datasette):
    if request.method != "POST":
        return post_only()
    try:
        body = await json_body(request)
        if body is None:
            raise ValueError("Expected a JSON object.")
        result = await _handle(
            datasette, request.actor, request.url_vars["operation"], body
        )
        return Response.json(result)
    except (ValueError, Forbidden) as ex:
        return Response.json(
            {"error": str(ex)}, status=403 if isinstance(ex, Forbidden) else 400
        )
