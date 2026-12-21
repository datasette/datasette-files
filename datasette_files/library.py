"""The folder and file catalog. Storage locations are independent of permissions."""

import hashlib
import json
import re
from urllib.parse import urlencode

from datasette import Forbidden, NotFound, Response
from datasette.utils import tilde_encode, urlsafe_components

from .folders import (
    FileFolderResource,
    FileResource,
    create_folder,
    legacy_folder_id,
    personal_folder_id,
    validate_folder_name,
)
from .row_destinations import resolve_destination
from .row_mappings import saved_pairs

PAGE_SIZE = 20
FILE_ID_RE = re.compile(r"^df-[a-z0-9]{26}$")


def error(message, status=400):
    return Response.json({"ok": False, "errors": [message]}, status=status)


async def json_body(request):
    try:
        body = json.loads(await request.post_body())
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def post_only():
    return Response.text("Method not allowed", status=405, headers={"Allow": "POST"})


async def file_record(ds, file_id):
    return (
        await ds.get_internal_database().execute(
            """SELECT f.*, s.slug AS source_slug
        FROM datasette_files f JOIN datasette_files_sources s ON s.id = f.source_id
        WHERE f.id = ?""",
            [file_id],
        )
    ).first()


async def can_file(ds, actor, row, action="files-view"):
    return await ds.allowed(
        actor=actor, action=action, resource=FileResource(row["folder_id"], row["id"])
    )


async def require_view(ds, request, row):
    if not await can_file(ds, request.actor, row):
        raise Forbidden("Permission denied: files-view")


async def can_folder(ds, actor, folder_id, action="files-view-folder"):
    return await ds.allowed(
        action=action, actor=actor, resource=FileFolderResource(folder_id)
    )


async def folder_record(ds, folder_id):
    return (
        await ds.get_internal_database().execute(
            """SELECT d.*, s.slug AS legacy_slug FROM datasette_files_folders d
            LEFT JOIN datasette_files_sources s ON d.legacy_source_id = s.id
            WHERE d.id = ?""",
            [folder_id],
        )
    ).first()


async def file_metadata(ds, actor, row):
    result = dict(row)
    if await can_folder(ds, actor, row["folder_id"]):
        folder = await folder_record(ds, row["folder_id"])
        result["folder_name"] = folder["name"]
    else:
        result.pop("folder_id")
    return result


def move_origin(ds, row, metadata):
    """An owner can still move a file from a folder they cannot browse."""
    if "folder_id" in metadata:
        return row["folder_id"]
    signed = ds.sign([row["id"], row["folder_id"]], "files-move")
    return hashlib.sha256(signed.encode()).hexdigest()


async def _folder_ids(ds, actor, action):
    resources = await ds.allowed_resources_sql(actor=actor, action=action)
    rows = await ds.get_internal_database().execute(resources.sql, resources.params)
    return {row["parent"] for row in rows.rows}


async def can_create_folders(ds, actor):
    return bool(
        actor
        and actor.get("id") not in (None, "")
        and await ds.allowed(action="files-create-folder", actor=actor)
    )


async def _has_any(ds, actor, action):
    resources = await ds.allowed_resources_sql(actor=actor, action=action)
    result = await ds.get_internal_database().execute(
        f"SELECT 1 FROM ({resources.sql}) LIMIT 1", resources.params
    )
    return bool(result.first())


async def has_library_access(ds, actor):
    return (
        await can_create_folders(ds, actor)
        or await _has_any(ds, actor, "files-view-folder")
        or await _has_any(ds, actor, "files-view")
    )


async def _can_choose_files(ds, actor):
    """Allow existing files or a usable upload, without creating folders on a table GET."""
    if await _has_any(ds, actor, "files-view"):
        return True
    uploadable = ds._files_state.uploadable
    if not uploadable:
        return False
    if await can_create_folders(ds, actor):
        return True
    add = await _folder_ids(ds, actor, "files-add-to-folder")
    if not add:
        return False
    visible = await _folder_ids(ds, actor, "files-view-folder")
    for folder_id in add & visible:
        folder = await folder_record(ds, folder_id)
        if folder and (
            not folder["legacy_slug"] or folder["legacy_slug"] in uploadable
        ):
            return True
    return False


async def mapped_table(ds, actor, database, table):
    """Check the menu, modal and Files page against the same live permissions."""
    if not ds._files_state.writes_enabled:
        return None
    if not isinstance(database, str) or not isinstance(table, str):
        return None
    saved = (
        await ds.get_internal_database().execute(
            """SELECT mappings FROM datasette_files_row_mappings
           WHERE database_name = ? AND table_name = ?""",
            [database, table],
        )
    ).first()
    if not saved:
        return None
    try:
        _, description = await resolve_destination(
            ds, actor, {"database": database, "table": table, "new": False}
        )
    except (Forbidden, ValueError):
        return None
    columns = {c["name"]: c for c in description["columns"]}
    pairs = saved_pairs(saved["mappings"], columns, {"file_id"})
    if not any(pair["key"] == "file_id" for pair in pairs):
        return None
    if not await _can_choose_files(ds, actor):
        return None
    return columns, saved["mappings"]


async def mapped_table_target(ds, actor, database, table):
    if not await mapped_table(ds, actor, database, table):
        return None
    return {
        "database": database,
        "table": table,
        "url": ds.urls.table(database, table),
        "query": urlencode({"add_database": database, "add_table": table}),
    }


async def _requested_target(ds, request):
    database = request.args.get("add_database")
    table = request.args.get("add_table")
    if database is None and table is None:
        return None
    target = await mapped_table_target(ds, request.actor, database, table)
    if not target:
        raise Forbidden("Cannot add files to this table.")
    return target


async def folder_context(ds, actor):
    """Context shared by the index, destination selectors and file picker."""
    state = ds._files_state
    db = ds.get_internal_database()
    personal = await personal_folder_id(ds, actor)
    visible = await ds.allowed_resources_sql(actor=actor, action="files-view-folder")
    rows = (
        await db.execute(
            f"""SELECT d.id, d.name, d.is_personal, d.owner_id, s.slug AS legacy_slug
        FROM datasette_files_folders d
        JOIN ({visible.sql}) allowed ON allowed.parent = d.id
        LEFT JOIN datasette_files_sources s ON d.legacy_source_id = s.id
        ORDER BY d.id IS :personal DESC, d.name COLLATE NOCASE, d.id""",
            {**visible.params, "personal": personal},
        )
    ).rows
    add = await _folder_ids(ds, actor, "files-add-to-folder")
    manage = await _folder_ids(ds, actor, "files-manage-folder")
    visible_files = await ds.allowed_resources_sql(actor=actor, action="files-view")
    counts = {
        row["parent"]: row["n"]
        for row in (
            await db.execute(
                f"SELECT parent, count(*) AS n FROM ({visible_files.sql}) GROUP BY parent",
                visible_files.params,
            )
        ).rows
    }
    actor_id = (actor or {}).get("id")
    folders = []
    for row in rows:
        fid = row["id"]
        mine = actor_id is not None and str(actor_id) == row["owner_id"]
        name = row["name"]
        if row["is_personal"] and not mine:
            name += f" ({fid[-6:]})"
        folders.append(
            {
                "id": fid,
                "name": name,
                "is_personal": bool(row["is_personal"]),
                "is_mine": mine,
                "can_upload": fid in add,
                "can_manage": fid in manage,
                "file_count": counts.get(fid, 0),
                "legacy_slug": row["legacy_slug"],
            }
        )
    return {
        "folders": folders,
        "personal_folder_id": (
            personal if any(f["id"] == personal for f in folders) else None
        ),
        "can_create": state.writes_enabled and await can_create_folders(ds, actor),
        "default_source": state.default_source,
        "upload_sources": state.uploadable,
        "warning": state.warning,
    }


async def folders_json(request, datasette):
    return Response.json(await folder_context(datasette, request.actor))


async def folder_mutation(request, datasette):
    if request.method != "POST":
        return post_only()
    body = await json_body(request)
    if body is None:
        return error("Expected a JSON object")
    try:
        name = validate_folder_name(body.get("name"))
        folder_id = request.url_vars.get("folder_id")
        if folder_id:
            folder = await folder_record(datasette, folder_id)
            if folder is None:
                return error("No such folder", 404)
            if not await can_folder(
                datasette, request.actor, folder_id, "files-manage-folder"
            ):
                return error("Permission denied: files-manage-folder", 403)
            if folder["is_personal"]:
                return error("My Files cannot be renamed")
            await datasette.get_internal_database().execute_write(
                "UPDATE datasette_files_folders SET name = ? WHERE id = ?",
                [name, folder_id],
            )
            status = 200
        else:
            folder_id = await create_folder(datasette, request.actor, name)
            status = 201
    except ValueError as ex:
        return error(str(ex))
    except Forbidden:
        return error("Permission denied: files-create-folder", 403)
    return Response.json(
        {"ok": True, "folder": {"id": folder_id, "name": name}}, status=status
    )


async def file_move(request, datasette):
    if request.method != "POST":
        return post_only()
    body = await json_body(request)
    if (
        not body
        or not isinstance(body.get("folder_id"), str)
        or "expected_folder_id" not in body
    ):
        return error("folder_id and expected_folder_id are required")
    actor = request.actor
    file_id = request.url_vars["file_id"]
    row = await file_record(datasette, file_id)
    if not row:
        return error("File not found", 404)
    if not await can_file(datasette, actor, row) or not await can_file(
        datasette, actor, row, "files-move"
    ):
        return error("Permission denied moving this file", 403)
    origin, destination = row["folder_id"], body["folder_id"]
    if not await folder_record(datasette, destination) or not await can_folder(
        datasette, actor, destination, "files-add-to-folder"
    ):
        return error("Cannot add files to that folder", 403)

    def move(conn):
        return conn.execute(
            "UPDATE datasette_files SET folder_id = ? WHERE id = ? AND folder_id = ?",
            (destination, file_id, origin),
        ).rowcount

    expected = move_origin(datasette, row, await file_metadata(datasette, actor, row))
    db = datasette.get_internal_database()
    async with datasette._files_state.file_lock(file_id):
        if body["expected_folder_id"] != expected or not await db.execute_write_fn(
            move
        ):
            return error("The file has moved. Refresh before trying again.", 409)
    new_row = await file_record(datasette, file_id)
    result = {"ok": True, "file": {"id": file_id}}
    if new_row and await can_file(datasette, actor, new_row):
        result["file"] = await file_metadata(datasette, actor, new_row)
    return Response.json(result)


async def _visible_files(
    ds,
    actor,
    *,
    folder_id="",
    source="",
    q="",
    batch_id="",
    cursor=None,
    offset=0,
    ids_only_limit=None,
):
    """One permission-filtered relation for totals, keyset pagination and FTS."""
    db = ds.get_internal_database()
    allowed = await ds.allowed_resources_sql(actor=actor, action="files-view")
    params = dict(allowed.params)
    conditions = ["1"]
    if batch_id:
        conditions.append("f.batch_id = :df_batch")
        params["df_batch"] = batch_id
    if folder_id:
        if not await can_folder(ds, actor, folder_id):
            return [], 0, None
        conditions.append("f.folder_id = :df_folder")
        params["df_folder"] = folder_id
    if source:
        conditions.append("s.slug = :df_source")
        params["df_source"] = source
    fts = bool(q and not FILE_ID_RE.fullmatch(q))
    from_sql = "datasette_files f"
    if fts:
        # Run MATCH once. Otherwise SQLite may repeat it for every file
        # in the folder before returning the full selection.
        from_sql = (
            "datasette_files_fts fts CROSS JOIN datasette_files f ON f.rowid = fts.rowid"
        )
        conditions.append("datasette_files_fts MATCH :df_terms")
        params["df_terms"] = " OR ".join(
            '"{}"*'.format(t.replace('"', '""')) for t in q.split()
        )
    elif q:
        conditions.append("f.id = :df_id")
        params["df_id"] = q
    relation = f"""
        FROM {from_sql}
        JOIN ({allowed.sql}) allowed ON allowed.parent = f.folder_id AND allowed.child = f.id
        JOIN datasette_files_sources s ON s.id = f.source_id
        JOIN datasette_files_folders d ON d.id = f.folder_id
        WHERE {" AND ".join(conditions)}
    """
    key, op, order = ("fts.rank", ">", "ASC") if fts else ("f.created_at", "<", "DESC")
    if ids_only_limit:
        rows = await db.execute(
            f"SELECT f.id {relation} ORDER BY {key} {order}, f.id {order} LIMIT :df_limit",
            {**params, "df_limit": ids_only_limit},
        )
        return [row[0] for row in rows.rows], len(rows.rows), None
    total = (await db.execute("SELECT count(*) " + relation, params)).first()[0]
    if cursor:
        try:
            value, file_id = urlsafe_components(cursor)
            params["df_key"] = float(value) if fts else value
            params["df_cursor_id"] = file_id
            relation += f" AND ({key}, f.id) {op} (:df_key, :df_cursor_id)"
        except (TypeError, ValueError):
            pass
    sql = f"""
        SELECT f.id, f.filename, f.content_type, f.size, f.width, f.height,
               f.created_at, f.uploaded_by, s.slug AS source_slug,
               f.folder_id, d.name AS folder_name, {key} AS _key
        {relation}
        ORDER BY {key} {order}, f.id {order}
        LIMIT :df_limit OFFSET :df_offset
    """
    rows = (
        await db.execute(
            sql, {**params, "df_limit": PAGE_SIZE + 1, "df_offset": offset}
        )
    ).rows
    visible_folders = await _folder_ids(ds, actor, "files-view-folder")
    files = []
    for row in rows[:PAGE_SIZE]:
        item = dict(row)
        del item["_key"]
        if item["folder_id"] not in visible_folders:
            del item["folder_id"], item["folder_name"]
        files.append(item)
    next_value = None
    if len(rows) > PAGE_SIZE:
        last = rows[PAGE_SIZE - 1]
        next_value = tilde_encode(str(last["_key"])) + "," + tilde_encode(last["id"])
    return files, total, next_value


async def search_files(request, datasette):
    q = request.args.get("q", "").strip()
    source = request.args.get("source", "").strip()
    folder = request.args.get("folder_id", "").strip()
    batch_id = request.args.get("batch_id", "").strip()
    files, total, next_value = await _visible_files(
        datasette,
        request.actor,
        q=q,
        source=source,
        folder_id=folder,
        batch_id=batch_id,
        cursor=request.args.get("_next"),
    )
    sources = sorted(await _folder_ids(datasette, request.actor, "files-browse"))
    data = dict(q=q, files=files, sources=sources, total=total, next=next_value)
    if batch_id:
        data["batch_id"] = batch_id
    if request.path.endswith(".json"):
        return Response.json(dict(data, source=source, folder_id=folder))
    data["row_target"] = await _requested_target(datasette, request)
    context = await folder_context(datasette, request.actor)
    return Response.html(
        await datasette.render_template(
            "files_search.html",
            dict(
                data,
                source_filter=source,
                folder_filter=folder,
                folders=context["folders"],
                show_source=True,
            ),
            request=request,
        )
    )


def _page(request):
    try:
        return min(2**31, max(1, int(request.args.get("page", "1"))))
    except ValueError:
        return 1


async def source_files(request, datasette):
    slug = request.url_vars["source_slug"]
    if slug not in datasette._files_state.sources:
        raise NotFound(f"Source not found: {slug}")
    folder = await legacy_folder_id(datasette, slug)
    if not folder or not await can_folder(datasette, request.actor, folder):
        raise Forbidden("Permission denied: files-browse")
    page = _page(request)
    files, total, _ = await _visible_files(
        datasette, request.actor, folder_id=folder, offset=(page - 1) * PAGE_SIZE
    )
    return Response.html(
        await datasette.render_template(
            "files_source.html",
            dict(
                source_slug=slug,
                folder_filter=folder,
                files=files,
                page=page,
                total=total,
                total_pages=max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE),
                warning=datasette._files_state.warning,
                can_upload=slug in datasette._files_state.uploadable
                and await can_folder(
                    datasette, request.actor, folder, "files-add-to-folder"
                ),
            ),
            request=request,
        )
    )


async def files_index(request, datasette):
    row_target = await _requested_target(datasette, request)
    data = await folder_context(datasette, request.actor)
    selected = request.args.get("folder_id", "")
    folder = next((f for f in data["folders"] if f["id"] == selected), None)
    if selected and not folder:
        raise Forbidden("Permission denied: files-view-folder")
    page = _page(request)
    files, total, _ = await _visible_files(
        datasette,
        request.actor,
        folder_id=selected,
        offset=(page - 1) * PAGE_SIZE,
    )
    if (
        not data["folders"]
        and not total
        and not await can_create_folders(datasette, request.actor)
    ):
        raise Forbidden("Permission denied: files-view-folder")
    sources = [
        {"slug": f["legacy_slug"], "file_count": f["file_count"]}
        for f in data["folders"]
        if f["legacy_slug"]
    ]
    data.update(
        row_target=row_target,
        selected_folder=folder,
        folder_filter=selected,
        files=files,
        total=total,
        page=page,
        total_pages=max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE),
        sources=sources,
    )
    return Response.html(
        await datasette.render_template("files_index.html", data, request=request)
    )
