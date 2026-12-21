"""Move a fixed selection in a single catalog transaction."""

from collections import Counter
from contextlib import AsyncExitStack
import hashlib
import json

from datasette import Forbidden, Response

from .library import error, folder_context, json_body, post_only
from .selection import file_ids, selection_ids


class SelectionChanged(Exception):
    pass


def _snapshot(ds, actor, origins):
    # A file owner may be able to move a file without seeing its folder ID.
    # Sign a digest so the token never contains those IDs, even when decoded.
    payload = json.dumps([(actor or {}).get("id"), sorted(origins.items())])
    return ds.sign(hashlib.sha256(payload.encode()).hexdigest(), "files-bulk-move")


def _sample(conn, ds, ids):
    # Use the existing thumbnail cache so opening the dialog never waits for
    # a preview generator. A file type alone cannot tell us if it succeeded.
    from . import _thumbnail_cache_key, _thumbnail_state

    state = _thumbnail_state(ds)
    rows = conn.execute(
        """SELECT f.id, f.filename, t.file_id AS thumbnail
           FROM json_each(?) selected
           JOIN datasette_files f ON f.id = selected.value
           LEFT JOIN datasette_files_thumbnails t ON t.file_id = f.id AND t.cache_key = ?
           ORDER BY selected.key""",
        [json.dumps(ids[:5]), _thumbnail_cache_key(state.settings, state.generators)],
    )
    return [
        {"id": fid, "filename": name, "has_thumbnail": thumb is not None}
        for fid, name, thumb in rows
    ]


async def _move(ds, actor, body, prepare):
    db = ds.get_internal_database()
    if prepare:
        ids = await selection_ids(ds, actor, body.get("selection"))
    else:
        ids = file_ids(body.get("ids"))
        destination = body.get("folder_id")
        snapshot = body.get("snapshot")
        if not all(isinstance(s, str) and s for s in (destination, snapshot)):
            raise ValueError("Choose a folder and provide the selection snapshot.")
    if not ids:
        raise ValueError("No files selected.")
    encoded = json.dumps(ids)
    checks = [
        await ds.allowed_resources_sql(actor=actor, action=action)
        for action in ("files-view", "files-move")
    ]

    def checked_files(conn):
        rows = conn.execute(
            """SELECT id, folder_id FROM datasette_files
               WHERE id IN (SELECT value FROM json_each(?))""",
            [encoded],
        ).fetchall()
        origins = {row["id"]: row["folder_id"] for row in rows}
        token = _snapshot(ds, actor, origins)
        if not prepare and (snapshot != token or len(origins) != len(ids)):
            raise SelectionChanged
        for check in checks:
            allowed = conn.execute(
                f"""SELECT child, parent FROM ({check.sql})
                    WHERE child IN (SELECT value FROM json_each(:df_ids))""",
                {**check.params, "df_ids": encoded},
            )
            if len(origins) != len(ids) or dict(allowed) != origins:
                raise Forbidden(
                    "You need permission to view and move every selected file."
                )
        sample = _sample(conn, ds, ids) if prepare else None
        return sample, origins, token

    if prepare:
        sample, origins, token = await db.execute_fn(checked_files)
        counts = Counter(origins.values())
        context = await folder_context(ds, actor)
        return {
            "ids": ids,
            "snapshot": token,
            "sample": sample,
            "destinations": [
                {"id": f["id"], "name": f["name"], "already_here": counts[f["id"]]}
                for f in context["folders"]
                if f["can_upload"] and counts[f["id"]] < len(ids)
            ],
        }

    folder_checks = [
        await ds.allowed_resources_sql(actor=actor, action=action)
        for action in ("files-view-folder", "files-add-to-folder")
    ]

    def move(conn):
        # On older Datasette alphas the transaction starts at the first write.
        # Take the lock before checking origins and permissions.
        if not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")
        _, origins, _ = checked_files(conn)
        for check in folder_checks:
            if not conn.execute(
                f"SELECT 1 FROM ({check.sql}) WHERE parent = :df_destination",
                {**check.params, "df_destination": destination},
            ).fetchone():
                raise Forbidden("Cannot move files to that folder.")
        moved = conn.execute(
            """UPDATE datasette_files SET folder_id = ?
               WHERE id IN (SELECT value FROM json_each(?)) AND folder_id != ?""",
            [destination, encoded, destination],
        ).rowcount
        if moved != sum(origin != destination for origin in origins.values()):
            raise SelectionChanged
        return {"moved": moved, "unchanged": len(ids) - moved}

    # Serialize with external storage deletions. A consistent lock order avoids
    # deadlocks between overlapping selections.
    async with AsyncExitStack() as stack:
        for fid in sorted(ids):
            await stack.enter_async_context(ds._files_state.file_lock(fid))
        return await db.execute_write_fn(move)


async def bulk_move(request, datasette):
    if request.method != "POST":
        return post_only()
    body = await json_body(request)
    if body is None:
        return error("Expected a JSON object.")
    prepare = bool(request.url_vars.get("prepare"))
    try:
        result = await _move(datasette, request.actor, body, prepare)
    except Forbidden as ex:
        return error(str(ex), 403)
    except ValueError as ex:
        return error(str(ex))
    except SelectionChanged:
        return error("The selected files have changed. Refresh and try again.", 409)
    if not prepare and body.get("notify") is True:
        moved, unchanged = result["moved"], result["unchanged"]
        message = f"Moved {moved:,} file{'s' if moved != 1 else ''}."
        if unchanged:
            verb = "was" if unchanged == 1 else "were"
            message += f" {unchanged:,} {verb} already in this folder."
        datasette.add_message(request, message)
    return Response.json({"ok": True, **result})
