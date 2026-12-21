"""Find visible table rows that point at a file, on demand."""

import asyncio
import sqlite3
from urllib.parse import urlencode

from datasette import NotFound, Response
from datasette.database import QueryInterrupted
from datasette.resources import DatabaseResource, TableResource
from datasette.utils import escape_sqlite, path_from_row_pks

from .library import file_record, require_view

try:
    from datasette.utils import untyped_columns
except ImportError:  # Older Datasette alphas predate typed row URLs.
    untyped_columns = None


PER_TABLE = 10
QUERY_MS = 50
TOTAL_MS = 500


async def _label_sql(db, table):
    if hasattr(db, "label_sql_for_table"):
        # Includes label templates as well as single-column labels.
        return await db.label_sql_for_table(table, alias="t")
    column = await db.label_column_for_table(table)
    return "t." + escape_sqlite(column) if column else None


def _reference(ds, database, table, keys, path_options, row, column, filtered_url):
    values = dict(zip(keys, row))
    pk = path_from_row_pks(values, keys, False, quote=False)
    if None in values.values():
        # A nullable primary key does not uniquely identify a row.
        url = filtered_url
    else:
        path = path_from_row_pks(values, keys, False, **path_options)
        url = ds.urls.row(database, table, path)
    label = row[-1]
    if label is not None and not isinstance(label, bytes):
        label = str(label).strip()
    else:
        label = None
    return {
        "pk": pk or "(empty)",
        "label": label if label and label != pk else None,
        "column": column,
        "url": url,
    }


async def _scan_table(ds, db, table, file_id, result, deadline):
    if not await db.table_exists(table):
        return
    # The registry can outlive a renamed or removed column. Recheck the
    # applicable types against the current schema before building SQL.
    types = await ds.get_column_types(db.name, table)
    columns = sorted(name for name, ct in types.items() if ct.name == "file")
    if not columns:
        return
    keys = await db.primary_keys(table) or ["rowid"]
    path_options = {}
    if untyped_columns is not None:
        path_options["typed_columns"] = untyped_columns(
            await db.table_column_details(table)
        )
    projection = [f"t.{escape_sqlite(key)}" for key in keys]
    label = await _label_sql(db, table)
    projection.append(f"substr({label}, 1, 200)" if label else "null")
    table_url = ds.urls.table(db.name, table)
    group = {
        "database": db.name,
        "database_url": ds.urls.database(db.name),
        "table": table,
        "table_url": table_url,
        "references": [],
        "more": [],
    }
    for column in columns:
        remaining_ms = int((deadline - asyncio.get_running_loop().time()) * 1000)
        if remaining_ms < 1:
            raise TimeoutError
        # Each equality can use its own index. Stop at the first extra match
        # instead of counting all matches or sorting an unindexed table.
        room = PER_TABLE - len(group["references"])
        sql = f"""SELECT {", ".join(projection)} FROM {escape_sqlite(table)} AS t
                  WHERE t.{escape_sqlite(column)} = ? LIMIT ?"""
        try:
            rows = (
                await db.execute(
                    sql,
                    [file_id, room + 1],
                    custom_time_limit=min(QUERY_MS, remaining_ms, ds.sql_time_limit_ms),
                    log_sql_errors=False,
                )
            ).rows
        except (QueryInterrupted, sqlite3.DatabaseError):
            result["incomplete"] = True
            continue
        if not rows:
            continue
        if not group["references"]:
            result["tables"].append(group)
        key = column + "__exact" if column.startswith("_") else column
        filtered_url = f"{table_url}?{urlencode({key: file_id})}"
        column_name = column if len(columns) > 1 else None
        for row in rows[:room]:
            group["references"].append(
                _reference(
                    ds,
                    db.name,
                    table,
                    keys,
                    path_options,
                    row,
                    column_name,
                    filtered_url,
                )
            )
        if len(rows) > room:
            group["more"].append({"column": column_name, "url": filtered_url})


async def _scan(ds, actor, file_id, result, deadline):
    candidates = await ds.get_internal_database().execute(
        """SELECT DISTINCT database_name, resource_name
           FROM column_types WHERE column_type = 'file' AND database_name != '_internal'
           ORDER BY database_name, resource_name"""
    )
    visible = {}
    for database, table in candidates.rows:
        db = ds.databases.get(database)
        if db is None:
            continue
        if database not in visible:
            visible[database] = await ds.allowed(
                actor=actor, action="view-database", resource=DatabaseResource(database)
            )
        if not visible[database] or not await ds.allowed(
            actor=actor, action="view-table", resource=TableResource(database, table)
        ):
            continue
        try:
            await _scan_table(ds, db, table, file_id, result, deadline)
        except (QueryInterrupted, sqlite3.DatabaseError):
            # A missing or busy table should not hide other tables' matches.
            result["incomplete"] = True


async def file_references(request, datasette):
    file_id = request.url_vars["file_id"]
    row = await file_record(datasette, file_id)
    if row is None:
        raise NotFound(f"File not found: {file_id}")
    await require_view(datasette, request, row)
    result = {"tables": [], "incomplete": False}
    deadline = asyncio.get_running_loop().time() + TOTAL_MS / 1000
    try:
        async with asyncio.timeout_at(deadline):
            await _scan(datasette, request.actor, file_id, result, deadline)
    except (TimeoutError, QueryInterrupted):
        result["incomplete"] = True
    return Response.json(result, headers={"Cache-Control": "private, no-store"})
