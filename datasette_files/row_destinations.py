"""Choose writable tables and insert batches of file references."""

import json
import re
import sqlite3

from datasette import Forbidden
from datasette.resources import DatabaseResource, TableResource


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def _name(value):
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        raise ValueError("Provide a non-empty table or column name.")
    return value


async def _allowed(ds, actor, resource, *actions):
    for action in actions:
        if not await ds.allowed(actor=actor, resource=resource, action=action):
            return False
    return True


async def _writable(ds, actor, db):
    return (
        db is not None
        and db.name != "_internal"
        and db.is_mutable
        and db.mode != "ro"
        and await _allowed(ds, actor, DatabaseResource(db.name), "view-database")
    )


def _columns(conn, table):
    # Generated columns are visible to readers, but cannot receive values.
    columns = list(conn.execute("pragma main.table_xinfo({})".format(quote(table))))
    # A single INTEGER PRIMARY KEY normally aliases rowid, except in a
    # WITHOUT ROWID table or when declared PRIMARY KEY DESC.
    auto_pk = sum(bool(c[5]) for c in columns) == 1 and not any(
        index[3] == "pk"
        for index in conn.execute(f"pragma main.index_list({quote(table)})")
    )
    return [
        {
            "name": name,
            "type": declared.upper(),
            "pk": bool(pk),
            "required": bool(
                (not_null or pk)
                and (default is None or default.upper() == "NULL")
                and not (auto_pk and pk and declared.upper() == "INTEGER")
            ),
        }
        for _, name, declared, not_null, default, pk, hidden in columns
        if not hidden
    ]


async def _describe(ds, actor, db, table):
    resource = TableResource(db.name, table)
    if not await _allowed(ds, actor, resource, "view-table", "insert-row"):
        return None
    can_alter = await _allowed(ds, actor, resource, "alter-table")
    columns = await db.execute_fn(lambda conn: _columns(conn, table))
    types = await ds.get_column_types(db.name, table)
    for column in columns:
        column["file"] = getattr(types.get(column["name"]), "name", None) == "file"
    if not any(c["file"] for c in columns) and not (
        can_alter and await _allowed(ds, actor, resource, "set-column-type")
    ):
        return None
    return {"name": table, "columns": columns, "can_alter": can_alter}


async def destinations(ds, actor):
    result = []
    for name, db in ds.databases.items():
        if not await _writable(ds, actor, db):
            continue
        can_create = await _allowed(
            ds,
            actor,
            DatabaseResource(name),
            "create-table",
            "insert-row",
            "set-column-type",
        )
        tables = []
        hidden = {t.casefold() for t in await db.hidden_table_names()}
        for table in await db.table_names():
            if table.casefold() in hidden or table.lower().startswith("sqlite_"):
                continue
            description = await _describe(ds, actor, db, table)
            if description:
                tables.append(description)
        if tables or can_create:
            result.append({"name": name, "can_create": can_create, "tables": tables})
    return result


async def resolve_destination(ds, actor, target):
    if not isinstance(target, dict) or not isinstance(target.get("new"), bool):
        raise ValueError("Choose a destination table.")
    database = _name(target.get("database"))
    table = _name(target.get("table"))
    db = ds.databases.get(database)
    if not await _writable(ds, actor, db):
        raise Forbidden("Database unavailable.")
    if table.lower().startswith("sqlite_") or table.casefold() in {
        t.casefold() for t in await db.hidden_table_names()
    }:
        raise Forbidden("Table unavailable.")
    if target["new"]:
        if not await _allowed(ds, actor, DatabaseResource(database), "create-table"):
            raise Forbidden("Permission denied: create-table")
        if not await _allowed(
            ds, actor, TableResource(database, table), "view-table", "insert-row"
        ):
            raise Forbidden("Permission denied for this table.")
        if (
            await db.execute(
                "select 1 from sqlite_master where name = ? collate nocase", [table]
            )
        ).first():
            raise ValueError("That table already exists.")
        return db, None
    if table not in await db.table_names():
        raise ValueError("Choose an existing table.")
    description = await _describe(ds, actor, db, table)
    if not description:
        raise Forbidden("Cannot add files to this table.")
    return db, description


def _mapping(mappings, description):
    if not isinstance(mappings, list) or not mappings:
        raise ValueError("Choose at least a file column.")
    existing = {c["name"]: c for c in description["columns"]} if description else {}
    names = {name.casefold() for name in existing} if description else {"id"}
    keys = set()
    columns = []
    additions = {}
    file_column = None
    for mapping in mappings:
        if not isinstance(mapping, dict):
            raise ValueError("Invalid column mapping.")
        key = _name(mapping.get("key"))
        column = _name(mapping.get("column"))
        kind = mapping.get("type")
        if kind not in ("TEXT", "INTEGER", "REAL") or (
            key == "file_id" and kind != "TEXT"
        ):
            raise ValueError("Invalid column type.")
        if (key != "constant" and key in keys) or column in columns:
            raise ValueError("Map each field and column only once.")
        keys.add(key)
        columns.append(column)
        if key == "file_id":
            file_column = column
        if column in existing:
            if existing[column]["file"] != (key == "file_id"):
                raise ValueError("Map the file ID to a file column.")
        else:
            if column.casefold() in names:
                raise ValueError(
                    "Column names must be unique. New tables already include id."
                )
            if description and not description["can_alter"]:
                raise Forbidden("Permission denied: alter-table")
            names.add(column.casefold())
            additions[column] = kind
    if not file_column:
        raise ValueError("Map the file ID to a column.")
    for name, column in existing.items():
        if column["required"] and name not in columns:
            raise ValueError(f"Map the required column {name}.")
    return file_column, columns, additions


async def _fingerprints(ds, actor, ids, include_existing):
    # Keep the catalog query permission-filtered even for files referenced by
    # visible destination rows. A reference alone does not grant file access.
    allowed = await ds.allowed_resources_sql(actor=actor, action="files-view")
    sql = f"""select f.id, lower(trim(f.content_hash))
              from datasette_files f join ({allowed.sql}) a
                on a.parent = f.folder_id and a.child = f.id
              where f.id in (select value from json_each(:df_ids))"""
    internal = ds.get_internal_database()
    selected = await internal.execute(
        sql, {**allowed.params, "df_ids": json.dumps(ids)}
    )
    fingerprints = {}
    for file_id, digest in selected.rows:
        digest = (digest or "").removeprefix("sha256:")
        fingerprints[file_id] = (
            digest if re.fullmatch("[a-f0-9]{64}", digest) else file_id
        )
    if set(ids) != fingerprints.keys():
        raise Forbidden("One or more files are unavailable.")
    if include_existing:
        hashes = [value for key, value in fingerprints.items() if key != value]
        if hashes:
            aliases = await internal.execute(
                f"""select f.id, lower(trim(f.content_hash)) from datasette_files f
                    join ({allowed.sql}) a on a.parent = f.folder_id and a.child = f.id
                    where lower(trim(f.content_hash)) in (select value from json_each(:df_hashes))""",
                {
                    **allowed.params,
                    "df_hashes": json.dumps(hashes + ["sha256:" + h for h in hashes]),
                },
            )
            for file_id, digest in aliases.rows:
                fingerprints[file_id] = digest.removeprefix("sha256:")
    return fingerprints


async def write_rows(
    ds,
    actor,
    target,
    mappings,
    rows,
    skip_duplicates,
    dry_run=False,
    *,
    existing_only=False,
):
    if not dry_run:
        ds._files_state.require_persistence()
    db, description = await resolve_destination(ds, actor, target)
    table = target["table"]
    file_column, columns, additions = _mapping(mappings, description)
    if existing_only and (not description or additions):
        raise ValueError("The table changed. Check your column mappings.")
    register = file_column in additions
    if register and not await _allowed(
        ds, actor, TableResource(db.name, table), "set-column-type"
    ):
        raise Forbidden("Permission denied: set-column-type")
    if not isinstance(rows, list) or not rows:
        raise ValueError("Select files to add.")
    for row in rows:
        if (
            not isinstance(row, dict)
            or row.keys() != set(columns)
            or not isinstance(row[file_column], str)
        ):
            raise ValueError("Rows must match the mapped columns.")
    ids = [row[file_column] for row in rows]
    fingerprints = await _fingerprints(ds, actor, ids, not register)
    table_sql = "main." + quote(table)

    def process(conn):
        # Older Datasette alphas only begin a transaction on the first DML.
        # Acquire the write lock before testing duplicates or changing schema.
        if not dry_run and not conn.in_transaction:
            conn.execute("begin immediate")
        if description:
            expected = [
                {k: v for k, v in c.items() if k != "file"}
                for c in description["columns"]
            ]
            if _columns(conn, table) != expected:
                raise ValueError("The table changed. Check your column mappings.")
        seen = set()
        if not register:
            column = quote(file_column)
            seen.update(
                fingerprints[value]
                for (value,) in conn.execute(
                    f"select distinct {column} from {table_sql} where {column} in (select value from json_each(?))",
                    [json.dumps(list(fingerprints))],
                )
                if value in fingerprints
            )
        duplicates = []
        pending = []
        for row in rows:
            file_id = row[file_column]
            fingerprint = fingerprints[file_id]
            if fingerprint in seen:
                duplicates.append(file_id)
                if skip_duplicates:
                    continue
            seen.add(fingerprint)
            pending.append([row[name] for name in columns])
        if not dry_run and pending:
            definitions = [f"{quote(name)} {kind}" for name, kind in additions.items()]
            if description:
                for definition in definitions:
                    conn.execute(f"alter table {table_sql} add column {definition}")
            else:
                conn.execute(
                    f"create table {table_sql} (id integer primary key, {', '.join(definitions)})"
                )
            fields = ", ".join(map(quote, columns))
            placeholders = ", ".join("?" for _ in columns)
            # An INSERT grant must never overwrite existing rows, even if a
            # table defines a uniqueness constraint with ON CONFLICT REPLACE.
            inserted = conn.executemany(
                f"insert or abort into {table_sql} ({fields}) values ({placeholders})",
                pending,
            )
            if inserted.rowcount != len(pending):
                raise ValueError("The destination did not accept every row.")
        return {
            "inserted": len(pending),
            "skipped": len(rows) - len(pending),
            "duplicate_ids": duplicates,
            "url": ds.urls.table(db.name, table),
        }

    try:
        if dry_run:
            return await db.execute_fn(process)
        result = await db.execute_write_fn(process)
    except sqlite3.IntegrityError as ex:
        raise ValueError("The rows violate a destination table constraint.") from ex
    except (sqlite3.Error, OverflowError) as ex:
        raise ValueError(
            "Could not add these rows. Check the table and column mappings."
        ) from ex
    if register and result["inserted"]:
        # Datasette validates the committed schema before recording a type in
        # its separate internal database. Never advise retrying a committed batch.
        try:
            await ds.set_column_type(db.name, table, file_column, "file")
        except (sqlite3.Error, ValueError):
            result["warning"] = (
                f"Rows saved. Set the column type of {file_column} to file manually."
            )
    return result
