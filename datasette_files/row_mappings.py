"""Shared field defaults for the next batch of files added to a table."""

import json


def ensure_row_mappings(conn):
    # Older Datasette versions start transactions on the first DML statement.
    # Include the schema changes and the migration in the same transaction.
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    columns = conn.execute("PRAGMA table_info(datasette_files_row_mappings)")
    per_actor = "actor_id" in {row[1] for row in columns}
    if per_actor:
        conn.execute(
            "ALTER TABLE datasette_files_row_mappings RENAME TO datasette_files_actor_mappings"
        )
    conn.execute("""
        CREATE TABLE IF NOT EXISTS datasette_files_row_mappings (
            database_name TEXT NOT NULL,
            table_name TEXT NOT NULL,
            mappings TEXT NOT NULL,
            PRIMARY KEY (database_name, table_name)
        )
    """)
    if per_actor:
        # The old rows had no update timestamps. Use insertion order to
        # resolve conflicts once, then keep a single default per table.
        conn.execute("""
            INSERT INTO datasette_files_row_mappings (database_name, table_name, mappings)
            SELECT database_name, table_name, mappings FROM datasette_files_actor_mappings
            WHERE rowid IN (
                SELECT max(rowid) FROM datasette_files_actor_mappings
                GROUP BY database_name, table_name
            )
        """)
        conn.execute("DROP TABLE datasette_files_actor_mappings")


async def remember_mappings(ds, target, mappings):
    # Never share constant values or consent to use an external service.
    pairs = [{"key": m["key"], "column": m["column"]} for m in mappings]
    await ds.get_internal_database().execute_write(
        """INSERT INTO datasette_files_row_mappings
            (database_name, table_name, mappings) VALUES (?, ?, ?)
            ON CONFLICT(database_name, table_name) DO UPDATE SET mappings = excluded.mappings""",
        [target["database"], target["table"], json.dumps(pairs)],
    )


def saved_pairs(previous, columns, fields):
    """Keep only fields and columns that still exist with a compatible type."""
    pairs = []
    for pair in json.loads(previous):
        key = pair["key"]
        column = columns.get(pair["column"])
        if (
            column
            and column["file"] == (key == "file_id")
            and (key == "constant" or key in fields)
        ):
            pairs.append({"key": key, "column": column["name"]})
    return pairs
