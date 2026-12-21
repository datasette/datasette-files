import json
import sqlite3

import pytest
from datasette.app import Datasette


@pytest.mark.asyncio
async def test_migrate_actor_mappings_once_per_table(tmp_path):
    path = str(tmp_path / "internal.db")
    first = json.dumps([{"key": "file_id", "column": "image"}])
    second = json.dumps([{"key": "file_id", "column": "photo"}])
    with sqlite3.connect(path) as db:
        db.execute("""
            CREATE TABLE datasette_files_row_mappings (
                actor_id TEXT NOT NULL, database_name TEXT NOT NULL,
                table_name TEXT NOT NULL, mappings TEXT NOT NULL,
                PRIMARY KEY (actor_id, database_name, table_name)
            )
        """)
        db.executemany(
            "INSERT INTO datasette_files_row_mappings VALUES (?, ?, ?, ?)",
            [
                ("zoe", "demo", "birds", first),
                ("alice", "demo", "birds", second),
                ("zoe", "archive", "birds", first),
                ("alice", "demo", "other", first),
            ],
        )
    db.close()
    for _ in range(2):
        ds = Datasette(memory=True, internal=path)
        try:
            await ds.invoke_startup()
            internal = ds.get_internal_database()
            assert await internal.primary_keys("datasette_files_row_mappings") == [
                "database_name",
                "table_name",
            ]
            rows = await internal.execute("SELECT * FROM datasette_files_row_mappings")
            assert {tuple(row) for row in rows.rows} == {
                ("demo", "birds", second),
                ("archive", "birds", first),
                ("demo", "other", first),
            }
        finally:
            ds.close()
