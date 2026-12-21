import asyncio

import pytest
import pytest_asyncio
from datasette.app import Datasette

from datasette_files import create_file, references

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def reference_table(tmp_path):
    path = tmp_path / "birds.db"
    path.touch()
    ds = Datasette(
        files=[str(path)],
        internal=str(tmp_path / "internal.db"),
        config={"plugins": {"datasette-files": {"thumbnail_eager": False}}},
    )
    ds.root_enabled = True
    root = {"id": "root"}

    async def content():
        yield b"notes"

    try:
        await ds.invoke_startup()
        db = ds.get_database("birds")
        await db.execute_write_script("""
            create table notes (title text, photo text, scan text);
            create index notes_photo on notes(photo);
        """)
        for column in ("photo", "scan"):
            await ds.set_column_type("birds", "notes", column, "file")
        file = await create_file(ds, actor=root, filename="note.txt", stream=content())
        await db.execute_write(
            "insert into notes (title, photo) values ('Heron', ?)", [file.id]
        )
        yield ds, db, file.id
    finally:
        ds.close()


async def lookup(ds, file_id):
    response = await ds.client.get(
        f"/-/files/{file_id}/references.json",
        cookies={"ds_actor": ds.sign({"a": {"id": "root"}}, "actor")},
    )
    assert response.status_code == 200, response.text[:300]
    return response.json()


async def test_slow_scan_preserves_indexed_results(reference_table, monkeypatch):
    ds, db, file_id = reference_table
    await db.execute_write("""
        with recursive numbers(n) as (
            values (1) union all select n + 1 from numbers where n < 100000
        )
        insert into notes (scan) select n from numbers
    """)
    monkeypatch.setattr(references, "QUERY_MS", 1)
    result = await lookup(ds, file_id)
    assert result["incomplete"] is True
    (group,) = result["tables"]
    assert group["references"] == [
        {"pk": "1", "label": "Heron", "url": "/birds/notes/1", "column": "photo"}
    ]
    await db.execute_write("create index notes_scan on notes(scan)")
    assert (await lookup(ds, file_id))["incomplete"] is False


async def test_overall_deadline_stops_lookup(reference_table, monkeypatch):
    ds, db, file_id = reference_table
    original = db.execute
    cancelled = False

    async def slow_query(sql, *args, **kwargs):
        nonlocal cancelled
        if "t.scan" in sql:
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cancelled = True
                raise
        return await original(sql, *args, **kwargs)

    monkeypatch.setattr(db, "execute", slow_query)
    monkeypatch.setattr(references, "TOTAL_MS", 150)
    result = await asyncio.wait_for(lookup(ds, file_id), 2)
    assert cancelled
    assert result["incomplete"] is True
    assert result["tables"][0]["references"][0]["pk"] == "1"
