import asyncio
import sqlite3

import pytest
import pytest_asyncio
from datasette import Forbidden
from datasette.app import Datasette

from datasette_files import create_file
from datasette_files.row_destinations import destinations, write_rows
from test_folders_api import ALICE, BOB, chunks

pytestmark = pytest.mark.asyncio
FILE = {"key": "file_id", "column": "photo", "type": "TEXT"}
NAME = {"key": "filename", "column": "caption", "type": "TEXT"}
TARGET = {"database": "birds", "table": "albums", "new": False}
NEW = {"database": "birds", "table": 'Field "notes"', "new": True}


@pytest_asyncio.fixture
async def library(tmp_path):
    path = tmp_path / "birds.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        create table albums (
            id integer primary key, photo text, caption text not null unique,
            created text not null default current_timestamp,
            slug text generated always as (lower(caption)) stored
        );
        create table sightings (id integer primary key, notes text);
        create table hidden (photo text);
        create table private (photo text);
        create view listing as select * from albums;
    """)
    conn.close()
    ds = Datasette(
        [str(path)],
        internal=str(tmp_path / "internal.db"),
        config={
            "permissions": {
                "files-create-folder": {"id": ["alice", "bob"]},
                "create-table": ALICE,
                "insert-row": ALICE,
                "alter-table": ALICE,
                "set-column-type": ALICE,
            },
            "plugins": {"datasette-files": {"thumbnail_eager": False}},
            "databases": {
                "birds": {
                    "tables": {
                        "albums": {"column_types": {"photo": "file"}},
                        "private": {"allow": BOB},
                        "hidden": {"hidden": True},
                    }
                }
            },
        },
    )
    try:
        await ds.invoke_startup()
        ids = []
        for actor, content in [
            (ALICE, b"same"),
            (ALICE, b"same"),
            (ALICE, b"other"),
            (BOB, b"other"),
        ]:
            file = await create_file(
                ds, actor=actor, filename="bird.txt", stream=chunks(content)
            )
            ids.append(file.id)
        yield ds, ds.get_database("birds"), ids
    finally:
        ds.close()


async def test_writable_destinations(library):
    ds, db, ids = library
    assert await destinations(ds, BOB) == []
    (destination,) = await destinations(ds, ALICE)
    assert destination["name"] == "birds" and destination["can_create"]
    tables = {table["name"]: table for table in destination["tables"]}
    assert tables.keys() == {"albums", "sightings"}
    assert tables["albums"]["can_alter"]
    columns = {c["name"]: c for c in tables["albums"]["columns"]}
    assert columns.keys() == {"id", "photo", "caption", "created"}
    assert columns["id"]["pk"] and not columns["id"]["required"]
    assert columns["caption"]["required"] and not columns["created"]["required"]
    assert columns["photo"]["file"] and columns["photo"]["type"] == "TEXT"
    ds.config["permissions"]["alter-table"] = False
    ds.config["permissions"]["set-column-type"] = False
    (destination,) = await destinations(ds, ALICE)
    assert not destination["can_create"]
    assert [t["name"] for t in destination["tables"]] == ["albums"]
    assert not destination["tables"][0]["can_alter"]


async def test_create_preview_normalized_duplicates(library):
    ds, db, (first, second, third, private) = library
    await ds.get_internal_database().execute_write(
        "update datasette_files set content_hash=upper(substr(content_hash, 8)) where id=?",
        [second],
    )
    rows = [{"photo": f} for f in (first, second, third)]
    preview = await write_rows(ds, ALICE, NEW, [FILE], rows, False, dry_run=True)
    assert preview == {
        "inserted": 3,
        "skipped": 0,
        "duplicate_ids": [second],
        "url": ds.urls.table("birds", NEW["table"]),
    }
    assert not await db.table_exists(NEW["table"])
    assert not await ds.get_column_types("birds", NEW["table"])
    result = await write_rows(ds, ALICE, NEW, [FILE], rows, True)
    assert result == dict(preview, inserted=2, skipped=1)
    assert (await ds.get_column_type("birds", NEW["table"], "photo")).name == "file"
    assert [
        tuple(r) for r in (await db.execute('select * from "Field ""notes"""')).rows
    ] == [(1, first), (2, third)]
    again = await write_rows(ds, ALICE, dict(NEW, new=False), [FILE], rows, False)
    assert again["inserted"] == 3
    assert again["duplicate_ids"] == [first, second, third]


async def test_duplicates_do_not_disclose_hidden_files(library):
    ds, db, (first, second, third, private) = library
    await db.execute_write_many(
        "insert into albums (photo,caption) values (?,?)",
        [(first, "visible"), (private, "hidden")],
    )
    rows = [{"photo": second, "caption": "same"}, {"photo": third, "caption": "other"}]
    result = await write_rows(ds, ALICE, TARGET, [FILE, NAME], rows, True)
    assert result["duplicate_ids"] == [second]
    assert result["inserted"] == 1 and result["skipped"] == 1
    with pytest.raises(Forbidden):
        await write_rows(
            ds,
            ALICE,
            TARGET,
            [FILE, NAME],
            [{"photo": private, "caption": "no"}],
            False,
        )


async def test_alter_and_roll_back_failed_batch(library):
    ds, db, ids = library
    width = {"key": "width", "column": "image width", "type": "INTEGER"}
    rows = [{"photo": f, "caption": "same", "image width": 18} for f in ids[:2]]
    with pytest.raises(ValueError, match="constraint"):
        await write_rows(ds, ALICE, TARGET, [FILE, NAME, width], rows, False)
    assert "image width" not in await db.table_columns("albums")
    assert not (await db.execute("select * from albums")).rows
    target = dict(TARGET, table="sightings")
    result = await write_rows(ds, ALICE, target, [FILE, NAME, width], rows, False)
    assert result["inserted"] == 2
    assert (await ds.get_column_type("birds", "sightings", "photo")).name == "file"
    assert (
        await db.execute('select sum("image width") from sightings')
    ).single_value() == 36


async def test_recheck_permissions_and_mapping(library):
    ds, db, ids = library
    row = {"photo": ids[0], "caption": "bird"}
    for target in (
        dict(TARGET, table="private"),
        dict(TARGET, table="hidden"),
        dict(NEW, database="_internal"),
    ):
        with pytest.raises(Forbidden):
            await write_rows(ds, ALICE, target, [FILE, NAME], [row], False)
    for mappings in (
        [NAME],
        [FILE],
        [FILE, FILE],
        [FILE, dict(NAME, column="PHOTO")],
        [FILE, dict(NAME, type="TEXT); drop table albums;--")],
    ):
        with pytest.raises(ValueError):
            await write_rows(ds, ALICE, TARGET, mappings, [row], False)
    with pytest.raises(ValueError, match="file column"):
        await write_rows(
            ds,
            ALICE,
            dict(TARGET, table="sightings"),
            [dict(FILE, column="notes")],
            [{"notes": ids[0]}],
            True,
        )
    await write_rows(ds, ALICE, NEW, [FILE, NAME], [row], False, dry_run=True)
    ds.config["permissions"]["set-column-type"] = False
    with pytest.raises(Forbidden):
        await write_rows(ds, ALICE, NEW, [FILE, NAME], [row], False)
    assert not await db.table_exists(NEW["table"])
    ds.config["permissions"]["insert-row"] = False
    with pytest.raises(Forbidden):
        await write_rows(ds, ALICE, TARGET, [FILE, NAME], [row], False)


async def test_concurrent_duplicate_checks(library):
    ds, db, ids = library
    results = await asyncio.gather(
        *(
            write_rows(
                ds, ALICE, TARGET, [FILE, NAME], [{"photo": f, "caption": f}], True
            )
            for f in ids[:2]
        )
    )
    assert sorted(r["inserted"] for r in results) == [0, 1]
    assert (await db.execute("select count(*) from albums")).single_value() == 1


async def test_quoted_identifiers_and_constants(library):
    ds, db, ids = library
    table = 'report] "notes"; drop table albums;--'
    name = 'photo] "ref"; drop table albums;--'
    target = dict(NEW, table=table)
    mappings = [
        dict(FILE, column=name),
        {"key": "constant", "column": "select", "type": "TEXT"},
        {"key": "constant", "column": "a ] b", "type": "INTEGER"},
    ]
    row = {name: ids[0], "select": "a'); drop table albums;--", "a ] b": 17}
    result = await write_rows(ds, ALICE, target, mappings, [row], True)
    assert result["inserted"] == 1 and "warning" not in result
    assert (await ds.get_column_type("birds", table, name)).name == "file"
    assert await db.table_exists("albums")
    actual = (
        await db.execute('select * from "report] ""notes""; drop table albums;--"')
    ).first()
    assert dict(actual) == {"id": 1, **row}
    more = [{"key": "constant", "column": "not added", "type": "TEXT"}]
    repeat = await write_rows(
        ds,
        ALICE,
        dict(target, new=False),
        mappings + more,
        [{**row, "not added": "unused"}],
        True,
    )
    assert repeat["inserted"] == 0 and repeat["skipped"] == 1
    assert "not added" not in await db.table_columns(table)


async def test_report_assignment_failure_after_commit(library, monkeypatch):
    ds, db, ids = library

    async def unavailable(*args):
        raise sqlite3.OperationalError("busy")

    monkeypatch.setattr(ds, "set_column_type", unavailable)
    result = await write_rows(ds, ALICE, NEW, [FILE], [{"photo": ids[0]}], True)
    assert result["inserted"] == 1
    assert "Rows saved" in result["warning"]
    assert await db.table_exists(NEW["table"])


async def test_insert_permission_cannot_replace_rows(library):
    ds, db, ids = library
    await db.execute_write("""create table catalog (
            id integer primary key, photo text, caption text unique on conflict replace
        ) without rowid""")
    await ds.set_column_type("birds", "catalog", "photo", "file")
    await db.execute_write("insert into catalog values (1, ?, 'bird')", [ids[0]])
    target = dict(TARGET, table="catalog")
    row = {"photo": ids[2], "caption": "bird"}
    with pytest.raises(ValueError, match="required column id"):
        await write_rows(ds, ALICE, target, [FILE, NAME], [row], False)
    pk = {"key": "constant", "column": "id", "type": "INTEGER"}
    with pytest.raises(ValueError, match="constraint"):
        await write_rows(ds, ALICE, target, [FILE, NAME, pk], [dict(row, id=2)], False)
    assert (await db.execute("select photo from catalog")).single_value() == ids[0]
