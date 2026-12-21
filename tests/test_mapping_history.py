"""Column suggestions and remembered mappings through the create-rows API."""

import json

import pytest
from datasette.app import Datasette

from test_create_rows import EXISTING, FILENAME, NEW, PHOTO, VISION, api, upload
from test_folders_api import ALICE, BOB

pytest_plugins = ["test_create_rows"]
pytestmark = pytest.mark.asyncio


async def tables(ds, file, actor=ALICE):
    prepared = await api(ds, "prepare", actor, selection={"ids": [file.id]})
    return {
        (database["name"], table["name"]): table
        for database in prepared["destinations"]
        for table in database["tables"]
    }


def check(table, source, mappings):
    assert table["mapping_source"] == source
    assert table["mappings"] == mappings


async def test_suggest_builtin_names_for_existing_tables(ds, calls):
    db = ds.add_memory_database("demo")
    await db.execute_write_script("""
        create table birds (
            id integer primary key, file text, filename text, width integer,
            height integer, exif_latitude real, exif_longitude real,
            exif_datetime_original text, vision_description text, notes text
        );
        create table catalog (filename text primary key, photo text, size integer);
    """)
    await ds.set_column_type("demo", "birds", "file", "file")
    await ds.set_column_type("demo", "catalog", "photo", "file")
    choices = await tables(ds, await upload(ds))
    names = [
        "filename",
        "width",
        "height",
        "exif_latitude",
        "exif_longitude",
        "exif_datetime_original",
    ]
    check(
        choices["demo", "birds"],
        "suggested",
        [
            {"key": "file_id", "column": "file"},
            *[{"key": name, "column": name} for name in names],
        ],
    )
    check(
        choices["demo", "catalog"],
        "suggested",
        [PHOTO, {"key": "size", "column": "size"}],
    )
    assert not calls


async def test_new_table_remembers_columns_without_constants_or_consent(ds, calls):
    first = await upload(ds)
    second = await upload(ds, "other.txt", b"other", actor=BOB)
    ds.config["permissions"]["insert-row"] = {"id": ["alice", "bob"]}
    mappings = [
        dict(PHOTO, column="attachment"),
        dict(FILENAME, column="original name"),
        {"key": "constant", "column": "place", "value": "Confidential location"},
        {"key": "constant", "column": "owner", "value": "Confidential owner"},
        VISION,
    ]
    await api(
        ds, "create", target=NEW, ids=[first.id], mappings=mappings, external=True
    )
    assert len(calls) == 1
    choices = await tables(ds, second, BOB)
    table = choices["birds", NEW["table"]]
    pairs = [{"key": m["key"], "column": m["column"]} for m in mappings]
    check(table, "saved", pairs)
    stored = await ds.get_internal_database().execute(
        "select mappings from datasette_files_row_mappings"
    )
    assert json.loads(stored.single_value()) == pairs
    assert "Confidential" not in str(choices)
    assert "external" not in table
    assert len(calls) == 1
    # Even when the extractor was last used successfully, new files need consent.
    await api(
        ds,
        "create",
        BOB,
        status=403,
        target=dict(NEW, new=False),
        ids=[second.id],
        mappings=[m for m in table["mappings"] if m["key"] != "constant"],
    )
    assert len(calls) == 1


async def test_history_is_shared_by_writers_and_scoped_to_database_and_table(ds):
    other = ds.add_memory_database("archive")
    await other.execute_write("create table observations (photo text, filename text)")
    await ds.set_column_type("archive", "observations", "photo", "file")
    a = await upload(ds)
    b = await upload(ds, actor=BOB, content=b"bob")
    mappings = [PHOTO, FILENAME, {"key": "size", "column": "bytes"}]
    await api(ds, "create", ids=[a.id], target=EXISTING, mappings=mappings)
    await api(ds, "create", ids=[a.id], target=NEW, mappings=[PHOTO])
    alice = await tables(ds, a)
    check(alice["birds", "observations"], "saved", mappings)
    check(alice["birds", NEW["table"]], "saved", [PHOTO])
    check(alice["archive", "observations"], "suggested", [PHOTO, FILENAME])
    assert not await tables(ds, b, BOB)
    # Bob can use existing columns without the ability to create or alter tables.
    ds.config["permissions"]["insert-row"] = {"id": ["alice", "bob"]}
    bob = await tables(ds, b, BOB)
    check(bob["birds", "observations"], "saved", mappings)
    check(bob["birds", NEW["table"]], "saved", [PHOTO])
    check(bob["archive", "observations"], "suggested", [PHOTO, FILENAME])
    await api(
        ds, "create", BOB, ids=[b.id], target=EXISTING, mappings=[PHOTO, FILENAME]
    )
    check(
        (await tables(ds, b, BOB))["birds", "observations"], "saved", [PHOTO, FILENAME]
    )
    alice = await tables(ds, a)
    check(alice["birds", "observations"], "saved", [PHOTO, FILENAME])
    check(alice["birds", NEW["table"]], "saved", [PHOTO])
    check(alice["archive", "observations"], "suggested", [PHOTO, FILENAME])


async def test_only_successful_inserts_replace_previous_mapping(ds):
    original = await upload(ds)
    other = await upload(ds, content=b"different")
    previous = [PHOTO, FILENAME]
    changed = [*previous, {"key": "content_type", "column": "mime"}]
    await api(ds, "create", ids=[original.id], target=EXISTING, mappings=previous)
    db = ds.get_database("birds")
    await db.execute_write(
        "create unique index unique_filename on observations(filename)"
    )
    await api(ds, "preview", ids=[other.id], target=EXISTING, mappings=changed)
    check((await tables(ds, other))["birds", "observations"], "saved", previous)
    result = await api(
        ds, "create", ids=[original.id], target=EXISTING, mappings=changed
    )
    assert result["inserted"] == 0 and result["skipped"] == 1
    check((await tables(ds, other))["birds", "observations"], "saved", previous)
    # A distinct file with the same name fails the table's unique constraint.
    await api(
        ds, "create", status=400, ids=[other.id], target=EXISTING, mappings=changed
    )
    check((await tables(ds, other))["birds", "observations"], "saved", previous)
    await db.execute_write("drop index unique_filename")
    await api(ds, "create", ids=[other.id], target=EXISTING, mappings=changed)
    check((await tables(ds, original))["birds", "observations"], "saved", changed)


async def test_removed_column_not_recreated_on_reuse(ds):
    first = await upload(ds)
    second = await upload(ds, "next.txt", b"next")
    mappings = [PHOTO, FILENAME, {"key": "size", "column": "bytes"}]
    await api(ds, "create", ids=[first.id], target=EXISTING, mappings=mappings)
    db = ds.get_database("birds")
    await db.execute_write("alter table observations rename column bytes to archived")
    table = (await tables(ds, second))["birds", "observations"]
    check(table, "saved", [PHOTO, FILENAME])
    await api(
        ds, "create", ids=[second.id], target=EXISTING, mappings=table["mappings"]
    )
    assert "bytes" not in await db.table_columns("observations")
    assert (await db.execute("select count(*) from observations")).single_value() == 2


async def test_history_survives_restart(ds, tmp_path):
    file = await upload(ds)
    custom = [PHOTO, dict(FILENAME, column="title")]
    await api(ds, "create", ids=[file.id], target=NEW, mappings=custom)
    ds.close()
    restarted = Datasette(
        [str(tmp_path / "birds.db")],
        internal=str(tmp_path / "internal.db"),
        config={"permissions": {"insert-row": ALICE}},
    )
    try:
        await restarted.invoke_startup()
        check((await tables(restarted, file))["birds", NEW["table"]], "saved", custom)
    finally:
        restarted.close()


async def test_saved_mapping_omits_retyped_columns_and_missing_extractor(ds):
    file = await upload(ds)
    await api(
        ds,
        "create",
        target=NEW,
        ids=[file.id],
        mappings=[PHOTO, FILENAME, VISION],
        external=True,
    )
    await ds.remove_column_type("birds", NEW["table"], "photo")
    ds._files_state.extractors.pop("vision")
    check((await tables(ds, file))["birds", NEW["table"]], "saved", [FILENAME])
