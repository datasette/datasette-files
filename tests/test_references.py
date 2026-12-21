"""References from file-typed columns, as seen by the current actor."""

import sqlite3
from urllib.parse import parse_qs, urlsplit

import pytest
import pytest_asyncio
from datasette.app import Datasette
from datasette.utils import path_from_row_pks

from datasette_files import create_file
from test_folders_api import ALICE, BOB, chunks, get

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def library(tmp_path):
    database = tmp_path / "birds.db"
    conn = sqlite3.connect(database)
    conn.executescript("""
        create table sightings (id integer primary key, caption text, photo text, notes text);
        create table nests (id integer primary key, name text, photo text);
        create table notes (body text, photo text);
        create table "field visits" (
            site text, visit integer, name text, photo text, primary key (site, visit)
        ) without rowid;
        create table albums (id integer primary key, title text, "front cover" text, back text);
        create table untyped (photo text);
        """)
    conn.close()
    tables = {
        "sightings": {"column_types": {"photo": "file"}, "label_column": "caption"},
        "nests": {"column_types": {"photo": "file"}, "allow": ALICE},
        "notes": {"column_types": {"photo": "file"}},
        "field visits": {"column_types": {"photo": "file"}},
        "albums": {"column_types": {"front cover": "file", "back": "file"}},
    }
    ds = Datasette(
        [str(database)],
        internal=str(tmp_path / "internal.db"),
        config={
            "permissions": {"files-create-folder": {"id": ["alice", "bob"]}},
            "plugins": {"datasette-files": {"thumbnail_eager": False}},
            "databases": {"birds": {"tables": tables}},
        },
    )
    try:
        file = await create_file(
            ds, actor=ALICE, filename="heron.txt", stream=chunks(b"Heron")
        )
        yield ds, ds.get_database("birds"), file.id
    finally:
        ds.close()


async def references(ds, file_id, actor=ALICE):
    response = await get(ds, f"/-/files/{file_id}/references.json", actor)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["incomplete"] is False
    return data["tables"]


async def test_references_require_typed_match_and_use_configured_label(library):
    ds, db, file_id = library
    await db.execute_write("insert into untyped values (?)", [file_id])
    await db.execute_write(
        "insert into sightings values (1, 'Unrelated', null, ?)", [file_id]
    )
    assert await references(ds, file_id) == []
    await db.execute_write(
        "insert into sightings values (7, 'Great blue heron', ?, ?)", [file_id, file_id]
    )
    assert await references(ds, file_id) == [
        {
            "database": "birds",
            "database_url": ds.urls.database("birds"),
            "table": "sightings",
            "table_url": ds.urls.table("birds", "sightings"),
            "references": [
                {
                    "pk": "7",
                    "label": "Great blue heron",
                    "column": None,
                    "url": ds.urls.row("birds", "sightings", "7"),
                }
            ],
            "more": [],
        }
    ]


async def test_references_require_file_and_table_access(library):
    ds, db, file_id = library
    await db.execute_write(
        "insert into sightings values (1, 'Public sighting', ?, null)", [file_id]
    )
    await db.execute_write("insert into nests values (1, 'Secret nest', ?)", [file_id])
    assert {t["table"] for t in await references(ds, file_id)} == {"sightings", "nests"}
    url = f"/-/files/{file_id}/references.json"
    for actor in (BOB, None):
        response = await get(ds, url, actor)
        assert response.status_code == 403
        assert "Public sighting" not in response.text
        assert "Secret nest" not in response.text
    # A direct grant works without granting access to Alice's folder or private tables.
    ds.config["plugins"]["datasette-files"]["file_permissions"] = {
        file_id: {"files-view": BOB}
    }
    (table,) = await references(ds, file_id, BOB)
    assert table["table"] == "sightings"
    assert [r["label"] for r in table["references"]] == ["Public sighting"]


async def test_references_rowid_and_composite_primary_key_links(library):
    ds, db, file_id = library
    await db.execute_write(
        "insert into notes (rowid, body, photo) values (37, 'Riverbank', ?)", [file_id]
    )
    site = "Pond A/B, east"
    await db.execute_write(
        "insert into \"field visits\" values (?, 8, 'Morning count', ?)",
        [site, file_id],
    )
    tables = {t["table"]: t for t in await references(ds, file_id)}
    assert tables.keys() == {"notes", "field visits"}
    (note,) = tables["notes"]["references"]
    assert note == {
        "pk": "37",
        "label": None,
        "column": None,
        "url": ds.urls.row("birds", "notes", "37"),
    }
    (visit,) = tables["field visits"]["references"]
    path = path_from_row_pks({"site": site, "visit": 8}, ["site", "visit"], False)
    assert visit["url"] == ds.urls.row("birds", "field visits", path)
    assert visit["pk"] == f"{site},8"
    assert visit["label"] == "Morning count"
    for link, text in [(note["url"], "Riverbank"), (visit["url"], "Morning count")]:
        row = await get(ds, link)
        assert row.status_code == 200
        assert text in row.text


async def test_references_identify_each_matching_column(library):
    ds, db, file_id = library
    await db.execute_write(
        "insert into albums values (4, 'Herons', ?, ?)", [file_id, file_id]
    )
    (table,) = await references(ds, file_id)
    assert sorted((r["pk"], r["column"]) for r in table["references"]) == [
        ("4", "back"),
        ("4", "front cover"),
    ]
    assert table["more"] == []


@pytest.mark.parametrize("count", [10, 11])
async def test_references_limit_and_filtered_table_links(library, count):
    ds, db, file_id = library
    await db.execute_write_many(
        "insert into sightings values (?, ?, ?, null)",
        [(i, f"Bird {i}", file_id) for i in range(count)],
    )
    await db.execute_write_many(
        "insert into albums values (?, ?, ?, ?)",
        [(i, f"Album {i}", file_id, file_id) for i in range(12)],
    )
    tables = {t["table"]: t for t in await references(ds, file_id)}
    assert tables.keys() == {"sightings", "albums"}
    for name, table in tables.items():
        refs = table["references"]
        assert len(refs) == len({(r["pk"], r["column"]) for r in refs}) == 10
        more = table["more"]
        expected = (
            {"front cover", "back"}
            if name == "albums"
            else ({None} if count > 10 else set())
        )
        assert len(more) == len(expected)
        assert {link["column"] for link in more} == expected
        for link in more:
            url = urlsplit(link["url"])
            assert url.path == ds.urls.table("birds", name)
            column = link["column"] or "photo"
            assert parse_qs(url.query) in (
                {column: [file_id]},
                {f"{column}__exact": [file_id]},
            )
