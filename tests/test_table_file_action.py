"""Table action links and their access checks on the Files page."""

import html
import re
from urllib.parse import parse_qs, urlsplit

import pytest
from datasette.app import Datasette
from datasette.utils import PrefixedUrlString

from test_create_rows import EXISTING, FILENAME, PHOTO, VISION, api, upload
from test_folders_api import ALICE, BOB, get, post
from test_metadata import jpeg

pytest_plugins = ["test_create_rows"]
pytestmark = pytest.mark.asyncio

LINK = "/-/files?add_database=birds&add_table=observations"


async def action_links(ds, actor=ALICE, target=EXISTING):
    url = ds.urls.table(target["database"], target["table"])
    response = await get(ds, url, actor)
    assert response.status_code == 200, response.text[:500]
    return [
        html.unescape(href)
        for href in re.findall(
            r'<a\b[^>]*\bhref="([^"]+)"[^>]*>\s*Add files to this table\b',
            response.text,
        )
    ]


async def save_mapping(ds):
    file = await upload(ds)
    await api(ds, "create", ids=[file.id], mappings=[PHOTO, FILENAME], target=EXISTING)
    return file


async def test_quick_add_uses_saved_columns_and_skips_duplicates(ds):
    await api(ds, "mapping", target=EXISTING, status=403)
    original = await upload(ds)
    mappings = [PHOTO, FILENAME, {"key": "exif_model", "column": "camera"}]
    await api(ds, "create", ids=[original.id], target=EXISTING, mappings=mappings)
    await api(ds, "mapping", BOB, target=EXISTING, status=403)
    ds.config["permissions"]["insert-row"] = {"id": ["alice", "bob"]}
    saved = await api(ds, "mapping", BOB, target=EXISTING)
    assert saved == {"mappings": mappings, "external": []}
    photo, copy = [
        await upload(ds, name, jpeg(), actor=BOB, content_type="image/jpeg")
        for name in ("heron.jpg", "copy.jpg")
    ]
    body = dict(ids=[photo.id, copy.id], target=EXISTING, mappings=saved["mappings"])
    result = await api(ds, "add", BOB, **body)
    assert (result["inserted"], result["skipped"]) == (1, 1)
    row = (
        await ds.get_database("birds").execute(
            "select photo, filename, camera from observations order by id desc limit 1"
        )
    ).first()
    assert tuple(row) == (photo.id, "heron.jpg", "Model Seven")
    retry = await api(ds, "add", BOB, skip_duplicates=False, **body)
    assert (retry["inserted"], retry["skipped"]) == (0, 2)
    await api(ds, "add", BOB, status=403, **dict(body, ids=[original.id]))
    ds.config["permissions"]["insert-row"] = ALICE
    await api(ds, "add", BOB, status=403, **body)


async def test_quick_add_rejects_changed_defaults_or_schema(ds):
    await save_mapping(ds)
    second = await upload(ds, "second.txt", b"second")
    body = dict(ids=[second.id], target=EXISTING, mappings=[PHOTO, FILENAME])
    await api(ds, "add", status=400, **dict(body, target=dict(EXISTING, new=True)))
    updated = [PHOTO, FILENAME, {"key": "size", "column": "bytes"}]
    third = await upload(ds, "third.txt", b"third")
    await api(ds, "create", ids=[third.id], target=EXISTING, mappings=updated)
    await api(ds, "add", status=400, **body)
    db = ds.get_database("birds")
    await db.execute_write("alter table observations rename column bytes to file_size")
    await api(ds, "add", status=400, **dict(body, mappings=updated))
    assert "bytes" not in await db.table_columns("observations")
    assert (await db.execute("select count(*) from observations")).single_value() == 2


async def test_quick_add_needs_fresh_constants_and_external_consent(ds, calls):
    first = await upload(ds)
    constant = {"key": "constant", "column": "project"}
    pairs = [PHOTO, FILENAME, VISION, constant]
    await api(
        ds,
        "create",
        ids=[first.id],
        target=EXISTING,
        external=True,
        mappings=[*pairs[:-1], dict(constant, value="Private")],
    )
    assert await api(ds, "mapping", target=EXISTING) == {
        "mappings": pairs,
        "external": ["vision"],
    }
    calls.clear()
    second = await upload(ds, "second.txt", b"second")
    body = dict(ids=[second.id], target=EXISTING, mappings=pairs)
    await api(ds, "add", status=400, **body)
    constant["value"] = "Second project"
    await api(ds, "add", status=403, **body)
    assert not calls
    result = await api(ds, "add", external=True, **body)
    assert result["inserted"] == 1 and len(calls) == 1


async def test_only_tables_with_a_saved_file_mapping_get_the_action(ds):
    # This table has an inferred file and filename mapping, but no previous import.
    assert not await action_links(ds)
    db = ds.get_database("birds")
    await db.execute_write(
        "create table unrelated (id integer primary key, notes text)"
    )
    await save_mapping(ds)
    assert await action_links(ds) == [LINK]
    assert not await action_links(ds, target=dict(EXISTING, table="unrelated"))
    archive = ds.add_memory_database("action-archive", name="archive")
    await archive.execute_write("create table observations (photo text, filename text)")
    await ds.set_column_type("archive", "observations", "photo", "file")
    assert not await action_links(ds, target=dict(EXISTING, database="archive"))
    await ds.remove_column_type("birds", "observations", "photo")
    assert not await action_links(ds)
    assert (await get(ds, LINK)).status_code == 403


async def test_insert_only_writer_can_use_another_users_mapping_and_upload(ds):
    await save_mapping(ds)
    assert not await action_links(ds, BOB)
    assert (await get(ds, LINK, BOB)).status_code == 403
    table_grants = {"insert-row": BOB}
    ds.config["databases"] = {
        "birds": {"tables": {"observations": {"permissions": table_grants}}}
    }
    # No visible files yet. Bob can upload to a personal folder.
    assert (await get(ds, "/-/files/search.json", BOB)).json()["total"] == 0
    assert await action_links(ds, BOB) == [LINK]
    assert (await get(ds, LINK, BOB)).status_code == 200
    second = await upload(ds, name="owl.txt", content=b"owl", actor=BOB)
    prepared = await api(ds, "prepare", BOB, selection={"ids": [second.id]})
    (database,) = prepared["destinations"]
    (table,) = database["tables"]
    assert not database["can_create"] and not table["can_alter"]
    assert table["mapping_source"] == "saved"
    result = await api(
        ds, "create", BOB, ids=[second.id], target=EXISTING, mappings=table["mappings"]
    )
    assert result["inserted"] == 1
    table_grants.clear()
    assert not await action_links(ds, BOB)
    assert (await get(ds, LINK, BOB)).status_code == 403


async def test_writer_needs_files_or_upload_access(ds):
    file = await save_mapping(ds)
    ds.config["permissions"]["insert-row"] = {"id": ["alice", "bob"]}
    ds.config["permissions"]["files-create-folder"] = ALICE
    assert not await action_links(ds, BOB)
    assert (await get(ds, LINK, BOB)).status_code == 403
    # One direct file grant suffices, even without access to its folder.
    cfg = ds.config["plugins"]["datasette-files"]
    cfg["file_permissions"] = {file.id: {"files-view": BOB}}
    assert await action_links(ds, BOB) == [LINK]
    assert (await get(ds, LINK, BOB)).status_code == 200
    cfg["file_permissions"].clear()
    assert (await get(ds, LINK, BOB)).status_code == 403


async def test_empty_read_only_folder_is_not_an_available_file(ds):
    await save_mapping(ds)
    ds.config["permissions"]["insert-row"] = {"id": ["alice", "bob"]}
    ds.config["permissions"]["files-create-folder"] = ALICE
    created = await post(ds, "/-/files/folders/-/create", name="Empty")
    folder_id = created.json()["folder"]["id"]
    rules = {"files-view-folder": BOB}
    ds.config["plugins"]["datasette-files"]["folder_permissions"] = {folder_id: rules}
    assert (await get(ds, "/-/files", BOB)).status_code == 200
    assert not await action_links(ds, BOB)
    assert (await get(ds, LINK, BOB)).status_code == 403
    rules["files-add-to-folder"] = BOB
    assert await action_links(ds, BOB) == [LINK]
    assert (await get(ds, LINK, BOB)).status_code == 200


@pytest.mark.parametrize("action", ["view-database", "view-table"])
async def test_destination_visibility_rechecked_on_direct_link(ds, action):
    await save_mapping(ds)
    assert await action_links(ds) == [LINK]
    ds.config["permissions"][action] = BOB
    response = await get(ds, LINK)
    assert response.status_code == 403
    assert "bird.txt" not in response.text


async def test_query_names_round_trip_under_a_base_url(tmp_path):
    ds = Datasette(
        memory=True,
        internal=str(tmp_path / "internal.db"),
        settings={"base_url": "/site/"},
        config={
            "permissions": {
                "files-create-folder": ALICE,
                "create-table": ALICE,
                "insert-row": ALICE,
                "set-column-type": ALICE,
            },
            "plugins": {"datasette-files": {"thumbnail_eager": False}},
        },
    )
    database = "Demo & labs"
    table = "Birds + nests & eggs/#1?"
    target = {"database": database, "table": table, "new": True}
    try:
        ds.add_memory_database("action-demo", name=database)
        await ds.invoke_startup()
        file = await upload(ds)
        await api(
            ds, "create", ids=[file.id], target=target, mappings=[PHOTO, FILENAME]
        )
        (link,) = await action_links(ds, target=target)
        parts = urlsplit(link)
        assert parts.path == "/site/-/files"
        assert not parts.netloc and not parts.fragment
        assert parse_qs(parts.query) == {
            "add_database": [database],
            "add_table": [table],
        }
        assert (await get(ds, PrefixedUrlString(link))).status_code == 200
    finally:
        ds.close()
