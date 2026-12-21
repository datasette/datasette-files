"""Exercise the create-rows workflow over the same endpoints as the file picker."""

import hashlib

import pytest
import pytest_asyncio
from datasette import hookimpl
from datasette.app import Datasette
from datasette.plugins import pm

from datasette_files import create_file, create_rows
from datasette_files.library import PAGE_SIZE
from test_folders_api import ALICE, BOB, PREPARE, chunks, get, login, post, stage
from test_metadata import descriptor, jpeg

pytestmark = pytest.mark.asyncio
BASE = "/-/files/rows/-/"
NEW = {"database": "birds", "table": "Field notes", "new": True}
EXISTING = {"database": "birds", "table": "observations", "new": False}
PHOTO = {"key": "file_id", "column": "photo"}
FILENAME = {"key": "filename", "column": "filename"}
VISION = {"key": "vision_description", "column": "description"}


@pytest.fixture
def calls():
    calls = []

    async def vision(**kwargs):
        calls.append(kwargs)
        if kwargs["file_bytes"] == b"bad":
            raise ValueError("secret provider error")
        return {"description": "A heron", "tags": ["lake", "water"]}

    class Plugin:
        @hookimpl
        def register_files_metadata_extractors(self, datasette):
            return [descriptor(vision)]

    plugin = Plugin()
    pm.register(plugin)
    try:
        yield calls
    finally:
        pm.unregister(plugin)


@pytest_asyncio.fixture
async def ds(tmp_path, calls):
    db = tmp_path / "birds.db"
    db.touch()
    ds = Datasette(
        [str(db)],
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
        },
    )
    try:
        await ds.invoke_startup()
        await ds.get_database("birds").execute_write(
            "create table observations (id integer primary key, photo text, filename text not null)"
        )
        await ds.set_column_type("birds", "observations", "photo", "file")
        yield ds
    finally:
        ds.close()


async def upload(ds, name="bird.txt", content=b"bird", actor=ALICE, **kwargs):
    return await create_file(
        ds, actor=actor, filename=name, stream=chunks(content), **kwargs
    )


async def api(ds, operation, actor=ALICE, status=200, **body):
    response = await post(ds, BASE + operation, actor, **body)
    assert response.status_code == status, response.text[:500]
    payload = response.json()
    if status != 200:
        assert payload["error"]
    return payload


async def test_select_preview_and_create_table(ds, calls):
    a = await upload(ds)
    b = await upload(ds, "lake.txt", b"lake!")
    prepared = await api(ds, "prepare", selection={"ids": [b.id, a.id, b.id]})
    assert prepared["ids"] == [b.id, a.id]
    (destination,) = prepared["destinations"]
    assert destination["name"] == "birds" and destination["can_create"]
    assert [t["name"] for t in destination["tables"]] == ["observations"]
    fields = {f["key"]: f for f in prepared["fields"]}
    assert fields["size"]["type"] == "INTEGER"
    assert fields["exif_latitude"]["type"] == "REAL"
    assert fields["width"]["extractor"] == "exif"
    assert fields["vision_description"]["external"] is True
    body = {
        "target": NEW,
        "ids": prepared["ids"],
        "mappings": [
            PHOTO,
            FILENAME,
            {"key": "size", "column": "bytes", "type": "TEXT"},
            {"key": "uploaded_by", "column": "author"},
            {"key": "content_hash", "column": "digest"},
            {"key": "constant", "column": "project", "value": "Lake survey"},
            {"key": "constant", "column": "owner", "value": "O'Brien"},
        ],
    }
    db = ds.get_database("birds")
    preview = await api(ds, "preview", **body)
    assert preview["inserted"] == 2 and not preview["skipped"]
    assert [p["id"] for p in preview["preview"]] == prepared["ids"]
    first = preview["preview"][0]
    assert first["filename"] == "lake.txt"
    assert first["thumbnail_url"] == f"/-/files/{b.id}/thumbnail"
    assert first["values"] == [
        b.id,
        "lake.txt",
        5,
        "alice",
        "sha256:" + hashlib.sha256(b"lake!").hexdigest(),
        "Lake survey",
        "O'Brien",
    ]
    assert not await db.table_exists(NEW["table"])
    result = await api(ds, "create", **body)
    assert result["url"] == ds.urls.table("birds", "Field notes")
    assert (result["inserted"], result["skipped"], result["warnings"]) == (2, 0, [])
    assert (await ds.get_column_type("birds", "Field notes", "photo")).name == "file"
    assert {c.name: c.type for c in await db.table_column_details("Field notes")}[
        "bytes"
    ] == "INTEGER"
    saved = (await db.execute('select * from "Field notes" order by id')).rows
    assert [list(r)[1:] for r in saved] == [r["values"] for r in preview["preview"]]
    assert not calls


async def test_existing_table_and_duplicate_policy(ds):
    a = await upload(ds)
    other = await upload(ds, "copy.txt")
    body = {
        "target": EXISTING,
        "ids": [a.id, other.id],
        "mappings": [PHOTO, FILENAME, {"key": "source_slug", "column": "storage"}],
    }
    preview = await api(ds, "preview", **body)
    assert preview["duplicate_ids"] == [other.id]
    db = ds.get_database("birds")
    assert "storage" not in await db.table_columns("observations")
    result = await api(ds, "create", **body)
    assert result["duplicate_ids"] == [other.id]
    assert (result["inserted"], result["skipped"]) == (1, 1)
    again = await api(ds, "create", **body)
    assert (again["inserted"], again["skipped"]) == (0, 2)
    force = await api(ds, "create", **body, skip_duplicates=False)
    assert (force["inserted"], force["skipped"]) == (2, 0)
    assert [
        tuple(r)
        for r in (
            await db.execute("select photo, storage from observations order by id")
        ).rows
    ] == [(a.id, "internal"), (a.id, "internal"), (other.id, "internal")]


async def test_all_filtered_pages_and_exclusions_are_snapshotted(ds):
    photos = [
        await upload(ds, f"marsh {i}.txt", str(i).encode())
        for i in range(PAGE_SIZE + 3)
    ]
    await upload(ds, "unrelated.txt")
    await upload(ds, "marsh hidden.txt", actor=BOB)
    first_page = (await get(ds, "/-/files/search.json?q=marsh")).json()
    assert first_page["next"] and len(first_page["files"]) == PAGE_SIZE
    excluded = first_page["files"][0]["id"]
    selection = {
        "all": True,
        "q": "marsh",
        "source": "internal",
        "folder_id": photos[0].folder_id,
        "exclude_ids": [excluded],
    }
    prepared = await api(ds, "prepare", selection=selection)
    assert set(prepared["ids"]) == {p.id for p in photos} - {excluded}
    body = {"target": EXISTING, "mappings": [PHOTO, FILENAME], "ids": prepared["ids"]}
    preview = await api(ds, "preview", **body)
    assert [p["id"] for p in preview["preview"]] == prepared["ids"][:5]
    assert preview["inserted"] == PAGE_SIZE + 2
    await upload(ds, "marsh late.txt", b"later")
    result = await api(ds, "create", **body)
    assert result["inserted"] == PAGE_SIZE + 2
    rows = (
        await ds.get_database("birds").execute(
            "select photo from observations order by id"
        )
    ).rows
    assert [row[0] for row in rows] == prepared["ids"]
    await api(ds, "metadata", ids=prepared["ids"], keys=["width"], status=400)


async def test_upload_batch_selection(ds):
    async def send(name, key, actor=ALICE):
        prepared = (await post(ds, PREPARE, actor, filename=name, batch_key=key)).json()
        assert (await stage(ds, prepared, actor, data=name.encode())).status_code == 200
        response = await post(
            ds, prepared["complete_url"], actor, **prepared["upload_fields"]
        )
        assert response.status_code == 201
        return response.json()["file"]

    key = "a" * 32
    first = await send("first.txt", key)
    second = await send("second.txt", key)
    other = await send("third.txt", "b" * 32)
    bob = await send("private.txt", key, BOB)
    batch_id = first["batch_id"]
    assert second["batch_id"] == batch_id
    assert batch_id not in (key, other["batch_id"], bob["batch_id"])
    response = await get(ds, f"/-/files/search.json?batch_id={batch_id}")
    assert response.json()["total"] == 2
    prepared = await api(ds, "prepare", selection={"all": True, "batch_id": batch_id})
    assert set(prepared["ids"]) == {first["id"], second["id"]}
    await api(
        ds,
        "create",
        target=NEW,
        ids=prepared["ids"],
        mappings=[
            PHOTO,
            {"key": "batch_id", "column": "batch"},
        ],
    )
    rows = (
        await ds.get_database("birds").execute('select photo, batch from "Field notes"')
    ).rows
    assert {tuple(r) for r in rows} == {(f["id"], batch_id) for f in [first, second]}


async def test_exif_preview_and_metadata_endpoint(ds):
    image = await upload(ds, "heron.jpg", jpeg(), content_type="image/jpeg")
    text = await upload(ds)
    keys = ["width", "height", "exif_model", "exif_latitude"]
    result = await api(ds, "metadata", ids=[image.id], keys=keys)
    assert not result["warnings"]
    assert (
        await ds.get_internal_database().execute(
            "select count(*) from datasette_files_metadata where file_id=?", [image.id]
        )
    ).single_value() == 1
    body = {
        "target": NEW,
        "ids": [image.id, text.id],
        "mappings": [PHOTO] + [{"key": k, "column": k} for k in keys],
    }
    preview = await api(ds, "preview", **body)
    assert [p["values"] for p in preview["preview"]] == [
        [image.id, 15, 9, "Model Seven", -33.5],
        [text.id, None, None, None, None],
    ]
    result = await api(ds, "create", **body)
    assert result["inserted"] == 2 and not result["warnings"]
    rows = (
        await ds.get_database("birds").execute(
            'select * from "Field notes" order by id'
        )
    ).rows
    assert [list(r)[1:] for r in rows] == [p["values"] for p in preview["preview"]]


async def test_external_metadata_consent_cache_and_warnings(ds, calls):
    photo = await upload(ds)
    duplicate = await upload(ds, "copy.txt")
    bad = await upload(ds, "bad.txt", b"bad")
    body = {
        "target": NEW,
        "ids": [photo.id, duplicate.id],
        "mappings": [PHOTO, VISION, {"key": "metadata_text", "column": "tags"}],
    }
    for operation in ("preview", "create"):
        await api(ds, operation, **body, status=403)
    await api(
        ds,
        "metadata",
        ids=[photo.id],
        keys=["vision_description"],
        external="true",
        status=403,
    )
    assert not calls
    preview = await api(ds, "preview", **body, external=True)
    assert preview["preview"][0]["values"] == [
        photo.id,
        "A heron",
        "A heron\nlake, water",
    ]
    assert preview["duplicate_ids"] == [duplicate.id]
    assert len(calls) == 1 and calls[0]["actor"] == ALICE
    assert calls[0]["file_bytes"] == b"bird"
    result = await api(ds, "create", **body, external=True)
    assert result["inserted"] == 1 and result["skipped"] == 1
    assert len(calls) == 1
    warnings = await api(
        ds, "metadata", ids=[bad.id], keys=["vision_description"], external=True
    )
    assert "bad.txt" in warnings["warnings"][0]
    assert "secret" not in str(warnings)


async def test_file_and_destination_permissions_rechecked(ds, calls):
    mine = await upload(ds)
    private = await upload(ds, "hidden.txt", b"sensitive", actor=BOB)
    ids = [mine.id, private.id]
    body = {"target": NEW, "ids": ids, "mappings": [PHOTO, VISION], "external": True}
    await api(ds, "prepare", status=403, selection={"ids": ids})
    await api(
        ds, "metadata", status=403, ids=ids, keys=["vision_description"], external=True
    )
    assert (await api(ds, "prepare", selection={"all": True}))["ids"] == [mine.id]
    config = ds.config["plugins"]["datasette-files"]
    config["file_permissions"] = {private.id: {"files-view": ALICE}}
    await api(ds, "prepare", selection={"ids": ids})
    await api(
        ds, "metadata", status=403, ids=ids, keys=["vision_description"], external=True
    )
    await api(ds, "preview", status=403, **body)
    await api(ds, "create", status=403, **body)
    config["file_permissions"].clear()
    await api(ds, "create", status=403, **body)
    body["ids"] = [mine.id]
    ds.config["permissions"]["create-table"] = False
    await api(ds, "create", status=403, **body)
    await api(
        ds, "create", status=403, **dict(body, target=dict(NEW, database="_internal"))
    )
    assert not calls
    assert not await ds.get_database("birds").table_exists(NEW["table"])


async def test_invalid_requests_never_write(ds, calls, monkeypatch):
    file = await upload(ds)
    other = await upload(ds, "next.txt", b"other")
    for operation in ("prepare", "preview", "metadata", "create"):
        response = await get(ds, BASE + operation)
        assert response.status_code == 405 and response.headers["allow"] == "POST"
    for payload in (b"[1]", b"{bad"):
        response = await ds.client.post(
            BASE + "create",
            cookies=login(ds),
            content=payload,
            headers={"Content-Type": "application/json"},
        )
        assert response.status_code == 400 and response.json()["error"]
    for selection in (
        None,
        {},
        {"ids": []},
        {"ids": "bad"},
        {"ids": ["not a file"]},
        {"all": True, "q": []},
        {"all": True, "exclude_ids": [None]},
    ):
        await api(ds, "prepare", status=400, selection=selection)
    ids = [file.id]
    await api(ds, "metadata", status=400, ids=ids, keys=["private_key"])
    body = {"target": NEW, "ids": ids, "mappings": [PHOTO]}
    for invalid in (
        {"target": None},
        {"target": dict(NEW, new=1)},
        {"skip_duplicates": "false"},
        {"mappings": []},
        {"mappings": [PHOTO] * 101},
        {"mappings": [None]},
        {"mappings": [FILENAME]},
        {"mappings": [PHOTO, PHOTO]},
        {"mappings": [PHOTO, {"key": "path", "column": "path"}]},
        {"mappings": [PHOTO, {"key": "constant", "column": "v", "value": "x" * 4097}]},
    ):
        await api(ds, "create", status=400, **dict(body, **invalid))
    monkeypatch.setattr("datasette_files.selection.MAX_FILES", 1)
    await api(ds, "prepare", status=400, selection={"ids": [file.id, other.id]})
    await api(ds, "prepare", status=400, selection={"all": True})
    assert not calls
    assert not await ds.get_database("birds").table_exists(NEW["table"])


async def test_external_preview_work_is_bounded_and_reused(ds, calls):
    files = [await upload(ds, f"bird-{i}.txt", str(i).encode()) for i in range(7)]
    body = {
        "target": EXISTING,
        "ids": [file.id for file in files],
        "mappings": [PHOTO, FILENAME, VISION],
        "external": True,
    }
    preview = await api(ds, "preview", **body)
    assert preview["inserted"] == 7 and len(preview["preview"]) == 5
    assert [c["filename"] for c in calls] == [f.filename for f in files[:5]]
    await api(
        ds, "metadata", ids=body["ids"], keys=["vision_description"], external=True
    )
    result = await api(ds, "create", **body)
    assert result["inserted"] == 7
    assert [c["filename"] for c in calls] == [f.filename for f in files]
    assert (
        await ds.get_database("birds").execute(
            "select count(*) from observations where description='A heron'"
        )
    ).single_value() == 7
    again = await api(ds, "create", **body)
    assert again["skipped"] == 7 and again["inserted"] == 0
    assert len(calls) == 7


async def test_revoke_insert_while_metadata_is_running(ds, monkeypatch):
    file = await upload(ds)
    extract = create_rows.extract_metadata

    async def revoke(*args, **kwargs):
        metadata = await extract(*args, **kwargs)
        ds.config["permissions"]["insert-row"] = False
        return metadata

    monkeypatch.setattr(create_rows, "extract_metadata", revoke)
    await api(
        ds,
        "create",
        status=403,
        ids=[file.id],
        target=EXISTING,
        mappings=[PHOTO, FILENAME, VISION],
        external=True,
    )
    db = ds.get_database("birds")
    assert "description" not in await db.table_columns("observations")
    assert not (await db.execute("select * from observations")).rows


async def test_cache_only_does_not_retry_an_external_failure(ds, calls):
    good = await upload(ds)
    bad = await upload(ds, "bad.txt", b"bad")
    body = {
        "target": NEW,
        "ids": [good.id, bad.id],
        "mappings": [PHOTO, VISION],
        "external": True,
    }
    preview = await api(ds, "preview", **body)
    assert len(calls) == 2 and preview["warnings"]
    saved = await api(ds, "create", **body, cache_only=True)
    assert len(calls) == 2 and saved["warnings"]
    values = await ds.get_database("birds").execute(
        'select description from "Field notes" order by id'
    )
    assert [row[0] for row in values.rows] == ["A heron", None]
