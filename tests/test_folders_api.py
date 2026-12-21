"""Browser and Python clients must agree on who can see each file."""

import json

import pytest
from datasette import Forbidden
from datasette.app import Datasette

from conftest import _wait_for_import
from datasette_files import create_file, get_file_for_actor

pytestmark = pytest.mark.asyncio
PREPARE = "/-/files/upload/-/prepare"
ALICE = {"id": "alice"}
BOB = {"id": "bob"}


@pytest.fixture
def ds(tmp_path):
    database = tmp_path / "birds.db"
    database.touch()
    instance = Datasette(
        files=[str(database)],
        internal=str(tmp_path / "internal.db"),
        config={
            "permissions": {
                "files-create-folder": {"id": ["alice", "bob"]},
                "create-table": {"id": "alice"},
                "insert-row": {"id": "alice"},
            },
            "plugins": {"datasette-files": {"thumbnail_eager": False}},
        },
    )
    yield instance
    instance.close()


def login(ds, actor=ALICE):
    return {"ds_actor": ds.sign({"a": actor}, "actor")} if actor else {}


async def post(ds, url, actor=ALICE, **body):
    return await ds.client.post(
        url,
        content=json.dumps(body),
        headers={"Content-Type": "application/json"},
        cookies=login(ds, actor),
    )


async def get(ds, url, actor=ALICE, **kwargs):
    return await ds.client.get(url, cookies=login(ds, actor), **kwargs)


async def stage(ds, upload, actor=ALICE, data=b"name,count\nheron,12\n"):
    return await ds.client.post(
        upload["upload_url"],
        data=upload["upload_fields"],
        files={"file": ("birds.csv", data, "text/csv")},
        cookies=login(ds, actor),
    )


async def chunks(data):
    yield data


async def test_folder_lifecycle_and_move(ds):
    assert "Manage files" in (await get(ds, "/")).text
    assert "New folder" in (await get(ds, "/-/files")).text
    first = (await get(ds, "/-/files/folders.json")).json()
    personal = first["personal_folder_id"]
    assert first["default_source"] == "internal"
    assert [f["id"] for f in first["folders"]] == [personal]
    assert not first["warning"]
    rename = f"/-/files/folders/{personal}/-/rename"
    assert (await post(ds, rename, name="oops")).status_code == 400
    create = "/-/files/folders/-/create"
    assert (await post(ds, create, None, name="All")).status_code == 403
    assert (await post(ds, create, name=" ")).status_code == 400
    response = await post(ds, create, name="Field notes")
    assert response.status_code == 201
    folder = response.json()["folder"]["id"]
    rename = f"/-/files/folders/{folder}/-/rename"
    assert (await post(ds, rename, BOB, name="Mine")).status_code == 403
    renamed = await post(ds, rename, name="Herons")
    assert renamed.json()["folder"] == {"id": folder, "name": "Herons"}
    for folder_id in (personal, folder):
        page = await get(ds, f"/-/files?folder_id={folder_id}")
        assert 'data-open="dsf-create"' in page.text
        assert "Folder settings" not in page.text
        assert "dsf-settings" not in page.text

    prepared = await post(ds, PREPARE, filename="birds.csv", content_type="text/csv")
    upload = prepared.json()
    assert (await stage(ds, upload)).status_code == 200
    db = ds.get_internal_database()
    assert not (await db.execute("SELECT * FROM datasette_files_blobs")).rows
    completed = await post(ds, upload["complete_url"], **upload["upload_fields"])
    assert completed.status_code == 201
    file = completed.json()["file"]
    assert file["folder_id"] == personal
    assert file["source_slug"] == "internal"
    assert (
        await post(ds, upload["complete_url"], **upload["upload_fields"])
    ).status_code == 400

    async def original():
        return tuple(
            (
                await db.execute(
                    """SELECT b.id, b.path, b.source_id, b.content, f.content_hash, f.uploaded_by, f.owner_id
            FROM datasette_files_blobs b JOIN datasette_files f USING(source_id, path)"""
                )
            ).first()
        )

    before = await original()
    assert before[-2:] == ("alice", "alice")
    assert before[3] == (await get(ds, file["download_url"])).content
    move = file["url"] + "/-/move"
    args = {"folder_id": folder, "expected_folder_id": personal}
    assert (await post(ds, move, BOB, **args)).status_code == 403
    bobs_folder = (await get(ds, "/-/files/folders.json", BOB)).json()[
        "personal_folder_id"
    ]
    assert (
        await post(ds, move, folder_id=bobs_folder, expected_folder_id=personal)
    ).status_code == 403
    moved = await post(ds, move, **args)
    assert moved.json()["file"]["folder_id"] == folder
    assert (await post(ds, move, **args)).status_code == 409
    assert await original() == before
    assert (await get(ds, f"/-/files/search.json?folder_id={personal}")).json()[
        "total"
    ] == 0
    assert (await get(ds, f"/-/files/search.json?folder_id={folder}&q=bird")).json()[
        "total"
    ] == 1
    assert (await get(ds, file["url"] + ".json")).json()["folder_name"] == "Herons"
    start = await ds.client.post(
        "/-/files/import/" + file["id"],
        cookies=login(ds),
        data={"table_name": "sightings", "database_name": "birds"},
        follow_redirects=False,
    )
    assert start.status_code in (302, 303)
    assert (await _wait_for_import(ds))["row_count"] == 1
    assert (
        await ds.get_database("birds").execute("select name from sightings")
    ).single_value() == "heron"
    assert (await get(ds, file["thumbnail_url"])).status_code == 200
    assert (await post(ds, file["url"] + "/-/delete")).status_code == 200
    for table in (
        "datasette_files",
        "datasette_files_fts",
        "datasette_files_blobs",
        "datasette_files_thumbnail_failures",
    ):
        assert (await db.execute(f"select count(*) from {table}")).single_value() == 0


async def test_visibility_across_requests(ds):
    cfg = ds.config["plugins"]["datasette-files"]
    folder = (await post(ds, "/-/files/folders/-/create", name="Newsroom")).json()[
        "folder"
    ]["id"]
    cfg["folder_permissions"] = {folder: {"files-view-folder": BOB, "files-view": BOB}}
    file = await create_file(
        ds, actor=ALICE, filename="hidden.csv", stream=chunks(b"abc"), folder_id=folder
    )
    hidden = await create_file(
        ds, actor=ALICE, filename="hidden.pdf", stream=chunks(b"%PDF")
    )
    url = f"/-/files/{file.id}"
    assert (await get(ds, url + "/download", BOB)).content == b"abc"
    etag = (await get(ds, url + "/thumbnail", BOB)).headers["etag"]
    assert (await get(ds, "/-/files/search.json?q=hidden", BOB)).json()["total"] == 1
    assert (
        await get(ds, f"/-/files/batch.json?id={file.id}&id={hidden.id}", BOB)
    ).json()["files"].keys() == {file.id}
    folders = (await get(ds, "/-/files/folders.json", BOB)).json()["folders"]
    assert next(d for d in folders if d["id"] == folder)["file_count"] == 1
    assert (
        await post(
            ds, url + "/-/move", folder_id=hidden.folder_id, expected_folder_id=folder
        )
    ).status_code == 200
    assert (
        await get(ds, url + "/thumbnail", BOB, headers={"if-none-match": etag})
    ).status_code == 403
    for path in (
        url,
        url + ".json",
        url + "/download",
        "/-/files/import/" + file.id,
        f"/-/files/import/{file.id}/1.json",
    ):
        assert (await get(ds, path, BOB)).status_code == 403
    for q in ("hidden", file.id, ""):
        assert (await get(ds, "/-/files/search.json?q=" + q, BOB)).json()["total"] == 0
    assert not (await get(ds, f"/-/files/batch.json?id={file.id}", BOB)).json()["files"]
    assert await get_file_for_actor(ds, actor=BOB, file_id=file.id) is None
    cfg["file_permissions"] = {file.id: {"files-view": BOB}}
    assert "folder_id" not in (await get(ds, url + ".json", BOB)).json()
    assert (await get(ds, url, BOB)).status_code == 200
    assert hidden.folder_id not in (await get(ds, url, BOB)).text
    assert (await get(ds, f"/-/files/search.json?q={file.id}", BOB)).json()[
        "total"
    ] == 1
    assert (
        await get(ds, "/-/files/search.json?folder_id=" + hidden.folder_id, BOB)
    ).json()["total"] == 0
    assert (
        await post(
            ds, url + "/-/move", folder_id=folder, expected_folder_id=hidden.folder_id
        )
    ).status_code == 200
    cfg["folder_permissions"].clear()
    assert (await get(ds, url + "/download", BOB)).content == b"abc"
    assert (await get_file_for_actor(ds, actor=BOB, file_id=file.id)).folder_id is None


async def test_upload_rechecks_destination_and_actor(ds, tmp_path):
    assert (await post(ds, PREPARE, None, filename="file")).status_code == 403
    with pytest.raises(Forbidden):
        await create_file(ds, actor=None, filename="file", stream=chunks(b""))
    personal = (await get(ds, "/-/files/folders.json")).json()["personal_folder_id"]
    assert (
        await post(ds, PREPARE, BOB, filename="file", folder_id=personal)
    ).status_code == 403
    cfg = ds.config["plugins"]["datasette-files"]
    cfg["folder_permissions"] = {personal: {"files-add-to-folder": BOB}}
    prepared = (
        await post(ds, PREPARE, BOB, filename="file", folder_id=personal)
    ).json()
    assert (await stage(ds, prepared, ALICE)).status_code == 400
    assert (await stage(ds, prepared, BOB)).status_code == 200
    state = ds._files_state
    token = prepared["upload_token"]
    handle = state.tokens[token].staged
    other = Datasette(memory=True, internal=str(tmp_path / "other.db"))
    try:
        assert (
            await post(other, prepared["complete_url"], BOB, upload_token=token)
        ).status_code == 400
    finally:
        other.close()
    assert (
        await post(ds, prepared["complete_url"], ALICE, upload_token=token)
    ).status_code == 400
    del cfg["folder_permissions"][personal]
    assert (
        await post(ds, prepared["complete_url"], BOB, upload_token=token)
    ).status_code == 403
    assert handle.closed and token not in state.tokens
    assert not (
        await ds.get_internal_database().execute("select * from datasette_files_blobs")
    ).rows
    cfg["folder_permissions"] = {personal: {"files-add-to-folder": True}}
    guest = await create_file(
        ds, actor=None, filename="guest.txt", folder_id=personal, stream=chunks(b"")
    )
    assert guest.uploaded_by is None and guest.owner_id is None
    assert await get_file_for_actor(ds, actor=None, file_id=guest.id) is None
    assert (
        await (await get_file_for_actor(ds, actor=ALICE, file_id=guest.id)).read()
        == b""
    )


async def test_expired_upload(ds):
    upload = (await post(ds, PREPARE, filename="quit.txt")).json()
    assert (await stage(ds, upload)).status_code == 200
    pending = ds._files_state.tokens[upload["upload_token"]]
    pending.expires = 0
    assert (
        await post(ds, upload["complete_url"], **upload["upload_fields"])
    ).status_code == 400
    assert pending.staged.closed
    assert not (
        await ds.get_internal_database().execute("select * from datasette_files")
    ).rows


async def test_owner_can_move_from_hidden_folder(ds):
    personal = (await get(ds, "/-/files/folders.json")).json()["personal_folder_id"]
    target = (await get(ds, "/-/files/folders.json", BOB)).json()["personal_folder_id"]
    cfg = ds.config["plugins"]["datasette-files"]
    cfg["folder_permissions"] = {target: {"files-add-to-folder": ALICE}}
    file = await create_file(
        ds, actor=ALICE, filename="notes.txt", stream=chunks(b"1"), folder_id=target
    )
    url = f"/-/files/{file.id}"
    metadata = (await get(ds, url + ".json")).json()
    assert "folder_id" not in metadata and target not in str(metadata)
    assert (
        await post(
            ds,
            url + "/-/move",
            folder_id=personal,
            expected_folder_id=metadata["expected_folder_id"],
        )
    ).status_code == 200
    assert (await get(ds, url + ".json")).json()["folder_id"] == personal
    assert (await get(ds, url, BOB)).status_code == 403


async def test_legacy_grant_cannot_select_another_source(tmp_path):
    config = {
        "plugins": {
            "datasette-files": {
                "sources": {
                    "photos": {
                        "storage": "filesystem",
                        "config": {"root": str(tmp_path)},
                    },
                    "other": {"storage": "sqlite"},
                },
                "default_source": "other",
                "thumbnail_eager": False,
            }
        },
        "permissions": {
            "files-upload": {"photos": ALICE},
            "files-browse": {"photos": ALICE},
        },
    }
    ds = Datasette(memory=True, internal=str(tmp_path / "internal.db"), config=config)
    try:
        (folder,) = (await get(ds, "/-/files/folders.json")).json()["folders"]
        body = {"filename": "notes.txt", "folder_id": folder["id"]}
        for url in (PREPARE, "/-/files/upload/other/-/prepare"):
            assert (await post(ds, url, source_slug="other", **body)).status_code == 403
        upload = (await post(ds, PREPARE, **body)).json()
        assert "upload/photos/" in upload["upload_url"]
        assert (await stage(ds, upload)).status_code == 200
        file = (
            await post(ds, upload["complete_url"], **upload["upload_fields"])
        ).json()["file"]
        assert file["source_slug"] == "photos"
        assert (await get(ds, file["url"] + ".json")).json()["owner_id"] is None
        assert (await post(ds, file["url"] + "/-/delete")).status_code == 403
    finally:
        ds.close()


@pytest.mark.parametrize(
    "action, body",
    [
        ("delete", {}),
        ("update", {"update": {"search_text": "stale"}}),
    ],
)
async def test_stale_write_after_move(ds, monkeypatch, action, body):
    import datasette_files

    folder = (await post(ds, "/-/files/folders/-/create", name="Stories")).json()[
        "folder"
    ]["id"]
    file = await create_file(
        ds, actor=ALICE, filename="story", stream=chunks(b"protected")
    )
    db = ds.get_internal_database()
    original = datasette_files.can_file

    async def concurrent_move(*args, **kwargs):
        result = await original(*args, **kwargs)
        await db.execute_write(
            "UPDATE datasette_files SET folder_id=? WHERE id=?", [folder, file.id]
        )
        return result

    monkeypatch.setattr(datasette_files, "can_file", concurrent_move)
    response = await post(ds, f"/-/files/{file.id}/-/{action}", **body)
    assert response.status_code == 409
    assert (
        await db.execute("select search_text from datasette_files")
    ).single_value() == ""
    assert (
        await db.execute("select content from datasette_files_blobs")
    ).single_value() == b"protected"


async def test_batch_search_and_permissions(ds):
    key = "a" * 32
    bad = await post(ds, PREPARE, filename="sample.txt", batch_key="invalid")
    assert bad.status_code == 400
    uploaded = []
    for actor, name in (
        (ALICE, "birds.csv"),
        (ALICE, "counts.csv"),
        (BOB, "birds.csv"),
    ):
        prepared = await post(ds, PREPARE, actor, filename=name, batch_key=key)
        upload = prepared.json()
        assert (await stage(ds, upload, actor)).status_code == 200
        result = await post(
            ds, upload["complete_url"], actor, **upload["upload_fields"]
        )
        uploaded.append(result.json()["file"])
    first, second, private = uploaded
    assert first["batch_id"] == second["batch_id"] != private["batch_id"]
    await create_file(ds, actor=ALICE, filename="birds.csv", stream=chunks(b"other"))
    url = "/-/files/search.json?batch_id=" + first["batch_id"]
    results = (await get(ds, url)).json()
    assert {f["id"] for f in results["files"]} == {first["id"], second["id"]}
    assert (await get(ds, url + "&q=birds")).json()["total"] == 1
    assert (await get(ds, url, BOB)).json()["total"] == 0
    assert "Files in this upload" in (await get(ds, first["url"])).text
