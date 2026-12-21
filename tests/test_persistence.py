"""Servers need a persistent catalog. Datasette Lite is session-only."""

import sys

import pytest
from datasette import Forbidden
from datasette.app import Datasette

from datasette_files import create_file
from datasette_files.folders import create_folder, personal_folder_id
from datasette_files.storage import PERSISTENCE_REQUIRED
from test_folders_api import PREPARE, get, post, stage


@pytest.mark.asyncio
async def test_pyodide_allows_session_uploads(monkeypatch, caplog):
    monkeypatch.setattr(sys, "platform", "emscripten")
    actor = {"id": "root"}
    ds = Datasette(memory=True, settings={"num_sql_threads": 0})
    ds.root_enabled = True
    try:
        info = (await get(ds, "/-/files/folders.json", actor)).json()
        assert info["warning"] is None
        assert info["can_create"] and info["personal_folder_id"]
        assert info["default_source"] == "internal"
        prepared = await post(
            ds, PREPARE, actor, filename="birds.csv", content_type="text/csv"
        )
        assert prepared.status_code == 200
        upload = prepared.json()
        assert (await stage(ds, upload, actor)).status_code == 200
        completed = await post(
            ds, upload["complete_url"], actor, **upload["upload_fields"]
        )
        assert completed.status_code == 201
        file = completed.json()["file"]
        assert file["folder_id"] == info["personal_folder_id"]
        assert (
            await get(ds, file["download_url"], actor)
        ).content == b"name,count\nheron,12\n"
        assert PERSISTENCE_REQUIRED not in caplog.text
    finally:
        ds.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", [False, True])
async def test_temporary_catalog_disables_writes_for_all_backends(
    tmp_path, caplog, disk
):
    actor = {"id": "root"}
    uploads = tmp_path / "uploads"
    config = {}
    if disk:
        config = {
            "plugins": {
                "datasette-files": {
                    "sources": {
                        "disk": {
                            "storage": "filesystem",
                            "config": {"root": str(uploads)},
                        }
                    }
                }
            },
            "permissions": {"files-upload": {"disk": True}},
        }
    ds = Datasette(memory=True, config=config)
    ds.root_enabled = True
    try:
        assert (await get(ds, "/", actor)).status_code == 200
        assert PERSISTENCE_REQUIRED in caplog.text
        page = await get(ds, "/-/files", actor)
        assert page.status_code == 200
        assert "--internal internal.db" in page.text
        assert "New folder" not in page.text
        assert "<datasette-file-upload" not in page.text
        info = (await get(ds, "/-/files/folders.json", actor)).json()
        assert info["warning"] == PERSISTENCE_REQUIRED
        assert not info["can_create"] and not info["upload_sources"]
        assert not info["folders"] and info["personal_folder_id"] is None
        assert (await get(ds, "/-/files/search.json", actor)).json()["total"] == 0
        assert await personal_folder_id(ds, actor) is None
        for path in (
            "folders/-/create",
            "folders/folder-1/-/rename",
            "upload/-/prepare",
            "upload/disk/-/prepare",
            "upload/disk/-/upload",
            "upload/disk/-/complete",
            "df-1/-/move",
            "-/move/prepare",
            "-/move",
            "df-1/-/delete",
            "df-1/-/update",
            "import/df-1",
            "rows/-/metadata",
            "rows/-/preview",
            "rows/-/create",
            "rows/-/add",
        ):
            response = await post(ds, "/-/files/" + path, actor, filename="photo.jpg")
            assert response.status_code == 503, path
            assert response.json()["error"] == PERSISTENCE_REQUIRED

        async def unread_stream():
            pytest.fail("Should not read file bytes without a persistent catalog")
            yield b""

        with pytest.raises(Forbidden, match="--internal"):
            await create_file(
                ds, actor=actor, filename="pic.jpg", stream=unread_stream()
            )
        with pytest.raises(Forbidden, match="--internal"):
            await create_folder(ds, actor, "Birds")
        assert not uploads.exists()
        assert not ds._files_state.tokens
        db = ds.get_internal_database()
        for table in ("datasette_files_folders", "datasette_files"):
            assert not (await db.execute(f"select * from {table}")).rows
    finally:
        ds.close()
