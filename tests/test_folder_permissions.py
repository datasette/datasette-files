import asyncio
import json
import sqlite3

import pytest
from datasette import Forbidden
from datasette.app import Datasette

from datasette_files import CREATE_SQL, FTS_SQL, FTS_TRIGGERS_SQL
from datasette_files.folders import (
    FileFolderResource,
    FileResource,
    create_folder,
    legacy_folder_id,
    personal_folder_id,
)

pytestmark = pytest.mark.asyncio
ALICE = {"id": "alice"}
BOB = {"id": "bob"}
EVE = {"id": "eve"}


@pytest.fixture
def files(tmp_path):
    ds = Datasette(
        memory=True,
        internal=str(tmp_path / "internal.db"),
        config={
            "permissions": {"files-create-folder": {"id": ["alice", "bob"]}},
            "plugins": {"datasette-files": {}},
        },
    )
    yield ds
    ds.close()


async def put_file(ds, folder, owner="alice"):
    await ds.get_internal_database().execute_write(
        """INSERT INTO datasette_files
            (id, folder_id, source_id, path, filename, uploaded_by, owner_id)
            SELECT 'df-1', ?, id, 'one', 'one', ?, ? FROM datasette_files_sources
            LIMIT 1""",
        [folder, owner, owner],
    )


async def visible_files(ds, actor):
    query = await ds.allowed_resources_sql(actor=actor, action="files-view")
    rows = await ds.get_internal_database().execute(query.sql, query.params)
    return {(row["parent"], row["child"]) for row in rows.rows}


async def test_personal_folder_first_use(files):
    await files.invoke_startup()
    db = files.get_internal_database()
    assert not (await db.execute("SELECT * FROM datasette_files_folders")).rows
    assert await legacy_folder_id(files, "internal") is None
    for actor in (None, {}, {"display": "alice"}, EVE):
        assert await personal_folder_id(files, actor) is None
        with pytest.raises(Forbidden):
            await create_folder(files, actor, "Not allowed")
    ids = await asyncio.gather(*(personal_folder_id(files, ALICE) for _ in range(5)))
    assert len(set(ids)) == 1 and ids[0].startswith("folder-")
    assert await personal_folder_id(files, BOB) != ids[0]
    assert len((await db.execute("SELECT * FROM datasette_files_folders")).rows) == 2
    with pytest.raises(sqlite3.IntegrityError):
        await db.execute_write(
            "INSERT INTO datasette_files_folders(id, name, is_personal) VALUES ('x', 'A', 1)"
        )


async def test_folder_owner_is_not_the_file_owner(files):
    await files.invoke_startup()
    with pytest.raises(ValueError):
        await create_folder(files, ALICE, "  ")
    folder = await create_folder(files, ALICE, "  Birds  ")
    assert (
        await files.get_internal_database().execute(
            "SELECT name FROM datasette_files_folders WHERE id = ?", [folder]
        )
    ).first()[0] == "Birds"
    await put_file(files, folder, owner="bob")
    for action in ("files-view-folder", "files-manage-folder", "files-add-to-folder"):
        resource = FileFolderResource(folder)
        assert await files.allowed(action=action, actor=ALICE, resource=resource)
        assert not await files.allowed(action=action, actor=BOB, resource=resource)
    resource = FileResource(folder, "df-1")
    for action in ("files-view", "files-edit", "files-delete", "files-move"):
        assert await files.allowed(action=action, actor=BOB, resource=resource)
        assert not await files.allowed(action=action, actor=None, resource=resource)
        allowed = await files.allowed(action=action, actor=ALICE, resource=resource)
        assert allowed == (action == "files-view")
    assert await visible_files(files, ALICE) == {(folder, "df-1")}
    assert await visible_files(files, BOB) == {(folder, "df-1")}
    assert await visible_files(files, None) == set()


async def test_folder_and_direct_grants_follow_moves(files):
    await files.invoke_startup()
    birds = await create_folder(files, ALICE, "Birds")
    home = await personal_folder_id(files, ALICE)
    await put_file(files, birds)
    config = files.config["plugins"]["datasette-files"]
    config["folder_permissions"] = {birds: {"files-view-folder": {"id": "bob"}}}
    config["file_permissions"] = {"df-1": {"files-view": {"id": "eve"}}}
    assert await files.allowed(
        actor=BOB, action="files-view-folder", resource=FileFolderResource(birds)
    )
    assert await visible_files(files, BOB) == set()
    config["folder_permissions"][birds]["files-view"] = {"id": "bob"}
    assert await visible_files(files, BOB) == {(birds, "df-1")}
    assert await visible_files(files, EVE) == {(birds, "df-1")}
    await files.get_internal_database().execute_write(
        "UPDATE datasette_files SET folder_id = ? WHERE id = 'df-1'", [home]
    )
    assert await visible_files(files, BOB) == set()
    assert await visible_files(files, EVE) == {(home, "df-1")}
    assert not await files.allowed(
        actor=EVE, action="files-view-folder", resource=FileFolderResource(home)
    )
    del config["file_permissions"]["df-1"]
    assert await visible_files(files, EVE) == set()


async def test_explicit_file_deny_overrides_folder_and_owner_grants(files):
    await files.invoke_startup()
    folder = await create_folder(files, ALICE, "Birds")
    await put_file(files, folder)
    config = files.config["plugins"]["datasette-files"]
    config["folder_permissions"] = {folder: {"files-view": True}}
    config["file_permissions"] = {"df-1": {"files-view": False, "files-delete": False}}
    resource = FileResource(folder, "df-1")
    for actor in (None, ALICE, BOB):
        assert await visible_files(files, actor) == set()
        assert not await files.allowed(
            action="files-view", actor=actor, resource=resource
        )
    assert not await files.allowed(
        action="files-delete", actor=ALICE, resource=resource
    )
    # Alice and anonymous users do not match Bob's grant, but still have
    # independent grants from ownership and the parent folder, respectively.
    config["file_permissions"]["df-1"] = {"files-view": BOB}
    assert await visible_files(files, None) == {(folder, "df-1")}
    assert await visible_files(files, ALICE) == {(folder, "df-1")}


async def test_explicit_folder_deny_overrides_broad_grant(files):
    files.config["permissions"].update({"files-view": True, "files-view-folder": True})
    await files.invoke_startup()
    folder = await create_folder(files, ALICE, "Birds")
    await put_file(files, folder)
    config = files.config["plugins"]["datasette-files"]
    config["folder_permissions"] = {
        folder: {"files-view-folder": False, "files-view": False}
    }
    for actor in (ALICE, BOB):
        assert not await files.allowed(
            action="files-view-folder", actor=actor, resource=FileFolderResource(folder)
        )
    assert await visible_files(files, BOB) == set()
    # A direct file grant is still more specific than a folder rule.
    assert await visible_files(files, ALICE) == {(folder, "df-1")}
    config["folder_permissions"][folder] = {"files-view-folder": BOB}
    assert await files.allowed(
        action="files-view-folder", actor=ALICE, resource=FileFolderResource(folder)
    )


async def test_restricted_token_cannot_use_owner_grants(files):
    await files.invoke_startup()
    folder = await personal_folder_id(files, ALICE)
    await put_file(files, folder)
    restricted = {"id": "alice", "_r": {"a": ["files-view"]}}
    assert await visible_files(files, restricted) == {(folder, "df-1")}
    assert not await files.allowed(
        actor=restricted, action="files-delete", resource=FileResource(folder, "df-1")
    )


async def test_reject_blank_grant(files):
    files.config["plugins"]["datasette-files"]["file_permissions"] = {
        "df-1": {"files-view": None}
    }
    with pytest.raises(ValueError, match="file_permissions.df-1.files-view"):
        await files.invoke_startup()


async def test_failed_migration_leaves_catalog_intact(files):
    db = files.get_internal_database()
    await db.execute_write_script(CREATE_SQL)
    await db.execute_write(
        """INSERT INTO datasette_files_sources (id, slug, storage_type)
        VALUES (1, 'old-source', 'filesystem')"""
    )
    await db.execute_write(
        """INSERT INTO datasette_files (id, source_id, path, filename)
        VALUES ('df-old', 1, 'old', 'old.txt')"""
    )
    files.config["permissions"]["files-browse"] = {"old-source": {"allow": None}}
    with pytest.raises(ValueError, match="permissions.files-browse.old-source"):
        await files.invoke_startup()
    assert "datasette_files_folders" not in await db.table_names()
    columns = (await db.execute("PRAGMA table_info(datasette_files)")).rows
    assert "folder_id" not in [column["name"] for column in columns]
    assert (await db.execute("SELECT id FROM datasette_files")).first()[0] == "df-old"


async def test_unreleased_ownership_schema_needs_manual_migration(files):
    db = files.get_internal_database()
    await db.execute_write_script(CREATE_SQL)
    await db.execute_write("ALTER TABLE datasette_files ADD COLUMN owner_id TEXT")
    with pytest.raises(ValueError, match="experimental file-ownership"):
        await files.invoke_startup()


async def test_legacy_permissions_do_not_grant_access_to_new_files(tmp_path):
    path = str(tmp_path / "internal.db")
    with sqlite3.connect(path) as conn:
        conn.executescript(CREATE_SQL + FTS_SQL + FTS_TRIGGERS_SQL)
        conn.execute(
            """INSERT INTO datasette_files_sources(id, slug, storage_type, config)
            VALUES (1, 'photos', 'filesystem', ?), (2, 'empty', 'filesystem', ?)""",
            [json.dumps({"root": str(tmp_path)})] * 2,
        )
        conn.execute("""
            INSERT INTO datasette_files
                (rowid, id, source_id, path, filename, uploaded_by, content_hash, created_at)
            VALUES (71, 'df-old', 1, 'o', 'heron.jpg', 'alice', 'hash', '2026-01-01')
        """)
    conn.close()
    config = {
        "permissions": {
            "files-create-folder": {"id": "alice"},
            "files-browse": True,
            "files-upload": {"photos": {"allow": {"id": "bob"}}},
            "files-edit": True,
            "files-delete": True,
        },
        "plugins": {
            "datasette-files": {
                "sources": {
                    "photos": {
                        "storage": "filesystem",
                        "config": {"root": str(tmp_path)},
                    }
                }
            }
        },
    }
    for run in range(2):
        ds = Datasette(memory=True, internal=path, config=config)
        try:
            await ds.invoke_startup()
            db = ds.get_internal_database()
            folder = await legacy_folder_id(ds, "photos")
            assert await legacy_folder_id(ds, "empty")
            if run == 0:
                original = folder
                home = await personal_folder_id(ds, ALICE)
                await put_file(ds, home)
            assert folder == original
            old = (await db.execute("""
                SELECT rowid, id, path, content_hash, created_at, uploaded_by, owner_id, folder_id
                FROM datasette_files WHERE id = 'df-old'
            """)).first()
            assert tuple(old) == (
                71,
                "df-old",
                "o",
                "hash",
                "2026-01-01",
                "alice",
                None,
                folder,
            )
            match = await db.execute(
                "SELECT id FROM datasette_files_fts WHERE datasette_files_fts MATCH 'heron'"
            )
            assert match.first()[0] == "df-old"
            assert await visible_files(ds, None) == {(folder, "df-old")}
            for action in ("files-edit", "files-delete"):
                assert await ds.allowed(
                    actor=None, action=action, resource=FileResource(folder, "df-old")
                )
                assert not await ds.allowed(
                    actor=None, action=action, resource=FileResource(home, "df-1")
                )
            assert await ds.allowed(
                actor=BOB,
                action="files-add-to-folder",
                resource=FileFolderResource(folder),
            )
            assert not await ds.allowed(
                actor=BOB,
                action="files-add-to-folder",
                resource=FileFolderResource(home),
            )
            assert config["permissions"]["files-delete"] is True
            with pytest.raises(sqlite3.IntegrityError):
                await db.execute_write("UPDATE datasette_files SET folder_id = NULL")
        finally:
            ds.close()
