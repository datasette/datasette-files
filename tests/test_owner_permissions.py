"""Tests for what a file's owner, and everyone else, may do to it.

The owner of a file can always edit and delete it. Seeing a shared file
gives nobody else those rights; an operator can still grant files-edit or
files-delete on a source in datasette.yaml.
"""

from collections import namedtuple

from datasette.app import Datasette
import json
import pytest

from conftest import ANONYMOUS, _upload_file, actor_cookies


def _make_owner_datasette(upload_dir):
    """A Datasette where every signed-in member can upload."""
    return Datasette(
        memory=True,
        config={
            "plugins": {
                "datasette-files": {
                    "sources": {
                        "test-uploads": {
                            "storage": "filesystem",
                            "config": {"root": upload_dir},
                        }
                    }
                }
            },
            "permissions": {"files-upload": True},
        },
    )


# --- FileResource action registration ---


def test_file_resource_used_for_edit_and_delete():
    """files-edit and files-delete should be registered against FileResource."""
    from datasette_files import FileResource, FileSourceResource, register_actions

    actions = {a.name: a for a in register_actions()}
    assert actions["files-edit"].resource_class is FileResource
    assert actions["files-delete"].resource_class is FileResource
    assert actions["files-browse"].resource_class is FileSourceResource
    assert actions["files-upload"].resource_class is FileSourceResource


# --- Source-level permissions still cascade to files ---


@pytest.mark.asyncio
async def test_source_level_delete_permission_still_works(datasette_all_permissions):
    """A source-level files-delete grant in datasette.yaml lets someone delete
    a file they can see but do not own."""
    ds = datasette_all_permissions
    data = await _upload_file(ds, actor_id="alice", state="shared")
    file_id = data["file_id"]

    response = await ds.client.post(
        f"/-/files/{file_id}/-/delete",
        content=json.dumps({}),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True


@pytest.mark.asyncio
async def test_source_level_edit_permission_still_works(datasette_all_permissions):
    """A source-level files-edit grant in datasette.yaml lets someone edit a
    file they can see but do not own."""
    ds = datasette_all_permissions
    data = await _upload_file(ds, actor_id="alice", state="shared")
    file_id = data["file_id"]

    response = await ds.client.post(
        f"/-/files/{file_id}/-/update",
        content=json.dumps({"update": {"search_text": "updated"}}),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True


# --- Owner permission tests ---

OwnerPermissionCase = namedtuple(
    "OwnerPermissionCase",
    ("description", "endpoint_path", "body", "state", "actor", "expect_status"),
)

OWNER_PERMISSION_CASES = (
    OwnerPermissionCase(
        description="Owner can delete their own file",
        endpoint_path="/-/delete",
        body={},
        state="private",
        actor="alice",
        expect_status=200,
    ),
    OwnerPermissionCase(
        description="Owner can edit their own file",
        endpoint_path="/-/update",
        body={"update": {"search_text": "new"}},
        state="private",
        actor="alice",
        expect_status=200,
    ),
    OwnerPermissionCase(
        description="Non-owner cannot delete a shared file they can see",
        endpoint_path="/-/delete",
        body={},
        state="shared",
        actor="bob",
        expect_status=403,
    ),
    OwnerPermissionCase(
        description="Non-owner cannot edit a shared file they can see",
        endpoint_path="/-/update",
        body={"update": {"search_text": "new"}},
        state="shared",
        actor="bob",
        expect_status=403,
    ),
    OwnerPermissionCase(
        description="Non-owner cannot make a shared file private",
        endpoint_path="/-/update",
        body={"update": {"state": "private"}},
        state="shared",
        actor="bob",
        expect_status=403,
    ),
    OwnerPermissionCase(
        description="Non-owner cannot delete a private file",
        endpoint_path="/-/delete",
        body={},
        state="private",
        actor="bob",
        expect_status=403,
    ),
    OwnerPermissionCase(
        description="Non-owner cannot edit a private file",
        endpoint_path="/-/update",
        body={"update": {"search_text": "new"}},
        state="private",
        actor="bob",
        expect_status=403,
    ),
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    OwnerPermissionCase._fields,
    OWNER_PERMISSION_CASES,
    ids=[c.description for c in OWNER_PERMISSION_CASES],
)
async def test_owner_permission(
    upload_dir, description, endpoint_path, body, state, actor, expect_status
):
    ds = _make_owner_datasette(upload_dir)
    # Always upload as alice — actor param controls who attempts the action
    data = await _upload_file(ds, actor_id="alice", state=state)
    file_id = data["file_id"]

    response = await ds.client.post(
        f"/-/files/{file_id}{endpoint_path}",
        content=json.dumps(body),
        headers={"Content-Type": "application/json"},
        cookies=actor_cookies(ds, actor),
    )
    assert response.status_code == expect_status


@pytest.mark.asyncio
async def test_anonymous_upload_is_refused(upload_dir):
    """Every uploaded file has an owner, so a logged-out visitor cannot upload
    even where files-upload has been granted to everyone."""
    ds = _make_owner_datasette(upload_dir)
    response = await ds.client.post(
        "/-/files/upload/test-uploads/-/prepare",
        content=json.dumps({"filename": "x.txt", "content_type": "text/plain"}),
        headers={"Content-Type": "application/json"},
        cookies=ANONYMOUS,
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_uploader_becomes_owner(upload_dir):
    ds = _make_owner_datasette(upload_dir)
    data = await _upload_file(ds, actor_id="alice")
    assert data["file"]["owner_id"] == "alice"
    assert data["file"]["uploaded_by"] == "alice"
    assert data["file"]["state"] == "private"
