"""Tests for file ownership, the private/shared states and source audiences.

One rule decides who may see a file, and every endpoint goes through it.
These tests check that rule against each endpoint and each kind of viewer.
"""

from datasette.app import Datasette
import json
import pytest
import sqlite3

from conftest import ANONYMOUS, _upload_file, actor_cookies

CSV = b"name,age\nAda,36\nGrace,45\n"


def _make_ds(tmp_path, *, allow_public=False, internal=None, extra_permissions=None):
    """A Datasette with three sources and a cast of actors.

    * ``team`` - shared files reach every signed-in member.
    * ``project`` - shared files reach collaborators only; ``lois`` has been
      granted files-browse on it in config.
    * ``press`` - audience ``public``, which only means anything when the
      operator sets allow_public_sources.

    Every member may upload to those three. ``admin`` holds files-admin and
    ``clark`` may create sources.
    """
    sources = {}
    for slug, audience in (
        ("team", "members"),
        ("project", "collaborators"),
        ("press", "public"),
    ):
        root = tmp_path / slug
        root.mkdir(exist_ok=True)
        sources[slug] = {
            "storage": "filesystem",
            "config": {"root": str(root)},
            "audience": audience,
        }
    runtime_root = tmp_path / "runtime"
    runtime_root.mkdir(exist_ok=True)
    plugin_config = {
        "sources": sources,
        "new_source_storage": {
            "storage": "filesystem",
            "config": {"root": str(runtime_root)},
        },
    }
    if allow_public:
        plugin_config["allow_public_sources"] = True
    permissions = {
        # Granted per source: a global grant would also cover every source
        # that members create later.
        "files-upload": {slug: {"allow": True} for slug in sources},
        "files-browse": {"project": {"allow": {"id": "lois"}}},
        "files-admin": {"id": "admin"},
        "files-create-source": {"id": "clark"},
    }
    permissions.update(extra_permissions or {})
    kwargs = {}
    if internal:
        kwargs["internal"] = internal
    return Datasette(
        memory=True,
        config={
            "plugins": {"datasette-files": plugin_config},
            "permissions": permissions,
        },
        **kwargs,
    )


@pytest.fixture
def ds(tmp_path):
    return _make_ds(tmp_path)


def _cookies(ds, viewer):
    return ANONYMOUS if viewer == "anonymous" else actor_cookies(ds, viewer)


async def _post_json(ds, path, body, actor_id):
    return await ds.client.post(
        path,
        content=json.dumps(body),
        headers={"Content-Type": "application/json"},
        cookies=_cookies(ds, actor_id),
    )


# --- The access matrix ---

# (source, state, viewer) -> may the viewer see a file uploaded by clark?
VISIBILITY = [
    # Private: the owner and files admins only
    ("team", "private", "clark", True),
    ("team", "private", "jimmy", False),
    ("team", "private", "admin", True),
    ("team", "private", "anonymous", False),
    # Shared in a source whose audience is every member
    ("team", "shared", "clark", True),
    ("team", "shared", "jimmy", True),
    ("team", "shared", "admin", True),
    ("team", "shared", "anonymous", False),
    # Shared in a source whose audience is its collaborators
    ("project", "shared", "clark", True),
    ("project", "shared", "lois", True),
    ("project", "shared", "jimmy", False),
    ("project", "shared", "admin", True),
    ("project", "shared", "anonymous", False),
    # Private stays private even from collaborators
    ("project", "private", "lois", False),
    # A "public" source is only members-wide unless the operator allows public
    ("press", "shared", "jimmy", True),
    ("press", "shared", "anonymous", False),
]

FILE_ENDPOINTS = [
    "/-/files/{id}",
    "/-/files/{id}.json",
    "/-/files/{id}/thumbnail",
    "/-/files/{id}/download",
    "/-/files/import/{id}",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", FILE_ENDPOINTS)
@pytest.mark.parametrize("source,state,viewer,visible", VISIBILITY)
async def test_file_endpoint_access(ds, endpoint, source, state, viewer, visible):
    data = await _upload_file(
        ds,
        source=source,
        filename="people.csv",
        content=CSV,
        content_type="text/csv",
        actor_id="clark",
        state=state,
    )
    response = await ds.client.get(
        endpoint.format(id=data["file_id"]), cookies=_cookies(ds, viewer)
    )
    if visible:
        assert response.status_code == 200
    else:
        assert response.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("source,state,viewer,visible", VISIBILITY)
async def test_batch_json_access(ds, source, state, viewer, visible):
    data = await _upload_file(ds, source=source, actor_id="clark", state=state)
    file_id = data["file_id"]
    response = await ds.client.get(
        f"/-/files/batch.json?id={file_id}", cookies=_cookies(ds, viewer)
    )
    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    files = response.json()["files"]
    if visible:
        assert files[file_id]["state"] == state
        assert files[file_id]["is_owner"] is (viewer == "clark")
        assert response.json()["not_shared"] == []
    else:
        assert files == {}
        assert response.json()["not_shared"] == [file_id]


@pytest.mark.asyncio
@pytest.mark.parametrize("source,state,viewer,visible", VISIBILITY)
@pytest.mark.parametrize("query", ["", "?q=budget", "?q={id}"])
async def test_search_access(ds, query, source, state, viewer, visible):
    data = await _upload_file(
        ds, source=source, filename="budget.txt", actor_id="clark", state=state
    )
    file_id = data["file_id"]
    response = await ds.client.get(
        "/-/files/search.json" + query.format(id=file_id),
        cookies=_cookies(ds, viewer),
    )
    if viewer == "anonymous":
        # Logged-out visitors can never list or search
        assert response.status_code == 403
        return
    assert response.status_code == 200
    found = [f["id"] for f in response.json()["files"]]
    assert found == ([file_id] if visible else [])
    assert response.json()["total"] == (1 if visible else 0)


@pytest.mark.asyncio
async def test_search_text_of_private_file_does_not_leak(ds):
    data = await _upload_file(ds, source="team", actor_id="clark")
    await _post_json(
        ds,
        f"/-/files/{data['file_id']}/-/update",
        {"update": {"search_text": "kryptonite shipment"}},
        "clark",
    )
    hit = await ds.client.get(
        "/-/files/search.json?q=kryptonite", cookies=actor_cookies(ds, "clark")
    )
    assert len(hit.json()["files"]) == 1
    miss = await ds.client.get(
        "/-/files/search.json?q=kryptonite", cookies=actor_cookies(ds, "jimmy")
    )
    assert miss.json()["files"] == []
    assert miss.json()["total"] == 0


@pytest.mark.asyncio
async def test_not_shared_is_told_apart_from_missing(ds):
    """A file that exists but is not shared with you says so; an ID that
    belongs to no file is simply not found. Nothing else about a file you
    cannot see is given away."""
    data = await _upload_file(
        ds, source="team", filename="secret-plan.txt", actor_id="clark"
    )
    private_id = data["file_id"]
    missing_id = "df-" + "0" * 26
    for path in ("/-/files/{}", "/-/files/{}/download", "/-/files/{}/thumbnail"):
        for viewer in ("jimmy", "anonymous"):
            not_shared = await ds.client.get(
                path.format(private_id), cookies=_cookies(ds, viewer)
            )
            missing = await ds.client.get(
                path.format(missing_id), cookies=_cookies(ds, viewer)
            )
            assert not_shared.status_code == 403
            assert missing.status_code == 404
            assert "secret-plan" not in not_shared.text
            assert "clark" not in not_shared.text

    page = await ds.client.get(
        f"/-/files/{private_id}", cookies=actor_cookies(ds, "jimmy")
    )
    assert "This file has not been shared with you" in page.text

    for viewer in ("jimmy", "anonymous"):
        batch = await ds.client.get(
            f"/-/files/batch.json?id={private_id}&id={missing_id}",
            cookies=_cookies(ds, viewer),
        )
        # The ID alone: no filename, owner, size or type
        assert batch.json() == {"files": {}, "not_shared": [private_id]}


@pytest.mark.asyncio
async def test_source_listing_shows_only_visible_files(ds):
    await _upload_file(ds, source="team", filename="mine.txt", actor_id="jimmy")
    await _upload_file(
        ds, source="team", filename="open.txt", actor_id="clark", state="shared"
    )
    await _upload_file(ds, source="team", filename="secret.txt", actor_id="clark")

    response = await ds.client.get(
        "/-/files/source/team", cookies=actor_cookies(ds, "jimmy")
    )
    assert response.status_code == 200
    assert "mine.txt" in response.text
    assert "open.txt" in response.text
    assert "secret.txt" not in response.text

    index = await ds.client.get("/-/files", cookies=actor_cookies(ds, "jimmy"))
    assert index.status_code == 200
    # Counts are of what this viewer can see: 2 of the 3 files
    assert "<td>2</td>" in index.text


# --- Logged-out visitors ---


@pytest.mark.asyncio
async def test_config_grant_never_opens_files_to_logged_out_visitors(tmp_path):
    """Granting files-browse to everyone in datasette.yaml is not enough."""
    ds = _make_ds(tmp_path, extra_permissions={"files-browse": True})
    data = await _upload_file(ds, source="team", actor_id="clark", state="shared")
    response = await ds.client.get(
        f"/-/files/{data['file_id']}/download", cookies=ANONYMOUS
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_public_source_when_operator_allows_it(tmp_path):
    ds = _make_ds(tmp_path, allow_public=True)
    shared = await _upload_file(ds, source="press", actor_id="clark", state="shared")
    private = await _upload_file(ds, source="press", actor_id="clark")
    team = await _upload_file(ds, source="team", actor_id="clark", state="shared")

    for path in ("/-/files/{}", "/-/files/{}/download", "/-/files/{}/thumbnail"):
        response = await ds.client.get(
            path.format(shared["file_id"]), cookies=ANONYMOUS
        )
        assert response.status_code == 200
        # Private files in a public source stay private
        response = await ds.client.get(
            path.format(private["file_id"]), cookies=ANONYMOUS
        )
        assert response.status_code == 403
        # Shared files in a members-only source stay members-only
        response = await ds.client.get(path.format(team["file_id"]), cookies=ANONYMOUS)
        assert response.status_code == 403

    batch = await ds.client.get(
        "/-/files/batch.json?id={}&id={}&id={}".format(
            shared["file_id"], private["file_id"], team["file_id"]
        ),
        cookies=ANONYMOUS,
    )
    assert list(batch.json()["files"]) == [shared["file_id"]]

    # Even then, logged-out visitors cannot list or search
    for path in ("/-/files", "/-/files/search.json", "/-/files/source/press"):
        assert (await ds.client.get(path, cookies=ANONYMOUS)).status_code == 403


# --- Uploading ---


@pytest.mark.asyncio
async def test_upload_takes_source_default_state(tmp_path):
    root = tmp_path / "shared-by-default"
    root.mkdir()
    ds = Datasette(
        memory=True,
        config={
            "plugins": {
                "datasette-files": {
                    "sources": {
                        "inbox": {
                            "storage": "filesystem",
                            "config": {"root": str(root)},
                            "default_state": "shared",
                        }
                    }
                }
            },
            "permissions": {"files-upload": True},
        },
    )
    default = await _upload_file(ds, source="inbox", actor_id="clark")
    assert default["file"]["state"] == "shared"
    chosen = await _upload_file(ds, source="inbox", actor_id="clark", state="private")
    assert chosen["file"]["state"] == "private"


@pytest.mark.asyncio
async def test_upload_rejects_unknown_state(ds):
    response = await _post_json(
        ds,
        "/-/files/upload/team/-/prepare",
        {"filename": "x.txt", "state": "everyone"},
        "clark",
    )
    assert response.status_code == 400
    assert "state must be one of" in response.json()["errors"][0]


def test_invalid_source_settings_in_config_are_rejected(tmp_path):
    from datasette_files import _source_settings_from_config

    with pytest.raises(ValueError, match="Unknown audience"):
        _source_settings_from_config("x", {"audience": "everybody"})
    with pytest.raises(ValueError, match="Unknown default_state"):
        _source_settings_from_config("x", {"default_state": "open"})
    assert _source_settings_from_config("x", {}) == ("members", "private")


# --- Changing state ---


@pytest.mark.asyncio
async def test_owner_shares_and_unshares_a_file(ds):
    events = []
    original_track_event = ds.track_event

    async def track_event(event):
        events.append(event)
        await original_track_event(event)

    ds.track_event = track_event

    data = await _upload_file(ds, source="team", actor_id="clark")
    file_id = data["file_id"]
    jimmy = actor_cookies(ds, "jimmy")
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=jimmy)
    ).status_code == 403

    response = await _post_json(
        ds, f"/-/files/{file_id}/-/update", {"update": {"state": "shared"}}, "clark"
    )
    assert response.status_code == 200
    assert response.json()["file"]["state"] == "shared"
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=jimmy)
    ).status_code == 200

    # Revoking is one switch, and takes effect at once
    await _post_json(
        ds, f"/-/files/{file_id}/-/update", {"update": {"state": "private"}}, "clark"
    )
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=jimmy)
    ).status_code == 403

    audit = (
        await ds.get_internal_database().execute(
            "SELECT operation, old_value, new_value, operation_by "
            "FROM datasette_files_audit WHERE file_id = ? ORDER BY id",
            [file_id],
        )
    ).rows
    assert [tuple(row) for row in audit] == [
        ("state_changed", "private", "shared", "clark"),
        ("state_changed", "shared", "private", "clark"),
    ]
    state_events = [e for e in events if e.name == "files-state-changed"]
    assert [(e.old_state, e.new_state) for e in state_events] == [
        ("private", "shared"),
        ("shared", "private"),
    ]
    assert state_events[0].actor == {"id": "clark"}


@pytest.mark.asyncio
async def test_setting_the_same_state_records_nothing(ds):
    data = await _upload_file(ds, source="team", actor_id="clark")
    await _post_json(
        ds,
        f"/-/files/{data['file_id']}/-/update",
        {"update": {"state": "private"}},
        "clark",
    )
    count = (
        await ds.get_internal_database().execute(
            "SELECT COUNT(*) FROM datasette_files_audit"
        )
    ).first()[0]
    assert count == 0


@pytest.mark.asyncio
async def test_update_rejects_unknown_state(ds):
    data = await _upload_file(ds, source="team", actor_id="clark")
    response = await _post_json(
        ds,
        f"/-/files/{data['file_id']}/-/update",
        {"update": {"state": "public"}},
        "clark",
    )
    assert response.status_code == 400


# --- Transferring ownership ---


@pytest.mark.asyncio
async def test_owner_transfers_a_file(ds):
    data = await _upload_file(ds, source="team", actor_id="clark")
    file_id = data["file_id"]

    response = await _post_json(
        ds, f"/-/files/{file_id}/-/transfer", {"owner_id": "lois"}, "clark"
    )
    assert response.status_code == 200
    assert response.json()["file"]["owner_id"] == "lois"
    # Who uploaded it is a permanent record
    assert response.json()["file"]["uploaded_by"] == "clark"

    # It is private, so only the new owner sees it now
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=actor_cookies(ds, "lois"))
    ).status_code == 200
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=actor_cookies(ds, "clark"))
    ).status_code == 403

    audit = (
        await ds.get_internal_database().execute(
            "SELECT operation, old_value, new_value, operation_by "
            "FROM datasette_files_audit WHERE file_id = ?",
            [file_id],
        )
    ).rows
    assert [tuple(row) for row in audit] == [("transferred", "clark", "lois", "clark")]


@pytest.mark.asyncio
async def test_only_owner_or_admin_may_transfer(ds):
    data = await _upload_file(ds, source="team", actor_id="clark", state="shared")
    file_id = data["file_id"]

    # jimmy can see the shared file but does not own it
    response = await _post_json(
        ds, f"/-/files/{file_id}/-/transfer", {"owner_id": "jimmy"}, "jimmy"
    )
    assert response.status_code == 403

    # The owner cannot orphan a file; only an admin can
    response = await _post_json(
        ds, f"/-/files/{file_id}/-/transfer", {"owner_id": None}, "clark"
    )
    assert response.status_code == 403
    response = await _post_json(
        ds, f"/-/files/{file_id}/-/transfer", {"owner_id": None}, "admin"
    )
    assert response.status_code == 200
    assert response.json()["file"]["owner_id"] is None

    response = await _post_json(ds, f"/-/files/{file_id}/-/transfer", {}, "admin")
    assert response.status_code == 400


# --- Files with no owner ---


@pytest.mark.asyncio
async def test_ownerless_files(ds):
    from datasette_files import create_file

    await ds.invoke_startup()
    private = await create_file(
        ds,
        source="team",
        filename="scrape.html",
        content=b"<p>scraped</p>",
        content_type="text/html",
        owner_id=None,
        state="private",
    )
    shared = await create_file(
        ds,
        source="team",
        filename="scrape2.html",
        content=b"<p>scraped</p>",
        content_type="text/html",
        owner_id=None,
        state="shared",
    )
    assert private.owner_id is None

    async def status(file_id, viewer):
        return (
            await ds.client.get(
                f"/-/files/{file_id}.json", cookies=_cookies(ds, viewer)
            )
        ).status_code

    assert await status(private.id, "jimmy") == 403
    assert await status(private.id, "admin") == 200
    assert await status(shared.id, "jimmy") == 200
    # A member who can see it still cannot edit it
    response = await _post_json(
        ds, f"/-/files/{shared.id}/-/update", {"update": {"state": "private"}}, "jimmy"
    )
    assert response.status_code == 403


# --- Files admin: owners page and bulk reassign ---


@pytest.mark.asyncio
async def test_owners_page_is_admin_only(ds):
    await _upload_file(ds, source="team", actor_id="clark")
    for viewer, expected in (("admin", 200), ("clark", 403), ("anonymous", 403)):
        for path in ("/-/files/owners", "/-/files/owners.json"):
            response = await ds.client.get(path, cookies=_cookies(ds, viewer))
            assert response.status_code == expected, (viewer, path)


@pytest.mark.asyncio
async def test_owners_counts(ds):
    await _upload_file(ds, source="team", actor_id="clark", content=b"12345")
    await _upload_file(ds, source="team", actor_id="clark", state="shared")
    await _upload_file(ds, source="project", actor_id="clark", state="shared")
    await _upload_file(ds, source="team", actor_id="lois")

    response = await ds.client.get(
        "/-/files/owners.json", cookies=actor_cookies(ds, "admin")
    )
    owners = {o["owner_id"]: o for o in response.json()["owners"]}
    assert owners["clark"]["total"] == 3
    assert owners["clark"]["private"] == 1
    assert owners["clark"]["shared"] == 2
    assert owners["lois"]["total"] == 1
    assert owners["lois"]["private"] == 1
    assert owners["lois"]["shared"] == 0

    html = await ds.client.get("/-/files/owners", cookies=actor_cookies(ds, "admin"))
    assert "clark" in html.text and "lois" in html.text


@pytest.mark.asyncio
async def test_bulk_reassign(ds):
    first = await _upload_file(ds, source="team", actor_id="clark")
    second = await _upload_file(ds, source="team", actor_id="clark", state="shared")
    other = await _upload_file(ds, source="team", actor_id="lois")

    # Not for non-admins
    response = await _post_json(
        ds,
        "/-/files/owners/-/reassign",
        {"from_owner_id": "clark", "to_owner_id": "jimmy"},
        "clark",
    )
    assert response.status_code == 403

    response = await _post_json(
        ds,
        "/-/files/owners/-/reassign",
        {"from_owner_id": "clark", "to_owner_id": "jimmy"},
        "admin",
    )
    assert response.status_code == 200
    assert response.json() == {"ok": True, "reassigned": 2}

    db = ds.get_internal_database()
    owners = {
        row["id"]: (row["owner_id"], row["state"])
        for row in (
            await db.execute("SELECT id, owner_id, state FROM datasette_files")
        ).rows
    }
    # State is untouched: private stays private, now private to the new owner
    assert owners[first["file_id"]] == ("jimmy", "private")
    assert owners[second["file_id"]] == ("jimmy", "shared")
    assert owners[other["file_id"]] == ("lois", "private")

    audit = (
        await db.execute(
            "SELECT file_id, old_value, new_value, operation_by "
            "FROM datasette_files_audit WHERE operation = 'transferred'"
        )
    ).rows
    assert {tuple(row) for row in audit} == {
        (first["file_id"], "clark", "jimmy", "admin"),
        (second["file_id"], "clark", "jimmy", "admin"),
    }

    # Departed member: hand everything to nobody
    response = await _post_json(
        ds,
        "/-/files/owners/-/reassign",
        {"from_owner_id": "jimmy", "to_owner_id": None},
        "admin",
    )
    assert response.json()["reassigned"] == 2
    response = await _post_json(
        ds,
        "/-/files/owners/-/reassign",
        {"from_owner_id": "lois", "to_owner_id": "lois"},
        "admin",
    )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_bulk_reassign_by_form(ds):
    await _upload_file(ds, source="team", actor_id="clark")
    response = await ds.client.post(
        "/-/files/owners/-/reassign",
        data={"from_owner_id": "clark", "to_owner_id": "lois"},
        cookies=actor_cookies(ds, "admin"),
    )
    assert response.status_code == 302
    owner = (
        await ds.get_internal_database().execute("SELECT owner_id FROM datasette_files")
    ).first()[0]
    assert owner == "lois"


# --- Sources created at runtime ---


@pytest.mark.asyncio
async def test_create_source_requires_permission(ds):
    await ds.invoke_startup()
    for viewer, expected in (("clark", 200), ("jimmy", 403), ("anonymous", 403)):
        response = await ds.client.get(
            "/-/files/-/create-source", cookies=_cookies(ds, viewer)
        )
        assert response.status_code == expected, viewer
    response = await _post_json(
        ds, "/-/files/-/create-source", {"slug": "sneaky"}, "jimmy"
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_create_source_and_share_with_collaborators(ds, tmp_path):
    await ds.invoke_startup()
    response = await _post_json(
        ds,
        "/-/files/-/create-source",
        {
            "slug": "lexcorp-foia",
            "label": "LexCorp FOIA",
            "audience": "collaborators",
            "default_state": "shared",
        },
        "clark",
    )
    assert response.status_code == 201, response.text
    source = response.json()["source"]
    assert source["owner_id"] == "clark"
    assert source["audience"] == "collaborators"

    # The creator can upload without any config grant, and uploads are
    # shared by default because that is what the source says
    data = await _upload_file(
        ds, source="lexcorp-foia", filename="response.pdf", actor_id="clark"
    )
    assert data["file"]["state"] == "shared"
    # Its bytes live under the source's own prefix in the operator's storage
    stored = list((tmp_path / "runtime" / "lexcorp-foia").rglob("response.pdf"))
    assert len(stored) == 1

    file_id = data["file_id"]
    jimmy = actor_cookies(ds, "jimmy")
    # Nobody else is a collaborator yet
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=jimmy)
    ).status_code == 403
    assert (
        await ds.client.get("/-/files/source/lexcorp-foia", cookies=jimmy)
    ).status_code == 404

    # Widening the audience to every member reaches every shared file in it
    response = await _post_json(
        ds,
        "/-/files/source/lexcorp-foia/-/settings",
        {"audience": "members"},
        "clark",
    )
    assert response.status_code == 200
    assert (
        await ds.client.get(f"/-/files/{file_id}", cookies=jimmy)
    ).status_code == 200
    # ... but being able to see a source does not let you upload to it
    response = await _post_json(
        ds, "/-/files/upload/lexcorp-foia/-/prepare", {"filename": "x.txt"}, "jimmy"
    )
    assert response.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body,message",
    [
        ({"slug": "Bad Slug"}, "slug must be"),
        ({"slug": ""}, "slug must be"),
        ({"slug": "team"}, "already exists"),
        ({"slug": "ok", "audience": "everyone"}, "audience must be"),
        ({"slug": "ok", "audience": "public"}, "does not allow sources to be public"),
        ({"slug": "ok", "default_state": "open"}, "default_state must be"),
    ],
)
async def test_create_source_validation(ds, body, message):
    await ds.invoke_startup()
    response = await _post_json(ds, "/-/files/-/create-source", body, "clark")
    assert response.status_code == 400
    assert message in response.json()["errors"][0]


@pytest.mark.asyncio
async def test_create_source_by_form(ds):
    await ds.invoke_startup()
    response = await ds.client.post(
        "/-/files/-/create-source",
        data={"slug": "form-made", "label": "Made by form", "audience": "members"},
        cookies=actor_cookies(ds, "clark"),
    )
    assert response.status_code == 302
    assert response.headers["location"] == "/-/files/source/form-made"
    page = await ds.client.get(
        "/-/files/source/form-made", cookies=actor_cookies(ds, "clark")
    )
    assert "Made by form" in page.text

    # A bad slug re-renders the form with the error
    response = await ds.client.post(
        "/-/files/-/create-source",
        data={"slug": "Not Valid"},
        cookies=actor_cookies(ds, "clark"),
    )
    assert response.status_code == 200
    assert "slug must be" in response.text


@pytest.mark.asyncio
async def test_create_source_disabled_without_storage(tmp_path):
    root = tmp_path / "only"
    root.mkdir()
    ds = Datasette(
        memory=True,
        config={
            "plugins": {
                "datasette-files": {
                    "sources": {
                        "only": {"storage": "filesystem", "config": {"root": str(root)}}
                    }
                }
            },
            "permissions": {"files-create-source": True},
        },
    )
    await ds.invoke_startup()
    response = await _post_json(
        ds, "/-/files/-/create-source", {"slug": "nope"}, "clark"
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_runtime_source_survives_restart(tmp_path):
    internal = str(tmp_path / "internal.db")
    ds = _make_ds(tmp_path, internal=internal)
    await ds.invoke_startup()
    await _post_json(
        ds,
        "/-/files/-/create-source",
        {"slug": "keeps", "audience": "members"},
        "clark",
    )
    data = await _upload_file(
        ds, source="keeps", content=b"still here", actor_id="clark", state="shared"
    )

    restarted = _make_ds(tmp_path, internal=internal)
    await restarted.invoke_startup()
    response = await restarted.client.get(
        f"/-/files/{data['file_id']}/download",
        cookies=actor_cookies(restarted, "jimmy"),
    )
    assert response.status_code == 200
    assert response.content == b"still here"
    row = (
        await restarted.get_internal_database().execute(
            "SELECT owner_id, audience, is_runtime FROM datasette_files_sources "
            "WHERE slug = 'keeps'"
        )
    ).first()
    assert tuple(row) == ("clark", "members", 1)


# --- Source settings ---


@pytest.mark.asyncio
async def test_source_settings_access(ds):
    await ds.invoke_startup()
    await _post_json(ds, "/-/files/-/create-source", {"slug": "mine"}, "clark")
    path = "/-/files/source/mine/-/settings"
    assert (
        await ds.client.get(path, cookies=actor_cookies(ds, "clark"))
    ).status_code == 200
    assert (
        await ds.client.get(path, cookies=actor_cookies(ds, "admin"))
    ).status_code == 200
    # Someone with no access to the source cannot tell it exists
    assert (
        await ds.client.get(path, cookies=actor_cookies(ds, "jimmy"))
    ).status_code == 404
    assert (await ds.client.get(path, cookies=ANONYMOUS)).status_code == 403
    # Seeing a source is not managing it
    team = "/-/files/source/team/-/settings"
    assert (
        await ds.client.get(team, cookies=actor_cookies(ds, "jimmy"))
    ).status_code == 403


@pytest.mark.asyncio
async def test_config_defined_source_is_not_editable(ds):
    await ds.invoke_startup()
    response = await _post_json(
        ds, "/-/files/source/team/-/settings", {"audience": "collaborators"}, "admin"
    )
    assert response.status_code == 400
    assert "datasette.yaml" in response.json()["errors"][0]


@pytest.mark.asyncio
async def test_source_settings_rules(ds):
    await ds.invoke_startup()
    await _post_json(ds, "/-/files/-/create-source", {"slug": "mine"}, "clark")
    path = "/-/files/source/mine/-/settings"

    # Public is the operator's decision
    response = await _post_json(ds, path, {"audience": "public"}, "clark")
    assert response.status_code == 400

    # The owner can hand the source on, but only an admin can orphan it
    response = await _post_json(ds, path, {"owner_id": ""}, "clark")
    assert response.status_code == 400
    response = await _post_json(ds, path, {"owner_id": "lois"}, "clark")
    assert response.status_code == 200
    assert response.json()["source"]["owner_id"] == "lois"
    # clark no longer manages it
    response = await _post_json(ds, path, {"label": "Mine again"}, "clark")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_public_audience_available_when_operator_allows(tmp_path):
    ds = _make_ds(tmp_path, allow_public=True)
    await ds.invoke_startup()
    response = await _post_json(
        ds,
        "/-/files/-/create-source",
        {"slug": "newsroom", "audience": "public"},
        "clark",
    )
    assert response.status_code == 201
    data = await _upload_file(ds, source="newsroom", actor_id="clark", state="shared")
    response = await ds.client.get(
        f"/-/files/{data['file_id']}/download", cookies=ANONYMOUS
    )
    assert response.status_code == 200


# --- sources.json ---


@pytest.mark.asyncio
async def test_sources_json_lists_only_usable_sources(ds):
    await ds.invoke_startup()
    await _post_json(ds, "/-/files/-/create-source", {"slug": "mine"}, "clark")

    async def sources(viewer):
        response = await ds.client.get(
            "/-/files/sources.json", cookies=_cookies(ds, viewer)
        )
        assert response.status_code == 200
        return {s["slug"]: s for s in response.json()["sources"]}

    clark = await sources("clark")
    assert set(clark) == {"team", "project", "press", "mine"}
    assert clark["mine"]["can_manage"] is True
    assert clark["team"]["can_manage"] is False
    assert clark["team"]["default_state"] == "private"
    assert clark["team"]["audience_description"] == "all signed-in members"

    jimmy = await sources("jimmy")
    assert "mine" not in jimmy
    assert jimmy["team"]["can_upload"] is True

    assert await sources("anonymous") == {}


# --- Python API ---


@pytest.mark.asyncio
async def test_create_file_requires_owner_and_state(ds):
    from datasette_files import create_file

    await ds.invoke_startup()
    with pytest.raises(TypeError):
        await create_file(ds, source="team", filename="x.txt", content=b"x")
    with pytest.raises(TypeError):
        await create_file(
            ds, source="team", filename="x.txt", content=b"x", owner_id="a"
        )
    with pytest.raises(ValueError, match="state must be one of"):
        await create_file(
            ds,
            source="team",
            filename="x.txt",
            content=b"x",
            owner_id="a",
            state="open",
        )
    with pytest.raises(ValueError, match="Unknown source"):
        await create_file(
            ds,
            source="nope",
            filename="x.txt",
            content=b"x",
            owner_id="a",
            state="private",
        )


@pytest.mark.asyncio
async def test_python_api_round_trip(ds):
    from datasette_files import (
        can_view_file,
        create_file,
        get_file_for_actor,
        set_file_state,
        transfer_file,
    )

    await ds.invoke_startup()
    file = await create_file(
        ds,
        source="team",
        filename="../shot.png",
        content=b"png bytes",
        content_type="image/png",
        owner_id="clark",
        state="private",
    )
    assert file.id.startswith("df-")
    assert file.filename == ".._shot.png"
    assert (file.owner_id, file.state, file.size) == ("clark", "private", 9)
    assert await file.read() == b"png bytes"

    assert await can_view_file(ds, {"id": "clark"}, file.id) is True
    assert await can_view_file(ds, {"id": "jimmy"}, file.id) is False
    assert await can_view_file(ds, None, file.id) is False
    assert await can_view_file(ds, {"id": "clark"}, "df-" + "0" * 26) is False
    assert await get_file_for_actor(ds, {"id": "jimmy"}, file.id) is None
    assert (await get_file_for_actor(ds, {"id": "clark"}, file.id)).id == file.id

    assert await set_file_state(ds, file.id, "shared", actor={"id": "clark"}) is True
    assert await can_view_file(ds, {"id": "jimmy"}, file.id) is True
    assert await transfer_file(ds, file.id, "lois", actor={"id": "admin"}) is True
    assert (await get_file_for_actor(ds, {"id": "lois"}, file.id)).owner_id == "lois"


# --- Migration ---


@pytest.mark.asyncio
async def test_existing_files_become_private_and_owned_by_uploader(tmp_path):
    internal = str(tmp_path / "internal.db")
    conn = sqlite3.connect(internal)
    conn.executescript("""
        CREATE TABLE datasette_files_sources (
            id INTEGER PRIMARY KEY,
            slug TEXT NOT NULL UNIQUE,
            storage_type TEXT NOT NULL,
            label TEXT,
            config TEXT DEFAULT '{}',
            last_sync_token TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        );
        CREATE TABLE datasette_files (
            id TEXT PRIMARY KEY,
            source_id INTEGER NOT NULL REFERENCES datasette_files_sources(id),
            path TEXT NOT NULL,
            filename TEXT NOT NULL,
            content_type TEXT,
            content_hash TEXT,
            size INTEGER,
            width INTEGER,
            height INTEGER,
            uploaded_by TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now')),
            metadata TEXT DEFAULT '{}',
            search_text TEXT DEFAULT '',
            UNIQUE(source_id, path)
        );
        INSERT INTO datasette_files_sources (id, slug, storage_type) VALUES (1, 'team', 'filesystem');
        INSERT INTO datasette_files (id, source_id, path, filename, uploaded_by)
            VALUES ('df-00000000000000000000000001', 1, 'a/old.txt', 'old.txt', 'clark');
        INSERT INTO datasette_files (id, source_id, path, filename, uploaded_by)
            VALUES ('df-00000000000000000000000002', 1, 'b/anon.txt', 'anon.txt', NULL);
        """)
    conn.commit()
    conn.close()

    ds = _make_ds(tmp_path, internal=internal)
    await ds.invoke_startup()
    rows = (
        await ds.get_internal_database().execute(
            "SELECT filename, owner_id, state FROM datasette_files ORDER BY id"
        )
    ).rows
    assert [tuple(row) for row in rows] == [
        ("old.txt", "clark", "private"),
        ("anon.txt", None, "private"),
    ]
    source = (
        await ds.get_internal_database().execute(
            "SELECT audience, default_state, is_runtime FROM datasette_files_sources"
            " WHERE slug = 'team'"
        )
    ).first()
    assert tuple(source) == ("members", "private", 0)


# --- datasette-acl ---


def test_acl_roles_for_sources():
    pytest.importorskip("datasette_acl")
    from datasette_files import datasette_acl_roles

    roles = {role.name: role for role in datasette_acl_roles(datasette=None)}
    assert roles["Viewer"].actions == ["files-browse"]
    assert roles["Editor"].actions == ["files-browse", "files-upload"]
    assert roles["Manager"].actions == ["files-browse", "files-upload", "files-manage"]
    assert roles["Manager"].manage is True
    assert all(role.resource_type == "file-source" for role in roles.values())


# --- Permissions written on the source itself ---


@pytest.mark.asyncio
async def test_permissions_block_on_a_source(tmp_path):
    """A source's own permissions block works like a table's in datasette.yaml,
    and is safe when a source slug happens to match an actor attribute."""
    root = tmp_path / "newsroom"
    root.mkdir()
    ds = Datasette(
        memory=True,
        config={
            "plugins": {
                "datasette-files": {
                    "sources": {
                        # "newsroom" is also a key on these actors
                        "newsroom": {
                            "storage": "filesystem",
                            "config": {"root": str(root)},
                            "audience": "collaborators",
                            "permissions": {
                                "files-upload": {"newsroom": "daily-planet"},
                                "files-browse": {"id": ["perry", "bruce"]},
                                "files-manage": {"id": "perry"},
                            },
                        }
                    }
                }
            }
        },
    )
    await ds.invoke_startup()
    clark = {"id": "clark", "newsroom": "daily-planet"}
    bruce = {"id": "bruce", "newsroom": "gotham-gazette"}
    perry = {"id": "perry"}

    async def sources_for(actor):
        response = await ds.client.get(
            "/-/files/sources.json",
            cookies={"ds_actor": ds.client.actor_cookie(actor)},
        )
        assert response.status_code == 200
        return {s["slug"]: s for s in response.json()["sources"]}

    clark_sources = await sources_for(clark)
    assert clark_sources["newsroom"]["can_upload"] is True
    assert clark_sources["newsroom"]["can_browse"] is False
    bruce_sources = await sources_for(bruce)
    assert bruce_sources["newsroom"]["can_upload"] is False
    assert bruce_sources["newsroom"]["can_browse"] is True
    perry_sources = await sources_for(perry)
    assert perry_sources["newsroom"]["can_manage"] is True
