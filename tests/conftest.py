from datasette.app import Datasette
import asyncio
import json
import pytest


@pytest.fixture
def upload_dir(tmp_path):
    """Create a temporary directory for filesystem storage uploads."""
    d = tmp_path / "uploads"
    d.mkdir()
    return str(d)


def _make_datasette(
    upload_dir,
    permissions=None,
    extra_sources=None,
    databases=None,
    plugin_options=None,
):
    """Create a Datasette instance configured with file sources and optional permissions."""
    sources = {
        "test-uploads": {
            "storage": "filesystem",
            "config": {
                "root": upload_dir,
            },
        }
    }
    if extra_sources:
        sources.update(extra_sources)

    plugin_config = {"sources": sources}
    if plugin_options:
        plugin_config.update(plugin_options)
    config = {"plugins": {"datasette-files": plugin_config}}
    if permissions:
        config["permissions"] = permissions

    kwargs = {"memory": True, "config": config}
    if databases:
        kwargs["memory"] = False
        kwargs["files"] = databases

    return Datasette(**kwargs)


# Every file has an owner, so nearly every test needs a signed-in actor.
DEFAULT_ACTOR = {"id": "tester"}
# Pass cookies=ANONYMOUS to make a request as a logged-out visitor.
ANONYMOUS = {}


@pytest.fixture(autouse=True)
def signed_in_by_default(monkeypatch):
    """Sign test-client requests in as DEFAULT_ACTOR unless told otherwise.

    A test signs in as someone else by passing ``cookies=actor_cookies(ds,
    "alice")``, or makes a logged-out request with ``cookies=ANONYMOUS``.
    """
    from datasette.app import DatasetteClient

    original = DatasetteClient._request

    async def _request(self, method, path, **kwargs):
        if "cookies" not in kwargs and "actor" not in kwargs:
            kwargs["cookies"] = {"ds_actor": self.actor_cookie(DEFAULT_ACTOR)}
        return await original(self, method, path, **kwargs)

    monkeypatch.setattr(DatasetteClient, "_request", _request)


def actor_cookies(ds, actor_id):
    """Cookies that sign a request in as ``actor_id``."""
    return {"ds_actor": ds.client.actor_cookie({"id": actor_id})}


@pytest.fixture
def datasette_with_files(upload_dir):
    """Datasette with a filesystem source but no browse permissions (default deny)."""
    return _make_datasette(upload_dir)


@pytest.fixture
def datasette_upload_allowed(upload_dir):
    """Datasette with files-upload granted but NOT files-browse (default deny)."""
    return _make_datasette(
        upload_dir,
        permissions={
            "files-upload": True,
        },
    )


@pytest.fixture
def datasette_browse_allowed(upload_dir):
    """Datasette with files-browse and files-upload granted to all actors."""
    return _make_datasette(
        upload_dir,
        permissions={
            "files-browse": True,
            "files-upload": True,
        },
    )


@pytest.fixture
def datasette_browse_only(upload_dir):
    """Datasette with files-browse granted but NOT files-upload."""
    return _make_datasette(
        upload_dir,
        permissions={
            "files-browse": True,
        },
    )


@pytest.fixture
def datasette_all_permissions(upload_dir):
    """Datasette with all file permissions granted."""
    return _make_datasette(
        upload_dir,
        permissions={
            "files-browse": True,
            "files-upload": True,
            "files-edit": True,
            "files-delete": True,
        },
    )


async def _upload_file(
    ds,
    source="test-uploads",
    filename="test.txt",
    content=b"Hello from test!",
    content_type="text/plain",
    actor_id=None,
    state=None,
):
    """Helper to upload a file via the prepare/upload/complete API.

    Uploads as DEFAULT_ACTOR unless ``actor_id`` is given. ``state`` is
    "private" or "shared"; left out, the source's default applies.
    """
    extra = {}
    if actor_id is not None:
        extra["cookies"] = actor_cookies(ds, actor_id)
    prepare_body = {
        "filename": filename,
        "content_type": content_type,
        "size": len(content),
    }
    if state is not None:
        prepare_body["state"] = state
    prepare = await ds.client.post(
        f"/-/files/upload/{source}/-/prepare",
        content=json.dumps(prepare_body),
        headers={"Content-Type": "application/json"},
        **extra,
    )
    assert prepare.status_code == 200, prepare.text
    prepare_data = prepare.json()

    upload = await ds.client.post(
        prepare_data["upload_url"],
        content=(
            b"--boundary\r\n"
            b'Content-Disposition: form-data; name="upload_token"\r\n'
            b"\r\n" + prepare_data["upload_token"].encode() + b"\r\n"
            b"--boundary\r\n"
            b'Content-Disposition: form-data; name="file"; filename="'
            + filename.encode()
            + b'"\r\n'
            b"Content-Type: " + content_type.encode() + b"\r\n"
            b"\r\n" + content + b"\r\n"
            b"--boundary--\r\n"
        ),
        headers={"Content-Type": "multipart/form-data; boundary=boundary"},
        **extra,
    )
    assert upload.status_code == 200, upload.text

    complete = await ds.client.post(
        f"/-/files/upload/{source}/-/complete",
        content=json.dumps({"upload_token": prepare_data["upload_token"]}),
        headers={"Content-Type": "application/json"},
        **extra,
    )
    assert complete.status_code == 201, complete.text
    file_data = complete.json()["file"]
    return {
        "file_id": file_data["id"],
        "filename": file_data["filename"],
        "content_type": file_data["content_type"],
        "size": file_data["size"],
        "url": file_data["url"],
        "file": file_data,
    }


async def _wait_for_import(ds, timeout=10, poll_interval=0.5):
    """Poll the internal DB until the most recent import job finishes."""
    internal_db = ds.get_internal_database()
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        rows = (
            await internal_db.execute(
                "SELECT * FROM _datasette_files_imports ORDER BY rowid DESC LIMIT 1"
            )
        ).rows
        if rows and dict(rows[0])["status"] == "finished":
            return dict(rows[0])
        if asyncio.get_event_loop().time() >= deadline:
            status = dict(rows[0])["status"] if rows else "no rows"
            raise TimeoutError(
                f"Import did not finish within {timeout}s (status: {status})"
            )
        await asyncio.sleep(poll_interval)
