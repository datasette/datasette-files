"""Bulk moves use a fixed, permission-checked selection across all pages."""

import pytest

from datasette_files.folders import create_folder
from datasette_files.library import PAGE_SIZE
from test_create_rows import upload
from test_folders_api import ALICE, BOB, get, post
from test_metadata import jpeg

pytest_plugins = ["test_create_rows"]
pytestmark = pytest.mark.asyncio
MOVE = "/-/files/-/move"
PREPARE = MOVE + "/prepare"


async def prepare(ds, **selection):
    response = await post(ds, PREPARE, selection=selection)
    assert response.status_code == 200, response.text
    return response.json()


async def move(ds, prepared, destination, status=200):
    response = await post(
        ds,
        MOVE,
        ids=prepared["ids"],
        snapshot=prepared["snapshot"],
        folder_id=destination,
    )
    assert response.status_code == status, response.text
    if status != 200:
        assert response.json()["errors"]
    return response.json()


async def locations(ds):
    db = ds.get_internal_database()
    return dict((await db.execute("SELECT id, folder_id FROM datasette_files")).rows)


async def test_move_filtered_batch_across_pages(ds):
    target = await create_folder(ds, ALICE, "Archive")
    key = "a" * 32
    files = [
        await upload(ds, f"marsh {i}.txt", batch_key=key) for i in range(PAGE_SIZE + 2)
    ]
    await upload(ds, "unrelated.txt", batch_key=key)
    await upload(ds, "marsh other batch.txt")
    await upload(ds, "marsh elsewhere.txt", batch_key=key, folder_id=target)
    batch = (await get(ds, f"/-/files/{files[0].id}.json")).json()["batch_id"]
    prepared = await prepare(
        ds,
        all=True,
        q="marsh",
        batch_id=batch,
        folder_id=files[0].folder_id,
        exclude_ids=[files[0].id],
    )
    assert set(prepared["ids"]) == {f.id for f in files[1:]}
    names = {f.id: f.filename for f in files}
    assert prepared["sample"] == [
        {"id": fid, "filename": names[fid], "has_thumbnail": False}
        for fid in prepared["ids"][:5]
    ]
    assert prepared["destinations"] == [
        {"id": target, "name": "Archive", "already_here": 0}
    ]
    await upload(ds, "marsh late.txt", batch_key=key)
    expected = await locations(ds)
    expected.update({f.id: target for f in files[1:]})
    result = await move(ds, prepared, target)
    assert result["moved"] == PAGE_SIZE + 1 and result["unchanged"] == 0
    assert await locations(ds) == expected


async def test_sample_distinguishes_thumbnails_from_file_icons(ds):
    photo = await upload(ds, "bird.jpg", jpeg(), content_type="image/jpeg")
    broken = await upload(ds, "broken.jpg", b"broken", content_type="image/jpeg")
    ids = [broken.id, photo.id]
    before = await prepare(ds, ids=ids)
    assert not any(file["has_thumbnail"] for file in before["sample"])
    for fid in ids:
        assert (await get(ds, f"/-/files/{fid}/thumbnail")).status_code == 200
    after = await prepare(ds, ids=ids)
    assert after["sample"] == [
        {"id": broken.id, "filename": "broken.jpg", "has_thumbnail": False},
        {"id": photo.id, "filename": "bird.jpg", "has_thumbnail": True},
    ]


async def test_mixed_selection_preserves_links_and_storage(ds):
    a = await upload(ds, content=b"original")
    target = await create_folder(ds, ALICE, "Birds")
    b = await upload(ds, folder_id=target)
    db = ds.get_database("birds")
    await db.execute_write(
        "insert into observations(photo, filename) values (?, ?)", [a.id, a.filename]
    )
    prepared = await prepare(ds, ids=[a.id, b.id, a.id])
    assert len(prepared["ids"]) == 2
    assert {d["id"]: d["already_here"] for d in prepared["destinations"]} == {
        a.folder_id: 1,
        target: 1,
    }
    result = await move(ds, prepared, target)
    assert (result["moved"], result["unchanged"]) == (1, 1)
    assert await locations(ds) == {a.id: target, b.id: target}
    ref = (await db.execute("select photo from observations")).single_value()
    assert ref == a.id
    assert (await get(ds, f"/-/files/{ref}/download")).content == b"original"
    assert await a.read() == b"original"


@pytest.mark.parametrize(
    "action", ["files-view", "files-move", "files-view-folder", "files-add-to-folder"]
)
async def test_permissions_rechecked_before_moving_any_files(ds, action):
    a, b = await upload(ds), await upload(ds)
    target = await create_folder(ds, ALICE, "Birds")
    selection = {"ids": [a.id, b.id]}
    prepared = await prepare(ds, **selection)
    config = ds.config["plugins"]["datasette-files"]
    if action in ("files-view", "files-move"):
        config["file_permissions"] = {b.id: {action: False}}
        assert (await post(ds, PREPARE, selection=selection)).status_code == 403
    else:
        config["folder_permissions"] = {target: {action: False}}
        assert (await prepare(ds, **selection))["destinations"] == []
    await move(ds, prepared, target, status=403)
    assert await locations(ds) == {a.id: a.folder_id, b.id: b.folder_id}


async def test_hidden_origin_stays_private(ds):
    target = await create_folder(ds, ALICE, "Newsroom")
    hidden = await create_folder(ds, BOB, "Private notes")
    ds.config["plugins"]["datasette-files"]["folder_permissions"] = {
        hidden: {"files-add-to-folder": ALICE}
    }
    file = await upload(ds, folder_id=hidden)
    other = await upload(ds)
    prepared = await prepare(ds, ids=[file.id, other.id])
    assert hidden not in str(prepared) and "Private notes" not in str(prepared)
    await move(ds, prepared, hidden, status=403)
    await move(ds, prepared, target)
    assert await locations(ds) == {file.id: target, other.id: target}


async def test_stale_or_changed_selection_never_moves_a_subset(ds):
    a, b = await upload(ds), await upload(ds)
    target = await create_folder(ds, ALICE, "Birds")
    prepared = await prepare(ds, ids=[a.id, b.id])
    await move(ds, {**prepared, "ids": [a.id]}, target, status=409)
    await move(ds, {**prepared, "snapshot": "invalid"}, target, status=409)
    other = await create_folder(ds, ALICE, "Elsewhere")
    changed = await post(
        ds, f"/-/files/{b.id}/-/move", folder_id=other, expected_folder_id=b.folder_id
    )
    assert changed.status_code == 200
    await move(ds, prepared, target, status=409)
    assert await locations(ds) == {a.id: a.folder_id, b.id: other}


async def test_bulk_move_requires_post_and_valid_selection(ds):
    for url in (PREPARE, MOVE):
        assert (await get(ds, url)).status_code == 405
        assert (await post(ds, url)).status_code == 400
    for ids in ([], ["bad"], ["df-" + "0" * 26] * 10001):
        response = await post(ds, PREPARE, selection={"ids": ids})
        assert response.status_code == 400
        assert response.json()["errors"]
