import io
import json
from dataclasses import replace

import pytest
from datasette import hookimpl
from datasette.app import Datasette
from datasette.plugins import pm
from PIL import Image
from PIL.TiffImagePlugin import IFDRational

from datasette_files import create_file, metadata
from datasette_files.library import file_record
from datasette_files.metadata import (
    MetadataExtractor,
    ensure_metadata_schema,
    extract_metadata,
    metadata_fields,
)

pytestmark = pytest.mark.asyncio
ACTOR = {"id": "alice"}


@pytest.fixture
def instance(tmp_path):
    instances = []

    def make(**settings):
        ds = Datasette(
            memory=True,
            internal=str(tmp_path / f"internal-{len(instances)}.db"),
            config={
                "permissions": {"files-create-folder": True},
                "plugins": {"datasette-files": {"thumbnail_eager": False, **settings}},
            },
        )
        instances.append(ds)
        return ds

    yield make
    for ds in instances:
        ds.close()


@pytest.fixture
def plugins():
    registered = []

    def register(*extractors):
        class Plugin:
            @hookimpl
            def register_files_metadata_extractors(self, datasette):
                return extractors

        plugin = Plugin()
        pm.register(plugin)
        registered.append(plugin)

    yield register
    for plugin in registered:
        pm.unregister(plugin)


async def upload(ds, data=b"example", mime="text/plain"):
    async def content():
        yield data

    file = await create_file(
        ds, actor=ACTOR, filename="example", content_type=mime, stream=content()
    )
    return await file_record(ds, file.id)


def jpeg(offset=None, include_exif=True):
    output = io.BytesIO()
    tags = Image.Exif()
    if include_exif:
        tags[271] = "Camera Company"
        tags[272] = "Model Seven"
        tags[274] = 6
        tags[34665] = {
            36867: "2024:07:11 13:45:56",
            42036: "Wide angle",
            37500: b"opaque",
        }
        if offset:
            tags[34665][36881] = offset
        tags[34853] = {
            1: "S",
            2: tuple(map(IFDRational, (33, 30, 0))),
            3: "E",
            4: tuple(map(IFDRational, (151, 15, 0))),
        }
    Image.new("RGB", (15, 9)).save(output, format="JPEG", exif=tags)
    return output.getvalue()


@pytest.mark.parametrize("offset", [None, "-07:00"])
async def test_exif(instance, offset):
    ds = instance()
    row = await upload(ds, jpeg(offset), "image/jpeg")
    db = ds.get_internal_database()
    assert not (await db.execute("select * from datasette_files_metadata")).rows
    values, warnings = await extract_metadata(ds, row, ["exif"], ACTOR)
    assert not warnings
    raw = json.loads(values.pop("exif_json"))
    assert raw["Model"] == "Model Seven"
    assert "MakerNote" not in raw
    assert values == {
        "exif_datetime_original": "2024-07-11T13:45:56" + (offset or ""),
        "exif_width": 15,
        "exif_height": 9,
        "exif_latitude": -33.5,
        "exif_longitude": 151.25,
        "exif_orientation": 6,
        "exif_make": "Camera Company",
        "exif_model": "Model Seven",
        "exif_lens_model": "Wide angle",
    }
    assert (await file_record(ds, row["id"]))["metadata_text"] == ""


async def test_dimensions_without_tags_and_invalid_image(instance):
    ds = instance()
    row = await upload(ds, jpeg(include_exif=False), "image/jpeg")
    assert await extract_metadata(ds, row, ["exif"], ACTOR) == (
        {"exif_width": 15, "exif_height": 9},
        [],
    )
    row = await upload(ds, b"broken", "image/jpeg")
    values, warnings = await extract_metadata(ds, row, ["exif"], ACTOR)
    assert not values and "exif" in warnings[0]


def descriptor(extract, **kwargs):
    return MetadataExtractor(
        name="vision",
        fields={
            "description": {"label": "Description", "type": "TEXT"},
            "tags": {"label": "Tags", "type": "TEXT"},
        },
        extract=extract,
        external=True,
        search_fields=("description", "tags"),
        **kwargs,
    )


async def test_multi_extractor_isolation_cache_and_search(
    instance, plugins, monkeypatch
):
    calls = []

    async def vision(**kwargs):
        calls.append(kwargs)
        return {
            "description": "A bird",
            "tags": ["heron", "marsh"],
            "secret": "ignored",
        }

    async def broken(**kwargs):
        raise ValueError("private provider URL")

    async def count(**kwargs):
        return {"length": len(kwargs["file_bytes"])}

    plugins(descriptor(vision))
    plugins(
        MetadataExtractor(
            "stats", {"length": {"label": "Bytes", "type": "INTEGER"}}, count
        ),
        MetadataExtractor("bad", {"oops": {"label": "Oops", "type": "TEXT"}}, broken),
    )
    ds = instance()
    row = await upload(ds)
    assert not calls
    fields = {f["key"]: f for f in await metadata_fields(ds)}
    assert fields["vision_description"]["external"]
    assert not fields["exif_json"]["external"]
    assert await extract_metadata(ds, row, [], ACTOR) == ({}, [])
    assert await extract_metadata(ds, row, ["stats"], ACTOR) == (
        {"stats_length": 7},
        [],
    )
    assert not calls
    db = ds.get_internal_database()
    await db.execute_write("UPDATE datasette_files SET search_text = 'preserved'")
    values, warnings = await extract_metadata(
        ds, row, ["bad", "vision", "stats", "vision"], ACTOR
    )
    assert values == {
        "vision_description": "A bird",
        "vision_tags": "heron, marsh",
        "stats_length": 7,
    }
    assert warnings == ["bad: metadata extraction failed"]
    assert len(calls) == 1 and calls[0]["actor"] == ACTOR
    assert calls[0]["file_bytes"] == b"example"
    refreshed = await file_record(ds, row["id"])
    assert refreshed["search_text"] == "preserved"
    assert refreshed["metadata_text"] == "A bird\nheron, marsh"

    async def search(q, actor):
        response = await ds.client.get(
            f"/-/files/search.json?q={q}",
            cookies={"ds_actor": ds.sign({"a": actor}, "actor")},
        )
        return response.json()["total"]

    assert await search("heron", ACTOR) == 1
    assert await search("preserved", ACTOR) == 1
    assert await search("heron", {"id": "bob"}) == 0
    await db.execute_write("UPDATE datasette_files SET search_text = 'edited'")
    assert await search("heron", ACTOR) == 1
    assert await search("preserved", ACTOR) == 0
    with monkeypatch.context() as patch:

        async def no_read(*args):
            pytest.fail("unexpected read on cache hit")

        patch.setattr(
            ds._files_state.sources[row["source_slug"]], "read_file_limited", no_read
        )
        await ensure_metadata_schema(ds)
        cached, warnings = await extract_metadata(ds, row, ["stats", "vision"], ACTOR)
        assert cached == values and not warnings
    assert len(calls) == 1
    registry = ds._files_state.extractors
    registry["vision"] = replace(registry["vision"], version="2")
    await extract_metadata(ds, row, ["vision"], ACTOR)
    assert len(calls) == 2
    await db.execute_write("UPDATE datasette_files SET content_hash = NULL")
    assert await search("heron", ACTOR) == 0
    assert await search("edited", ACTOR) == 1
    changed = await file_record(ds, row["id"])
    await extract_metadata(ds, changed, ["vision"], ACTOR)
    assert len(calls) == 3
    assert await search("heron", ACTOR) == 1
    await db.execute_write("DELETE FROM datasette_files")
    assert not (await db.execute("SELECT * FROM datasette_files_metadata")).rows


async def test_upload_requires_admin_opt_in_for_external_services(instance, plugins):
    calls = []

    async def extract(**kwargs):
        calls.append(kwargs["filename"])
        return {"description": "Mallard"}

    plugins(descriptor(extract, on_upload=True))
    assert (await upload(instance()))["metadata_text"] == ""
    assert (await upload(instance(metadata_on_upload=["other"])))["metadata_text"] == ""
    assert not calls
    row = await upload(instance(metadata_on_upload=["vision"]))
    assert row["metadata_text"] == "Mallard"
    assert len(calls) == 1


async def test_local_on_upload_failure_does_not_fail_upload(instance, plugins):
    async def failed(**kwargs):
        raise RuntimeError("private")

    async def local(**kwargs):
        return {"name": "heron"}

    schema = {"name": {"type": "TEXT", "label": "Name"}}
    plugins(
        MetadataExtractor("bad", schema, failed, on_upload=True),
        MetadataExtractor(
            "local", schema, local, search_fields=("name",), on_upload=True
        ),
    )
    row = await upload(instance())
    assert row["metadata_text"] == "heron"


async def test_max_read_size(instance, monkeypatch):
    ds = instance()
    row = await upload(ds, b"oversized", "image/jpeg")
    monkeypatch.setattr(metadata, "MAX_SOURCE_BYTES", 5)
    for size in (row["size"], None):
        values, warnings = await extract_metadata(
            ds, dict(row, size=size), ["exif"], ACTOR
        )
        assert not values
        assert "read limit" in warnings[0]


async def test_invalid_registrations_and_plugin_upgrade(instance, plugins):
    async def extract(**kwargs):
        return {"description": "stale", "id": "hijacked"}

    schema = {"id": {"label": "Overridden", "type": "TEXT"}}
    plugins(MetadataExtractor("file", schema, extract), descriptor(extract))
    plugins(MetadataExtractor("exif", schema, extract))
    ds = instance()
    row = await upload(ds)
    keys = {field["key"] for field in await metadata_fields(ds)}
    assert "file_id" not in keys and "exif_id" not in keys
    assert "exif_make" in keys
    await extract_metadata(ds, row, ["vision"], ACTOR)
    assert (await file_record(ds, row["id"]))["metadata_text"] == "stale"
    # Simulate a previous version's on-disk cache.
    await ds.get_internal_database().execute_write(
        "UPDATE datasette_files_metadata SET version = '0'"
    )
    await ensure_metadata_schema(ds)
    assert (await file_record(ds, row["id"]))["metadata_text"] == ""


async def test_oversized_result_and_invalid_numeric_fields(instance, plugins):
    async def bad(**kwargs):
        return {"value": float("nan"), "description": "a" * metadata.MAX_RESULT_BYTES}

    plugins(
        descriptor(bad),
        MetadataExtractor("number", {"value": {"type": "REAL", "label": "Value"}}, bad),
    )
    ds = instance()
    row = await upload(ds)
    values, warnings = await extract_metadata(ds, row, ["number", "vision"], ACTOR)
    assert not values and len(warnings) == 2
    assert not (
        await ds.get_internal_database().execute(
            "select * from datasette_files_metadata"
        )
    ).rows
