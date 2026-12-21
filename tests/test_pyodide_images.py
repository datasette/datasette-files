import asyncio
import io
import sys

import pytest
from PIL import Image
from test_metadata import jpeg

from datasette_files.base import ThumbnailGenerationError
from datasette_files.metadata import EXIF
from datasette_files.pillow_thumbnails import PillowThumbnailGenerator

pytestmark = pytest.mark.asyncio


@pytest.fixture(autouse=True)
def pyodide(monkeypatch):
    async def no_subprocess(*args, **kwargs):
        pytest.fail("Pyodide cannot launch subprocesses")

    monkeypatch.setattr(sys, "platform", "emscripten")
    monkeypatch.setattr(asyncio, "create_subprocess_exec", no_subprocess)


async def test_exif_in_pyodide():
    values = await EXIF.extract(file_bytes=jpeg("-07:00"))
    assert values["datetime_original"] == "2024-07-11T13:45:56-07:00"
    assert values["latitude"] == -33.5
    assert values["longitude"] == 151.25


async def test_thumbnail_in_pyodide():
    # The fixture is a 15 x 9 JPEG with a 90-degree rotation.
    result = await PillowThumbnailGenerator().generate(
        jpeg(), "image/jpeg", "photo.jpg", max_width=8, max_height=10
    )
    assert result.content_type == "image/jpeg"
    assert (result.width, result.height) == (6, 10)
    with Image.open(io.BytesIO(result.thumb_bytes)) as thumbnail:
        assert thumbnail.size == (6, 10)
        thumbnail.verify()


async def test_thumbnail_pixel_limit_in_pyodide():
    generator = PillowThumbnailGenerator(max_pixels=100)
    with pytest.raises(ThumbnailGenerationError) as exc:
        await generator.generate(jpeg(), "image/jpeg", "photo.jpg")
    assert exc.value.reason == "too_many_pixels"
    assert exc.value.skipped


async def test_invalid_thumbnail_in_pyodide():
    with pytest.raises(ThumbnailGenerationError) as exc:
        await PillowThumbnailGenerator().generate(b"broken", "image/jpeg", "photo.jpg")
    assert exc.value.reason == "generation_failed"
    assert not exc.value.skipped
