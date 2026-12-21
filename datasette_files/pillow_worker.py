"""Pillow thumbnail generation for the server worker and Datasette Lite.

This module is an internal subprocess entry point. It accepts one JSON header line
followed by image bytes on stdin, then writes a JSON header and thumbnail bytes.
"""

import io
import json
import sys

from .base import ThumbnailGenerationError, ThumbnailResult


def _set_memory_limit(limit: int) -> None:
    # RLIMIT_AS is reliable on Linux, where small Datasette deployments commonly
    # run. macOS accounts shared mappings in ways that make this limit unusable.
    if not sys.platform.startswith("linux") or not limit:
        return
    import resource

    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))


def _respond(payload: dict, body: bytes = b"") -> None:
    sys.stdout.buffer.write(
        json.dumps(payload, separators=(",", ":")).encode("utf-8") + b"\n" + body
    )


def make_thumbnail(file_bytes, max_width, max_height, max_pixels) -> ThumbnailResult:
    try:
        from PIL import Image, ImageOps

        size = (max_width, max_height)
        image = Image.open(io.BytesIO(file_bytes))
        if image.format in ("JPEG", "MPO"):
            # Ask the JPEG decoder to downsample before exif_transpose loads
            # the pixels. Keep room for rotation and a final Lanczos resize.
            image.draft(None, (2 * max(size),) * 2)
        # draft() is a hint. Check the actual dimensions it selected.
        if image.width * image.height > max_pixels:
            raise ThumbnailGenerationError("too_many_pixels", skipped=True)
        image = ImageOps.exif_transpose(image)
        image.thumbnail(size, Image.LANCZOS)
        if image.mode in ("RGBA", "LA", "PA"):
            output_format = "PNG"
            output_content_type = "image/png"
        else:
            image = image.convert("RGB")
            output_format = "JPEG"
            output_content_type = "image/jpeg"
        output = io.BytesIO()
        image.save(output, format=output_format, quality=85)
        return ThumbnailResult(
            thumb_bytes=output.getvalue(),
            content_type=output_content_type,
            width=image.width,
            height=image.height,
        )
    except ThumbnailGenerationError:
        raise
    except MemoryError as ex:
        raise ThumbnailGenerationError("memory_limit") from ex
    except Exception as ex:
        raise ThumbnailGenerationError("generation_failed") from ex


def main() -> None:
    try:
        options = json.loads(sys.stdin.buffer.readline())
        _set_memory_limit(int(options["memory_limit_bytes"]))
        result = make_thumbnail(
            sys.stdin.buffer.read(),
            int(options["max_width"]),
            int(options["max_height"]),
            int(options["max_pixels"]),
        )
        _respond(
            {
                "ok": True,
                "content_type": result.content_type,
                "width": result.width,
                "height": result.height,
            },
            result.thumb_bytes,
        )
    except ThumbnailGenerationError as ex:
        _respond({"ok": False, "reason": ex.reason, "skipped": ex.skipped})
    except MemoryError:
        _respond({"ok": False, "reason": "memory_limit"})
    except Exception:
        _respond({"ok": False, "reason": "generation_failed"})


if __name__ == "__main__":
    main()
