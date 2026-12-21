# Extracting file metadata

Datasette Files can run several extractors on a file. Each extractor advertises a fixed set of fields, so you can choose columns before reading the first file. Selecting a field runs its extractor on supported files and reuses any cached values for the other fields it provides. Ordinary browsing and searching never invoke extractors.

## Photos

The built-in `exif` extractor runs locally, on demand. It supports JPEG, TIFF, PNG, WebP, GIF and BMP images. A photo without EXIF data still has width and height. The row creation API exposes `exif_width` and `exif_height` as `width` and `height`. Missing fields can be left NULL when creating rows.

| Key | SQLite type | Meaning |
| --- | --- | --- |
| `exif_width`, `exif_height` | INTEGER | Original pixel dimensions before orientation correction |
| `exif_datetime_original` | TEXT | Camera time, for example `2024-07-11T13:45:56-07:00`. Without a recorded offset, the value ends at the seconds. |
| `exif_latitude`, `exif_longitude` | REAL | Decimal degrees. South and west are negative. |
| `exif_make`, `exif_model`, `exif_lens_model` | TEXT | Camera manufacturer, model and lens |
| `exif_orientation` | INTEGER | EXIF orientation code from 1 to 8 |
| `exif_json` | TEXT | JSON object of recognized EXIF tags, including GPS when present. Binary data, maker notes and oversized values are omitted. |

**Check who can read the destination table.** Camera metadata can reveal precise locations, times, names and device identifiers. Values copied into a table follow that table's permissions, even if the original file later moves or is deleted. EXIF values stay out of the file search index by default.

## Writing a plugin

Implement `register_files_metadata_extractors(datasette)` to return a list of `MetadataExtractor` instances. This example indexes the first line of a text file on upload and offers it as a column named `notes_heading`.

```python
from datasette import hookimpl
from datasette_files.metadata import MetadataExtractor


async def heading(*, file_bytes, filename, content_type, actor):
    first = file_bytes.split(b"\n", 1)[0][:500]
    return {"heading": first.decode("utf-8", errors="replace").strip()}


@hookimpl
def register_files_metadata_extractors(datasette):
    return [
        MetadataExtractor(
            name="notes",
            version="1",
            fields={
                "heading": {
                    "label": "First line",
                    "type": "TEXT",
                    "description": "The first line of a plain text file.",
                },
            },
            content_types=("text/plain",),
            extract=heading,
            search_fields=("heading",),
            on_upload=True,
        ),
    ]
```

Use lowercase names starting with a letter and containing only letters, digits and underscores. Each field becomes `<extractor>_<field>`. Choose a unique prefix to avoid collisions with built-in fields and other plugins. Supported field types are `TEXT`, `INTEGER` and `REAL`. An empty `content_types` tuple accepts every file type.

The async callback receives the file bytes, filename, normalized media type and requesting actor. Return a dictionary keyed by the short field names. Missing values and `None` are omitted. For TEXT fields, a list of strings such as tags is joined with a comma and space. Only declared fields are retained. Results are shared across viewers of the same file, so never include private information specific to the requesting actor.

Add TEXT fields to `search_fields` to index their values, for example `("description", "tags")`. Files stores the combined text in `metadata_text` and preserves manually edited `search_text`. Both participate in permission-filtered file search. Only contribute text you are comfortable making available to everyone with `files-view` on the file.

## External services

Set `external=True` if the callback sends data to another service, such as a vision model. By default an external extractor runs only when explicitly selected. Running it from the row creation API requires `files-edit` as well as `files-view` and explicit confirmation with `"external": true`. An operator who wants automatic image descriptions on upload must also install a plugin that declares `on_upload=True` and list its extractor name in `datasette.yaml`.

```yaml
plugins:
  datasette-files:
    metadata_on_upload:
      - vision
```

This setting authorizes sending matching uploads to the configured service, which may incur costs. The setting alone never installs a plugin or overrides its supported media types. Local extractors with `on_upload=True` run automatically. Upload processing waits for those callbacks after the file is saved. A failed extractor leaves the upload intact and other extractors can still contribute.

## Limits and caching

Each Datasette instance processes one file at a time for metadata. Files reads at most 16 MiB per source file using a storage backend with bounded reads. Each extractor has a 30-second timeout and a 64 KiB limit on its serialized result. The EXIF reader omits the JSON field if the object would exceed 32 KiB. Failures return warnings and can be retried.

On a server, Files runs EXIF extraction and thumbnail generation in separate processes that it can stop on timeout. Datasette Lite runs both directly in its browser worker because Pyodide cannot start subprocesses. The same file size and thumbnail pixel limits apply, but a timeout cannot interrupt Pillow while it processes an image in Lite.

The internal database caches successful results by file ID, content hash, extractor name and version. Bump `version` whenever fields, search settings, model or extraction logic change. Startup discards outdated results and indexed text for removed or upgraded extractors. Deleting a file clears its cache. Moving a file between folders does not repeat extraction.
