# datasette-files

[![PyPI](https://img.shields.io/pypi/v/datasette-files.svg)](https://pypi.org/project/datasette-files/)
[![Changelog](https://img.shields.io/github/v/release/datasette/datasette-files?include_prereleases&label=changelog)](https://github.com/datasette/datasette-files/releases)
[![Tests](https://github.com/datasette/datasette-files/actions/workflows/test.yml/badge.svg)](https://github.com/datasette/datasette-files/actions/workflows/test.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/datasette/datasette-files/blob/main/LICENSE)

Upload, search and organize files in Datasette. Attach a photograph to a database row, import a CSV as a table, or let another plugin store and retrieve an attachment by its file ID.

## Quick start

Run this command from a checkout of the repository.

```bash
uv run datasette --internal internal.db --root
```

Follow the one-time sign-in link printed in the terminal. Choose **Manage files** from the app menu in the top right of any page or open `/-/files`. Drop a file into **My Files** and click **Upload**. To try importing a CSV, add `--create birds.db` to the command so you have a writable target database.

**Keep using the same `--internal` database when you restart.** By default, this plugin stores the file catalog and the uploaded bytes in that database. If you omit `--internal`, Datasette normally uses a temporary database and uploads disappear when it stops. With external storage, the bytes can survive but the catalog and file references disappear.

To install a published version into an existing Datasette environment, use `datasette install datasette-files`. This guide describes the code in this checkout.

## Using folders

Each file belongs to one folder. **All files** shows everything you can view. **My Files** is your personal folder, created on first use if you can create folders. Uploads go there by default, or to the folder selected in **Upload to**.

Use **New folder** to create a folder. Open a folder to see its `folder_id` in the URL. You can rename ordinary folders through the API without changing their IDs. Folders cannot be nested, and My Files cannot be renamed.

Open a file and choose **Move to folder** to change its location. Anyone relying on access through the old folder can lose access, and people with permission to view files in the new folder can gain it. The file keeps its `df-…` ID, URLs, owner and storage location. Links from table rows keep working for users who can still view the file.

## Create a row for each file

Try this with a writable database, for example `uv run datasette --internal internal.db --root --create birds.db`. Upload several photos together. When the upload finishes, **Files in this upload** opens with the batch selected. You can return to it from any of those files. For an existing library, open a folder and search for `jpeg`. Select individual files, Shift-click to select or clear a range on the page, or choose all matching files across pages. You can uncheck individual results after selecting all.

1. Choose **Create rows…** to take a snapshot of the selection, up to 10,000 files.
2. Choose the database and an existing table or **New table…**. New tables get an integer primary key called `id`. Choose a file column, or add one if you have permission. It stores a file ID and uses Datasette’s `file` type so the table can show thumbnails and link back to the files.
3. Choose **Add field…** to include values such as the filename, byte size, image dimensions, date taken, latitude and longitude. Choose **Add constant** to put the same value in every row. Check who can read the table before copying sensitive values such as GPS coordinates.
4. Choose **Preview** to check the counts and inspect up to five files. Missing metadata appears as NULL. Confirm to insert the rows, then choose **View table**.

**Skip duplicate files** is on by default. Files compares SHA-256 hashes within the selection and against files you can view that are already referenced in the chosen column. The first selected copy wins. If a file lacks a usable SHA-256 hash, only its exact file ID matches. Turning off this option allows repeat references. Neither option removes any uploaded bytes or overwrites existing rows.

The most recent import that inserts at least one row sets the default mappings for everyone who can add files to that table. Files remembers field and column names, including custom column names. Constants need fresh values and external services need fresh consent. A preview, a failed insert or a batch that skips every file leaves the defaults unchanged. When no mapping has been saved, Files suggests matching built-in column names. **Start over** clears the optional suggestions for the current dialog.

On a table with a saved mapping, open **Table actions → Add files to this table**. Drop files into the dialog or use **browse** to select them. Choose **Upload**, then **Add to table** to apply the saved mappings immediately. The table refreshes and shows how many rows were added and how many duplicates were skipped. Closing the dialog after uploading leaves those files in their folder without creating rows.

Use **Review mappings** after upload to edit the defaults or preview the rows first. For files you already uploaded, use **Choose existing files**, select files in the library and choose **Create rows…**. The destination stays fixed as you browse folders and search.

The table action requires a writable table, access to the database and table, `insert-row`, and either a file you can view or somewhere you can upload. The saved file column must still have the `file` type. Sharing defaults gives no additional access to files or folders.

The internal database stores one row per database and table in `datasette_files_row_mappings`. When upgrading from the per-user schema, Files keeps the entry with the highest rowid for each table. The previous schema recorded no update times, so this uses insertion order to resolve conflicts.

Multiple plugins can process the same file. The built-in EXIF reader runs locally. Other plugins can supply additional fields and contribute descriptions, tags or transcriptions to search without overwriting your own search text. See [Writing metadata extractors](docs/metadata.md) for an example, limits, caching and external service settings.

## Storage

A **folder** organizes files and controls inherited permissions. A **source** tells Datasette where to store the bytes. A folder can contain files from multiple sources, and one source can store files from many folders.

### Default SQLite storage

With no sources configured, Files registers a built-in `sqlite` source called `internal`. If that name is already in use, Files chooses a distinct name such as `internal-2` and remembers it. No storage directory or extra plugin is required.

SQLite stores original bytes in `datasette_files_blobs`, separate from the searchable metadata. Completing an upload commits the bytes and catalog entry together. The default limit is 100 MiB per file. A backup of the persistent internal database includes all files stored there. Back up any external storage separately.

### Configuring sources

To send new files to disk, add this to `datasette.yaml` and restart with `--config datasette.yaml` alongside the same `--internal` option.

```yaml
plugins:
  datasette-files:
    sources:
      disk:
        storage: filesystem
        config:
          root: /data/uploads
```

Files creates the directory if necessary. Existing SQLite uploads remain readable. Changing the default only affects new uploads. Keep each external source configured while you need the files it holds. Use a new source name when changing storage locations.

You can explicitly configure `sqlite` alongside `filesystem` and plugin backends such as [datasette-files-s3](https://github.com/datasette/datasette-files-s3). This example sends uploads to disk by default. API clients can also select the internal SQLite source with a 10 MiB limit.

```yaml
plugins:
  datasette-files:
    default_source: disk
    sources:
      disk:
        storage: filesystem
        config:
          root: /data/uploads
      internal:
        storage: sqlite
        config:
          max_file_size: 10485760
```

With one writable source, Files selects it automatically. With several, set `default_source` or choose a source for each upload. If every configured source is read-only, uploads are disabled. An invalid or read-only `default_source` causes a startup error.

The operator configures the available storage. For new folders, uploaders can request any configured writable source via the API, even when a default is set. Only configure writable destinations that these uploaders should be able to use.

## Permissions

The quick start uses Datasette's root actor. For other users, grant `files-create-folder` to actors with an ID so they can create their own folders, including My Files. You can also allow someone to upload to a particular folder without granting them permission to create folders.

| Action | Scope | What it allows |
| --- | --- | --- |
| `files-create-folder` | Instance | Create personal and named folders |
| `files-view-folder` | Folder | Discover the folder and open its filtered listing |
| `files-manage-folder` | Folder | Rename an ordinary folder |
| `files-add-to-folder` | Folder | Upload into the folder or move a file into it |
| `files-view` | File | See metadata, previews, thumbnails and content |
| `files-edit` | File | Edit search text |
| `files-delete` | File | Delete the file if the backend supports deletion |
| `files-move` | File | Move a visible file into a folder you can add to |

### Owners and grants

- A folder owner can browse, upload, view its contents and rename ordinary folders. They need additional permission to edit, delete or move someone else's contribution.
- A signed-in user who uploads into My Files or a new folder owns the new file. File owners retain their default rights to view, edit, move and delete their files across moves. `uploaded_by` records the original uploader. Migrated folders retain the legacy ownership rules described below.
- Uploads without an actor ID require an explicit destination and permission to add files there. They have no implicit owner.
- My Files is visible only to its owner by default. Root access, broader grants and Datasette restrictions still apply. Knowing a file ID or seeing it in a table gives no additional access.

In this `datasette.yaml` example, Alice can create folders, Bob can browse and contribute to one folder, and Carol can view a single file. Substitute the folder ID from the folder URL and the file ID from the file detail page.

```yaml
permissions:
  files-create-folder: {id: alice}
plugins:
  datasette-files:
    folder_permissions:
      folder-01m7b7jm6h7255c3sp7eea58cs:
        files-view-folder: {id: bob}
        files-view: {id: bob}
        files-add-to-folder: {id: bob}
    file_permissions:
      df-01j5a3b4c5d6e7f8g9h0jkmnpq:
        files-view: {id: carol}
```

Grant both `files-view-folder` and `files-view` to let someone browse a folder and see all its files. A file action under `folder_permissions` applies while a file belongs to that folder. A grant under `file_permissions` follows the file if it moves. Carol can open the file without seeing its folder name or the other files. An explicit `false` denies the action at that scope. An actor who does not match an allow rule can still receive access through other grants.

### Upgrading from source permissions

Back up the internal database before upgrading. On startup, Files assigns existing files to an ordinary folder per legacy source. File IDs, links, storage paths and uploader history stay unchanged. Existing files have no new owner. The experimental `file-ownership` schema requires a separate migration.

Existing `permissions` rules for `files-browse`, `files-upload`, `files-edit` and `files-delete` apply to the corresponding legacy folders. Browse grants folder and file viewing, and upload grants permission to add files. These rules do not automatically cover new personal folders that happen to use the same storage.

When switching a migrated folder to `folder_permissions`, remove conflicting legacy rules. An old denial can still block a new grant. Reissue restricted API tokens that use `files-browse` (`fb`) or `files-upload` (`fu`). Include `files-view-folder` and `files-view` for browsing, and `files-add-to-folder` for uploads. Include `files-create-folder` if the token needs to create a personal folder.

Uploads into a mapped legacy folder use its original storage source and keep the old ownership rules, regardless of the upload URL. The source-specific upload URL still targets that folder when `folder_id` is omitted. The plugin options `owners_can_edit: true` and `owners_can_delete: true` grant uploaders the corresponding rights on files with an `uploaded_by` ID and no owner.

## HTTP API

### Folders and moves

`GET /-/files/folders.json` returns visible folders with IDs, names, file counts and flags including `is_personal`, `can_upload` and `can_manage`. The response also includes `personal_folder_id`, `can_create`, `default_source`, `upload_sources` and any storage warning.

Send JSON to these endpoints. For a move, fetch `/-/files/{file_id}.json` and pass its current `folder_id` as `expected_folder_id`. If the folder is hidden and you can move the file, pass the opaque `expected_folder_id` value returned in the metadata instead. If the file moved since you fetched it, the server returns `409 Conflict`. Refresh the file before retrying.

| POST endpoint | Example body |
| --- | --- |
| `/-/files/folders/-/create` | `{"name": "Bird sightings"}` |
| `/-/files/folders/{folder_id}/-/rename` | `{"name": "Coastal birds"}` |
| `/-/files/{file_id}/-/move` | `{"folder_id": "folder-…destination", "expected_folder_id": "folder-…current"}` |

### Uploading files

The browser and file picker use a three-step upload. Use the same actor and Datasette instance for all three requests. Upload tokens expire after one hour. Files rechecks permission before publishing the file.

1. **Prepare** with `POST /-/files/upload/-/prepare`. Send a JSON object with `filename` and optional `content_type`, `size` in bytes, `folder_id` and `source_slug`. Omit the folder and source to use My Files and the default storage.
2. **Upload** to the returned `upload_url` using `upload_method` and `upload_headers`. Send the fields in `upload_fields` and a `file` part as multipart form data.
3. **Complete** with a JSON POST to `complete_url` containing `upload_token`. A successful response has status `201` and a `file` object with the ID, metadata, `url`, `download_url` and `thumbnail_url`.

To group files, generate a random 32-character lowercase hexadecimal `batch_key` and send it with each prepare request in one upload operation. The completion responses include the same `file.batch_id`. Open `/-/files/search?batch_id=…` to view those files. A batch link respects file permissions.

This example uses `curl`, `jq` and a local `photo.jpg`. Set `TOKEN` to a Datasette API token for an actor with upload access.

```bash
base=http://127.0.0.1:8001
auth="Authorization: Bearer $TOKEN"
prepared=$(curl -fsS -H "$auth" "$base/-/files/upload/-/prepare" \
  --json '{"filename": "photo.jpg", "content_type": "image/jpeg"}')
token=$(echo "$prepared" | jq -r .upload_token)
upload=$(echo "$prepared" | jq -r .upload_url)
complete=$(echo "$prepared" | jq -r .complete_url)
curl -fsS -H "$auth" "$base$upload" -F "upload_token=$token" -F "file=@photo.jpg"
curl -fsS -H "$auth" "$base$complete" --json "$(echo "$prepared" | jq '{upload_token}')"
```

### Deleting files

Send `POST /-/files/{file_id}/-/delete` with an empty JSON object. This requires `files-delete` and a storage backend that supports deletion.

### Updating file metadata

Send `POST /-/files/{file_id}/-/update` with a JSON body such as `{"update": {"search_text": "Annual report 2025"}}`. This requires `files-edit`. Only `search_text` can be updated through this endpoint.

### Viewing files

Each file has an HTML info page at `/-/files/{file_id}` with metadata, an image preview when applicable and a download link. Use `/-/files/{file_id}.json` for metadata or `/-/files/{file_id}/download` for the content. File metadata omits the folder ID and name when the actor cannot browse the folder.

### Finding references

**Referenced by** loads separately from the file page. It looks for the current file ID in columns assigned the `file` type, across tables the viewer can access. Each table shows up to ten matching references. Follow a row's primary key and label to open it, or choose **View all** to open the filtered table. A table with multiple file columns shows the matching column in parentheses. A row that uses the same file twice has two references.

`GET /-/files/{file_id}/references.json` returns `tables` and an `incomplete` flag. Each table has `references` and a `more` list of filtered links for columns with additional matches. The lookup allows up to 50 ms per column and 500 ms overall. If a scan times out, results found so far remain visible and the page offers a retry. Indexing a frequently searched file column can help on large tables.

### Searching files

Visit `/-/files/search` to search visible filenames, content types and search text, or paste an exact file ID. Add descriptions, tags or transcriptions to `search_text` to make a file easier to find.

The JSON API at `/-/files/search.json?q=heron` accepts optional `folder_id`, `source` and `batch_id` filters. For the next page, send the response's `next` value as the `_next` query parameter with the same filters.

### Creating rows through the API

Send JSON to `POST /-/files/rows/-/prepare` with `{"selection":{"ids":["df-…"]}}` or `{"selection":{"all":true,"folder_id":"folder-…","q":"jpeg","exclude_ids":[]}}`. The latter accepts the same filters as search. The response includes the matching `ids`, available `fields` and writable `destinations` with suggested mappings.

Send a request like this to `POST /-/files/rows/-/preview`, substituting the IDs from prepare. To save the rows, send the same body to `POST /-/files/rows/-/create`. Files checks permissions and duplicates again when saving. Preview can populate the metadata cache and search index, but leaves the destination table untouched.

```json
{
  "ids": ["df-…"],
  "target": {"database": "birds", "table": "photos", "new": true},
  "mappings": [
    {"key": "file_id", "column": "photo"},
    {"key": "filename", "column": "original_name"},
    {"key": "exif_datetime_original", "column": "taken_at"},
    {"key": "constant", "column": "project", "value": "Shorebirds"}
  ],
  "skip_duplicates": true
}
```

The browser calls `POST /-/files/rows/-/metadata` with `{"ids":["df-…"],"keys":["exif_datetime_original"]}` for groups of up to 20 files to show progress. After extracting metadata, send `"cache_only": true` with create to avoid retrying any failed extractors. Check the response’s `warnings` list. Schema changes and row inserts share a transaction in the destination database. Registration of a new file column and saving the mappings happen separately in the internal database after the insert succeeds.

For a table with saved mappings, send `{"target":{"database":"demo","table":"birds","new":false}}` to `POST /-/files/rows/-/mapping`. This returns the saved `mappings` and a list of `external` extractor names. Send the same `target`, the returned `mappings` and the uploaded file `ids` to `POST /-/files/rows/-/add`. Supply a fresh `value` for each constant and set `external` to `true` only with the user's consent. This operation skips duplicates, rejects changed mappings and cannot create tables or columns.

### Batch metadata

Fetch several files with `GET /-/files/batch.json?id=df-…&id=df-…`. The response contains a `files` object keyed by ID and omits files the actor cannot view. The table cell component uses it to load file information in batches.

### Listing sources

`GET /-/files/sources.json` returns source names (`slug`), storage types and capabilities such as `can_upload` and `can_delete`. Folder and file permissions determine which actions a particular actor can perform.

## Table cell integration

`datasette-files` uses Datasette's [column type system](https://docs.datasette.io/en/latest/configuration.html#column-types) to decide which columns should be treated as files.

In table and row views, the `<datasette-file>` web component renders a `df-…` ID as a filename, content type and thumbnail for users who can view the file. Pillow handles common raster images. Plugins can add thumbnail generators for other formats. Files without a thumbnail display an SVG file-type icon.

The `file` column type is intended for `TEXT` columns. This example configures the `attachment` column in `datasette.yaml`.

```yaml
databases:
  mydb:
    tables:
      mytable:
        column_types:
          attachment: file
```

You can also assign the `file` type at runtime from the column's **Column actions** menu on the table page. This requires the `set-column-type` permission.

Once a column is assigned the `file` type, store a `df-...` ID returned from the upload endpoint in that column and it will render as a file link automatically. If the column is not assigned the `file` type, Datasette will show the raw `df-...` text instead.

## Endpoint reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/-/files` | All visible files, optionally filtered by `folder_id` |
| `GET` | `/-/files/folders.json` | Visible folders, allowed actions and upload destinations |
| `POST` | `/-/files/folders/-/create` | Create a folder |
| `POST` | `/-/files/folders/{folder_id}/-/rename` | Rename an ordinary folder |
| `POST` | `/-/files/{file_id}/-/move` | Move a file |
| `GET` | `/-/files/source/{source_slug}` | Legacy source listing (HTML) |
| `GET` | `/-/files/search` | Search files (HTML) |
| `GET` | `/-/files/search.json?q=&folder_id=&source=&_next=` | Search files with keyset pagination (JSON) |
| `GET` | `/-/files/sources.json` | List storage sources and capabilities |
| `GET` | `/-/files/batch.json?id=df-...&id=df-...` | Bulk file metadata |
| `GET` | `/-/files/upload/{source_slug}` | Legacy upload page (HTML) |
| `POST` | `/-/files/upload/-/prepare` | Prepare an upload to My Files or another folder |
| `POST` | `/-/files/upload/{source_slug}/-/prepare` | Prepare an upload to a specific source |
| `POST` | `/-/files/upload/{source_slug}/-/upload` | Upload file content |
| `POST` | `/-/files/upload/{source_slug}/-/complete` | Complete upload (register file) |
| `POST` | `/-/files/rows/-/prepare` | Resolve selected files, fields, tables and mappings |
| `POST` | `/-/files/rows/-/mapping` | Read the saved mappings for one writable table |
| `POST` | `/-/files/rows/-/add` | Add files using the table's saved mappings |
| `POST` | `/-/files/rows/-/preview` | Check mappings, preview rows and count duplicates |
| `POST` | `/-/files/rows/-/metadata` | Extract and cache selected metadata fields |
| `POST` | `/-/files/rows/-/create` | Insert the rows into a new or existing table |
| `POST` | `/-/files/{file_id}/-/delete` | Delete a file |
| `POST` | `/-/files/{file_id}/-/update` | Update file metadata |
| `GET` | `/-/files/{file_id}` | File info page (HTML) |
| `GET` | `/-/files/{file_id}.json` | File metadata (JSON) |
| `GET` | `/-/files/{file_id}/references.json` | Visible rows referencing this file, grouped by table (JSON) |
| `GET` | `/-/files/{file_id}/thumbnail` | Generated thumbnail or SVG file-type icon |
| `GET` | `/-/files/{file_id}/download` | Download file content |
| `GET` | `/-/files/import/{file_id}` | CSV or TSV import preview page |
| `POST` | `/-/files/import/{file_id}` | Start CSV or TSV import job |
| `GET` | `/-/files/import/{file_id}/{import_id}` | Import progress page (HTML) |
| `GET` | `/-/files/import/{file_id}/{import_id}.json` | Import progress (JSON) |

## Python API

### Create or retrieve files for a user

Use `create_file()` and `get_file_for_actor()` when writing a plugin that handles a user's files. Pass the actor for the current request. Store the file ID in your own records and call `get_file_for_actor()` again when the user opens an attachment, since its permissions may have changed.

```python
from datasette import NotFound


async def save_note(datasette, request, text):
    from datasette_files import create_file

    async def chunks():
        yield text.encode("utf-8")

    file = await create_file(
        datasette,
        actor=request.actor,
        filename="note.txt",
        content_type="text/plain",
        stream=chunks(),
    )
    return file.id


async def read_note(datasette, request, file_id):
    from datasette_files import get_file_for_actor

    file = await get_file_for_actor(datasette, actor=request.actor, file_id=file_id)
    if file is None:
        raise NotFound("File not found")
    return (await file.read()).decode("utf-8")
```

`create_file()` accepts an async iterable of byte chunks and returns a `File`. You can supply `folder_id` and `source_slug` explicitly. It uses the same permissions, defaults and size limits as the browser. The default `content_type` is `application/octet-stream`.

`get_file_for_actor()` returns `None` if the file is missing, its source is unavailable or the actor cannot view it.

### `get_file(datasette, file_id)`

**This low-level lookup bypasses permission checks.** Use it only for trusted internal code that handles its own authorization. It returns a `File` or `None` if the file or source is unavailable.

### File attributes

| Attribute | Type | Description |
|-----------|------|-------------|
| `id` | `str` | The file ID |
| `filename` | `str` | Original filename |
| `content_type` | `str` | MIME type |
| `size` | `int` | File size in bytes |
| `folder_id` | `str` or `None` | Folder ID or `None` when the actor cannot browse the folder |
| `source_slug` | `str` | Storage source holding the bytes |
| `owner_id` | `str` or `None` | Actor ID of the file owner |
| `uploaded_by` | `str` or `None` | Actor ID of the uploader |
| `created_at` | `datetime` | UTC timezone-aware datetime of upload |
| `metadata` | `dict` | Arbitrary metadata dict |

### `file.read(max_bytes=None)`

Read file content as bytes. Pass `max_bytes` to limit how much is read — useful to avoid loading very large files into memory.

```python
# Read the entire file
content = await file.read()

# Read at most 1MB
content = await file.read(max_bytes=1_000_000)
```

### `file.open()`

Open the file for streaming reads. Returns an async context manager that yields an async iterator of bytes chunks. Use this for large files where you want to avoid loading the entire content into memory.

```python
async with file.open() as stream:
    async for chunk in stream:
        process(chunk)
```

## Plugin hook: `file_actions`

The `file_actions` hook lets plugins add custom action links to the file info page. These appear in a "File actions" dropdown menu below the filename heading.

### Hook signature

```python
def file_actions(datasette, actor, file, preview_bytes):
    ...
```

| Parameter | Description |
|-----------|-------------|
| `datasette` | The Datasette instance |
| `actor` | The current actor dict (or `None`) |
| `file` | A dict with the file's metadata: `id`, `filename`, `content_type`, `size`, `content_hash`, `source_id`, etc. |
| `preview_bytes` | The first 2048 bytes of the file content (useful for sniffing file type) |

Return one dictionary for each action link.

| Key | Required | Description |
|-----|----------|-------------|
| `href` | Yes | URL the action links to |
| `label` | Yes | Display text for the action |
| `description` | No | Short description shown below the label |

Return an empty list (or `None`) if your plugin has no actions for this file.

The hook can be a regular function or an `async` function. When someone follows an action link, the destination handler should check access with `get_file_for_actor()` before reading the file.

### Example: add a "Convert to PDF" action for text files

```python
from datasette import hookimpl

@hookimpl
def file_actions(datasette, actor, file, preview_bytes):
    if file["content_type"] and file["content_type"].startswith("text/"):
        return [
            {
                "href": f"/-/convert-pdf/{file['id']}",
                "label": "Convert to PDF",
                "description": "Convert this text file to PDF format",
            }
        ]
    return []
```

### Built-in CSV import action

Choose **File actions → Import as table** on a CSV or TSV file. The action appears for `.csv` and `.tsv` filenames and the `text/csv` and `text/tab-separated-values` content types.

The preview shows detected columns and sample rows. Choose a writable database and a new table name. Files imports the rows in the background, detects column types and displays progress.

You need `files-view` on the file and Datasette's `create-table` and `insert-row` permissions on the target database. If the table already exists, the import is rejected.

## Plugin hook: `register_files_storage_types`

datasette-files uses a plugin hook to allow other Datasette plugins to provide custom storage backends. This is how you would build plugins like `datasette-files-s3` or `datasette-files-gcs`.

### How it works

Your plugin returns a list of `Storage` subclasses. Files instantiates and configures a class for each source.

```python
from datasette import hookimpl

@hookimpl
def register_files_storage_types(datasette):
    from my_plugin.storage import S3Storage
    return [S3Storage]
```

For each source that references your storage type in `datasette.yaml`, Files follows these steps.

1. Instantiate your class (calling `S3Storage()`)
2. Call `await storage.configure(config, get_secret)` with the source's config dict
3. Use your storage instance for all file operations on that source

## Plugin hook: `register_thumbnail_generators`

datasette-files uses a second plugin hook to allow plugins to provide thumbnail generators for files. The built-in Pillow generator handles common raster image formats, and other plugins can add generators for PDFs, videos, office documents, or any other file type.

### How it works

Your plugin returns a list of thumbnail generator instances.

```python
from datasette import hookimpl

@hookimpl
def register_thumbnail_generators(datasette):
    from my_plugin.thumbnails import PdfThumbnailGenerator
    return [PdfThumbnailGenerator()]
```

After checking `files-view`, the thumbnail endpoint `/-/files/{file_id}/thumbnail` follows these steps.

1. Check the internal thumbnail cache table for an existing thumbnail
2. Ask each registered generator if it can handle the file's `content_type` and `filename`
3. Read the source file once and try matching generators in order
4. Cache the first successful thumbnail result in the internal database
5. Fall back to an SVG file-type icon if no generator returns a thumbnail

The same generation path is also attempted eagerly after uploads complete, so generators can populate the cache before the first thumbnail request.

### Thumbnail resource safety

Thumbnail work has limits separate from the upload size limit. These defaults are designed for small instances, including machines with 256 MB of RAM.

```yaml
plugins:
  datasette-files:
    thumbnail_max_source_bytes: 10485760       # 10 MB
    thumbnail_max_pixels: 15000000             # 15 megapixels
    thumbnail_concurrency: 1
    thumbnail_timeout_seconds: 10
    thumbnail_process_memory_limit_bytes: 134217728  # 128 MB
    thumbnail_eager: true
    sources:
      my-files:
        storage: filesystem
        config:
          root: /data/uploads
```

| Setting | Default | Description |
|---------|---------|-------------|
| `thumbnail_max_source_bytes` | 10 MB | Skip generation before reading a larger source file |
| `thumbnail_max_pixels` | 15,000,000 | Built-in generator only: reject raster images whose decoded width × height is larger |
| `thumbnail_concurrency` | 1 | Maximum number of files being read and rendered concurrently |
| `thumbnail_timeout_seconds` | 10 | Per-generator timeout, including the built-in worker |
| `thumbnail_process_memory_limit_bytes` | 128 MB | Built-in generator only: address-space limit for the Pillow subprocess on Linux |
| `thumbnail_eager` | `true` | Generate after upload. Set to `false` to wait for the first request |

For JPEG photos, including MPO images, Pillow requests a reduced resolution from the decoder before loading or rotating the image. The pixel limit applies to the dimensions the decoder selects. For example, a 6,960 × 4,640 JPEG can decode at 870 × 580 for a 200 × 200 thumbnail. The source byte limit still applies to the original file.

The byte limit, concurrency limit and timeout apply to every generator. The pixel limit, process isolation and memory limit are properties of the built-in Pillow generator. It always runs in a separate process, and on Linux that process also receives the configured operating-system memory limit (other platforms still get process isolation but not the address-space limit).

Third-party thumbnail generators run in the Datasette process and receive the full file bytes. The pixel and memory settings above apply only to the built-in generator. Generator plugins that decode untrusted formats should implement their own equivalent safeguards, such as subprocess isolation and decompression-bomb checks.

Files that exceed a limit, time out, or fail generation receive the normal SVG file-type icon. The outcome is cached so repeated page views do not repeat unsafe or expensive work. Successful and failed entries share a policy cache key. Changing resource settings or a generator version invalidates them automatically.

Policy decisions (file too large, unsupported type, over the pixel limit) stay cached until the policy changes. Failures that may be transient — storage read errors, generator crashes, and timeouts — are retried automatically after a five-minute cooldown.

The byte limit is checked against recorded metadata and enforced by a bounded storage read. Both built-in backends enforce the limit without reading the whole file. Third-party storage backends should override `read_file_limited()` to get the same guarantee when their metadata cannot be trusted.

### The `ThumbnailGenerator` base class

Both the base class and the result dataclass live in `datasette_files.base`.

```python
from datasette_files.base import ThumbnailGenerator, ThumbnailResult
```

Each generator implements two asynchronous methods.

```python
class ThumbnailGenerator(ABC):
    name: str
    version: str = "1"

    async def can_generate(self, content_type: str, filename: str) -> bool:
        ...

    async def generate(
        self,
        file_bytes: bytes,
        content_type: str,
        filename: str,
        max_width: int = 200,
        max_height: int = 200,
    ) -> Optional[ThumbnailResult]:
        ...
```

Return a `ThumbnailResult` from `generate()` or `None` to let the next generator try.

```python
@dataclass
class ThumbnailResult:
    thumb_bytes: bytes
    content_type: str
    width: int
    height: int
```

- `name` — Short identifier stored alongside generated thumbnails in the cache table
- `version` — Cache version for the generator. Increment this when output logic changes
- `can_generate(content_type, filename)` — Return `True` if this generator can handle the file
- `generate(file_bytes, content_type, filename, max_width, max_height)` — Return a `ThumbnailResult` or `None`

`generate()` may also raise `ThumbnailGenerationError(reason)` to record why generation failed. Pass `skipped=True` when the failure is a policy decision (for example a file over one of your own limits) that should stay cached until the thumbnail policy changes. Otherwise the failure is retried after the cooldown described above.

### Example: PDF thumbnail generator

```python
from datasette import hookimpl
from datasette_files.base import ThumbnailGenerator, ThumbnailResult


class PdfThumbnailGenerator(ThumbnailGenerator):
    name = "pdf-preview"

    async def can_generate(self, content_type, filename):
        return content_type == "application/pdf" or filename.lower().endswith(".pdf")

    async def generate(
        self, file_bytes, content_type, filename, max_width=200, max_height=200
    ):
        # Render the first page and return PNG or JPEG bytes
        return ThumbnailResult(
            thumb_bytes=thumbnail_bytes,
            content_type="image/png",
            width=width,
            height=height,
        )


@hookimpl
def register_thumbnail_generators(datasette):
    return [PdfThumbnailGenerator()]
```

### The `Storage` base class

Storage backends use the base class and dataclasses in `datasette_files.base`.

```python
from datasette_files.base import Storage, StorageCapabilities, FileMetadata
```

#### `StorageCapabilities`

Use this dataclass to declare what your storage backend supports.

```python
@dataclass
class StorageCapabilities:
    can_upload: bool = False
    can_delete: bool = False
    can_list: bool = False
    can_generate_signed_urls: bool = False
    requires_proxy_download: bool = False
    max_file_size: Optional[int] = None
```

- `can_upload` — The backend can receive file uploads via `receive_upload()`
- `can_delete` — The backend can delete files via `delete_file()`
- `can_list` — The backend can list files via `list_files()`
- `can_generate_signed_urls` — The backend can produce expiring download URLs via `download_url()` — if `True`, file downloads will use a 302 redirect to the signed URL instead of proxying content through Datasette
- `requires_proxy_download` — Datasette must proxy downloads for this backend, as it does for filesystem and SQLite storage
- `max_file_size` — Optional maximum file size in bytes (defaults to 100 MiB)

#### `FileMetadata`

Several storage methods return this dataclass to describe a file.

```python
@dataclass
class FileMetadata:
    path: str                              # Path within the storage backend
    filename: str                          # Human-readable filename
    content_type: Optional[str] = None     # MIME type
    content_hash: Optional[str] = None     # e.g. "sha256:abcdef..."
    size: Optional[int] = None             # Size in bytes
    width: Optional[int] = None            # Image width in pixels
    height: Optional[int] = None           # Image height in pixels
    created_at: Optional[str] = None
    metadata: dict = field(default_factory=dict)
```

#### Required methods

Each `Storage` subclass must provide a unique storage type, its capabilities and the following configuration and read methods.

**`storage_type`** — A unique class attribute that matches the `storage` value in the source configuration.

```python
storage_type = "s3"
```

**`capabilities`** (property) — Return a `StorageCapabilities` instance declaring what this backend supports.

```python
@property
def capabilities(self) -> StorageCapabilities:
    return StorageCapabilities(
        can_upload=True,
        can_delete=True,
        can_generate_signed_urls=True,
    )
```

**`configure(config, get_secret)`** — Called once at startup with the source's `config` dict from `datasette.yaml`. The current implementation passes `None` for `get_secret`.

```python
async def configure(self, config: dict, get_secret) -> None:
    self.bucket = config["bucket"]
    self.prefix = config.get("prefix", "")
    self.region = config.get("region", "us-east-1")
```

**`get_file_metadata(path)`** — Return a `FileMetadata` for the given path, or `None` if the file doesn't exist.

```python
async def get_file_metadata(self, path: str) -> Optional[FileMetadata]:
    # Check if the file exists in your backend and return its metadata
    ...
```

**`read_file(path)`** — Return the full content of a file as bytes. Raise `FileNotFoundError` if missing.

```python
async def read_file(self, path: str) -> bytes:
    # Read and return the file content
    ...
```

**`read_file_limited(path, max_bytes)`** — Return content only if it fits within `max_bytes`, raising `FileTooLarge` otherwise. Thumbnail generation uses this method. The compatibility implementation checks metadata before `read_file()`, but backends should override it with a bounded range or streaming read so incorrect metadata can never cause an unbounded allocation.

```python
from datasette_files.base import FileTooLarge

async def read_file_limited(self, path: str, max_bytes: int) -> bytes:
    content = await self.read_at_most(path, max_bytes + 1)
    if len(content) > max_bytes:
        raise FileTooLarge()
    return content
```

#### Optional methods

Override the methods for the capabilities your backend supports.

**`receive_upload(path, stream, content_type)`** — Store file content streamed as chunks. `stream` is an `AsyncIterator[bytes]` — consume it incrementally to avoid buffering the entire file in memory. Return a `FileMetadata` with at least the `content_hash` and `size` populated. Required if `can_upload` is `True`.

```python
async def receive_upload(self, path: str, stream: AsyncIterator[bytes], content_type: str) -> FileMetadata:
    # Consume stream chunks, store the file, and return metadata
    sha256 = hashlib.sha256()
    size = 0
    async for chunk in stream:
        # write chunk to storage
        sha256.update(chunk)
        size += len(chunk)
    ...
```

**`delete_file(path)`** — Delete a file. Required if `can_delete` is `True`.

**`list_files(prefix, cursor, limit)`** — List files, returning `(files, next_cursor)`. Required if `can_list` is `True`.

**`download_url(path, expires_in)`** — Return a signed/expiring download URL. Required if `can_generate_signed_urls` is `True`.

**`read_bytes(path, num_bytes)`** — Return up to `num_bytes` from the start of a file. The default implementation reads the full file with `read_file()` and slices it. Storage backends should override this to avoid downloading entire files — for example, S3 backends can use an HTTP `Range` header to fetch only the requested bytes. Used by the file info page to provide `preview_bytes` to `file_actions` hooks.

**`stream_file(path)`** — Yield file content in chunks as an async iterator. This method is used by the file download endpoint to stream files to clients without loading the entire file into memory. The default implementation reads the entire file with `read_file()` and yields it as a single chunk. Override it to yield smaller chunks for large files.

### Example S3 storage plugin

This example illustrates how to implement the storage interface for S3. It buffers uploads in memory. For a packaged backend, see [datasette-files-s3](https://github.com/datasette/datasette-files-s3).

```python
# datasette_files_s3/__init__.py
from datasette import hookimpl
from datasette_files.base import Storage, StorageCapabilities, FileMetadata
import boto3
import hashlib
from typing import Optional


class S3Storage(Storage):
    storage_type = "s3"
    capabilities = StorageCapabilities(
        can_upload=True,
        can_delete=True,
        can_list=True,
        can_generate_signed_urls=True,
        requires_proxy_download=False,
    )

    async def configure(self, config: dict, get_secret) -> None:
        self.bucket = config["bucket"]
        self.prefix = config.get("prefix", "")
        self.region = config.get("region", "us-east-1")
        self.client = boto3.client("s3", region_name=self.region)

    def _key(self, path: str) -> str:
        return f"{self.prefix}{path}" if self.prefix else path

    async def get_file_metadata(self, path: str) -> Optional[FileMetadata]:
        try:
            resp = self.client.head_object(
                Bucket=self.bucket, Key=self._key(path)
            )
            return FileMetadata(
                path=path,
                filename=path.split("/")[-1],
                content_type=resp.get("ContentType"),
                size=resp.get("ContentLength"),
            )
        except self.client.exceptions.ClientError:
            return None

    async def read_file(self, path: str) -> bytes:
        resp = self.client.get_object(
            Bucket=self.bucket, Key=self._key(path)
        )
        return resp["Body"].read()

    async def read_bytes(self, path: str, num_bytes: int = 2048) -> bytes:
        resp = self.client.get_object(
            Bucket=self.bucket,
            Key=self._key(path),
            Range=f"bytes=0-{num_bytes - 1}",
        )
        return resp["Body"].read()

    async def stream_file(self, path: str):
        resp = self.client.get_object(
            Bucket=self.bucket, Key=self._key(path)
        )
        for chunk in resp["Body"].iter_chunks(chunk_size=65536):
            yield chunk

    async def receive_upload(
        self, path: str, stream, content_type: str
    ) -> FileMetadata:
        # Collect chunks, computing hash incrementally
        chunks = []
        sha256 = hashlib.sha256()
        size = 0
        async for chunk in stream:
            chunks.append(chunk)
            sha256.update(chunk)
            size += len(chunk)
        content = b"".join(chunks)
        self.client.put_object(
            Bucket=self.bucket,
            Key=self._key(path),
            Body=content,
            ContentType=content_type,
        )
        return FileMetadata(
            path=path,
            filename=path.split("/")[-1],
            content_type=content_type,
            content_hash="sha256:" + sha256.hexdigest(),
            size=size,
        )

    async def download_url(self, path: str, expires_in: int = 300) -> str:
        return self.client.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": self._key(path)},
            ExpiresIn=expires_in,
        )

    async def delete_file(self, path: str) -> None:
        self.client.delete_object(
            Bucket=self.bucket, Key=self._key(path)
        )

    async def list_files(
        self, prefix: str = "", cursor: Optional[str] = None, limit: int = 100
    ) -> tuple[list[FileMetadata], Optional[str]]:
        kwargs = {
            "Bucket": self.bucket,
            "Prefix": self._key(prefix),
            "MaxKeys": limit,
        }
        if cursor:
            kwargs["ContinuationToken"] = cursor
        resp = self.client.list_objects_v2(**kwargs)
        files = [
            FileMetadata(
                path=obj["Key"].removeprefix(self.prefix),
                filename=obj["Key"].split("/")[-1],
                size=obj["Size"],
            )
            for obj in resp.get("Contents", [])
        ]
        next_cursor = resp.get("NextContinuationToken")
        return files, next_cursor


@hookimpl
def register_files_storage_types(datasette):
    return [S3Storage]
```

Register the plugin in `pyproject.toml`.

```toml
[project.entry-points.datasette]
files_s3 = "datasette_files_s3"
```

Set the bucket and prefix in `datasette.yaml`.

```yaml
plugins:
  datasette-files:
    sources:
      product-images:
        storage: s3
        config:
          bucket: my-photos-bucket
          prefix: "uploads/"
          region: us-west-2
```

### Built-in SQLite storage reference

Set `storage: sqlite` to store file bytes in the internal database. The only optional setting is `config.max_file_size`, a positive number of bytes with a default of 104857600 (100 MiB). Files supports uploads, deletes, bounded reads and streaming downloads. It lists files from the catalog. The SQLite backend has no signed URLs or separate backend listing API.

### Built-in filesystem storage reference

The built-in `FilesystemStorage` stores files on the local filesystem. It supports upload, delete, and listing but does not support signed URLs — file downloads are proxied through Datasette.

**Configuration options:**

| Key | Required | Description |
|-----|----------|-------------|
| `root` | Yes | Absolute path to the directory where files are stored |
| `max_file_size` | No | Maximum upload size in bytes (defaults to 100 MiB) |

Earlier releases ignored a configured `max_file_size` and always applied the 100 MiB default. The upload endpoint now rejects files that exceed the configured limit.

**Capabilities:**

| Capability | Value |
|-----------|-------|
| `can_upload` | `True` |
| `can_delete` | `True` |
| `can_list` | `True` |
| `can_generate_signed_urls` | `False` |
| `requires_proxy_download` | `True` |

## Development

From the repository root, run the tests with `uv run pytest`. For a development server with automatic reloads and a filesystem source in `dev-files`, run `./dev-server.sh`.
