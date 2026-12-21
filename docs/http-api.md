# HTTP API

**Server installations require a persistent internal database for writes.** Start Datasette with `--internal` as shown in [Storage](storage.md). Without it, write requests return `503 Service Unavailable`. See [Permissions](permissions.md) for the actions to grant and [Endpoint reference](#endpoint-reference) for a list of routes.

## Folders and moves

`GET /-/files/folders.json` returns visible folders with IDs, names, file counts and flags including `is_personal`, `can_upload` and `can_manage`. The response also includes `personal_folder_id`, `can_create`, `default_source`, `upload_sources` and any storage warning.

Create a folder with `POST /-/files/folders/-/create`.

```json
{"name": "Bird sightings"}
```

Rename an ordinary folder with `POST /-/files/folders/{folder_id}/-/rename`.

```json
{"name": "Coastal birds"}
```

Move a file with `POST /-/files/{file_id}/-/move`. Fetch `/-/files/{file_id}.json` and pass its current `folder_id` as `expected_folder_id`. If the folder is hidden and you can move the file, pass the opaque `expected_folder_id` value returned in the metadata instead. If the file moved since you fetched it, the server returns `409 Conflict`. Refresh the file before retrying.

```json
{"folder_id": "folder-…destination", "expected_folder_id": "folder-…current"}
```

### Moving multiple files

Send up to 10,000 file IDs to `POST /-/files/-/move/prepare`. You can also select all matches using the [same filters and exclusions as Create rows](#creating-rows-through-the-api).

```json
{"selection": {"ids": ["df-…first", "df-…second"]}}
```

The response includes the selected `ids`, a signed `snapshot`, a `sample` of up to five files and the available `destinations`. Each sample includes the file's `id`, `filename` and `has_thumbnail`, which indicates whether a generated preview is already cached. Each destination includes its `id`, `name` and the number of selected files `already_here`. Choose a destination and send its ID with the returned `ids` and `snapshot` to `POST /-/files/-/move`.

```json
{"ids": ["df-…first", "df-…second"], "snapshot": "…", "folder_id": "folder-…destination"}
```

The response counts files `moved` and those left `unchanged` because they were already in the destination. Files rechecks permissions before moving anything. If a selected file has moved or been deleted since preparation, the request returns `409 Conflict` and moves nothing. Prepare a fresh selection before retrying.

## Uploading files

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

## Deleting files

Send `POST /-/files/{file_id}/-/delete` with an empty JSON object. This requires `files-delete` and a storage backend that supports deletion.

## Updating file metadata

Send JSON to `POST /-/files/{file_id}/-/update`. This requires `files-edit`. Only `search_text` can be updated through this endpoint.

```json
{"update": {"search_text": "Annual report 2025"}}
```

## Viewing files

Each file has an HTML info page at `/-/files/{file_id}` with metadata, an image preview when applicable and a download link. Use `/-/files/{file_id}.json` for metadata or `/-/files/{file_id}/download` for the content. File metadata omits the folder ID and name when the actor cannot browse the folder.

## Finding references

**Referenced by** loads separately from the file page. It looks for the current file ID in columns assigned the `file` type, across tables the viewer can access. Each table shows up to ten matching references. Follow a row's primary key and label to open it, or choose **View all** to open the filtered table. A table with multiple file columns shows the matching column in parentheses. A row that uses the same file twice has two references.

`GET /-/files/{file_id}/references.json` returns `tables` and an `incomplete` flag. Each table has `references` and a `more` list of filtered links for columns with additional matches. The lookup allows up to 50 ms per column and 500 ms overall. If a scan times out, results found so far remain visible and the page offers a retry. Indexing a frequently searched file column can help on large tables.

## Searching files

Visit `/-/files/search` to search visible filenames, content types and search text, or paste an exact file ID. Add descriptions, tags or transcriptions to `search_text` to make a file easier to find.

The JSON API at `/-/files/search.json?q=heron` accepts optional `folder_id`, `source` and `batch_id` filters. For the next page, send the response's `next` value as the `_next` query parameter with the same filters.

## Creating rows through the API

Send JSON to `POST /-/files/rows/-/prepare` to select up to 10,000 files. The response includes the matching `ids`, available `fields` and writable `destinations` with suggested mappings. To select individual files, provide their IDs.

```json
{"selection": {"ids": ["df-…"]}}
```

To select all matching files, use the same filters as search. You can exclude individual IDs.

```json
{"selection": {"all": true, "folder_id": "folder-…", "q": "jpeg", "exclude_ids": []}}
```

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

The browser calls `POST /-/files/rows/-/metadata` for groups of up to 20 files to show progress.

```json
{"ids": ["df-…"], "keys": ["exif_datetime_original"]}
```

After extracting metadata, set `cache_only` to `true` in the create request to avoid retrying any failed extractors. Check the response’s `warnings` list. Schema changes and row inserts share a transaction in the destination database. Registration of a new file column and saving the mappings happen separately in the internal database after the insert succeeds.

### Using saved mappings

For a table with [saved mappings](columns.md#shared-column-mappings), send the target to `POST /-/files/rows/-/mapping`.

```json
{"target": {"database": "demo", "table": "birds", "new": false}}
```

This returns the saved `mappings` and a list of `external` extractor names. Send the same `target`, the returned `mappings` and the uploaded file `ids` to `POST /-/files/rows/-/add`. Supply a fresh `value` for each constant and set `external` to `true` only with the user's consent. This operation skips duplicates, rejects changed mappings and cannot create tables or columns.

## Batch metadata

Fetch several files with `GET /-/files/batch.json?id=df-…&id=df-…`. The response contains a `files` object keyed by ID and omits files the actor cannot view. The table cell component uses it to load file information in batches.

## Listing sources

`GET /-/files/sources.json` returns source names (`slug`), storage types and capabilities such as `can_upload` and `can_delete`. Folder and file permissions determine which actions a particular actor can perform.

## Endpoint reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/-/files` | All visible files, optionally filtered by `folder_id` |
| `GET` | `/-/files/folders.json` | Visible folders, allowed actions and upload destinations |
| `POST` | `/-/files/folders/-/create` | Create a folder |
| `POST` | `/-/files/folders/{folder_id}/-/rename` | Rename an ordinary folder |
| `POST` | `/-/files/{file_id}/-/move` | Move a file |
| `POST` | `/-/files/-/move/prepare` | Check a selection and list destination folders |
| `POST` | `/-/files/-/move` | Move the prepared selection in one transaction |
| `GET` | `/-/files/source/{source_slug}` | Legacy source listing (HTML) |
| `GET` | `/-/files/search` | Search files (HTML) |
| `GET` | `/-/files/search.json?q=&folder_id=&source=&batch_id=&_next=` | Search files with keyset pagination (JSON) |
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
