# Python API

## Create or retrieve files for a user

Start Datasette with `--internal` to use a [persistent internal database](storage.md). Without it, `create_file()` raises `datasette.Forbidden`, including when the file bytes would be stored on disk or in cloud storage.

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

## `get_file(datasette, file_id)`

**This low-level lookup bypasses permission checks.** Use it only for trusted internal code that handles its own authorization. It returns a `File` or `None` if the file or source is unavailable.

## File attributes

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

## `file.read(max_bytes=None)`

Read file content as bytes. Pass `max_bytes` to limit how much is read — useful to avoid loading very large files into memory.

```python
# Read the entire file
content = await file.read()

# Read at most 1 MB
content = await file.read(max_bytes=1_000_000)
```

## `file.open()`

Open the file for streaming reads. Returns an async context manager that yields an async iterator of byte chunks. Use this for large files where you want to avoid loading the entire content into memory.

```python
async with file.open() as stream:
    async for chunk in stream:
        process(chunk)
```
