# Plugin hooks

- [File actions](#file_actions)
- [Metadata extractors](#register_files_metadata_extractors)
- [Storage backends](#register_files_storage_types)
- [Thumbnail generators](#register_thumbnail_generators)

## `file_actions`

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
| `file` | A dict with the file's metadata, including `id`, `filename`, `content_type`, `size`, `content_hash`, `source_id`, etc. |
| `preview_bytes` | The first 2048 bytes of the file content (useful for sniffing file type) |

Return one dictionary for each action link.

| Key | Required | Description |
|-----|----------|-------------|
| `href` | Yes | URL the action links to |
| `label` | Yes | Display text for the action |
| `description` | No | Short description shown below the label |

Return an empty list (or `None`) if your plugin has no actions for this file.

The hook can be a regular function or an `async` function. When someone follows an action link, the destination handler should check access with [`get_file_for_actor()`](python-api.md#create-or-retrieve-files-for-a-user) before reading the file.

### Adding a Convert to PDF action for text files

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

Imports require a [persistent internal database](storage.md) configured with `--internal`. You need `files-view` on the file and Datasette's `create-table` and `insert-row` permissions on the target database. If the table already exists, the import is rejected.

## `register_files_metadata_extractors`

Multiple plugins can process the same file. The built-in EXIF reader runs locally. Other plugins can supply additional fields and contribute descriptions, tags or transcriptions to search without overwriting your own search text. See [Writing metadata extractors](metadata.md) for an example, limits, caching and external service settings.

## `register_files_storage_types`

Use this hook to register a custom storage backend, such as S3 or Google Cloud Storage. Files requires a persistent internal database for writes, even with an external backend. See [Storage](storage.md) for source configuration and the built-in backends.

Your plugin returns a list of `Storage` subclasses. Files instantiates and configures a class for each source.

```python
from datasette import hookimpl

@hookimpl
def register_files_storage_types(datasette):
    from my_plugin.storage import S3Storage
    return [S3Storage]
```

For each source that references your storage type in `datasette.yaml`, Files follows these steps.

1. Instantiate your storage class
2. Call `configure()` with the source's configuration and `get_secret`
3. Use your storage instance for all file operations on that source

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

## `register_thumbnail_generators`

Use this hook to provide thumbnail generators for files. The built-in Pillow generator handles common raster image formats, and other plugins can add generators for PDFs, videos, office documents or any other file type.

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
| `thumbnail_max_pixels` | 15,000,000 | The built-in generator rejects raster images whose decoded width × height is larger |
| `thumbnail_concurrency` | 1 | Maximum number of files being read and rendered concurrently |
| `thumbnail_timeout_seconds` | 10 | Per-generator timeout, including the built-in worker |
| `thumbnail_process_memory_limit_bytes` | 128 MB | Address-space limit for the built-in Pillow subprocess on Linux |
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

### PDF thumbnail generator example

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
