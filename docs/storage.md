# Storage

A **folder** organizes files and controls inherited permissions. A **source** tells Datasette where to store the bytes. A folder can contain files from multiple sources, and one source can store files from many folders.

**Server installations require a persistent internal database for writes.** Start Datasette with `--internal` and use the same database on every restart. The internal database stores the catalog and file references even when the file bytes live on disk or in cloud storage.

```bash
datasette --internal internal.db --root
```

Datasette Lite runs in Pyodide and uses a temporary catalog for the browser session.

## Default SQLite storage

With no sources configured, Files registers a built-in `sqlite` source called `internal`. If that name is already in use, Files chooses a distinct name such as `internal-2` and remembers it. No storage directory or extra plugin is required.

SQLite stores original bytes in `datasette_files_blobs`, separate from the searchable metadata. Completing an upload commits the bytes and catalog entry together. The default limit is 100 MiB per file. A backup of the persistent internal database includes all files stored there. Back up any external storage separately.

## Configuring sources

To send new files to disk, add this to `datasette.yaml`.

```yaml
plugins:
  datasette-files:
    sources:
      disk:
        storage: filesystem
        config:
          root: /data/uploads
```

Restart Datasette with the same internal database and the new configuration.

```bash
datasette --internal internal.db --config datasette.yaml --root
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

## Built-in SQLite storage reference

Set the source's `storage` option to `sqlite` to store file bytes in the internal database. The only optional setting is `config.max_file_size`, a positive number of bytes with a default of 104857600 (100 MiB). Files supports uploads, deletes, bounded reads and streaming downloads. It lists files from the catalog. The SQLite backend has no signed URLs or separate backend listing API.

## Built-in filesystem storage reference

The built-in `FilesystemStorage` stores files on the local filesystem. It supports upload, delete, and listing but does not support signed URLs — file downloads are proxied through Datasette.

Files distributes uploads across up to 256 directories named `00` through `ff`, created as needed. The directory name is the first two hex digits of the SHA-256 hash of the file ID, including its `df-` prefix. The filename starts with the ULID so two uploads with the same name can share a directory.

For example, uploading `IMG_0727.jpeg` with the ID `df-01mab542whm252593e4stj63bf` stores the file at this path under `root`.

```text
93/01mab542whm252593e4stj63bf-IMG_0727.jpeg
```

Files shortens long names on disk to fit the 255-byte filename limit, keeping the extension when possible. The catalog and downloads keep the original sanitized name. Moving a file between folders leaves its disk path unchanged.

### Filesystem configuration

| Key | Required | Description |
|-----|----------|-------------|
| `root` | Yes | Absolute path to the directory where files are stored |
| `max_file_size` | No | Maximum upload size in bytes (defaults to 100 MiB) |

Earlier releases ignored a configured `max_file_size` and always applied the 100 MiB default. The upload endpoint now rejects files that exceed the configured limit.

### Filesystem capabilities

| Capability | Value |
|-----------|-------|
| `can_upload` | `True` |
| `can_delete` | `True` |
| `can_list` | `True` |
| `can_generate_signed_urls` | `False` |
| `requires_proxy_download` | `True` |

See [Writing a storage plugin](plugin-hooks.md#register_files_storage_types) for the storage interface and an example S3 implementation.
