# datasette-files

[![PyPI](https://img.shields.io/pypi/v/datasette-files.svg)](https://pypi.org/project/datasette-files/)
[![Changelog](https://img.shields.io/github/v/release/datasette/datasette-files?include_prereleases&label=changelog)](https://github.com/datasette/datasette-files/releases)
[![Tests](https://github.com/datasette/datasette-files/actions/workflows/test.yml/badge.svg)](https://github.com/datasette/datasette-files/actions/workflows/test.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/datasette/datasette-files/blob/main/LICENSE)

Upload, search and organize files in Datasette. Attach a photograph to a database row, import a CSV as a table, or let another plugin store and retrieve an attachment by its file ID.

## Installation

Install this plugin in the same environment as Datasette.

```bash
datasette install datasette-files
```

**Always start Datasette with a persistent internal database.** If you already use `--internal`, keep using the same file. Otherwise, start with this command.

```bash
datasette --internal internal.db --root
```

Datasette Files keeps your folders and file catalog in that database. By default it stores the uploaded files there too. Even if you store files on disk or in S3, you still need the catalog. Without `--internal`, Datasette runs with file uploads and other Files writes disabled.

## Usage

Choose **Manage files** from the app menu. Drag files into the upload area or click **browse**, then click **Upload**. Files go into **My Files** by default.

Use **New folder** to organize your files. Select files in a folder, search results or an upload batch and click **Move to folder**. You can also move a single file from its page.

To attach a file to a row, set a text column’s type to **file** using the column menu. When you add or edit a row, click **Choose file** to upload a file or pick one you already have.

To import a CSV, open the file and choose **File actions → Import as table**.

### Create a row for each file

Try this with a writable database, for example:

```bash
datasette --internal internal.db --root --create birds.db
```

1. Upload a batch of photos or select files from a folder or search.
2. Click **Create rows** and choose an existing table or create a new one.
3. Pick the details to include, such as the filename, date taken or GPS coordinates. Anyone who can read the table can see these values, even if the photos are private.
4. Preview the rows and click **Create**. Duplicate files are skipped by default.

Next time, choose **Table actions → Add files to this table**. Drop in more photos, click **Upload**, then **Add to table**. Everyone adding files to that table shares the last saved column mappings.

## More information

- [Storage and backups](docs/storage.md)
- [Permissions and upgrading](docs/permissions.md)
- [File columns and saved mappings](docs/columns.md)
- [HTTP API](docs/http-api.md) and [Python API](docs/python-api.md)
- [Plugin hooks](docs/plugin-hooks.md) and [metadata extractors](docs/metadata.md)

## Development

Run the tests from the repository root.

```bash
uv run pytest
```

Start a development server with automatic reloads and a filesystem source in `dev-files`.

```bash
./dev-server.sh
```
