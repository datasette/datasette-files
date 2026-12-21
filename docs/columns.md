# Table cell integration

`datasette-files` uses Datasette's [column type system](https://docs.datasette.io/en/latest/configuration.html#column-types) to decide which columns should be treated as files.

In table and row views, the `<datasette-file>` web component renders a `df-…` ID as a filename, content type and thumbnail for users who can view the file. Pillow handles common raster images. Plugins can add [thumbnail generators](plugin-hooks.md#register_thumbnail_generators) for other formats. Files without a thumbnail display an SVG file-type icon.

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

Store a `df-…` ID from the [upload endpoint](http-api.md#uploading-files) in a column with the `file` type to render it as a file link. Other columns display the raw ID.

## Shared column mappings

The most recent import that inserts at least one row sets the default mappings for everyone who can add files to that table. Files remembers field and column names, including custom column names. Constants need fresh values and external services need fresh consent. A preview, a failed insert or a batch that skips every file leaves the defaults unchanged. When no mapping has been saved, Files suggests matching built-in column names. **Start over** clears the optional suggestions for the current dialog.

The internal database stores one row per database and table in `datasette_files_row_mappings`. When upgrading from the per-user schema, Files keeps the entry with the highest rowid for each table. The previous schema recorded no update times, so this uses insertion order to resolve conflicts.

Multiple plugins can process the same file. The built-in EXIF reader runs locally. Other plugins can supply additional fields and contribute descriptions, tags or transcriptions to search without overwriting your own search text. See [Writing metadata extractors](metadata.md) for an example, limits, caching and external service settings.

See [Creating rows through the API](http-api.md#creating-rows-through-the-api) for request examples and [Permissions](permissions.md#adding-files-to-a-table) for the access checks.
