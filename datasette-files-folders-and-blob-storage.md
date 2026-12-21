# Folders and default SQLite BLOB storage for Datasette Files

Draft for the next alpha · 20 December 2026 · Based on [datasette-files at 6b11e04](https://github.com/datasette/datasette-files/tree/6b11e04)

## What someone can do on day one

Install Datasette Files, sign in, and upload a photograph. It appears in **My Files**. Attach it to a row, move it into a new folder called **Bird sightings**, restart Datasette, and open the row again. The same photograph still displays. None of this requires a storage configuration, an ACL plugin, or a new Datasette core release.

Once this alpha is published, the quick start should take one command.

```sh
uvx --with datasette-files datasette --internal internal.db --root
```

Follow the one-time root link and open **Files** at `/-/files`. To try row attachments and CSV imports, also pass a writable database such as `--create birds.db`. The explicit `--internal` matters. Datasette's default internal database is temporary, even when backed by a file on disk. With the built-in storage, a backup of the persistent internal database includes both the file catalog and the original bytes.

The same defaults should work for plugins. Datasette Agent can submit a photograph for a vision model and Datasette Extract can submit a PDF for OCR. Each passes the acting user and the content to Files and gets back a stable `df-…` ID. Neither has to pick a storage backend or invent a permissions system.

## Three decisions for the alpha

| Concept | What it decides | What stays stable |
| --- | --- | --- |
| File | The identity of an upload, its metadata and who uploaded it | Its `df-…` ID, file URLs and references from database rows |
| Folder | Where the file appears and which folder permissions it inherits | The folder ID survives a rename |
| Source | Where the bytes live, such as SQLite, a filesystem directory or S3 | Changing storage leaves the file ID, folder and permissions intact |

Every file belongs to exactly one folder and uses exactly one source. A folder can contain files from several sources. A single source can hold files from many folders. Folders are flat. There are no paths to parse, nested permissions, or filesystem moves when someone reorganizes files.

Use **folder** in the interface, API and permission model. Reserve **project** for a future grouping that might include folders, queries, databases and apps.

## The user experience

1. **My Files** is the personal folder for an eligible actor with a stable ID. Show the Files link even before the first folder exists. Create the personal folder on first use, atomically so two first uploads cannot create two personal folders.
2. **New folder** creates a named folder owned by the current actor. Show only folders they can browse. Allow renaming ordinary folders. Protect the personal folder from renaming or deletion. Defer deleting nonempty folders.
3. **Upload** defaults to My Files. Uploading from inside a folder or explicitly choosing one targets that folder. The upload widget and file picker offer only destinations the actor can use. The normal upload flow asks no storage questions.
4. **Move to folder** names the destination and warns that people with access to the destination may gain access and people relying on the old folder may lose it. A move never copies the bytes.
5. **Search** spans files the actor may view, with an optional folder filter. Pasting an exact file ID into the picker works under the same rules. Show the folder name alongside the filename when the actor may see that folder.

For example, Alice uploads `heron.jpg` to My Files. Bob can see the sightings table containing its ID, but he cannot see the photograph. Alice moves it to Bird sightings, where Bob has permission to view files. The photograph now appears in the same row. Moving it back removes Bob's inherited access. If Bob also had an independent grant on the file, that grant would still apply.

## Permissions

Use Datasette's existing two-level resource model. Replace the source parent with `FileFolderResource(folder_id)`. A `FileResource` has the key `(folder_id, file_id)`. Use stable IDs in grants, never editable names. Sources remain operator configuration.

### Proposed defaults

These are the policy choices to review before implementation. The goal is a useful personal installation without committing to a separate sharing system.

- The root actor can get started immediately. On a multi-user instance, the operator can grant `files-create-folder` to additional actors with IDs. This permits personal folder creation as well as creating named folders. A user can still contribute to an explicitly authorized folder without creating one.
- A folder's creator owns it. The owner can browse, upload and view its contents by default, and rename ordinary folders. Owning a folder alone does not confer the right to delete someone else's contribution.
- An authenticated uploader initially owns the new file. Keep `uploaded_by` as immutable history and record `owner_id` separately. The file owner retains the default ability to view, edit, move and delete that file when it moves. Transferring ownership is a separate future operation.
- An upload without an actor ID requires an explicit destination and permission to upload there. It has no personal folder or implicit owner. Never pool anonymous users into a shared My Files folder. If the caller cannot use a personal folder and supplies no destination, ask for a folder instead of guessing.
- Personal folders are owner-only by default. Ordinary Datasette grants, administrator access and restrictions still apply. A broad grant can include personal files. Avoid promising privacy against an instance-wide grant in this alpha.

### Actions and enforcement

The proposed action names below keep file operations separate from folder management. Generate owner grants through `permission_resources_sql`. Let Datasette resolve the result alongside configured rules and any other permission plugins. There is no special owner bypass in a view.

| Proposed action | Resource | Effect |
| --- | --- | --- |
| `files-create-folder` | Instance | Create a folder owned by the acting user |
| `files-view-folder` | Folder | Discover the folder and open its filtered listing |
| `files-manage-folder` | Folder | Change the folder's settings or name |
| `files-add-to-folder` | Folder | Upload into the folder or receive a moved file |
| `files-view` | File | See metadata, previews, thumbnails and content |
| `files-edit`, `files-delete`, `files-move` | File | Edit metadata, delete or move, respectively |

A grant of `files-view` on a parent folder applies to its files. `files-view-folder` by itself only exposes the folder. To give Bob the browsing experience in the example, grant both actions on Bird sightings. A grant on just one file lets Bob find and open that file without revealing the folder name or its other contents. A plugin such as Datasette ACL can supply additional grants later.

Expose the stable folder ID on its settings page. This proposed `datasette.yaml` example gives Bob read access to one folder, using the same actor matching rules as Datasette. The plugin translates these rules into permission SQL.

```yaml
plugins:
  datasette-files:
    folder_permissions:
      "folder-01m7b7jm6h7255c3sp7eea58cs":
        files-view-folder: {id: bob}
        files-view: {id: bob}
```

For a move, require view and move permission on the file in its current folder and add permission on the destination. Resolve both from the server's current records. Update only `folder_id`, conditionally on the original folder still matching. Reject stale moves. Recompute inherited access immediately. A grant intended to follow the file must use its stable ID and resolve its current parent when producing permission SQL. A grant tied to the old folder stays there.

Use the same file visibility rule in HTML, JSON, batch lookup, picker, table cells, thumbnails, downloads, file actions, imports and import progress. Check before serving cached content or redirects. Filter using `allowed_resources_sql` before counting, ranking or paginating. A visible table cell containing a file ID never grants access to the file. Keep the existing target database permissions for CSV and TSV imports.

## Default storage

Provide a built-in `sqlite` storage backend bound to `datasette.get_internal_database()`. With no configured sources, register it automatically under the source slug `internal`. No YAML, storage directory or additional plugin is required.

| Situation | Destination for new uploads |
| --- | --- |
| No sources configured | The built-in SQLite source |
| One configured writable source | That source |
| Several configured writable sources | The operator's `default_source` setting. If missing, require an explicit choice instead of relying on configuration order. |
| Sources configured but none writable | Disable uploading and explain why. Existing files remain readable. |
| Explicit source or default is unavailable, invalid or read-only | Report the problem. Do not silently store the upload elsewhere. |

Switching the default applies only to new uploads. Keep the built-in source available for existing files when the operator adds another source. Preserve source identities across restarts. Never repoint a source with live files to a different backend. If an existing installation already uses the slug `internal`, preserve that source and allocate a distinct persistent slug for the built-in one if needed.

For example, this configuration sends subsequent uploads to disk while earlier SQLite files remain available in the same folders.

```yaml
plugins:
  datasette-files:
    default_source: disk
    sources:
      disk:
        storage: filesystem
        config:
          root: /data/uploads
```

If the internal database is temporary or in memory, display a warning before the first upload and log it at startup. Suggested wording for the built-in backend is “Uploads will disappear when Datasette stops. Restart with `--internal internal.db` to keep them.” With external storage, warn that the catalog and file references will be lost even if the bytes survive. Detect temporary disk databases explicitly. A path alone does not imply persistence.

## Implementation notes

### Internal database

| Table | Change |
| --- | --- |
| `datasette_files_folders` | Add stable ID, display name, nullable owner ID, personal flag and creation time. Enforce one personal folder per non-null actor ID with a partial unique index. Require an owner for personal folders. |
| `datasette_files` | Add a required indexed `folder_id` referencing the folder and a nullable `owner_id`. Keep `uploaded_by`, `source_id`, `path`, and the existing unique constraint on `(source_id, path)`. |
| `datasette_files_blobs` | Store the original bytes separately from searchable metadata. Use an integer rowid, `source_id`, `path`, a unique key on that pair and a `content BLOB NOT NULL` column. |

Keep storage objects and upload tokens scoped to the Datasette instance. Two instances in one Python process must never share a BLOB database handle or accept one another's tokens. Preserve the existing storage plugin hook and external backend interfaces.

### Upload, read and delete

Keep the existing prepare → upload → complete protocol. The proposed HTTP surface adds the following operations.

| Request | Behavior |
| --- | --- |
| `GET /-/files/folders.json` | Return visible folders with IDs, names, the personal folder marker and allowed actions for the picker. |
| `POST /-/files/folders/-/create` | Accept a name and return the newly created folder with its stable ID. |
| `POST /-/files/folders/{folder_id}/-/rename` | Accept a new name for an ordinary folder. |
| `POST /-/files/upload/-/prepare` | Accept the existing filename, content type and size fields plus optional `folder_id`. Resolve the source server-side and return upload instructions and a completion URL. |
| `POST /-/files/{file_id}/-/move` | Accept the destination `folder_id` and expected current folder ID. Return the updated file or a conflict if it moved meanwhile. |

Keep existing file URLs. Add a `folder_id` filter to search and include the folder ID in file JSON when the actor can see the folder. Bind the upload token to the instance, actor, folder, source, file ID and storage path. Recheck authorization at completion and reject expired, mismatched or already consumed tokens.

For SQLite, stage the incoming stream privately, count actual bytes, compute the existing SHA-256 content hash and enforce the existing 100 MiB default per-file limit. Avoid holding a database write transaction open while the client sends data. Publish the catalog row and BLOB together in one transaction. A practical implementation can allocate `zeroblob(size)` and copy from the staged file in chunks using `blobopen()`. Clean up abandoned staging data after failure, expiry or restart.

Support streaming downloads, bounded prefix reads for previews and strict size-limited reads for thumbnails. Listing or searching files must never load their BLOBs. A failed write must leave no visible partial file. Deleting an internally stored file removes its catalog entry, bytes and derived thumbnail records together.

### Other plugins

Expose actor-aware Python helpers for creating and retrieving files. Agent and Extract could use them like this.

```python
file = await create_file(
    datasette, actor=actor, filename="heron.jpg",
    content_type="image/jpeg", stream=chunks,
)
image = await get_file_for_actor(datasette, actor=actor, file_id=file.id)
```

Allow an explicit `folder_id` on creation. Use the same authorization, destination resolution and limits as the browser. Check access again when opening a saved attachment on behalf of a user. Keep the existing unchecked `get_file()` for trusted internal callers and document the distinction.

## Upgrading existing installations

Run an idempotent migration. Create one ordinary, operator-managed folder per legacy source and record the mapping by stable ID. Assign existing files to those folders without moving bytes or changing IDs, paths, hashes, timestamps, uploader history or table references. Backfill before enforcing the folder constraint. Preserve existing search results and rebuild the full-text index if the migration changes rowids.

Keep legacy authorization scoped to those migrated folders. Translate legacy `files-browse` into folder discovery and file viewing, and `files-upload` into permission to add to the corresponding folder. Preserve existing edit, delete and optional `owners_can_edit` and `owners_can_delete` rules. Leave `owner_id` unset for old files so the upgrade grants no new privileges. Keep legacy source-specific upload URLs working against their mapped folder when no folder is supplied. New clients use the folder-aware flow.

In particular, a previously public source must not make every new personal folder public just because the same disk or bucket stores its files. If a legacy rule cannot be translated safely, report the affected configuration before applying the migration.

## Release checks

- [ ] Start with an empty persistent internal database and no plugin configuration. Upload a photo, a PDF and a CSV. Restart and verify IDs, byte-for-byte downloads, previews, search and CSV import into a writable database.
- [ ] Create a folder, rename it and move the photo there and back. The same file ID still renders in a table. Moving it changes inherited access without writing to storage.
- [ ] Test Alice, Bob and an anonymous visitor. Verify the default folder, an explicit destination, an independent file grant, revoked access and an upload whose permission changes before completion. Check hidden files across all read paths, including cached thumbnails and search counts.
- [ ] Try simultaneous first uploads, an empty file, duplicate filenames, a file over the limit, an interrupted transfer, a failed database write and two Datasette instances in one process.
- [ ] Upgrade a source-based installation twice. Verify old identifiers, owner settings and source grants. Add disk storage, upload again and read both files from the same folder.
- [ ] Demonstrate the actor-aware API with an image and a PDF. Verify a different actor cannot fetch either by guessing or copying its ID.

## Later work

A future `datasette files migrate-storage internal disk` command should copy each object, verify size and hash, then switch its storage reference atomically. Keep the original until verification succeeds and cleanup is explicitly requested. Support dry runs, interruption and resumption. Preserve file IDs, folder membership, ownership, permissions and links. The same process should support disk to S3.

Nested folders, sharing invitations, ownership transfers, a storage administration UI and core support for private resources are outside this alpha. The first release should leave room for all of them.
