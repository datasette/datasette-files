# Permissions

Grant `files-create-folder` to actors with an ID so they can create their own folders, including My Files. You can also allow someone to upload to a particular folder without granting them permission to create folders. Server installations require a [persistent internal database](storage.md) configured with `--internal` for writes.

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

## Owners and grants

- A folder owner can browse, upload, view its contents and rename ordinary folders. They need additional permission to edit, delete or move someone else's contribution.
- A signed-in user who uploads into My Files or a new folder owns the new file. File owners retain their default rights to view, edit, move and delete their files across moves. `uploaded_by` records the original uploader. Migrated folders retain the legacy ownership rules described below.
- Uploads without an actor ID require an explicit destination and permission to add files there. They have no implicit owner.
- My Files is private by default. A global `files-view` grant also covers personal files, even when the folder itself is hidden. Knowing a file ID or seeing it in a table gives no additional access.

In this `datasette.yaml` example, Alice can create folders, Bob can browse and contribute to one folder, and Carol can view a single file. Open the folder and copy the `folder_id` query parameter from its URL. Get the file ID from the file detail page.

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

Grant both `files-view-folder` and `files-view` to let someone browse a folder and see its files. A file action under `folder_permissions` applies while a file belongs to that folder. A grant under `file_permissions` follows the file if it moves. Carol can open the file without seeing its folder name or the other files.

Moving a selection requires `files-view` and `files-move` on every selected file, plus `files-view-folder` and `files-add-to-folder` on the destination. If any check fails, all files stay where they are.

An explicit `false` denies the action at that scope. A file-specific rule takes precedence over a folder rule, so a folder-level denial alone does not revoke the file owner's rights. An actor who does not match an allow rule can still receive access through other grants.

## Adding files to a table

The table action requires a writable table, access to the database and table, `insert-row`, and either a file you can view or somewhere you can upload. The saved file column must still have the `file` type. Sharing defaults gives no additional access to files or folders.

## Upgrading from source permissions

Back up the internal database before upgrading. On startup, Files assigns existing files to an ordinary folder per legacy source. File IDs, links, storage paths and uploader history stay unchanged. Existing files have no new owner. The experimental `file-ownership` schema requires a separate migration.

Existing `permissions` rules for `files-browse`, `files-upload`, `files-edit` and `files-delete` apply to the corresponding legacy folders. Browse grants folder and file viewing, and upload grants permission to add files. These rules do not automatically cover new personal folders that happen to use the same storage.

When switching a migrated folder to `folder_permissions`, remove conflicting legacy rules. An old denial can still block a new grant.

Uploads into a mapped legacy folder use its original storage source and keep the old ownership rules, regardless of the upload URL. The source-specific upload URL still targets that folder when `folder_id` is omitted.

For files with an `uploaded_by` ID and no owner, enable either or both of these options in `datasette.yaml` to let uploaders edit or delete their files.

```yaml
plugins:
  datasette-files:
    owners_can_edit: true
    owners_can_delete: true
```

### Restricted API tokens

Reissue restricted API tokens that use `files-browse` (`fb`) or `files-upload` (`fu`). Include `files-view-folder` and `files-view` for browsing, and `files-add-to-folder` for uploads. Include `files-create-folder` if the token needs to create a personal folder.

Reissue tokens that scope `files-edit` (`fe`) or `files-delete` (`fd`) to a source. These actions now apply to files, with the folder ID as the parent and file ID as the child. Replace source-specific restrictions with the appropriate folder or file scope.
