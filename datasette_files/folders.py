"""Folders, file ownership and the transition from source-based permissions."""

from datasette import Forbidden, hookimpl
from datasette.permissions import Action, PermissionSQL, Resource
from datasette.utils import actor_matches_allow
from ulid import ULID


class FileSourceResource(Resource):
    """Retained for the original source-specific actions and URLs."""

    name = "file-source"

    def __init__(self, source_slug):
        super().__init__(parent=source_slug)

    @classmethod
    async def resources_sql(cls, datasette, actor=None):
        return "SELECT slug AS parent, NULL AS child FROM datasette_files_sources"


class FileFolderResource(Resource):
    name = "file-folder"

    def __init__(self, folder_id):
        super().__init__(parent=folder_id)

    @classmethod
    async def resources_sql(cls, datasette, actor=None):
        return "SELECT id AS parent, NULL AS child FROM datasette_files_folders"


class FileResource(Resource):
    name = "file"
    parent_class = FileFolderResource

    def __init__(self, folder_id, file_id):
        super().__init__(parent=folder_id, child=file_id)

    @classmethod
    async def resources_sql(cls, datasette, actor=None):
        return "SELECT folder_id AS parent, id AS child FROM datasette_files"


FOLDER_ACTIONS = {
    "files-view-folder": "Discover a folder and browse its listing",
    "files-manage-folder": "Manage a folder",
    "files-add-to-folder": "Add files to a folder",
}
FILE_ACTIONS = {
    "files-view": "View file metadata and content",
    "files-edit": "Edit file metadata",
    "files-move": "Move a file to a different folder",
    "files-delete": "Delete a file",
}
LEGACY_ACTIONS = {
    "files-browse": ("files-browse", "files-view-folder", "files-view"),
    "files-upload": ("files-upload", "files-add-to-folder"),
    "files-edit": ("files-edit",),
    "files-delete": ("files-delete",),
}


@hookimpl
def register_actions():
    return [
        Action(name="files-create-folder", description="Create a folder"),
        *(
            Action(
                name=name, description=description, resource_class=FileFolderResource
            )
            for name, description in FOLDER_ACTIONS.items()
        ),
        *(
            Action(
                name=name,
                description=description,
                resource_class=FileResource,
                abbr={"files-edit": "fe", "files-delete": "fd"}.get(name),
            )
            for name, description in FILE_ACTIONS.items()
        ),
        Action(
            name="files-browse",
            abbr="fb",
            description="Browse a legacy source",
            resource_class=FileSourceResource,
        ),
        Action(
            name="files-upload",
            abbr="fu",
            description="Upload to a legacy source",
            resource_class=FileSourceResource,
        ),
    ]


def _folder_id():
    return "folder-" + str(ULID()).lower()


def _legacy_rules(permissions, slugs):
    """Expand the two accepted legacy settings forms into per-source rules."""
    rules = {}
    for action, block in permissions.items():
        # Datasette CLI -s permissions.files-browse 1 supplies an integer.
        if type(block) is int and block in (0, 1):
            block = bool(block)
        if isinstance(block, bool) or (
            isinstance(block, dict) and ("id" in block or "unauthenticated" in block)
        ):
            block = {slug: block for slug in slugs}
        if not isinstance(block, dict):
            raise ValueError(f"Invalid legacy permission permissions.{action}")
        for slug, allow in block.items():
            if isinstance(allow, dict) and "allow" in allow:
                allow = allow["allow"]
            if not isinstance(allow, (bool, dict)):
                raise ValueError(
                    f"Invalid legacy permission permissions.{action}.{slug}"
                )
            if slug not in slugs:
                raise ValueError(f"Unknown source for permissions.{action}.{slug}")
            rules.setdefault(slug, {})[action] = allow
    return rules


def _validate_permissions(config):
    for section, supported in (
        ("folder_permissions", FOLDER_ACTIONS | FILE_ACTIONS),
        ("file_permissions", FILE_ACTIONS),
    ):
        blocks = config.get(section, {})
        if not isinstance(blocks, dict):
            raise ValueError(f"Expected a mapping in {section}")
        for key, grants in blocks.items():
            if not isinstance(key, str) or not key or not isinstance(grants, dict):
                raise ValueError(f"Invalid {section} entry for {key!r}")
            for action, allow in grants.items():
                # In Datasette, allow=None matches everyone. A blank YAML rule
                # here should fail at startup rather than accidentally publish.
                if action not in supported or not isinstance(allow, (bool, dict)):
                    raise ValueError(f"Invalid grant {section}.{key}.{action}")


def _upgrade_files(conn):
    # Retain the original columns, constraints, indexes and triggers. In particular,
    # the external-content FTS table uses the original rowids, which can have gaps.
    schema = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='datasette_files'"
    ).fetchone()[0]
    objects = conn.execute("""
        SELECT sql FROM sqlite_master WHERE tbl_name = 'datasette_files'
        AND type IN ('index', 'trigger') AND sql IS NOT NULL
    """).fetchall()
    conn.execute(
        "CREATE TABLE datasette_files_with_folders ("
        "folder_id TEXT NOT NULL REFERENCES datasette_files_folders(id), "
        "owner_id TEXT, " + schema.partition("(")[2]
    )
    columns = ", ".join(
        '"' + row[1].replace('"', '""') + '"'
        for row in conn.execute("PRAGMA table_info(datasette_files)")
    )
    # A missing source must fail the NOT NULL constraint rather than dropping a file.
    conn.execute(f"""
        INSERT INTO datasette_files_with_folders(rowid, folder_id, owner_id, {columns})
        SELECT f.rowid, d.id, NULL, f.*
          FROM datasette_files f
          LEFT JOIN datasette_files_folders d ON d.legacy_source_id = f.source_id
    """)
    conn.execute("DROP TABLE datasette_files")
    conn.execute("ALTER TABLE datasette_files_with_folders RENAME TO datasette_files")
    for (sql,) in objects:
        conn.execute(sql)


async def migrate_folders(datasette, legacy_source_ids=()):
    """Map the pre-upgrade catalog and legacy grants to stable folder IDs once."""
    config = datasette.plugin_config("datasette-files") or {}
    _validate_permissions(config)
    permissions = (datasette.config or {}).get("permissions") or {}
    legacy = {key: permissions[key] for key in LEGACY_ACTIONS if key in permissions}
    if not legacy:
        legacy = getattr(datasette, "_files_legacy_permissions", {})

    def migrate(conn):
        # Older Datasette releases rely on sqlite3 to begin on first DML.
        # Include the preceding schema changes in the rollback as well.
        if not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")
        sources = dict(conn.execute("SELECT slug, id FROM datasette_files_sources"))
        old_ids = set(legacy_source_ids)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(datasette_files)")}
        upgrading = "folder_id" not in columns
        if upgrading:
            if "owner_id" in columns:
                raise ValueError(
                    "Cannot automatically migrate datasette_files with owner_id "
                    "but no folder_id. The experimental file-ownership schema "
                    "has different sharing rules."
                )
            # A failed first startup might already have registered the implicit
            # SQLite source. Never give it a legacy folder on the next attempt.
            old_ids.difference_update(
                row[0]
                for row in conn.execute(
                    "SELECT id FROM datasette_files_sources WHERE storage_type = 'sqlite'"
                )
            )
            old_ids.update(
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT source_id FROM datasette_files"
                )
            )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS datasette_files_folders (
                id TEXT PRIMARY KEY NOT NULL,
                name TEXT NOT NULL,
                owner_id TEXT,
                is_personal INTEGER NOT NULL DEFAULT 0 CHECK (is_personal IN (0, 1)),
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                legacy_source_id INTEGER UNIQUE REFERENCES datasette_files_sources(id),
                CHECK (is_personal = 0 OR (owner_id IS NOT NULL AND owner_id != '' AND legacy_source_id IS NULL))
            )
        """)
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS datasette_files_personal_folder
            ON datasette_files_folders(owner_id) WHERE is_personal = 1
        """)
        # The implicit SQLite backend must never inherit a legacy public grant.
        mapped_ids = {
            row[0]
            for row in conn.execute(
                "SELECT legacy_source_id FROM datasette_files_folders WHERE legacy_source_id IS NOT NULL"
            )
        }
        named = set(config.get("sources") or {})
        candidates = {
            slug
            for slug, sid in sources.items()
            if sid in old_ids or sid in mapped_ids or slug in named
        }
        # No sources are registered while the internal database is temporary.
        rules = (
            _legacy_rules(legacy, candidates)
            if datasette._files_state.persistent
            else {}
        )
        for slug, sid in sources.items():
            if sid not in mapped_ids and (sid in old_ids or slug in rules):
                conn.execute(
                    """
                    INSERT INTO datasette_files_folders(id, name, legacy_source_id)
                    VALUES (?, ?, ?)
                """,
                    [_folder_id(), slug, sid],
                )

        if upgrading:
            _upgrade_files(conn)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS datasette_files_folder_id ON datasette_files(folder_id)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS datasette_files_owner_id ON datasette_files(owner_id)
        """)
        folders = dict(conn.execute("""
            SELECT s.slug, d.id FROM datasette_files_sources s
            JOIN datasette_files_folders d ON d.legacy_source_id = s.id
        """))
        translated = {}
        for slug, action_rules in rules.items():
            for old_action, allow in action_rules.items():
                for action in LEGACY_ACTIONS[old_action]:
                    key = (
                        slug
                        if action in ("files-browse", "files-upload")
                        else folders[slug]
                    )
                    translated.setdefault(action, {})[key] = allow
        return translated

    datasette._files_legacy_rules = (
        await datasette.get_internal_database().execute_write_fn(migrate)
    )
    if legacy:
        # Do not let core interpret old files-edit/delete as global grants on
        # *new* folders. Only replace this instance's copy of the permissions.
        datasette._files_legacy_permissions = legacy
        datasette.config = {
            **datasette.config,
            "permissions": {
                k: v for k, v in permissions.items() if k not in LEGACY_ACTIONS
            },
        }


async def legacy_folder_id(datasette, source_slug):
    row = (
        await datasette.get_internal_database().execute(
            """SELECT d.id FROM datasette_files_folders d
            JOIN datasette_files_sources s ON s.id = d.legacy_source_id
            WHERE s.slug = ?""",
            [source_slug],
        )
    ).first()
    return row[0] if row else None


def validate_folder_name(name):
    if not isinstance(name, str) or not name.strip() or "\x00" in name:
        raise ValueError("A folder name is required")
    return name.strip()


async def create_folder(datasette, actor, name):
    datasette._files_state.require_persistence()
    owner_id = (actor or {}).get("id")
    if owner_id in (None, "") or not await datasette.allowed(
        action="files-create-folder", actor=actor
    ):
        raise Forbidden("Permission denied: files-create-folder")
    folder_id = _folder_id()
    await datasette.get_internal_database().execute_write(
        "INSERT INTO datasette_files_folders(id, name, owner_id) VALUES (?, ?, ?)",
        [folder_id, validate_folder_name(name), owner_id],
    )
    return folder_id


async def personal_folder_id(datasette, actor):
    if not datasette._files_state.persistent:
        return None
    actor_id = (actor or {}).get("id")
    if actor_id in (None, ""):
        return None
    db = datasette.get_internal_database()
    sql = (
        "SELECT id FROM datasette_files_folders WHERE is_personal = 1 AND owner_id = ?"
    )
    existing = (await db.execute(sql, [actor_id])).first()
    if existing:
        return existing[0]
    if not await datasette.allowed(action="files-create-folder", actor=actor):
        return None

    def get_or_create(conn):
        conn.execute(
            """
            INSERT INTO datasette_files_folders(id, name, owner_id, is_personal)
            VALUES (?, 'My Files', ?, 1)
            ON CONFLICT(owner_id) WHERE is_personal = 1 DO NOTHING
        """,
            [_folder_id(), actor_id],
        )
        return conn.execute(sql, [actor_id]).fetchone()[0]

    return await db.execute_write_fn(get_or_create)


@hookimpl(specname="permission_resources_sql")
def files_permission_resources_sql(datasette, actor, action):
    if (
        action not in FILE_ACTIONS
        and action not in FOLDER_ACTIONS
        and action not in ("files-browse", "files-upload")
    ):
        return
    config = datasette.plugin_config("datasette-files") or {}
    rules = []
    params = {}
    actor_id = (actor or {}).get("id")
    if actor_id not in (None, "") and (
        action in FOLDER_ACTIONS or action == "files-view"
    ):
        rules.append("""
            SELECT id AS parent, NULL AS child, 1 AS allow, 'folder owner' AS reason
            FROM datasette_files_folders WHERE owner_id = :df_folder_owner
        """)
        params["df_folder_owner"] = actor_id
    if actor_id not in (None, "") and action in FILE_ACTIONS:
        rules.append("""
            SELECT folder_id AS parent, id AS child, 1 AS allow, 'file owner' AS reason
            FROM datasette_files WHERE owner_id = :df_file_owner
        """)
        params["df_file_owner"] = actor_id
        legacy_flag = {
            "files-edit": "owners_can_edit",
            "files-delete": "owners_can_delete",
        }.get(action)
        if legacy_flag and config.get(legacy_flag):
            rules.append("""
                SELECT folder_id AS parent, id AS child, 1 AS allow, 'file uploader' AS reason
                FROM datasette_files WHERE owner_id IS NULL AND uploaded_by = :df_file_owner
            """)

    def bind(value):
        name = f"df_grant_{len(params)}"
        params[name] = value
        return f":{name}"

    # Preserve the original allow/deny semantics on the mapped folders.
    legacy = getattr(datasette, "_files_legacy_rules", {}).get(action, {})
    for key, block in legacy.items():
        allow = int(actor_matches_allow(actor, block))
        rules.append(
            f"SELECT {bind(key)} AS parent, NULL AS child, {allow} AS allow, 'legacy source' AS reason"
        )

    def configured_rules(section):
        # Only an explicit false denies access. A nonmatching actor gets no
        # rule, so existing grants still work for the owner and other users.
        groups = {0: [], 1: []}
        for key, grants in (config.get(section) or {}).items():
            block = grants.get(action)
            if block is False:
                groups[0].append(bind(key))
            elif block is not None and actor_matches_allow(actor, block):
                groups[1].append(bind(key))
        for allow, ids in groups.items():
            if ids:
                yield allow, ", ".join(ids)

    if action in FOLDER_ACTIONS or action in FILE_ACTIONS:
        for allow, folder_ids in configured_rules("folder_permissions"):
            rules.append(f"""
                SELECT id AS parent, NULL AS child, {allow} AS allow, 'folder permission' AS reason
                FROM datasette_files_folders WHERE id IN ({folder_ids})
            """)
    if action in FILE_ACTIONS:
        for allow, file_ids in configured_rules("file_permissions"):
            # A rule follows this file even if its folder has changed.
            rules.append(f"""
                SELECT folder_id AS parent, id AS child, {allow} AS allow, 'file permission' AS reason
                FROM datasette_files WHERE id IN ({file_ids})
            """)
    if rules:
        return PermissionSQL(sql="\nUNION ALL\n".join(rules), params=params)
