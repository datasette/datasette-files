"""Resolve selections from the Files toolbar. Callers check each file's permissions."""

from .library import FILE_ID_RE, _visible_files

MAX_FILES = 10_000


def file_ids(value):
    if not isinstance(value, list) or any(
        not isinstance(fid, str) or not FILE_ID_RE.fullmatch(fid) for fid in value
    ):
        raise ValueError("Invalid file selection.")
    if len(value) > MAX_FILES:
        raise ValueError(f"Select up to {MAX_FILES:,} files at a time.")
    return list(dict.fromkeys(value))


async def selection_ids(ds, actor, selection):
    if not isinstance(selection, dict):
        raise ValueError("Choose files first.")
    if selection.get("all") is not True:
        return file_ids(selection.get("ids"))
    filters = {}
    for name in ("q", "folder_id", "source", "batch_id"):
        value = selection.get(name, "")
        if not isinstance(value, str):
            raise ValueError("Invalid file filter.")
        filters[name] = value.strip()
    excluded = set(file_ids(selection.get("exclude_ids", [])))
    ids, _, _ = await _visible_files(
        ds, actor, **filters, ids_only_limit=MAX_FILES + len(excluded) + 1
    )
    return file_ids([fid for fid in ids if fid not in excluded])
