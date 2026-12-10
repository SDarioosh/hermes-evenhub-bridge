"""Hermes projects (the desktop sidebar's named workspaces, `projects.db`) for the glasses:
which project each chat belongs to, and the folder a new chat in a project starts in.

A chat belongs to a project when its row names one (`project_id`), else when its working
directory lies inside one of the project's folders (the innermost folder wins), the same
rule Hermes's own `project_for_path` uses.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

log = logging.getLogger("hermes-evenhub-bridge")

# Projects shown on the glasses, most recently used first: the list holds 20 rows.
MAX_PROJECTS = 10


@dataclass(frozen=True)
class ProjectInfo:
    id: str
    name: str
    path: str | None
    folders: tuple[str, ...]


def load_projects(home: str | os.PathLike | None = None) -> list[ProjectInfo]:
    """The active (not archived) projects, or [] when Hermes has none or can't say.

    Every Hermes profile keeps its own ``projects.db`` in its home folder, so a project made in
    the Desktop's coding profile is not in the default profile's. ``home`` names another
    profile's folder (``profiles.list`` ``path``); without it the gateway's own is read.
    """
    try:
        from hermes_cli import projects_db as pdb
        db_path = None
        if home:
            db_path = Path(home) / "projects.db"
            if not db_path.is_file():  # connect() would create an empty one
                return []
        with pdb.connect_closing(db_path) as conn:
            projects = pdb.list_projects(conn)
    except Exception as e:  # an unreadable projects.db names no project
        log.debug("could not load projects: %s", e)
        return []
    out = []
    for p in projects:
        folders = tuple(f.path for f in getattr(p, "folders", ()) or () if getattr(f, "path", None))
        primary = getattr(p, "primary_path", None) or next(
            (f.path for f in getattr(p, "folders", ()) or () if getattr(f, "is_primary", False)), None) \
            or (folders[0] if folders else None)
        if primary and primary not in folders:
            folders = (primary, *folders)
        out.append(ProjectInfo(id=p.id, name=p.name, path=primary, folders=folders))
    return out


def _norm(path: str) -> str:
    return os.path.normpath(os.path.abspath(os.path.expanduser(path)))


def project_for(row: Mapping[str, Any], projects: Iterable[ProjectInfo]) -> str | None:
    """The id of the project a session row belongs to, or None."""
    projects = list(projects)
    pid = row.get("project_id")
    if isinstance(pid, str) and any(p.id == pid for p in projects):
        return pid
    cwd = row.get("cwd")
    if not isinstance(cwd, str) or not cwd.strip():
        return None
    target = _norm(cwd)
    best: tuple[int, str] | None = None
    for p in projects:
        for folder in p.folders:
            f = _norm(folder)
            if target == f or target.startswith(f.rstrip(os.sep) + os.sep):
                if best is None or len(f) > best[0]:
                    best = (len(f), p.id)
    return best[1] if best else None


def project_rows(projects: Iterable[ProjectInfo], items: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """`{id, name, count}` for the `sessions` frame: projects with chats first (most recent chat
    first), then the empty ones by name; at most MAX_PROJECTS."""
    last: dict[str, float] = {}
    count: dict[str, int] = {}
    for item in items:
        pid = item.get("project")
        if pid:
            count[pid] = count.get(pid, 0) + 1
            last[pid] = max(last.get(pid, 0.0), float(item.get("updated") or 0))
    ordered = sorted(projects, key=lambda p: (-last.get(p.id, -1.0), p.name.lower()))
    return [{"id": p.id, "name": p.name, "count": count.get(p.id, 0)} for p in ordered[:MAX_PROJECTS]]


def usable_dir(path: str | None) -> str | None:
    """``path`` when it is an existing local directory (a new chat can start in it)."""
    if not path:
        return None
    path = _norm(path)
    return path if os.path.isdir(path) else None
