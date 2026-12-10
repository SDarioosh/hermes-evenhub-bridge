"""Chats grouped by Hermes project, and new chats started in a project's folder (caps.projects)."""
import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import json
from datetime import datetime
from types import SimpleNamespace

import pytest
from gateway.config import PlatformConfig
from gateway.session import SessionEntry

from hermes_evenhub_bridge import projects as PR
from hermes_evenhub_bridge.adapter import EvenG2Adapter
from hermes_evenhub_bridge.config import BridgeConfig
from hermes_evenhub_bridge.session_items import session_items


def _projects(tmp_path):
    a, b = tmp_path / "athena", tmp_path / "athena" / "web"
    b.mkdir(parents=True)
    return [PR.ProjectInfo("p_a", "Athena", str(a), (str(a),)),
            PR.ProjectInfo("p_w", "Athena web", str(b), (str(b),)),
            PR.ProjectInfo("p_gone", "Gone", str(tmp_path / "missing"), (str(tmp_path / "missing"),))]


def test_project_for_uses_the_row_then_the_innermost_folder(tmp_path):
    ps = _projects(tmp_path)
    assert PR.project_for({"project_id": "p_w", "cwd": "/elsewhere"}, ps) == "p_w"
    assert PR.project_for({"cwd": str(tmp_path / "athena" / "api")}, ps) == "p_a"
    assert PR.project_for({"cwd": str(tmp_path / "athena" / "web" / "src")}, ps) == "p_w"
    assert PR.project_for({"cwd": str(tmp_path / "athena-old")}, ps) is None   # a prefix isn't a parent
    assert PR.project_for({"project_id": "p_unknown"}, ps) is None
    assert PR.project_for({}, ps) is None


def test_project_rows_put_recent_projects_first(tmp_path):
    ps = _projects(tmp_path)
    items = [{"id": "1", "project": "p_w", "updated": 50}, {"id": "2", "project": "p_a", "updated": 10},
             {"id": "3", "project": "p_w", "updated": 20}, {"id": "4", "updated": 99}]
    assert PR.project_rows(ps, items) == [
        {"id": "p_w", "name": "Athena web", "count": 2}, {"id": "p_a", "name": "Athena", "count": 1},
        {"id": "p_gone", "name": "Gone", "count": 0}]


def test_session_items_tag_rows_with_their_project(tmp_path):
    ps = _projects(tmp_path)
    rows = [{"id": "s1", "title": "One", "last_active": 5, "cwd": str(tmp_path / "athena")},
            {"id": "s2", "title": "Two", "last_active": 4, "cwd": "/root"}]
    items = session_items([], lambda _sid: None, rows, lambda r: PR.project_for(r, ps))
    assert [(i["id"], i.get("project")) for i in items] == [("s1", "p_a"), ("s2", None)]


class FakeWS:
    def __init__(self):
        self.sent = []

    async def send(self, d):
        self.sent.append(json.loads(d))

    def of(self, t):
        return [m for m in self.sent if m["t"] == t]


class FakeStore:
    def __init__(self, rows=None):
        self.n = 0
        self.metadata = {}
        self.rows = rows or {}
        self.persistence = SimpleNamespace(sessions=self)
        self.cwd_updates = []

    # SessionStore
    def list_sessions(self, active_minutes=None):
        return []

    def get_or_create_session(self, source, force_new=False):
        return self._entry("s0")

    def reset_session(self, key, display_name=None):
        self.n += 1
        return self._entry(f"new{self.n}")

    def switch_session(self, key, target):
        return self._entry(target)

    def set_session_metadata(self, key, name, value):
        self.metadata[name] = value
        return True

    @staticmethod
    def _entry(sid):
        return SessionEntry(session_key="k", session_id=sid, created_at=datetime.now(),
                            updated_at=datetime.now(), display_name="x")

    # persistence.sessions
    def get(self, sid):
        row = self.rows.get(sid)
        return None if row is None else SimpleNamespace(**row)

    def update_cwd(self, sid, cwd):
        self.cwd_updates.append((sid, cwd))

    def list_sessions_rich(self, *a, **k):   # not reached: _rich_sessions uses persistence
        return []


@pytest.fixture
def adapter(tmp_path, monkeypatch):
    ps = _projects(tmp_path)
    monkeypatch.setattr(PR, "load_projects", lambda: list(ps))
    a = EvenG2Adapter(PlatformConfig(extra={}), bridge_cfg=BridgeConfig(token="t"),
                      status_path=tmp_path / "s.json")
    store = FakeStore({"old": {"project_id": None, "cwd": str(tmp_path / "athena" / "web")},
                       "plain": {"project_id": None, "cwd": "/root"}})
    a.set_session_store(store)
    a._rich_sessions = lambda: []
    ws = FakeWS()
    a._registry.register("g2", ws)
    return a, store, ws, tmp_path


@pytest.mark.asyncio
async def test_sessions_frame_lists_projects(adapter):
    a, _store, ws, _ = adapter
    await a.on_sessions_list("g2")
    [frame] = ws.of("sessions")
    assert [p["id"] for p in frame["projects"]] == ["p_a", "p_w", "p_gone"]


@pytest.mark.asyncio
async def test_new_chat_in_a_project_starts_in_its_folder(adapter):
    a, store, ws, tmp = adapter
    await a.on_sessions_new("g2", project="p_a")
    assert store.metadata["terminal_cwd"] == str(tmp / "athena")
    assert ws.of("active")[0]["id"] == "new1"
    # Once the first turn has stored the row, its folder is recorded so Hermes files it there.
    a._record_project_cwd("new1")
    assert store.cwd_updates == []            # no row yet
    store.rows["new1"] = {"project_id": None, "cwd": "/root"}
    a._record_project_cwd("new1")
    assert store.cwd_updates == [("new1", str(tmp / "athena"))]
    a._record_project_cwd("new1")
    assert len(store.cwd_updates) == 1


@pytest.mark.asyncio
async def test_new_chat_in_a_project_without_a_folder_is_refused(adapter):
    a, store, ws, _ = adapter
    await a.on_sessions_new("g2", project="p_gone")
    await a.on_sessions_new("g2", project="nope")
    assert [m["msg"] for m in ws.of("error")] == [PR_GONE := "that project has no folder here"] * 2
    assert not ws.of("active") and "terminal_cwd" not in store.metadata
    del PR_GONE


@pytest.mark.asyncio
async def test_plain_new_chat_keeps_the_default_folder(adapter):
    a, store, ws, _ = adapter
    await a.on_sessions_new("g2")
    assert "terminal_cwd" not in store.metadata and ws.of("active")


@pytest.mark.asyncio
async def test_opening_a_project_chat_runs_it_in_that_chat_folder(adapter):
    a, store, ws, tmp = adapter
    await a.on_sessions_switch("g2", "old")
    assert store.metadata["terminal_cwd"] == str(tmp / "athena" / "web")
    store.metadata.clear()
    await a.on_sessions_switch("g2", "plain")
    assert store.metadata == {}


def test_load_projects_reads_the_named_profiles_own_db(tmp_path):
    """Each profile keeps its own projects.db in its home: a coding-profile project is not in the
    default's, and a profile with no db is empty (and none is created there)."""
    pdb = pytest.importorskip("hermes_cli.projects_db")
    home = tmp_path / "profiles" / "coding"
    folder = tmp_path / "parser"
    home.mkdir(parents=True)
    folder.mkdir()
    with pdb.connect_closing(home / "projects.db") as conn:
        pdb.create_project(conn, name="Parser", folders=[str(folder)])
    found = PR.load_projects(home)
    assert [(p.name, p.path) for p in found] == [("Parser", str(folder))]
    assert PR.load_projects(tmp_path / "profiles" / "nobody") == []
    assert not (tmp_path / "profiles" / "nobody").exists()
