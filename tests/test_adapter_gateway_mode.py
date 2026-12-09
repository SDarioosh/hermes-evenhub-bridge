"""The adapter hosts the gateway-client mode: the glasses' socket goes to GatewaySessions."""
import pytest

from hermes_evenhub_bridge.config import BridgeConfig, parse_session_mode

pytestmark = pytest.mark.gateway


def test_session_mode_parsing():
    assert parse_session_mode("gateway") == "gateway"
    assert parse_session_mode(" Gateway ") == "gateway"
    assert parse_session_mode(None) == "adapter"
    assert parse_session_mode("bogus") == "adapter"


def test_gateway_mode_routes_the_socket_to_gateway_sessions(tmp_path):
    from gateway.config import PlatformConfig
    from hermes_evenhub_bridge.adapter import EvenG2Adapter
    from hermes_evenhub_bridge.gateway_sessions import GatewaySessions

    adapter = EvenG2Adapter(PlatformConfig(extra={}),
                            bridge_cfg=BridgeConfig(token="t", session_mode="gateway"),
                            status_path=tmp_path / "status.json")
    assert isinstance(adapter._gateway, GatewaySessions)
    assert adapter._server._adapter is adapter._gateway


def test_adapter_mode_is_unchanged(tmp_path):
    from gateway.config import PlatformConfig
    from hermes_evenhub_bridge.adapter import EvenG2Adapter

    adapter = EvenG2Adapter(PlatformConfig(extra={}), bridge_cfg=BridgeConfig(token="t"),
                            status_path=tmp_path / "status.json")
    assert adapter._gateway is None and adapter._server._adapter is adapter


def test_gateway_mode_registers_no_tool_hooks(monkeypatch):
    import hermes_evenhub_bridge as plugin

    class Ctx:
        def __init__(self):
            self.hooks = []

        def register_platform(self, **kw):
            pass

        def register_hook(self, name, fn):
            self.hooks.append(name)

    monkeypatch.setattr("hermes_evenhub_bridge._bootstrap.ensure_runtime_deps", lambda *a: True)
    for mode, expected in (("gateway", []), ("adapter", ["pre_tool_call", "post_tool_call"])):
        monkeypatch.setenv("EVENHUB_SESSION_MODE", mode)
        ctx = Ctx()
        plugin.register(ctx)
        assert ctx.hooks == expected
