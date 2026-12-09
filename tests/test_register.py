import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import hermes_evenhub_bridge as pkg


class FakeCtx:
    def __init__(self):
        self.platform = None
        self.hooks = []
        self.cli_commands = {}
    def register_platform(self, **kw):
        self.platform = kw
    def register_hook(self, name, cb):
        self.hooks.append(name)
    def register_cli_command(self, **kw):
        self.cli_commands[kw["name"]] = kw


def test_register_wires_platform_and_hooks():
    ctx = FakeCtx()
    pkg.register(ctx)
    assert ctx.platform["name"] == "even_g2"
    assert ctx.platform["label"] == "Even Realities G2"
    assert callable(ctx.platform["adapter_factory"])
    assert "pre_tool_call" in ctx.hooks
    assert "post_tool_call" in ctx.hooks


def test_adapter_factory_builds_adapter():
    from gateway.config import PlatformConfig
    ctx = FakeCtx()
    pkg.register(ctx)
    adapter = ctx.platform["adapter_factory"](PlatformConfig(extra={}))
    assert adapter.platform.value == "even_g2"


def test_check_fn_requires_token(monkeypatch):
    ctx = FakeCtx()
    pkg.register(ctx)
    check = ctx.platform["check_fn"]
    monkeypatch.delenv("EVENHUB_BRIDGE_TOKEN", raising=False)
    assert check() is False
    monkeypatch.setenv("EVENHUB_BRIDGE_TOKEN", "x")
    assert check() is True


def test_register_sets_cron_deliver_env_var():
    ctx = FakeCtx()
    pkg.register(ctx)
    assert ctx.platform["cron_deliver_env_var"] == "EVEN_G2_HOME_CHANNEL"


def test_register_declares_required_env_and_enablement():
    ctx = FakeCtx()
    pkg.register(ctx)
    assert ctx.platform["required_env"] == ["EVENHUB_BRIDGE_TOKEN"]
    assert callable(ctx.platform["env_enablement_fn"])


def test_register_registers_cli_command():
    ctx = FakeCtx()
    pkg.register(ctx)
    assert "even-g2" in ctx.cli_commands
    cmd = ctx.cli_commands["even-g2"]
    assert callable(cmd["setup_fn"]) and callable(cmd["handler_fn"])


def test_register_turns_off_progress_chatter_for_the_glasses():
    ctx = FakeCtx()
    pkg.register(ctx)
    overrides = ctx.platform["display_overrides"]
    assert overrides["tool_progress"] == "off"
    assert overrides["long_running_notifications"] is False


def test_display_overrides_are_accepted_by_the_gateway_registry():
    from gateway.display_config import _platform_defaults
    from gateway.platform_registry import PlatformEntry, platform_registry
    ctx = FakeCtx()
    pkg.register(ctx)
    kw = dict(ctx.platform)
    kw["name"] = "even_g2_display_test"
    platform_registry.register(PlatformEntry(**kw))
    try:
        assert _platform_defaults("even_g2_display_test")["tool_progress"] == "off"
    finally:
        unregister = getattr(platform_registry, "unregister", None)
        if callable(unregister):
            unregister("even_g2_display_test")
