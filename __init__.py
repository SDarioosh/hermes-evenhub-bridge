"""Hermes plugin entry point for the Even Realities G2 platform adapter."""
from __future__ import annotations

import logging
import os
import sys

__version__ = "0.3.2"

log = logging.getLogger("hermes-evenhub-bridge")


def _env_enablement():
    """Seed PlatformConfig.extra from env so an env-only setup (token in the
    environment) surfaces in `hermes gateway status` before the adapter is
    constructed. Returns None (skip) when no token is configured."""
    if not os.environ.get("EVENHUB_BRIDGE_TOKEN"):
        return None
    from .config import parse_ws_port

    return {
        "host": os.environ.get("EVENHUB_BRIDGE_HOST", "0.0.0.0"),
        "port": parse_ws_port(os.environ.get("EVENHUB_BRIDGE_PORT")),
    }


# The glasses show a few lines at a time: the answer, not the agent's working. Tool activity
# reaches the app as tool.start/tool.end frames (hooks.py) and is shown there as a short
# status, so Hermes's own progress bubbles and "still working" notes are turned off here.
# A user's display.platforms.even_g2.* settings still override these.
GLASSES_DISPLAY = {
    "tool_progress": "off",
    "long_running_notifications": False,
}


def _platform_entry_accepts(field_name: str) -> bool:
    """Older Hermes builds reject unknown register_platform keys with a TypeError."""
    try:
        import dataclasses
        from gateway.platform_registry import PlatformEntry
        return any(f.name == field_name for f in dataclasses.fields(PlatformEntry))
    except Exception:
        return False


def register(ctx) -> None:
    from ._bootstrap import ensure_runtime_deps

    deps_ok = ensure_runtime_deps(log, __version__)

    if deps_ok:
        from .adapter import EvenG2Adapter
        from . import hooks

        def adapter_factory(cfg):
            adapter = EvenG2Adapter(cfg)
            hooks.bind(adapter)
            return adapter

        def check_fn() -> bool:
            return bool(os.environ.get("EVENHUB_BRIDGE_TOKEN"))
    else:
        # Deps couldn't be auto-installed (offline / no pip). Register disabled so
        # the gateway shows the platform as unavailable with a clear reason instead
        # of crashing plugin load on the adapter's import of websockets/numpy.
        def adapter_factory(cfg):
            raise RuntimeError(
                "Even Realities G2 dependencies are not installed and could not be "
                f"auto-installed. Run: {sys.executable} -m pip install -r "
                "<plugin>/requirements.txt, then restart the gateway.")

        def check_fn() -> bool:
            return False

    extra = {}
    if _platform_entry_accepts("display_overrides"):
        extra["display_overrides"] = dict(GLASSES_DISPLAY)
    ctx.register_platform(
        name="even_g2",
        label="Even Realities G2",
        adapter_factory=adapter_factory,
        check_fn=check_fn,
        required_env=["EVENHUB_BRIDGE_TOKEN"],
        env_enablement_fn=_env_enablement,
        emoji="👓",
        cron_deliver_env_var="EVEN_G2_HOME_CHANNEL",
        platform_hint=("You are talking to the user through Even Realities G2 "
                       "smart glasses with a tiny display; keep replies short. "
                       "The display shows plain text only: no markdown, tables or emoji."),
        **extra,
    )
    from .config import parse_session_mode
    gateway_mode = parse_session_mode(os.environ.get("EVENHUB_SESSION_MODE")) == "gateway"
    if deps_ok and not gateway_mode:
        # In gateway mode tool activity comes from the gateway's event stream instead.
        ctx.register_hook("pre_tool_call", hooks.pre_tool_call)
        ctx.register_hook("post_tool_call", hooks.post_tool_call)

    # User-facing CLI: `hermes even-g2 url|asr ...` (import-light; handlers lazy).
    from . import cli
    if hasattr(ctx, "register_cli_command"):
        ctx.register_cli_command(
            name="even-g2",
            help="Even Realities G2 bridge — connection URL + ASR models",
            setup_fn=cli.setup_parser,
            handler_fn=cli.run,
        )


def main() -> None:
    print("hermes-evenhub-bridge: run via Hermes (kind: platform plugin).")
