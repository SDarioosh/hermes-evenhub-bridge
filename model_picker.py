"""Shapes Hermes's /model picker rows for the glasses (no gateway imports)."""
from __future__ import annotations

import re
from typing import Any

# The glasses list shows at most 20 rows, one of which is "back". Providers fit one page;
# the app pages through a provider's models, so long lists (OpenRouter) keep more of them.
PICKER_MAX_PROVIDERS = 19
PICKER_MAX_MODELS = 100
_MODEL_ARG = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,199}")


def picker_providers(providers, current_model: str, current_provider: str) -> list[dict[str, Any]]:
    """Trim the gateway's /model picker rows to what fits on the glasses: id, label and
    a short model list per provider, always keeping the current model in its row."""
    rows: list[dict[str, Any]] = []
    for p in providers or []:
        if not isinstance(p, dict):
            continue
        slug = str(p.get("slug") or "").strip()
        if not slug:
            continue
        models = [str(m) for m in (p.get("models") or []) if isinstance(m, str) and m]
        is_current = bool(p.get("is_current")) or slug == current_provider
        shown = models[:PICKER_MAX_MODELS]
        if is_current and current_model in models and current_model not in shown:
            shown = [current_model, *shown[: PICKER_MAX_MODELS - 1]]
        if not shown:
            continue
        rows.append({
            "slug": slug,
            "name": str(p.get("name") or slug),
            "current": is_current,
            "models": shown,
            "total": int(p.get("total_models") or len(models)),
        })
    rows.sort(key=lambda r: not r["current"])  # current provider first
    return rows[:PICKER_MAX_PROVIDERS]


def valid_model_arg(value: str) -> bool:
    """A provider slug or model id safe to put on a /model command line: no spaces, no
    leading dash (so never a flag)."""
    return bool(_MODEL_ARG.fullmatch(value))
