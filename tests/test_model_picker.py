from hermes_evenhub_bridge.model_picker import (
    PICKER_MAX_MODELS,
    PICKER_MAX_PROVIDERS,
    picker_providers,
    valid_model_arg,
)


def test_current_provider_first_and_fields_trimmed():
    rows = picker_providers(
        [
            {"slug": "gemini", "name": "Google Gemini", "models": ["gemini-3-pro"], "total_models": 1},
            {"slug": "anthropic", "name": "Anthropic", "is_current": True,
             "models": ["claude-opus-4-5", "claude-sonnet-4-5"], "total_models": 2,
             "api_url": "https://secret.example"},
        ],
        "claude-sonnet-4-5",
        "anthropic",
    )
    assert [r["slug"] for r in rows] == ["anthropic", "gemini"]
    assert rows[0] == {
        "slug": "anthropic", "name": "Anthropic", "current": True,
        "models": ["claude-opus-4-5", "claude-sonnet-4-5"], "total": 2,
    }
    assert rows[1]["current"] is False


def test_models_capped_but_current_model_kept():
    models = [f"m{i}" for i in range(150)]
    rows = picker_providers(
        [{"slug": "openrouter", "name": "OpenRouter", "is_current": True,
          "models": models, "total_models": 400}],
        "m135",
        "openrouter",
    )
    shown = rows[0]["models"]
    assert len(shown) == PICKER_MAX_MODELS
    assert shown[0] == "m135"
    assert rows[0]["total"] == 400


def test_drops_empty_and_malformed_rows_and_caps_providers():
    providers = [None, {"slug": ""}, {"slug": "empty", "models": []}]
    providers += [{"slug": f"p{i}", "models": ["x"]} for i in range(30)]
    rows = picker_providers(providers, "", "")
    assert len(rows) == PICKER_MAX_PROVIDERS
    assert all(r["slug"].startswith("p") for r in rows)
    assert rows[0]["name"] == "p0"


def test_valid_model_arg():
    assert valid_model_arg("anthropic")
    assert valid_model_arg("anthropic/claude-sonnet-4.5")
    assert valid_model_arg("gpt-5:free")
    assert not valid_model_arg("")
    assert not valid_model_arg("--global")
    assert not valid_model_arg("a b")
    assert not valid_model_arg("x\n/new")
