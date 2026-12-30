"""Demo setup selects only demo secrets and preserves existing deployments."""

import re
from pathlib import Path

import pytest
from dotenv import dotenv_values
from scripts import prepare_demo
from scripts.prepare_demo import prepare
from src.core.settings import DEMO_ENVIRONMENT


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        ("BYBIT_DEMO_REST_URL", DEMO_ENVIRONMENT.rest_base_url),
        ("BYBIT_DEMO_WS_PUBLIC_URL", DEMO_ENVIRONMENT.ws_public_url),
        ("BYBIT_DEMO_WS_PRIVATE_URL", DEMO_ENVIRONMENT.ws_private_url),
    ],
)
def test_demo_compose_uses_complete_verified_endpoints(field, expected):
    compose = (Path(__file__).resolve().parents[4] / "docker-compose.demo.yml").read_text(
        encoding="utf-8"
    )
    values = re.findall(rf"^\s+{field}:\s+(\S+)\s*$", compose, flags=re.MULTILINE)
    assert values == [expected]


def test_demo_compose_keeps_original_env_and_other_deployments_isolated():
    compose = (Path(__file__).resolve().parents[4] / "docker-compose.demo.yml").read_text(
        encoding="utf-8"
    )
    assert "backend/.env" not in compose
    assert "./.local/demo/backend.env" in compose
    assert "./.local/demo/db.env" in compose
    assert "127.0.0.1:${DEMO_WEB_PORT:-5175}:80" in compose
    assert "preview_pg_data" not in compose and "observation_pg_data" not in compose


@pytest.fixture
def source_env(tmp_path):
    source = tmp_path / "source.env"
    source.write_text(
        "BYBIT_DEMO_API_KEY=demo-key-fixture\n"
        "BYBIT_DEMO_API_SECRET=demo-secret-fixture\n"
        "BYBIT_LIVE_API_KEY=live-key-must-not-copy\n"
        "BYBIT_LIVE_API_SECRET=live-secret-must-not-copy\n"
        "BYBIT_TESTNET_API_KEY=testnet-key-must-not-copy\n"
        "LLM_API_KEY=llm-key-must-not-copy\n"
        "POSTGRES_PASSWORD=source-db-must-not-copy\n"
    )
    return source


def test_demo_keys_are_whitelisted_with_independent_database(tmp_path, source_env, capsys):
    destination = tmp_path / "demo"
    prepare(destination, credentials_env=source_env)
    backend = dotenv_values(destination / "backend.env", interpolate=False)
    database = dotenv_values(destination / "db.env", interpolate=False)
    assert backend["POSTGRES_DB"] == "bks_trading_demo"
    assert backend["POSTGRES_USER"] == "bks_demo"
    assert backend["POSTGRES_PASSWORD"] == database["POSTGRES_PASSWORD"]
    assert backend["POSTGRES_PASSWORD"] != "source-db-must-not-copy"
    assert backend["BYBIT_DEMO_API_KEY"] == "demo-key-fixture"
    assert backend["BYBIT_DEMO_API_SECRET"] == "demo-secret-fixture"
    assert {name for name in backend if name.startswith("BYBIT_")} == {
        "BYBIT_DEMO_API_KEY",
        "BYBIT_DEMO_API_SECRET",
    }
    combined = "".join(path.read_text() for path in destination.iterdir())
    assert "must-not-copy" not in combined
    assert backend["AUTH_ADMIN_PASSWORD_HASH"].startswith("scrypt$")
    output = capsys.readouterr().out
    for value in (
        backend["POSTGRES_PASSWORD"],
        backend["AUTH_ADMIN_PASSWORD_HASH"],
        "demo-key-fixture",
        "demo-secret-fixture",
    ):
        assert value not in output


def test_reused_preview_auth_does_not_copy_preview_secrets(tmp_path, source_env):
    preview = tmp_path / "preview.env"
    content = (
        "AUTH_ADMIN_USERNAME=preview\nAUTH_ADMIN_PASSWORD_HASH='scrypt$fixture'\n"
        "POSTGRES_PASSWORD=preview-db-must-not-copy\n"
        "BYBIT_DEMO_API_KEY=wrong-key-from-preview\n"
    )
    preview.write_text(content)
    destination = tmp_path / "demo"
    prepare(destination, credentials_env=source_env, preview_env=preview)
    backend = dotenv_values(destination / "backend.env", interpolate=False)
    assert backend["AUTH_ADMIN_USERNAME"] == "preview"
    assert backend["AUTH_ADMIN_PASSWORD_HASH"] == "scrypt$fixture"
    assert backend["BYBIT_DEMO_API_KEY"] == "demo-key-fixture"
    assert "must-not-copy" not in (destination / "backend.env").read_text()
    assert preview.read_text() == content


def test_existing_configuration_never_rotates_or_rereads_secrets(tmp_path, source_env):
    destination = tmp_path / "demo"
    prepare(destination, credentials_env=source_env)
    before = {path.name: path.read_bytes() for path in destination.iterdir()}
    source_env.unlink()
    prepare(destination, credentials_env=source_env)
    assert before == {path.name: path.read_bytes() for path in destination.iterdir()}


def test_incomplete_configuration_is_preserved(tmp_path, source_env):
    destination = tmp_path / "demo"
    destination.mkdir()
    previous = destination / "db.env"
    previous.write_text("POSTGRES_DB=existing")
    with pytest.raises(RuntimeError, match="Incomplete"):
        prepare(destination, credentials_env=source_env)
    assert previous.read_text() == "POSTGRES_DB=existing"
    assert not (destination / "backend.env").exists()


def test_live_keys_are_never_used_as_demo_fallback(tmp_path):
    source = tmp_path / "source.env"
    source.write_text("BYBIT_LIVE_API_KEY=live-key\nBYBIT_LIVE_API_SECRET=live-secret\n")
    destination = tmp_path / "demo"
    with pytest.raises(RuntimeError, match="Separate BYBIT_DEMO"):
        prepare(destination, credentials_env=source)
    assert not destination.exists()


def test_missing_preview_auth_does_not_create_files(tmp_path, source_env):
    preview = tmp_path / "preview.env"
    preview.write_text("POSTGRES_DB=preview")
    destination = tmp_path / "demo"
    with pytest.raises(RuntimeError, match="unavailable"):
        prepare(destination, credentials_env=source_env, preview_env=preview)
    assert not destination.exists()


def test_multiline_value_cannot_inject_additional_configuration(tmp_path, source_env):
    source_env.write_text(
        'BYBIT_DEMO_API_KEY="demo-key\nBYBIT_LIVE_API_KEY=must-not-copy"\n'
        "BYBIT_DEMO_API_SECRET=demo-secret\n"
    )
    destination = tmp_path / "demo"
    with pytest.raises(RuntimeError, match="unsupported"):
        prepare(destination, credentials_env=source_env)
    assert not destination.exists()


def test_failed_write_cleans_only_newly_created_files(tmp_path, source_env, monkeypatch):
    destination = tmp_path / "demo"
    real_open = prepare_demo.os.open

    def fail_second(path, *args, **kwargs):
        if path.name == "backend.env":
            raise OSError("simulated write failure")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(prepare_demo.os, "open", fail_second)
    with pytest.raises(OSError, match="simulated"):
        prepare(destination, credentials_env=source_env)
    assert list(destination.iterdir()) == []
    assert source_env.exists()
