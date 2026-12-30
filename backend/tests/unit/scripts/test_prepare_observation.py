"""Observation setup preserves credentials, history and deployment isolation."""

import pytest
from dotenv import dotenv_values
from scripts.prepare_observation import prepare


def test_new_deployment_has_its_own_database_and_no_exchange_secrets(tmp_path, capsys):
    destination = tmp_path / "observation"
    prepare(destination)
    backend = dotenv_values(destination / "backend.env", interpolate=False)
    assert backend["POSTGRES_DB"] == "bks_trading_observation"
    assert backend["POSTGRES_USER"] == "bks_observation"
    assert backend["AUTH_ADMIN_PASSWORD_HASH"].startswith("scrypt$")
    assert not any(name.startswith("BYBIT_") for name in backend)
    output = capsys.readouterr().out
    assert backend["POSTGRES_PASSWORD"] not in output
    assert backend["AUTH_ADMIN_PASSWORD_HASH"] not in output


def test_reuse_copies_only_preview_admin_identity_and_preserves_source(tmp_path):
    source = tmp_path / "preview.env"
    content = (
        "AUTH_ADMIN_USERNAME=preview\nAUTH_ADMIN_PASSWORD_HASH='scrypt$fixture'\n"
        "POSTGRES_PASSWORD=preview-db-fixture\nBYBIT_LIVE_API_KEY=fixture-never-copy\n"
    )
    source.write_text(content)
    destination = tmp_path / "observation"
    prepare(destination, preview_env=source)
    copied = dotenv_values(destination / "backend.env", interpolate=False)
    assert copied["AUTH_ADMIN_USERNAME"] == "preview"
    assert copied["AUTH_ADMIN_PASSWORD_HASH"] == "scrypt$fixture"
    assert copied["POSTGRES_PASSWORD"] != "preview-db-fixture"
    assert "fixture-never-copy" not in (destination / "backend.env").read_text()
    assert source.read_text() == content


def test_existing_configuration_is_never_rotated(tmp_path):
    prepare(tmp_path)
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir()}
    prepare(tmp_path)
    assert before == {path.name: path.read_bytes() for path in tmp_path.iterdir()}


def test_partial_configuration_is_preserved(tmp_path):
    original = tmp_path / "db.env"
    original.write_text("POSTGRES_DB=existing")
    with pytest.raises(RuntimeError, match="Incomplete"):
        prepare(tmp_path)
    assert original.read_text() == "POSTGRES_DB=existing"
    assert not (tmp_path / "backend.env").exists()


def test_missing_reused_auth_does_not_create_configuration(tmp_path):
    source = tmp_path / "empty.env"
    source.write_text("POSTGRES_DB=preview")
    destination = tmp_path / "observation"
    with pytest.raises(RuntimeError, match="unavailable"):
        prepare(destination, preview_env=source)
    assert not destination.exists()
