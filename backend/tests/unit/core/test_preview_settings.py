"""An explicit preview cannot activate on the ordinary database or in exchange mode."""

import hashlib

import pytest
from scripts.prepare_preview import prepare
from src.core.settings import Settings


@pytest.mark.parametrize("database", ["bks_trading", "other"])
def test_preview_refuses_non_preview_database(monkeypatch, tmp_path, database):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_PREVIEW_MODE", "true")
    monkeypatch.setenv("POSTGRES_DB", database)
    monkeypatch.setenv("TRADING_MODE", "paper")
    with pytest.raises(ValueError, match="isolated bks_trading_preview"):
        Settings()


def test_preview_rejects_exchange_mode_even_with_credentials(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_PREVIEW_MODE", "true")
    monkeypatch.setenv("POSTGRES_DB", "bks_trading_preview")
    monkeypatch.setenv("TRADING_MODE", "demo")
    monkeypatch.setenv("BYBIT_DEMO_API_KEY", "preview-fixture-key")
    monkeypatch.setenv("BYBIT_DEMO_API_SECRET", "preview-fixture-secret")
    with pytest.raises(ValueError, match="Preview requires paper mode"):
        Settings()


def test_explicit_paper_preview_configuration_is_accepted(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("APP_PREVIEW_MODE", "true")
    monkeypatch.setenv("POSTGRES_DB", "bks_trading_preview")
    monkeypatch.setenv("TRADING_MODE", "paper")
    assert Settings().app.preview_mode


def test_prepare_does_not_rotate_existing_login_and_does_not_print_it(tmp_path, capsys):
    prepare(tmp_path)
    paths = [tmp_path / name for name in ("db.env", "backend.env", "access.txt")]
    hashes = [hashlib.sha256(path.read_bytes()).hexdigest() for path in paths]
    password = (tmp_path / "access.txt").read_text().split("Password: ", 1)[1].strip()
    assert password not in capsys.readouterr().out
    prepare(tmp_path)
    assert [hashlib.sha256(path.read_bytes()).hexdigest() for path in paths] == hashes
    assert password not in capsys.readouterr().out


def test_partial_configuration_is_preserved(tmp_path):
    (tmp_path / "access.txt").write_text("owner data", encoding="utf-8")
    with pytest.raises(RuntimeError, match="Incomplete preview configuration"):
        prepare(tmp_path)
    assert (tmp_path / "access.txt").read_text() == "owner data"
    assert not (tmp_path / "backend.env").exists()
