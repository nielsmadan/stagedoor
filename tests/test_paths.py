from pathlib import Path

import pytest

from stagedoor.paths import default_config_path, default_state_dir


def test_config_path_uses_xdg_config_home() -> None:
    env = {"XDG_CONFIG_HOME": "/xdg/config", "HOME": "/home/alice"}
    assert default_config_path(env) == Path("/xdg/config/stagedoor/config.toml")


def test_config_path_falls_back_to_home() -> None:
    assert default_config_path({"HOME": "/home/alice"}) == Path(
        "/home/alice/.config/stagedoor/config.toml"
    )


def test_empty_xdg_value_counts_as_unset() -> None:
    env = {"XDG_CONFIG_HOME": "", "HOME": "/home/alice"}
    assert default_config_path(env) == Path("/home/alice/.config/stagedoor/config.toml")


def test_state_dir_uses_xdg_state_home() -> None:
    env = {"XDG_STATE_HOME": "/xdg/state", "HOME": "/home/alice"}
    assert default_state_dir(env) == Path("/xdg/state/stagedoor")


def test_state_dir_falls_back_to_home() -> None:
    assert default_state_dir({"HOME": "/home/alice"}) == Path("/home/alice/.local/state/stagedoor")


def test_missing_home_uses_the_account_home(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Path, "home", lambda: Path("/home/account"))
    assert default_state_dir({}) == Path("/home/account/.local/state/stagedoor")
