import pytest

from stagedoor import __version__
from stagedoor.cli import COMMANDS, main


def test_version_output(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
    assert capsys.readouterr().out == f"stagedoor {__version__}\n"


@pytest.mark.parametrize("command", sorted(COMMANDS))
def test_placeholder_commands_exit_2(command: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert main([command]) == 2
    assert capsys.readouterr().err == f"stagedoor {command}: not implemented\n"


def test_no_command_prints_help_and_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: stagedoor" in capsys.readouterr().err


def test_send_help_exits_0(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["send", "--help"])
    assert raised.value.code == 0
    assert "usage: stagedoor send" in capsys.readouterr().out
