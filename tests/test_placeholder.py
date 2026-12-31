from tollipon import __version__
from tollipon.cli import main


def test_version() -> None:
    assert __version__ == "0.1.0"


def test_cli_version(capsys) -> None:
    try:
        main(["--version"])
    except SystemExit as exc:
        assert exc.code == 0
    else:
        raise AssertionError("expected --version to exit")
    captured = capsys.readouterr()
    assert "0.1.0" in captured.out
