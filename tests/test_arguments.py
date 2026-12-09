"""Command-line arguments: bad values are one-line errors up front, never a hang, a traceback or a library message.

Found by probing the CLI with awkward values: `tail -n 0` and `-n -2` waited forever (no event count can
satisfy them), out-of-range ports were an OverflowError traceback from `bind()`, `--timeout nan|-5` surfaced
urllib's wording, and `init -c missing-dir/x.toml` was a FileNotFoundError traceback.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from eventwake.cli import main

SERVER = "http://127.0.0.1:9/mcp"  # never reached: argument errors come first


def _argparse_error(capsys: pytest.CaptureFixture[str], argv: list[str], fragment: str) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert fragment in err, err
    assert "Traceback" not in err


@pytest.mark.parametrize("flag,value,fragment", [
    ("--timeout", "0", "finite number above 0"),
    ("--timeout", "-5", "finite number above 0"),
    ("--timeout", "nan", "finite number above 0"),
    ("--timeout", "inf", "finite number above 0"),
    ("--timeout", "soon", "expected a number of seconds"),
])
@pytest.mark.parametrize("cmd", [["ls", SERVER], ["tail", SERVER, "tick"], ["run"], ["channel"], ["status"]])
def test_timeout_must_be_a_positive_finite_number(capsys: pytest.CaptureFixture[str], cmd: list[str],
                                                  flag: str, value: str, fragment: str) -> None:
    _argparse_error(capsys, [*cmd, flag, value], fragment)


@pytest.mark.parametrize("cmd", [["tail", SERVER, "tick"], ["run"]])
@pytest.mark.parametrize("value", ["0", "-1", "-2"])
def test_count_below_one_is_rejected_not_waited_on_forever(capsys: pytest.CaptureFixture[str], cmd: list[str],
                                                           value: str) -> None:
    _argparse_error(capsys, [*cmd, "-n", value], "must be at least 1")


def test_count_must_be_a_whole_number(capsys: pytest.CaptureFixture[str]) -> None:
    _argparse_error(capsys, ["tail", SERVER, "tick", "--count", "2.5"], "expected a whole number")


@pytest.mark.parametrize("value", ["0", "-1", "65536", "70000"])
def test_listen_port_range(capsys: pytest.CaptureFixture[str], value: str) -> None:
    _argparse_error(capsys, ["tail", SERVER, "tick", "--listen-port", value], "must be 1-65535")


@pytest.mark.parametrize("flag", ["--http", "--control-port"])
@pytest.mark.parametrize("value", ["-1", "65536", "99999"])
def test_dev_server_ports_reject_out_of_range(capsys: pytest.CaptureFixture[str], flag: str, value: str) -> None:
    _argparse_error(capsys, ["dev-server", flag, value], "must be 0-65535")


@pytest.mark.parametrize("flag", ["--http", "--control-port"])
def test_dev_server_port_zero_still_means_any_port(flag: str) -> None:
    from eventwake.cli import build_parser

    ns = build_parser().parse_args(["dev-server", flag, "0"])
    assert getattr(ns, flag.lstrip("-").replace("-", "_")) == 0


@pytest.mark.parametrize("flag,value,fragment", [
    ("--every", "0", "finite number above 0"),
    ("--every", "-1", "finite number above 0"),
    ("--every", "nan", "finite number above 0"),
    ("--heartbeat-ms", "0", "must be at least 1"),
    ("--heartbeat-ms", "-5", "must be at least 1"),
    ("--retention", "0", "must be at least 1"),
    ("--retention", "-1", "must be at least 1"),
])
def test_dev_server_numbers(capsys: pytest.CaptureFixture[str], flag: str, value: str, fragment: str) -> None:
    _argparse_error(capsys, ["dev-server", flag, value], fragment)


def test_init_into_a_missing_directory_is_one_line(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    target = tmp_path / "nodir" / "eventwake.toml"
    assert main(["init", "-c", str(target)]) == 2
    err = capsys.readouterr().err
    assert err.startswith("eventwake: cannot write ")
    assert "Traceback" not in err
    assert not target.parent.exists()


def test_init_still_writes_and_still_refuses_to_overwrite(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    target = tmp_path / "eventwake.toml"
    assert main(["init", "-c", str(target)]) == 0
    assert target.read_text(encoding="utf-8").strip()
    assert main(["init", "-c", str(target)]) == 1
    assert "use --force" in capsys.readouterr().err
    assert main(["init", "-c", str(target), "--force"]) == 0


def test_status_with_a_mistyped_state_directory_is_an_error_not_an_empty_report(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    missing = tmp_path / "typo"
    assert main(["status", "--state", str(missing)]) == 2
    assert "--state" in capsys.readouterr().err
    assert not missing.exists()


def test_status_on_an_existing_empty_state_directory_is_still_a_clean_empty_report(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["status", "--state", str(tmp_path)]) == 0
    assert "no subscriptions recorded" in capsys.readouterr().out
