"""A state file with the wrong shape is a one-line error, not a traceback.

Found by running `eventwake status --state DIR` against hand-edited state files: `subscriptions` holding a
non-object crashed status with AttributeError, a `pending` entry without `key` crashed with KeyError (and
would crash `run` on start), and a non-integer `seq` only failed on the first accepted event.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from eventwake.cli import main
from eventwake.state import Store

GOOD_PENDING = {"key": "sub-1", "seq": 1, "server": "s", "event": "e", "occurrence": {"eventId": "x"}}


@pytest.mark.parametrize("doc,fragment", [
    ({"version": 1, "subscriptions": {"a": 5}, "pending": []}, "subscription 'a' is not an object"),
    ({"version": 1, "subscriptions": [], "pending": []}, "'subscriptions' is not an object"),
    ({"version": 1, "subscriptions": {}, "pending": {}}, "'pending' is not a list"),
    ({"version": 1, "subscriptions": {}, "pending": [7]}, "pending[0] is not an object"),
    ({"version": 1, "subscriptions": {}, "pending": [{"seq": 1}]}, "pending[0] lacks a valid"),
    ({"version": 1, "subscriptions": {}, "pending": [{**GOOD_PENDING, "seq": "x"}]}, "pending[0] lacks a valid"),
    ({"version": 1, "subscriptions": {}, "pending": [{**GOOD_PENDING, "occurrence": 3}]}, "pending[0] lacks a valid"),
    ({"version": 1, "seq": "x", "subscriptions": {}, "pending": []}, "'seq' is not an integer"),
])
def test_wrong_shaped_state_is_refused_with_one_line(tmp_path: Path, capsys: pytest.CaptureFixture[str],
                                                     doc: dict[str, object], fragment: str) -> None:
    (tmp_path / "state.json").write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="damaged state file"):
        Store(tmp_path)
    assert main(["status", "--state", str(tmp_path)]) == 2
    err = capsys.readouterr().err
    assert fragment in err, err
    assert "Traceback" not in err


def test_a_well_formed_state_still_loads(tmp_path: Path) -> None:
    doc = {"version": 1, "seq": 1, "subscriptions": {"sub-1": {"cursor": "c"}}, "pending": [GOOD_PENDING]}
    (tmp_path / "state.json").write_text(json.dumps(doc), encoding="utf-8")
    store = Store(tmp_path)
    assert [d.seq for d in store.pending()] == [1]


# --- an unusable state directory or config path is a one-line error, not a traceback --------------------
# Found with argprobe 0.2.0 plus hand probes on 0.1.3: `tail --state /nonexistent/dir/x` and `run -c <dir>`
# both ended in a Python traceback (exit 1). The state tests need a parent the user cannot write to, which
# root can always write to, so they are skipped there.

needs_non_root = pytest.mark.skipif(os.geteuid() == 0, reason="root can write to any directory")


def _unwritable_state(tmp_path: Path) -> Path:
    ro = tmp_path / "ro"
    ro.mkdir()
    ro.chmod(0o500)
    return ro / "sub" / "state"


@needs_non_root
def test_acquire_reports_an_uncreatable_state_dir(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="cannot use .* as the state directory"):
        Store(_unwritable_state(tmp_path)).acquire()


@needs_non_root
def test_tail_with_an_uncreatable_state_dir_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc = main(["tail", "http://127.0.0.1:9/mcp", "ledger.entry", "-n", "1", "--state", str(_unwritable_state(tmp_path))])
    err = capsys.readouterr().err
    assert rc == 2
    assert "state directory" in err and "Traceback" not in err, err


def test_run_with_a_config_that_is_a_directory_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc = main(["run", "-c", str(tmp_path), "--dry-run", "-n", "1"])
    err = capsys.readouterr().err
    assert rc == 2
    assert "is a directory" in err and "Traceback" not in err, err


def test_config_that_is_not_utf8_text_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    bad = tmp_path / "eventwake.toml"
    bad.write_bytes(b"\xff\xfe\x00bad")
    rc = main(["run", "-c", str(bad)])
    err = capsys.readouterr().err
    assert rc == 2
    assert "not valid UTF-8" in err and "Traceback" not in err, err
