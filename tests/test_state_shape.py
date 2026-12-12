"""A state file with the wrong shape is a one-line error, not a traceback.

Found by running `eventwake status --state DIR` against hand-edited state files: `subscriptions` holding a
non-object crashed status with AttributeError, a `pending` entry without `key` crashed with KeyError (and
would crash `run` on start), and a non-integer `seq` only failed on the first accepted event.
"""

from __future__ import annotations

import json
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
