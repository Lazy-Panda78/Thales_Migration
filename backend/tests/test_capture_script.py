"""The capture script never touches a project by accident and understands real files."""
from __future__ import annotations

import pytest


def test_capture_script_needs_a_confirmed_project(monkeypatch, capsys):
    from scripts import capture_datastream_fixtures as cap

    args = "x --project a --confirm-project b --location l --source-profile s --destination-profile d --bucket b --out o"
    monkeypatch.setattr("sys.argv", args.split())
    with pytest.raises(SystemExit):
        cap.main()
    assert "must repeat" in capsys.readouterr().err


def test_capture_report_reads_real_files():
    from scripts.capture_datastream_fixtures import report
    from tests.test_cdc_events import FIXTURES

    assert report([FIXTURES / "my_table-simpleTest-pk-update.avro"])["events"] == 2
