"""Validate benchmark acceptance and failure evidence with a real MPI capture."""

import io
import json
import os
import sys
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from ranklens.cli import main


launcher, library, executable = sys.argv[1:]
with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    for max_events, expected_status in (("1000", "completed"), ("1", "aborted")):
        destination = root / expected_status
        with patch.dict(os.environ, {"RANKLENS_MAX_EVENTS": max_events}):
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as stderr:
                code = main([
                    "benchmark", "--library", library, "--output", str(destination),
                    "--repeats", "2", "--warmups", "0", "--timeout", "15",
                    "--mode", "detail", "--require-output-match",
                    "--", launcher, "-n", "2", executable,
                ])
        assert code == (0 if expected_status == "completed" else 2), stderr.getvalue()
        report = json.loads((destination / "benchmark.json").read_text())
        assert report["status"] == expected_status
        sample = report["trials"][1]
        assert sample["coverage"]["summary"] == "complete"
        if expected_status == "completed":
            assert report["paired_output_match"] == [True, True]
            assert sample["coverage"]["event_detail"] == "observed"
        else:
            assert not report["budget"]["passed"]
            assert sample["failure"] == "incomplete_detail"
            assert "event_limit_reached" in sample["coverage"]["reasons"]
            assert "paired_overhead_percent" not in report
