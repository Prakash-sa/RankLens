"""Verify that a Linux ENOSPC event sink preserves MPI and summary evidence."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from ranklens.analyzer import analyze
from ranklens.runner import instrumented_environment


launcher, library, executable = sys.argv[1:]
with tempfile.TemporaryDirectory() as temporary:
    output = Path(temporary)
    failed_stream = output / "rank-00000-events.jsonl"
    failed_stream.symlink_to("/dev/full")
    result = subprocess.run(
        [launcher, "-n", "2", executable],
        env=instrumented_environment(Path(library), output),
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert b"completed on 2 ranks" in result.stdout
    failed_stream.unlink()

    rank_zero = json.loads((output / "rank-00000-summary.json").read_text())
    rank_one = json.loads((output / "rank-00001-summary.json").read_text())
    failed = rank_zero["context"]
    healthy = rank_one["context"]
    assert failed["writer_failed"] == "true"
    assert failed["events_written"] == "0"
    assert rank_zero["mpi_calls"] > 0
    assert int(failed["events_dropped"]) == rank_zero["mpi_calls"]
    assert healthy["writer_failed"] == "false"
    assert rank_one["mpi_calls"] > 0
    assert int(healthy["events_written"]) == rank_one["mpi_calls"]
    report = analyze(output)
    assert report.complete
    assert report.coverage["event_detail"] == "partial"
    assert "event_writer_failed" in report.coverage["reasons"]
    assert "event_limit_reached" not in report.coverage["reasons"]
