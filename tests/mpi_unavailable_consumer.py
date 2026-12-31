"""Verify capture I/O failures do not fail the MPI application."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from ranklens.runner import (
    _forward_macos_openmpi_environment,
    instrumented_environment,
)


launcher, library, executable = sys.argv[1:]
with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    blocked_output = root / "capture-blocked-by-file"
    blocked_output.write_text("not a directory", encoding="utf-8")
    environment = instrumented_environment(Path(library), blocked_output)
    command = _forward_macos_openmpi_environment(
        [launcher, "-n", "2", executable], environment
    )

    completed = subprocess.run(
        command,
        env=environment,
        capture_output=True,
        check=False,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    assert blocked_output.is_file()
    assert blocked_output.read_text(encoding="utf-8") == "not a directory"
    assert list(root.glob("rank-*-summary.json")) == []

    capture = root / "summary-rename-failure"
    blocked_summary = capture / "rank-00000-summary.json"
    blocked_summary.mkdir(parents=True)
    marker = blocked_summary / "keep"
    marker.write_text("existing destination", encoding="utf-8")
    environment = instrumented_environment(Path(library), capture)
    command = _forward_macos_openmpi_environment(
        [launcher, "-n", "2", executable], environment
    )
    completed = subprocess.run(command, env=environment, capture_output=True, timeout=30)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    assert b"completed on 2 ranks" in completed.stdout
    assert completed.stderr.count(b"could not publish final summary for MPI rank 0") == 1
    assert b"could not publish final summary for MPI rank 1" not in completed.stderr
    assert marker.read_text(encoding="utf-8") == "existing destination"
    assert not list(capture.glob("*.tmp"))
    healthy = json.loads((capture / "rank-00001-summary.json").read_text())
    assert healthy["complete"] and healthy["capture_state"] == "finalized"
