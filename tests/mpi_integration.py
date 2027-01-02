#!/usr/bin/env python3
"""Run a real MPI process under RankLens and validate the emitted contract."""

from __future__ import annotations

import argparse
import errno
import io
import shutil
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from ranklens.analyzer import analyze
from ranklens.cli import main as cli_main
from ranklens.runner import run


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mpiexec", required=True)
    parser.add_argument("--np-flag", required=True)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()

    if arguments.output.exists():
        shutil.rmtree(arguments.output)
    arguments.output.mkdir(parents=True)
    command = [arguments.mpiexec, arguments.np_flag, "2", str(arguments.executable)]
    return_code = run(command, arguments.library, arguments.output)
    if return_code != 0:
        raise RuntimeError(f"MPI integration command exited with {return_code}")

    result = analyze(arguments.output)
    if result.ranks_observed != 2:
        raise RuntimeError(f"expected two rank summaries, found {result.ranks_observed}")
    required_operations = {"MPI_Send", "MPI_Recv", "MPI_Allreduce", "MPI_Bcast", "MPI_Barrier"}
    missing = required_operations.difference(result.operations)
    if missing:
        raise RuntimeError(f"missing intercepted operations: {sorted(missing)}")
    if result.operations["MPI_Send"].calls != 40:
        raise RuntimeError("unexpected MPI_Send call count")
    assert result.coverage["event_detail"] == "observed", result.warnings

    (arguments.output / "rank-00000-events.jsonl").unlink()
    surviving_stream = arguments.output / "rank-00001-events.jsonl"
    lines = surviving_stream.read_bytes().splitlines(keepends=True)
    assert len(lines) > 1
    surviving_stream.write_bytes(b"".join(lines[:-1]))
    partial = analyze(arguments.output)
    assert partial.complete and partial.operations == result.operations
    assert partial.coverage["event_detail"] == "partial"
    assert {"rank_event_stream_missing", "event_record_count_mismatch"} <= set(partial.coverage["reasons"])

    failure_output = (arguments.output / "publication-failure").resolve()
    original_replace = Path.replace

    def fail_final_metadata(path, destination):
        if destination == failure_output / "run.json" and destination.exists():
            (failure_output / "report.html").mkdir()
            raise OSError(errno.ENOSPC, "No space left on device")
        return original_replace(path, destination)

    stderr = io.StringIO()
    with patch.object(Path, "replace", fail_final_metadata), redirect_stderr(stderr):
        code = cli_main([
            "run", "--library", str(arguments.library), "--output", str(failure_output),
            "--", *command,
        ])
    assert code == 0, stderr.getvalue()
    assert "could not publish final run metadata" in stderr.getvalue()
    assert "telemetry analysis was unavailable" in stderr.getvalue()
    assert not (failure_output / "run.json.tmp").exists()
    recovered = analyze(failure_output)
    assert recovered.ranks_observed == 2 and recovered.complete
    assert any("launcher outcome was not recorded" in warning for warning in recovered.warnings)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
