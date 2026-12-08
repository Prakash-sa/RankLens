"""Portable report bundles, controlled comparisons, and a local capture catalog."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import time
import zipfile
from pathlib import Path
from typing import Optional

from .analyzer import analyze, TelemetryError
from .report import render_html
from .runner import instrumented_environment, _forward_macos_openmpi_environment


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * percentile
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return ordered[int(rank)]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (rank - lower)


def _bootstrap_interval(
    values: list[float], statistic, *, confidence: float = 0.95, samples: int = 5000
) -> list[float]:
    """Return a deterministic percentile-bootstrap interval for observed trials.

    This quantifies sampling uncertainty in the recorded run; it does not model
    unobserved workload, placement, or system-noise regimes.
    """

    if not values:
        return [0.0, 0.0]
    generator = random.Random(0)
    estimates = [
        statistic([values[generator.randrange(len(values))] for _ in values])
        for _ in range(samples)
    ]
    tail = (1.0 - confidence) / 2.0
    return [_percentile(estimates, tail), _percentile(estimates, 1.0 - tail)]


def _distribution(values: list[float]) -> dict:
    """Summarize observed samples without implying a population model."""
    median = statistics.median(values)
    deviations = [abs(value - median) for value in values]
    return {
        "values": values,
        "minimum": min(values),
        "p05": _percentile(values, 0.05),
        "median": median,
        "p95": _percentile(values, 0.95),
        "maximum": max(values),
        "median_absolute_deviation": statistics.median(deviations),
    }


def _sha256_file(path: Path) -> Optional[str]:
    if not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def export_csv(result, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["rank", "hostname", "runtime_ns", "mpi_time_ns", "straggler"])
        for rank in result.ranks:
            host = rank["hostname"]
            if host.startswith(("=", "+", "-", "@", "\t", "\r")):
                host = "'" + host
            writer.writerow([rank["rank"], host, rank["runtime_ns"], rank["mpi_time_ns"],
                             rank["rank"] in result.straggler_ranks])


def bundle(result, destination: Path) -> None:
    """A report archive is readable offline and contains no executable collector."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(destination, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("analysis.json", json.dumps(result.to_dict(), indent=2, allow_nan=False))
        archive.writestr("report.html", render_html(result))
        archive.writestr("README.txt", "Open report.html in a browser, or import analysis.json into RankLens.\n")


def compare(baseline, candidate, hourly_rate=None) -> dict:
    workload = baseline.metadata.get("workload")
    same_workload = bool(workload and workload == candidate.metadata.get("workload"))
    comparable = same_workload and baseline.complete and candidate.complete and not (
        baseline.synthetic or candidate.synthetic)
    base, current = baseline.runtime_max_ns, candidate.runtime_max_ns
    result = {
        "baseline": baseline.source, "candidate": candidate.source,
        "workload": workload, "comparable": comparable,
        "reason": "matching declared workload and complete captures" if comparable else
                  "requires matching nonempty workload identity, complete captures, and nonsynthetic data",
        "baseline_max_ns": base, "candidate_max_ns": current,
        "runtime_change_percent": (current / base - 1) * 100 if base else None,
        "speedup": base / current if comparable and current else None,
        "rank_count": [baseline.world_size, candidate.world_size],
        "mpi_fraction": [baseline.mpi_fraction, candidate.mpi_fraction],
        "scientific_equivalence": "not verified; workload identity is user-declared",
    }
    if hourly_rate is not None:
        if not math.isfinite(hourly_rate) or hourly_rate < 0:
            raise ValueError("hourly rate must be finite and non-negative")
        result["estimated_cost"] = {
            "basis": "user-supplied total allocation hourly rate; captured max runtime excludes queue and launch time",
            "hourly_rate": hourly_rate,
            "baseline": base / 3_600_000_000_000 * hourly_rate,
            "candidate": current / 3_600_000_000_000 * hourly_rate,
        }
    return result


def catalog(database: Path, directory=None) -> list:
    """Transactional, content-addressed report ingestion; safe to repeat after interruption."""
    database.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(database, timeout=10) as connection:
        connection.execute("CREATE TABLE IF NOT EXISTS captures (id TEXT PRIMARY KEY, source TEXT, report TEXT NOT NULL)")
        if directory is not None:
            result = analyze(directory)
            report = json.dumps(result.to_dict(), sort_keys=True, allow_nan=False)
            identity = hashlib.sha256(report.encode()).hexdigest()
            connection.execute("INSERT OR IGNORE INTO captures VALUES (?, ?, ?)", (identity, result.source, report))
        return [{"id": row[0], "source": row[1], "analysis": json.loads(row[2])}
                for row in connection.execute("SELECT id, source, report FROM captures ORDER BY rowid DESC")]


def benchmark(
    command,
    library: Path,
    output: Path,
    repeats=3,
    timeout=300,
    *,
    warmups: int = 1,
    mode: str = "summary",
    require_output_match: bool = False,
    max_median_overhead_percent: Optional[float] = None,
    max_p95_overhead_percent: Optional[float] = None,
    max_median_added_time_ms: Optional[float] = None,
    max_p95_added_time_ms: Optional[float] = None,
) -> dict:
    """Warm up, then alternate baseline/instrumented trials and enforce optional budgets."""
    if (
        not command
        or repeats < 2
        or repeats > 100
        or warmups < 0
        or warmups > 20
        or not math.isfinite(timeout)
        or timeout <= 0
        or mode not in {"summary", "detail"}
    ):
        raise ValueError(
            "provide a command, 2–100 repeats, 0–20 warmups, positive finite timeout, "
            "and valid mode"
        )
    for budget in (
        max_median_overhead_percent,
        max_p95_overhead_percent,
        max_median_added_time_ms,
        max_p95_added_time_ms,
    ):
        if budget is not None and (not math.isfinite(budget) or budget < 0):
            raise ValueError("overhead budgets must be finite and non-negative")
    output.mkdir(parents=True, exist_ok=False)
    report_path = output / "benchmark.json"
    report = {
        "command": list(command),
        "mode": mode,
        "warmup_pairs": warmups,
        "repeats": repeats,
        "warmups": [],
        "trials": [],
        "environment": {
            "ranklens_trace_events": "1" if mode == "detail" else "0",
            "python_hash_seed": os.environ.get("PYTHONHASHSEED", ""),
            "operating_system": platform.system(),
            "os_release": platform.release(),
            "machine": platform.machine(),
            "logical_cpu_count": os.cpu_count(),
            "python_version": platform.python_version(),
            "command_executable": shutil.which(str(command[0])),
            "interceptor_path": str(library.resolve()),
            "interceptor_sha256": _sha256_file(library),
        },
    }

    def run_sample(kind: str, index: int, instrumented: bool) -> dict:
        directory = output / f"{kind}-{index}-{'instrumented' if instrumented else 'baseline'}"
        directory.mkdir()
        env = instrumented_environment(library, directory) if instrumented else None
        if env is not None:
            env["RANKLENS_TRACE_EVENTS"] = "1" if mode == "detail" else "0"
        launch = _forward_macos_openmpi_environment(command, env) if env else command
        started = time.perf_counter_ns()
        failure = None
        return_code = None
        try:
            completed = subprocess.run(
                launch, env=env, capture_output=True, timeout=timeout, check=False
            )
            stdout, stderr = completed.stdout, completed.stderr
            return_code = completed.returncode
            if return_code:
                failure = "nonzero_exit"
        except subprocess.TimeoutExpired as exc:
            stdout, stderr = exc.stdout or b"", exc.stderr or b""
            failure = "timeout"
        except OSError as exc:
            stdout, stderr = b"", str(exc).encode("utf-8", errors="replace")
            failure = "launch_error"
        elapsed = time.perf_counter_ns() - started
        (directory / "stdout.txt").write_bytes(stdout)
        (directory / "stderr.txt").write_bytes(stderr)
        sample = {
            kind: index,
            "instrumented": instrumented,
            "directory": directory.name,
            "elapsed_ns": elapsed,
            "return_code": return_code,
            "stdout_sha256": hashlib.sha256(stdout).hexdigest(),
            "stderr_sha256": hashlib.sha256(stderr).hexdigest(),
        }
        if instrumented and failure is None:
            try:
                captured = analyze(directory)
            except TelemetryError as exc:
                failure = "invalid_capture"
                sample["capture_error"] = str(exc)
            else:
                sample["coverage"] = captured.coverage
                if not captured.complete:
                    failure = "incomplete_summary"
                elif mode == "detail" and (
                    captured.coverage["event_detail"] != "observed"
                    or captured.coverage["request_lifecycle"] == "partial"
                ):
                    failure = "incomplete_detail"
        if failure is not None:
            sample["failure"] = failure
        return sample

    for kind, key, count in (("warmup", "warmups", warmups), ("trial", "trials", repeats)):
        for index in range(count):
            for instrumented in ([False, True] if index % 2 == 0 else [True, False]):
                sample = run_sample(kind, index, instrumented)
                report[key].append(sample)
                if "failure" in sample:
                    report.update(status="aborted", budget={"conclusive": False, "passed": False})
                    report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                    raise ValueError(
                        f"benchmark aborted ({sample['failure']}); inspect {report_path}"
                    )
    trials = report["trials"]
    baseline = statistics.median(t["elapsed_ns"] for t in trials if not t["instrumented"])
    measured = statistics.median(t["elapsed_ns"] for t in trials if t["instrumented"])
    baseline_times = [t["elapsed_ns"] for t in trials if not t["instrumented"]]
    instrumented_times = [t["elapsed_ns"] for t in trials if t["instrumented"]]
    paired_overheads = []
    paired_added_time = []
    for trial in range(repeats):
        baseline_elapsed = next(t["elapsed_ns"] for t in trials if t["trial"] == trial and not t["instrumented"])
        measured_elapsed = next(t["elapsed_ns"] for t in trials if t["trial"] == trial and t["instrumented"])
        paired_overheads.append((measured_elapsed / baseline_elapsed - 1) * 100)
        paired_added_time.append(measured_elapsed - baseline_elapsed)
    median_overhead = statistics.median(paired_overheads)
    p95_overhead = _percentile(paired_overheads, 0.95)
    median_interval = _bootstrap_interval(paired_overheads, statistics.median)
    p95_interval = _bootstrap_interval(
        paired_overheads, lambda sample: _percentile(sample, 0.95)
    )
    median_added_time = statistics.median(paired_added_time)
    p95_added_time = _percentile(paired_added_time, 0.95)
    median_added_interval = _bootstrap_interval(paired_added_time, statistics.median)
    p95_added_interval = _bootstrap_interval(
        paired_added_time, lambda sample: _percentile(sample, 0.95)
    )
    paired_output_match = []
    for trial in range(repeats):
        baseline_trial = next(
            sample for sample in trials
            if sample["trial"] == trial and not sample["instrumented"]
        )
        instrumented_trial = next(
            sample for sample in trials
            if sample["trial"] == trial and sample["instrumented"]
        )
        paired_output_match.append(
            baseline_trial["stdout_sha256"] == instrumented_trial["stdout_sha256"]
            and baseline_trial["stderr_sha256"] == instrumented_trial["stderr_sha256"]
        )
    output_match_passed = all(paired_output_match)
    baseline_first_overheads = [
        paired_overheads[trial] for trial in range(repeats) if trial % 2 == 0
    ]
    instrumented_first_overheads = [
        paired_overheads[trial] for trial in range(repeats) if trial % 2 == 1
    ]
    baseline_first_median = statistics.median(baseline_first_overheads)
    instrumented_first_median = (
        statistics.median(instrumented_first_overheads)
        if instrumented_first_overheads
        else None
    )
    budget_requested = (
        max_median_overhead_percent is not None
        or max_p95_overhead_percent is not None
        or max_median_added_time_ms is not None
        or max_p95_added_time_ms is not None
    )
    minimum_budget_repeats = 5
    conclusive = repeats >= minimum_budget_repeats
    budget = {
        "max_median_overhead_percent": max_median_overhead_percent,
        "max_p95_overhead_percent": max_p95_overhead_percent,
        "max_median_added_time_ms": max_median_added_time_ms,
        "max_p95_added_time_ms": max_p95_added_time_ms,
        "minimum_repeats": minimum_budget_repeats,
        "conclusive": conclusive,
        "require_output_match": require_output_match,
        "output_match_passed": output_match_passed,
        "passed": (
            (not budget_requested or conclusive)
            and (not require_output_match or output_match_passed)
            and (
                max_median_overhead_percent is None
                or median_interval[1] <= max_median_overhead_percent
            )
            and (
                max_p95_overhead_percent is None
                or p95_interval[1] <= max_p95_overhead_percent
            )
            and (
                max_median_added_time_ms is None
                or median_added_interval[1] <= max_median_added_time_ms * 1_000_000
            )
            and (
                max_p95_added_time_ms is None
                or p95_added_interval[1] <= max_p95_added_time_ms * 1_000_000
            )
        ),
    }
    result = {
        **report,
        "status": "completed",
        "baseline_median_ns": baseline,
        "instrumented_median_ns": measured,
        "overhead_percent": (measured / baseline - 1) * 100,
        "paired_overhead_percent": paired_overheads,
        "paired_median_overhead_percent": median_overhead,
        "paired_p95_overhead_percent": p95_overhead,
        "paired_median_overhead_ci95_percent": median_interval,
        "paired_p95_overhead_ci95_percent": p95_interval,
        "paired_added_time_ns": paired_added_time,
        "paired_median_added_time_ns": median_added_time,
        "paired_p95_added_time_ns": p95_added_time,
        "paired_median_added_time_ci95_ns": median_added_interval,
        "paired_p95_added_time_ci95_ns": p95_added_interval,
        "paired_output_match": paired_output_match,
        "distributions": {
            "baseline_elapsed_ns": _distribution(baseline_times),
            "instrumented_elapsed_ns": _distribution(instrumented_times),
            "paired_overhead_percent": _distribution(paired_overheads),
            "paired_added_time_ns": _distribution(paired_added_time),
        },
        "order_effect": {
            "baseline_first_pairs": len(baseline_first_overheads),
            "instrumented_first_pairs": len(instrumented_first_overheads),
            "baseline_first_median_overhead_percent": baseline_first_median,
            "instrumented_first_median_overhead_percent": instrumented_first_median,
            "median_difference_percent_points": (
                baseline_first_median - instrumented_first_median
                if instrumented_first_median is not None
                else None
            ),
            "interpretation": (
                "A large difference can indicate launch-order drift or system noise; "
                "it does not identify a cause."
            ),
        },
        "statistics": {
            "confidence_level": 0.95,
            "method": "deterministic percentile bootstrap over paired trials",
            "bootstrap_samples": 5000,
            "scope": "sampling uncertainty for this recorded run only",
        },
        "budget": budget,
        "stdout_equal": len({t["stdout_sha256"] for t in trials}) == 1,
        "stderr_equal": len({t["stderr_sha256"] for t in trials}) == 1,
        "scope": (
            "wall-clock launcher time; stdout/stderr equality does not prove scientific "
            "equivalence; summary mode disables event tracing"
        ),
    }
    report_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if not budget["passed"]:
        raise ValueError(
            "benchmark acceptance gate failed or evidence was inconclusive; "
            f"inspect {output / 'benchmark.json'}"
        )
    return result
