import json
import subprocess
import tempfile
import unittest
import zipfile
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ranklens.analyzer import analyze, TelemetryError
from ranklens.demo import write_demo
from ranklens.runner import run, RunnerError, discover_library
from ranklens.workflows import bundle, benchmark, compare, catalog, export_csv


HEALTHY_CAPTURE = SimpleNamespace(
    complete=True, coverage={"event_detail": "observed", "request_lifecycle": "observed"}
)


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name)
        self.capture = self.path / "capture"
        write_demo(self.capture)

    def test_malformed_events_are_warnings(self):
        path = self.capture / "rank-00000-events.jsonl"
        original = path.read_bytes()
        # Keep valid records on both sides of the damaged UTF-8 line.
        first, rest = original.split(b"\n", 1)
        path.write_bytes(first + b'\n{"bad":"\xff"}\n' + rest
                         + b'[]\nnull\n{broken\n{"operation":"MPI_Send","rank":-1,"peer":2,"payload_bytes":-8}\n')
        result = analyze(self.capture)
        self.assertEqual(len(result.warnings), 5)
        self.assertTrue(result.synthetic)
        self.assertEqual(sum(row["calls"] for row in result.timeline), 32)
        self.assertEqual(result.coverage["event_detail"], "partial")
        self.assertIn("event_records_rejected", result.coverage["reasons"])

    def test_rank_and_schema_validation(self):
        path = self.capture / "rank-00000-summary.json"
        original = json.loads(path.read_text())
        for key, value in [("world_size", 0), ("rank", 4), ("schema_version", True), ("synthetic", "false")]:
            with self.subTest(key=key):
                path.write_text(json.dumps({**original, key: value}))
                with self.assertRaises(TelemetryError):
                    analyze(self.capture)
        path.write_text(json.dumps(original))
        for threshold in (float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                analyze(self.capture, threshold)

    def test_partial_capture(self):
        (self.capture / "rank-00003-summary.json").unlink()
        self.assertFalse(analyze(self.capture).complete)

    def test_bundle_and_csv(self):
        result = analyze(self.capture)
        bundle(result, self.path / "report.zip")
        with zipfile.ZipFile(self.path / "report.zip") as archive:
            self.assertEqual(json.loads(archive.read("analysis.json"))["synthetic"], True)
            self.assertIn(b"SYNTHETIC DATA", archive.read("report.html"))
        export_csv(result, self.path / "ranks.csv")
        self.assertEqual(len((self.path / "ranks.csv").read_text().splitlines()), 5)

    def test_comparison_requires_provenance(self):
        result = analyze(self.capture)
        self.assertFalse(compare(result, result)["comparable"])
        result.synthetic = False
        result.metadata = {"workload": "input-sha256"}
        self.assertEqual(compare(result, result)["speedup"], 1)
        result.complete = False
        self.assertFalse(compare(result, result)["comparable"])

    def test_catalog_idempotent(self):
        database = self.path / "catalog.db"
        first = catalog(database, self.capture)
        second = catalog(database, self.capture)
        self.assertEqual(len(second), 1)
        self.assertEqual(first, second)

    def test_runner_rejects_reuse_and_explicit_missing_library(self):
        with self.assertRaises(RunnerError):
            run(["solver"], Path("fake.so"), self.capture)
        with self.assertRaises(RunnerError):
            discover_library(self.path / "missing.so")

    def test_failed_launch_leaves_metadata(self):
        with patch("ranklens.runner.subprocess.run", side_effect=FileNotFoundError("missing")):
            self.assertEqual(run(["nonexistent"], Path("library.so"), self.path / "run"), 127)
        data = json.loads((self.path / "run/run.json").read_text())
        self.assertEqual(data["state"], "failed")
        self.assertEqual(len(data["run_id"]), 32)

    def test_benchmark_records_summary_mode_budget_evidence(self):
        class Completed:
            returncode = 0
            stdout = b"same-science-output\n"
            stderr = b""

        clock = 0
        timing_values = []
        for trial in range(5):
            durations = [100, 115] if trial % 2 == 0 else [115, 100]
            for duration in durations:
                timing_values.extend((clock, clock + duration))
                clock += duration + 10
        timings = iter(timing_values)
        seen_env = []

        def run_trial(command, **kwargs):
            seen_env.append(kwargs.get("env"))
            return Completed()

        with ExitStack() as stack:
            stack.enter_context(patch("ranklens.workflows.subprocess.run", side_effect=run_trial))
            stack.enter_context(
                patch("ranklens.workflows.time.perf_counter_ns", side_effect=lambda: next(timings))
            )
            stack.enter_context(
                patch("ranklens.workflows.analyze", return_value=HEALTHY_CAPTURE)
            )
            result = benchmark(
                ["solver", "input.json"],
                Path("libranklens_mpi.so"),
                self.path / "benchmark",
                repeats=5,
                warmups=0,
                max_median_overhead_percent=25,
                max_p95_overhead_percent=40,
            )

        self.assertEqual(result["mode"], "summary")
        self.assertEqual(len(result["paired_overhead_percent"]), 5)
        self.assertAlmostEqual(result["paired_median_overhead_percent"], 15.0)
        self.assertAlmostEqual(result["paired_p95_overhead_percent"], 15.0)
        self.assertEqual(result["paired_added_time_ns"], [15, 15, 15, 15, 15])
        self.assertEqual(result["paired_median_added_time_ns"], 15)
        self.assertEqual(result["paired_p95_added_time_ns"], 15.0)
        for interval in (
            result["paired_median_overhead_ci95_percent"],
            result["paired_p95_overhead_ci95_percent"],
        ):
            self.assertAlmostEqual(interval[0], 15.0)
            self.assertAlmostEqual(interval[1], 15.0)
        self.assertTrue(result["budget"]["conclusive"])
        self.assertTrue(result["budget"]["passed"])
        self.assertTrue(result["stdout_equal"])
        self.assertEqual(
            result["distributions"]["baseline_elapsed_ns"]["values"],
            [100, 100, 100, 100, 100],
        )
        self.assertEqual(
            result["distributions"]["paired_added_time_ns"]["median_absolute_deviation"],
            0,
        )
        self.assertAlmostEqual(
            result["order_effect"]["median_difference_percent_points"], 0.0
        )
        self.assertIn("python_version", result["environment"])
        self.assertIsNone(result["environment"]["interceptor_sha256"])
        instrumented_envs = [env for env in seen_env if env is not None]
        self.assertEqual(
            [env["RANKLENS_TRACE_EVENTS"] for env in instrumented_envs],
            ["0", "0", "0", "0", "0"],
        )
        saved = json.loads((self.path / "benchmark" / "benchmark.json").read_text())
        self.assertAlmostEqual(saved["paired_p95_overhead_percent"], 15.0)

    def test_benchmark_writes_report_before_budget_failure(self):
        class Completed:
            returncode = 0
            stdout = b"same\n"
            stderr = b""

        timings = iter([100, 200, 300, 500, 600, 800, 900, 1000])
        with ExitStack() as stack:
            stack.enter_context(patch("ranklens.workflows.subprocess.run", return_value=Completed()))
            stack.enter_context(
                patch("ranklens.workflows.time.perf_counter_ns", side_effect=lambda: next(timings))
            )
            stack.enter_context(
                patch("ranklens.workflows.analyze", return_value=HEALTHY_CAPTURE)
            )
            with self.assertRaisesRegex(ValueError, "acceptance gate failed"):
                benchmark(
                    ["solver"],
                    Path("libranklens_mpi.so"),
                    self.path / "failed-budget",
                    repeats=2,
                    warmups=0,
                    mode="detail",
                    max_median_overhead_percent=10,
                )
        saved = json.loads((self.path / "failed-budget" / "benchmark.json").read_text())
        self.assertFalse(saved["budget"]["passed"])
        self.assertFalse(saved["budget"]["conclusive"])
        self.assertEqual(saved["environment"]["ranklens_trace_events"], "1")

    def test_benchmark_keeps_logs_and_rejects_incomplete_launch_evidence(self):
        for failure, outcome, stdout in (
            ("timeout", subprocess.TimeoutExpired(["solver"], 1, output=b"partial"), b"partial"),
            ("launch_error", FileNotFoundError("solver"), b""),
            ("nonzero_exit", subprocess.CompletedProcess(["solver"], 7, b"failed", b""), b"failed"),
        ):
            with self.subTest(failure=failure):
                output = self.path / failure
                with patch("ranklens.workflows.subprocess.run", side_effect=[outcome]):
                    with self.assertRaisesRegex(ValueError, failure):
                        benchmark(["solver"], Path("library.so"), output, warmups=1)
                report = json.loads((output / "benchmark.json").read_text())
                self.assertEqual(report["status"], "aborted")
                self.assertFalse(report["budget"]["passed"])
                self.assertEqual(report["trials"], [])
                sample, = report["warmups"]
                self.assertEqual(sample["failure"], failure)
                self.assertEqual((output / sample["directory"] / "stdout.txt").read_bytes(), stdout)

    def test_benchmark_rejects_invalid_instrumented_capture(self):
        output = self.path / "invalid-capture"
        completed = subprocess.CompletedProcess(["solver"], 0, b"ok", b"")
        with patch("ranklens.workflows.subprocess.run", return_value=completed):
            with self.assertRaisesRegex(ValueError, "invalid_capture"):
                benchmark(["solver"], Path("library.so"), output, warmups=0)
        report = json.loads((output / "benchmark.json").read_text())
        self.assertEqual(len(report["trials"]), 2)
        self.assertEqual(report["trials"][1]["failure"], "invalid_capture")
        self.assertFalse(report["budget"]["conclusive"])

    def test_benchmark_does_not_pass_a_budget_with_too_few_pairs(self):
        class Completed:
            returncode = 0
            stdout = b"same\n"
            stderr = b""

        timings = iter([0, 100, 110, 210, 220, 320, 330, 430])
        destination = self.path / "inconclusive-budget"
        with ExitStack() as stack:
            stack.enter_context(
                patch("ranklens.workflows.subprocess.run", return_value=Completed())
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.time.perf_counter_ns",
                    side_effect=lambda: next(timings),
                )
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.analyze",
                    return_value=HEALTHY_CAPTURE,
                )
            )
            with self.assertRaisesRegex(ValueError, "inconclusive"):
                benchmark(
                    ["solver"],
                    Path("libranklens_mpi.so"),
                    destination,
                    repeats=2,
                    warmups=0,
                    max_median_overhead_percent=100,
                )

        saved = json.loads((destination / "benchmark.json").read_text())
        self.assertFalse(saved["budget"]["conclusive"])
        self.assertFalse(saved["budget"]["passed"])

    def test_benchmark_can_gate_absolute_added_time_for_short_runs(self):
        class Completed:
            returncode = 0
            stdout = b"same\n"
            stderr = b""

        clock = 0
        timing_values = []
        for trial in range(5):
            durations = [1_000_000, 3_000_000] if trial % 2 == 0 else [3_000_000, 1_000_000]
            for duration in durations:
                timing_values.extend((clock, clock + duration))
                clock += duration + 100
        timings = iter(timing_values)
        destination = self.path / "absolute-budget"
        with ExitStack() as stack:
            stack.enter_context(
                patch("ranklens.workflows.subprocess.run", return_value=Completed())
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.time.perf_counter_ns",
                    side_effect=lambda: next(timings),
                )
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.analyze",
                    return_value=HEALTHY_CAPTURE,
                )
            )
            with self.assertRaisesRegex(ValueError, "acceptance gate failed"):
                benchmark(
                    ["solver"],
                    Path("libranklens_mpi.so"),
                    destination,
                    repeats=5,
                    warmups=0,
                    max_median_added_time_ms=1.0,
                )

        saved = json.loads((destination / "benchmark.json").read_text())
        self.assertTrue(saved["budget"]["conclusive"])
        self.assertFalse(saved["budget"]["passed"])
        self.assertEqual(saved["paired_median_added_time_ns"], 2_000_000)

    def test_benchmark_discards_validated_warmup_pairs(self):
        class Completed:
            returncode = 0
            stdout = b"same\n"
            stderr = b""

        # The slow warmup pair must not affect the two measured 10% overhead pairs.
        timings = iter(
            [
                0, 1_000, 2_000, 3_500,
                4_000, 4_100, 5_000, 5_110,
                6_000, 6_110, 7_000, 7_100,
            ]
        )
        destination = self.path / "warmup-benchmark"
        with ExitStack() as stack:
            stack.enter_context(
                patch("ranklens.workflows.subprocess.run", return_value=Completed())
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.time.perf_counter_ns",
                    side_effect=lambda: next(timings),
                )
            )
            analyze_capture = stack.enter_context(
                patch(
                    "ranklens.workflows.analyze",
                    return_value=HEALTHY_CAPTURE,
                )
            )
            result = benchmark(
                ["solver"],
                Path("libranklens_mpi.so"),
                destination,
                repeats=2,
                warmups=1,
            )

        self.assertEqual(result["warmup_pairs"], 1)
        self.assertEqual(len(result["warmups"]), 2)
        for overhead in result["paired_overhead_percent"]:
            self.assertAlmostEqual(overhead, 10.0)
        self.assertEqual(analyze_capture.call_count, 3)
        self.assertTrue((destination / "warmup-0-instrumented" / "stdout.txt").exists())

    def test_benchmark_can_require_pairwise_output_equality(self):
        class Completed:
            returncode = 0
            stderr = b""

            def __init__(self, stdout):
                self.stdout = stdout

        outputs = iter((b"same\n", b"changed\n", b"same\n", b"same\n"))
        timings = iter((0, 100, 200, 310, 400, 510, 600, 700))
        destination = self.path / "output-gate"
        with ExitStack() as stack:
            stack.enter_context(
                patch(
                    "ranklens.workflows.subprocess.run",
                    side_effect=lambda *args, **kwargs: Completed(next(outputs)),
                )
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.time.perf_counter_ns",
                    side_effect=lambda: next(timings),
                )
            )
            stack.enter_context(
                patch(
                    "ranklens.workflows.analyze",
                    return_value=HEALTHY_CAPTURE,
                )
            )
            with self.assertRaisesRegex(ValueError, "acceptance gate failed"):
                benchmark(
                    ["solver"],
                    Path("libranklens_mpi.so"),
                    destination,
                    repeats=2,
                    warmups=0,
                    require_output_match=True,
                )

        saved = json.loads((destination / "benchmark.json").read_text())
        self.assertEqual(saved["paired_output_match"], [False, True])
        self.assertTrue(saved["budget"]["require_output_match"])
        self.assertFalse(saved["budget"]["output_match_passed"])
        self.assertFalse(saved["budget"]["passed"])
