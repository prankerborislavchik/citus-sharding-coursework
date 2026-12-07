"""Public CLI tests for the reproducible benchmark reporting boundary."""

import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


REPORT = Path(__file__).resolve().parents[1] / "report.py"
CSV_FIELDS = [
    "run_id", "client_id", "sequence", "phase", "latency_ms", "status", "error", "order_id"
]


class ReportCliTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.output = Path(self.directory.name)
        (self.output / "runs").mkdir()

    def add_run(self, repeat, latencies, elapsed=1, backend="postgres", orders=9600,
                clients=1, workload="recent", **changes):
        run_id = f"{backend}-{orders}-{clients}-{workload}-{repeat}"
        record = {
            "run_id": run_id, "backend": backend, "orders": orders,
            "clients": clients, "workload": workload, "repeat": repeat,
            "elapsed_seconds": elapsed, "samples_file": f"{run_id}.csv",
            "validation": {"ok": True}, "phase": "measured", "status": "complete",
            "operations": len(latencies), "warmup_operations": 32,
            "environment_ok": True, "generator_cpu_ok": True,
        }
        record.update(changes)
        (self.output / "runs" / f"{run_id}.json").write_text(json.dumps(record))
        with (self.output / "runs" / f"{run_id}.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=CSV_FIELDS)
            writer.writeheader()
            for number, latency in enumerate(latencies):
                writer.writerow({
                    "run_id": run_id, "client_id": number % clients, "sequence": number,
                    "phase": "measured", "latency_ms": latency, "status": "ok",
                    "error": "", "order_id": "",
                })
        return run_id

    def run_report(self, *arguments):
        return subprocess.run(
            [sys.executable, str(REPORT), str(self.output), *arguments],
            capture_output=True, text=True, check=False, timeout=180,
        )

    def read_csv(self, name):
        with (self.output / name).open(newline="") as stream:
            return list(csv.DictReader(stream))

    def add_matrix(self):
        configuration = {"host": "Тестовый Mac", "source_files": {"runner.py": "fixture"},
                         "containers": [{"name": "postgres", "cpus": 3, "memory_bytes": 1610612736}]}
        configuration_id = hashlib.sha256(json.dumps(
            configuration, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")).hexdigest()
        for backend in ("postgres", "citus"):
            for orders in (9600, 96000):
                for clients in (1, 8):
                    for workload in ("insert", "recent", "aggregate"):
                        for repeat in range(1, 6):
                            self.add_run(repeat, [1, 2] * 4, backend=backend, orders=orders,
                                         clients=clients, workload=workload,
                                         configuration_id=configuration_id)
        (self.output / "configuration.json").write_text(json.dumps(configuration))
        (self.output / "complete.json").write_text(json.dumps({"complete": True, "series": 120}))
        calibration = {f"{orders}/{workload}": {"operations": 8, "warmup_operations": 32}
                       for orders in (9600, 96000) for workload in ("insert", "recent", "aggregate")}
        (self.output / "calibration.json").write_text(json.dumps(calibration))

    def test_smoke_report_preserves_independent_repeat_statistics(self):
        self.add_run(1, [1, 2, 3, 4], elapsed=2)
        self.add_run(2, [10, 10, 20, 20], elapsed=8)
        self.add_run(3, [5, 5, 7, 7], elapsed=2)
        self.add_run(4, [7, 7, 9, 9], elapsed=2)
        self.add_run(5, [9, 9, 11, 11], elapsed=2)
        for path in (self.output / "runs").glob("*.json"):
            metadata = json.loads(path.read_text())
            metadata.pop("environment_ok")
            metadata.pop("generator_cpu_ok")
            path.write_text(json.dumps(metadata))

        result = self.run_report("--allow-incomplete")

        self.assertEqual(result.returncode, 0, result.stderr)
        runs = self.read_csv("summary-runs.csv")
        self.assertEqual(len(runs), 5)
        self.assertEqual(float(runs[0]["tps"]), 2)
        self.assertEqual(float(runs[0]["median_ms"]), 2.5)
        self.assertAlmostEqual(float(runs[0]["p95_ms"]), 3.85)
        self.assertEqual(runs[0]["successes"], "4")
        self.assertEqual(runs[0]["errors"], "0")
        groups = self.read_csv("summary.csv")
        self.assertEqual(len(groups), 1)
        self.assertEqual(groups[0]["repeats"], "5")
        self.assertEqual(float(groups[0]["tps_median"]), 2)
        self.assertEqual(float(groups[0]["tps_min"]), .5)
        self.assertEqual(float(groups[0]["tps_max"]), 2)
        self.assertEqual(float(groups[0]["median_ms_median"]), 8)
        self.assertEqual(float(groups[0]["p95_ms_median"]), 9)
        report = (self.output / "results.md").read_text()
        self.assertIn("INCOMPLETE", report)
        self.assertIn("linear interpolation", report)
        for metric in ("throughput", "p95"):
            self.assertTrue((self.output / f"{metric}.png").read_bytes().startswith(b"\x89PNG"))
            self.assertIn("<svg", (self.output / f"{metric}.svg").read_text())

    def test_failed_validation_cannot_be_published_as_a_smoke_report(self):
        self.add_run(1, [1, 2], validation={"ok": False})

        result = self.run_report("--allow-incomplete")

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("validation", result.stderr.lower())
        self.assertFalse((self.output / "summary.csv").exists())
        self.assertFalse((self.output / "throughput.png").exists())

    def test_malformed_metadata_has_an_actionable_error_without_charts(self):
        cases = [
            ({"samples_file": "../outside.csv"}, "samples_file"),
            ({"status": "failed"}, "status"),
            ({"phase": "warmup"}, "phase"),
            ({"elapsed_seconds": 0}, "elapsed_seconds"),
            ({"elapsed_seconds": float("nan")}, "elapsed_seconds"),
            ({"orders": True}, "orders"),
            ({"clients": 0}, "clients"),
            ({"backend": "other"}, "backend"),
            ({"workload": "other"}, "workload"),
            ({"repeat": 0}, "repeat"),
        ]
        for changes, field in cases:
            run_id = self.add_run(1, [1, 2])
            path = self.output / "runs" / f"{run_id}.json"
            metadata = json.loads(path.read_text())
            metadata.update(changes)
            path.write_text(json.dumps(metadata))
            result = self.run_report("--allow-incomplete")
            self.assertNotEqual(result.returncode, 0, field)
            self.assertIn(field, result.stderr, result.stderr)
            self.assertNotIn("Traceback", result.stderr)
            self.assertFalse((self.output / "throughput.png").exists())

    def test_invalid_samples_are_rejected_even_for_smoke_data(self):
        cases = [
            ({"latency_ms": "garbled"}, "latency_ms"),
            ({"latency_ms": "NaN"}, "latency_ms"),
            ({"latency_ms": "-1"}, "latency_ms"),
            ({"run_id": "unrelated"}, "run_id"),
            ({"phase": "warmup"}, "phase"),
            ({"status": "error", "error": "query failed"}, "error"),
            ({"status": "unknown"}, "status"),
            ({"error": "unexpected diagnostic"}, "error"),
            ({"client_id": "1"}, "client_id"),
            ({"sequence": "1"}, "sequence"),
        ]
        for changes, field in cases:
            run_id = self.add_run(1, [1, 2])
            path = self.output / "runs" / f"{run_id}.csv"
            with path.open(newline="") as stream:
                rows = list(csv.DictReader(stream))
            rows[0].update(changes)
            with path.open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=CSV_FIELDS)
                writer.writeheader()
                writer.writerows(rows)
            result = self.run_report("--allow-incomplete")
            self.assertNotEqual(result.returncode, 0, field)
            self.assertIn(field, result.stderr, result.stderr)
            self.assertNotIn("Traceback", result.stderr)
            self.assertFalse((self.output / "p95.png").exists())

    def test_default_requires_the_complete_matrix_and_distinct_repeats(self):
        self.add_matrix()
        path = self.output / "runs/citus-96000-8-aggregate-5.json"
        valid = path.read_text()
        metadata = json.loads(valid)
        metadata["repeat"] = 4
        path.write_text(json.dumps(metadata))

        duplicate = self.run_report()

        self.assertNotEqual(duplicate.returncode, 0)
        self.assertIn("repeat", duplicate.stderr)
        self.assertFalse((self.output / "summary.csv").exists())

        path.unlink()
        missing = self.run_report()
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("Incomplete", missing.stderr)

        path.write_text(valid)
        complete = self.run_report()
        self.assertEqual(complete.returncode, 0, complete.stderr)
        self.assertEqual(len(self.read_csv("summary.csv")), 24)
        self.assertEqual(len(self.read_csv("summary-runs.csv")), 120)
        self.assertNotIn("INCOMPLETE", (self.output / "results.md").read_text())

    def test_truncated_samples_cannot_use_the_full_run_elapsed_time(self):
        self.add_run(1, [1, 2], operations=4)

        result = self.run_report()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("operations", result.stderr)
        self.assertIn("2", result.stderr)
        self.assertIn("4", result.stderr)
        self.assertFalse((self.output / "summary.csv").exists())

    def test_runs_with_different_operation_or_warmup_counts_cannot_be_combined(self):
        self.add_run(1, [1, 2], backend="postgres")
        self.add_run(1, [1, 2, 3, 4], backend="citus")

        mixed_operations = self.run_report()

        self.assertNotEqual(mixed_operations.returncode, 0)
        self.assertIn("operations", mixed_operations.stderr)
        self.add_run(1, [1, 2], backend="citus", warmup_operations=64)
        mixed_warmup = self.run_report()
        self.assertNotEqual(mixed_warmup.returncode, 0)
        self.assertIn("warmup_operations", mixed_warmup.stderr)
        self.assertFalse((self.output / "summary.csv").exists())

    def test_full_report_requires_accepted_environment_and_generator_checks(self):
        for field in ("environment_ok", "generator_cpu_ok"):
            for value in (None, False, "true"):
                run_id = self.add_run(1, [1, 2])
                path = self.output / "runs" / f"{run_id}.json"
                metadata = json.loads(path.read_text())
                if value is None:
                    metadata.pop(field)
                else:
                    metadata[field] = value
                path.write_text(json.dumps(metadata))
                result = self.run_report()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(field, result.stderr)
                if value is not None:
                    smoke = self.run_report("--allow-incomplete")
                    self.assertNotEqual(smoke.returncode, 0)
                    self.assertIn(field, smoke.stderr)
        self.assertFalse((self.output / "summary.csv").exists())

    def test_final_report_requires_consistent_experiment_evidence(self):
        self.add_matrix()
        calibration = json.loads((self.output / "calibration.json").read_text())
        wrong_operations = json.loads(json.dumps(calibration))
        wrong_operations["9600/recent"]["operations"] = 16
        wrong_warmup = json.loads(json.dumps(calibration))
        wrong_warmup["9600/recent"]["warmup_operations"] = 64
        changed_configuration = json.loads((self.output / "configuration.json").read_text())
        changed_configuration["containers"][0]["cpus"] = 6
        cases = [
            ("complete.json", None, "complete.json"),
            ("complete.json", {"complete": False, "series": 120}, "complete.json"),
            ("complete.json", {"complete": True, "series": 119}, "complete.json"),
            ("configuration.json", None, "configuration.json"),
            ("configuration.json", {}, "configuration.json"),
            ("calibration.json", None, "calibration.json"),
            ("calibration.json", wrong_operations, "operations"),
            ("calibration.json", wrong_warmup, "warmup_operations"),
            ("configuration.json", changed_configuration, "configuration_id"),
        ]
        for name, changed, expected_error in cases:
            path = self.output / name
            original = path.read_text()
            if changed is None:
                path.unlink()
            else:
                path.write_text(json.dumps(changed))
            result = self.run_report()
            self.assertNotEqual(result.returncode, 0, name)
            self.assertIn(expected_error, result.stderr)
            self.assertNotIn("Traceback", result.stderr)
            self.assertFalse((self.output / "summary.csv").exists())
            path.write_text(original)


if __name__ == "__main__":
    unittest.main()
