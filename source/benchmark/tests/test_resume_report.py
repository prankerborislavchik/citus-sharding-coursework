"""CLI checks for reports built from retained benchmark resume evidence."""

import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest


BENCHMARK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHMARK.parents[1] / "tests"))
import test_report as report_fixtures  # noqa: E402


class ResumeReportCliTests(unittest.TestCase):
    setUp = report_fixtures.ReportCliTests.setUp
    add_run = report_fixtures.ReportCliTests.add_run
    add_matrix = report_fixtures.ReportCliTests.add_matrix
    read_csv = report_fixtures.ReportCliTests.read_csv

    def run_report(self, *arguments):
        return subprocess.run(
            [sys.executable, str(BENCHMARK / "report.py"), str(self.output), *arguments],
            capture_output=True, text=True, check=False, timeout=180, env=os.environ.copy(),
        )

    def add_resume_matrix(self):
        from experiment import schedule
        from resume_evidence import POLICY, configuration_id, digest, files_for, steps

        configuration = {"host": "fixture", "containers": [{"cpus": 3}]}
        (self.output / "configuration.json").write_text(json.dumps(configuration))
        (self.output / "schedule.json").write_text(json.dumps(schedule()))
        identity = configuration_id(self.output)
        preparation = self.output / "preparation"
        preparation.mkdir()
        for backend in ("postgres", "citus"):
            for orders in (9600, 96000):
                (preparation / f"prepare-{backend}-{orders}.json").write_text(
                    json.dumps({"backend": backend, "orders": orders, "fixture": True}))
        calibration = {
            f"{orders}/{workload}": {
                "operations": 64, "probe_operations": 64, "probe_seconds": [5.0, 5.0],
                "target_seconds_faster_single_client": 5.0,
                "cap": 1024 if workload == "aggregate" else 8192, "warmup_operations": 32,
            }
            for orders in (9600, 96000) for workload in ("insert", "recent", "aggregate")
        }
        (self.output / "calibration.json").write_text(json.dumps(calibration))
        completion = {"complete": True, "series": 120}
        (self.output / "complete.json").write_text(json.dumps(completion))
        fixed = [self.output / "configuration.json", self.output / "schedule.json",
                 *sorted(preparation.glob("*.json"))]
        manifest = {
            "version": 1, "policy": POLICY, "configuration_id": identity,
            "fixed_files": {str(p.relative_to(self.output)): digest(p) for p in fixed},
            "calibration": calibration, "completion": completion, "attempts": [],
        }
        for step in steps(self.output):
            # One rejected calibration probe and one rejected measured run; both
            # retain the original path while the first valid retry lives elsewhere.
            retry = step["slot"] == "postgres-9600-1-insert-r1"
            for attempt in range(1, 3 if retry else 2):
                rejected = retry and attempt == 1
                if attempt == 1:
                    folder = self.output / ("calibration" if step["kind"] == "calibration" else "")
                else:
                    folder = self.output / "attempts" / step["kind"] / step["slot"] / "0002"
                metadata = self.write_attempt(folder, step["job"], step["slot"], identity, rejected)
                manifest["attempts"].append({
                    **step, "attempt": attempt, "path": str(metadata.relative_to(self.output)),
                    "state": "rejected_environment" if rejected else "accepted",
                    "reason": ("observed swap/load/background CPU exceeded unchanged thresholds"
                               if rejected else "first admissible attempt; no performance-based selection"),
                    "files": files_for(self.output, metadata),
                })
        (self.output / "resume-manifest.json").write_text(json.dumps(manifest))
        return manifest

    def write_attempt(self, folder, job, run_id, identity, rejected):
        from resume_evidence import ENV_FAILURE

        (folder / "runs").mkdir(parents=True, exist_ok=True)
        (folder / "warmups").mkdir(parents=True, exist_ok=True)
        final_orders = job["orders"] + (96 if job["workload"] == "insert" else 0)
        metadata = {
            **job, "run_id": run_id, "phase": "measured", "operations": 64,
            "warmup_operations": 32, "samples_file": run_id + ".csv",
            "configuration_id": identity, "controlled": True, "elapsed_seconds": 5.0,
            "generator_cpu_ratio": .1, "generator_cpu_ok": True,
            "environment_ok": not rejected, "status": "failed" if rejected else "complete",
            "swap_pages_per_second": 200 if rejected else 0,
            "resources": [{"docker_stats_available": True, "load": [1, 1, 1],
                           "cpu_count": 10, "background_cpu_percent": 0}] * 2,
            "validation": {
                "ok": not rejected, "original_fingerprint_equal": True,
                "committed_orders_equal": True, "read_responses_equal": True,
                "invariants": {name: 0 for name in (
                    "orders_without_customer", "items_without_order", "items_without_product", "empty_orders")},
                "final_orders": final_orders, "final_items": final_orders * 2,
            },
        }
        if rejected:
            metadata["failure"] = ENV_FAILURE
        path = folder / "runs" / (run_id + ".json")
        path.write_text(json.dumps(metadata))
        samples = [{"run_id": run_id, "client_id": i % job["clients"], "sequence": i,
                    "phase": "measured", "latency_ms": 1 + i % 8,
                    "status": "ok", "error": "", "order_id": ""} for i in range(64)]
        with path.with_suffix(".csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(samples[0]))
            writer.writeheader()
            writer.writerows(samples)
        warmup = [{**row, "phase": "warmup"} for row in samples[:32]]
        (folder / "warmups" / path.name).write_text(json.dumps({"samples": warmup}))
        return path

    def test_resumed_report_retains_both_kinds_of_rejections_and_actual_source_paths(self):
        manifest = self.add_resume_matrix()
        original = {name: hashlib.sha256((self.output / name).read_bytes()).hexdigest()
                    for attempt in manifest["attempts"] for name in attempt["files"]}

        result = self.run_report()

        self.assertEqual(result.returncode, 0, result.stderr)
        runs = self.read_csv("summary-runs.csv")
        self.assertEqual(len(runs), 120)
        self.assertEqual(len(self.read_csv("summary.csv")), 24)
        first = "attempts/measured/postgres-9600-1-insert-r1/0002/runs/postgres-9600-1-insert-r1"
        self.assertEqual(runs[0]["source_json"], first + ".json")
        self.assertEqual(runs[0]["source_csv"], first + ".csv")
        self.assertEqual(float(runs[0]["tps"]), 12.8)
        rejected = self.read_csv("rejected-attempts.csv")
        self.assertEqual([row["kind"] for row in rejected], ["calibration", "measured"])
        report = (self.output / "results.md").read_text()
        self.assertIn("Rejected environmental attempts: 2", report)
        self.assertIn("calibration: 1", report)
        self.assertIn("measured: 1", report)
        self.assertNotIn("`runs/*.json`", report)
        self.assertIn("(" + first + ".json)", report)
        for attempt in manifest["attempts"]:
            if attempt["state"] == "rejected_environment":
                self.assertIn("(" + attempt["path"] + ")", report)
                self.assertIn("(" + str(Path(attempt["path"]).with_suffix(".csv")) + ")", report)
        for name, digest in original.items():
            self.assertEqual(hashlib.sha256((self.output / name).read_bytes()).hexdigest(), digest)

    def test_invalid_manifest_cannot_fall_back_to_an_uninterrupted_matrix(self):
        self.add_matrix()
        (self.output / "resume-manifest.json").write_text(json.dumps({"version": 1, "attempts": []}))

        for arguments in ((), ("--allow-incomplete",)):
            result = self.run_report(*arguments)

            self.assertNotEqual(result.returncode, 0)
            self.assertIn("manifest", result.stderr.lower())
            self.assertNotIn("No module named", result.stderr)
            self.assertFalse((self.output / "summary.csv").exists())
            self.assertFalse((self.output / "results.md").exists())

    def test_changed_rejected_samples_block_publication(self):
        manifest = self.add_resume_matrix()
        rejected = next(row for row in manifest["attempts"] if row["state"] == "rejected_environment")
        samples = (self.output / rejected["path"]).with_suffix(".csv")
        samples.write_text(samples.read_text().replace(
            ",measured,1,ok,", ",measured,999,ok,", 1))

        result = self.run_report()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("evidence changed", result.stderr.lower())
        self.assertFalse((self.output / "results.md").exists())
        self.assertFalse((self.output / "throughput.png").exists())

    def test_resume_manifest_does_not_replace_strict_completion_checks(self):
        manifest = self.add_resume_matrix()
        incomplete = {"complete": True, "series": 119}
        manifest["completion"] = incomplete
        (self.output / "complete.json").write_text(json.dumps(incomplete))
        (self.output / "resume-manifest.json").write_text(json.dumps(manifest))

        result = self.run_report()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("complete.json", result.stderr)
        self.assertFalse((self.output / "summary.csv").exists())

    def test_partial_continuation_is_only_published_as_explicit_smoke_data(self):
        manifest = self.add_resume_matrix()
        kept = []
        measured_accepted = False
        for attempt in manifest["attempts"]:
            if measured_accepted:
                for name in attempt["files"]:
                    (self.output / name).unlink()
            else:
                kept.append(attempt)
                measured_accepted = attempt["kind"] == "measured" and attempt["state"] == "accepted"
        manifest["attempts"] = kept
        manifest["calibration"] = {key: value for key, value in manifest["calibration"].items()
                                   if key.startswith("9600/")}
        (self.output / "calibration.json").write_text(json.dumps(manifest["calibration"]))
        (self.output / "resume-manifest.json").write_text(json.dumps(manifest))
        (self.output / "complete.json").unlink()

        strict = self.run_report()
        self.assertNotEqual(strict.returncode, 0)
        self.assertIn("Incomplete", strict.stderr)
        self.assertFalse((self.output / "results.md").exists())

        smoke = self.run_report("--allow-incomplete")
        self.assertEqual(smoke.returncode, 0, smoke.stderr)
        self.assertEqual(len(self.read_csv("summary-runs.csv")), 1)
        report = (self.output / "results.md").read_text()
        self.assertIn("INCOMPLETE", report)
        self.assertIn("Rejected environmental attempts: 2", report)


if __name__ == "__main__":
    unittest.main()
