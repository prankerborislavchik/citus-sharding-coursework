#!/usr/bin/env python3
"""Build reproducible tables and charts from measured benchmark run files."""

from __future__ import annotations

import argparse
from collections import Counter
import csv
from dataclasses import asdict, dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import sys
from typing import Any
from urllib.parse import quote


BACKENDS = ("postgres", "citus")
WORKLOADS = ("insert", "recent", "aggregate")
SIZES = (9600, 96000)
CLIENTS = (1, 8)
METRICS = ("tps", "median_ms", "p95_ms")
SAMPLE_FIELDS = {"run_id", "client_id", "sequence", "phase", "latency_ms", "status", "error", "order_id"}


@dataclass(frozen=True)
class Run:
    run_id: str
    backend: str
    orders: int
    clients: int
    workload: str
    repeat: int
    operations: int
    warmup_operations: int
    environment_ok: bool | None
    generator_cpu_ok: bool | None
    configuration_id: str | None
    elapsed_seconds: float
    successes: int
    errors: int
    tps: float
    median_ms: float
    p95_ms: float


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    rank = (len(ordered) - 1) * fraction
    lower = math.floor(rank)
    upper = math.ceil(rank)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (rank - lower)


def read_run(path: Path, *, smoke: bool = False) -> Run:
    metadata = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(metadata, dict) or not isinstance(metadata.get("validation"), dict):
        raise ValueError(f"{path.name}: missing validation object")
    if metadata["validation"].get("ok") is not True:
        raise ValueError(f"{path.name}: run validation failed")
    for field, allowed in (("backend", BACKENDS), ("workload", WORKLOADS),
                           ("orders", SIZES), ("clients", CLIENTS),
                           ("phase", ("measured",)), ("status", ("complete",))):
        if type(metadata.get(field)) is not type(allowed[0]) or metadata[field] not in allowed:
            raise ValueError(f"{path.name}: invalid {field}: {metadata.get(field)!r}")
    if type(metadata.get("repeat")) is not int or not 1 <= metadata["repeat"] <= 5:
        raise ValueError(f"{path.name}: repeat must be an integer from 1 to 5")
    for field in ("operations", "warmup_operations"):
        if (type(metadata.get(field)) is not int or metadata[field] <= 0
                or metadata[field] % metadata["clients"]):
            raise ValueError(f"{path.name}: {field} must be a positive multiple of clients")
    for field in ("environment_ok", "generator_cpu_ok"):
        if metadata.get(field) is not True and (not smoke or field in metadata):
            raise ValueError(f"{path.name}: {field} must be true")
    if metadata.get("configuration_id") is not None and not isinstance(metadata["configuration_id"], str):
        raise ValueError(f"{path.name}: configuration_id must be a string")
    elapsed = metadata.get("elapsed_seconds")
    if isinstance(elapsed, bool) or not isinstance(elapsed, (int, float)):
        raise ValueError(f"{path.name}: elapsed_seconds must be positive and finite")
    if not math.isfinite(elapsed) or elapsed <= 0:
        raise ValueError(f"{path.name}: elapsed_seconds must be positive and finite")
    run_id = metadata.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError(f"{path.name}: run_id must be a nonempty string")
    samples_file = metadata.get("samples_file")
    if (not isinstance(samples_file, str) or Path(samples_file).name != samples_file
            or not samples_file.endswith(".csv")):
        raise ValueError(f"{path.name}: samples_file must be a CSV basename inside runs/")
    with (path.parent / samples_file).open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        if not SAMPLE_FIELDS.issubset(reader.fieldnames or []):
            raise ValueError(f"{samples_file}: missing required CSV columns")
        rows = list(reader)
    if len(rows) != metadata["operations"]:
        raise ValueError(f"{samples_file}: found {len(rows)} samples, expected operations={metadata['operations']}")
    values = []
    sequences: set[int] = set()
    errors = 0
    for line, row in enumerate(rows, start=2):
        location = f"{samples_file}:{line}"
        if None in row or any(row.get(field) is None for field in SAMPLE_FIELDS):
            raise ValueError(f"{location}: malformed CSV row")
        if row["run_id"] != run_id:
            raise ValueError(f"{location}: run_id does not match metadata")
        if row["phase"] != "measured":
            raise ValueError(f"{location}: phase must be measured")
        if row["status"] not in ("ok", "error"):
            raise ValueError(f"{location}: unknown sample status")
        for field in ("client_id", "sequence"):
            if not row[field].isdigit():
                raise ValueError(f"{location}: {field} must be a nonnegative integer")
        if not 0 <= int(row["client_id"]) < metadata["clients"]:
            raise ValueError(f"{location}: client_id outside declared clients")
        sequence = int(row["sequence"])
        if sequence in sequences:
            raise ValueError(f"{location}: duplicate sequence {sequence}")
        sequences.add(sequence)
        try:
            latency = float(row["latency_ms"])
        except ValueError as error:
            raise ValueError(f"{location}: latency_ms must be numeric") from error
        if not math.isfinite(latency) or latency < 0:
            raise ValueError(f"{location}: latency_ms must be nonnegative and finite")
        if row["status"] == "error":
            errors += 1
        elif row["error"]:
            raise ValueError(f"{location}: successful sample contains an error")
        else:
            values.append(latency)
    if errors:
        raise ValueError(f"{samples_file}: {errors} error sample(s); failed runs cannot be plotted")
    if not values:
        raise ValueError(f"{samples_file}: no successful measured samples")
    if sequences != set(range(len(rows))):
        raise ValueError(f"{samples_file}: sequence must cover 0..N-1 without gaps")
    elapsed = float(metadata["elapsed_seconds"])
    return Run(
        run_id=metadata["run_id"], backend=metadata["backend"], orders=metadata["orders"],
        clients=metadata["clients"], workload=metadata["workload"], repeat=metadata["repeat"],
        operations=metadata["operations"], warmup_operations=metadata["warmup_operations"],
        environment_ok=metadata.get("environment_ok"), generator_cpu_ok=metadata.get("generator_cpu_ok"),
        configuration_id=metadata.get("configuration_id"),
        elapsed_seconds=elapsed, successes=len(values), errors=errors,
        tps=len(values) / elapsed, median_ms=statistics.median(values),
        p95_ms=percentile(values, .95),
    )


def summarize(runs: list[Run]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, int, int, str], list[Run]] = {}
    identities: set[str] = set()
    protocols: dict[tuple[int, str], Run] = {}
    for run in runs:
        if run.run_id in identities:
            raise ValueError(f"Duplicate run_id: {run.run_id}")
        identities.add(run.run_id)
        reference = protocols.setdefault((run.orders, run.workload), run)
        for field in ("operations", "warmup_operations"):
            if getattr(run, field) != getattr(reference, field):
                raise ValueError(f"{run.run_id}: {field} differs across {run.orders}/{run.workload} runs")
        group = grouped.setdefault((run.backend, run.orders, run.clients, run.workload), [])
        if any(previous.repeat == run.repeat for previous in group):
            raise ValueError(f"Duplicate repeat {run.repeat}: {run.backend}, {run.orders} orders, "
                             f"{run.clients} clients, {run.workload}")
        group.append(run)
    summaries = []
    for (backend, orders, clients, workload), group in sorted(grouped.items()):
        summary: dict[str, Any] = {
            "backend": backend, "orders": orders, "clients": clients,
            "workload": workload, "repeats": len(group),
            "operations": group[0].operations, "warmup_operations": group[0].warmup_operations,
        }
        for metric in METRICS:
            values = [getattr(run, metric) for run in group]
            summary[f"{metric}_median"] = statistics.median(values)
            summary[f"{metric}_min"] = min(values)
            summary[f"{metric}_max"] = max(values)
        summaries.append(summary)
    return summaries


def read_object(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or not value:
        raise ValueError(f"{path.name}: expected a nonempty JSON object")
    return value


def validate_evidence(output: Path, runs: list[Run], *, smoke: bool) -> None:
    if not smoke:
        complete = read_object(output / "complete.json")
        if (complete.get("complete") is not True or type(complete.get("series")) is not int
                or complete["series"] != 120):
            raise ValueError("complete.json must confirm complete=true and series=120")

    configuration_path = output / "configuration.json"
    if not smoke or configuration_path.exists():
        configuration = read_object(configuration_path)
        configuration_id = hashlib.sha256(json.dumps(
            configuration, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")).hexdigest()
        for run in runs:
            if run.configuration_id != configuration_id and (not smoke or run.configuration_id is not None):
                raise ValueError(f"{run.run_id}: configuration_id does not match configuration.json")
    known_configurations = {run.configuration_id for run in runs if run.configuration_id is not None}
    if len(known_configurations) > 1:
        raise ValueError("Runs have different configuration_id values")

    calibration_path = output / "calibration.json"
    if not smoke or calibration_path.exists():
        calibration = read_object(calibration_path)
        for run in runs:
            key = f"{run.orders}/{run.workload}"
            expected = calibration.get(key)
            if not isinstance(expected, dict):
                raise ValueError(f"calibration.json: missing {key}")
            for field in ("operations", "warmup_operations"):
                if type(expected.get(field)) is not int or expected[field] != getattr(run, field):
                    raise ValueError(f"{run.run_id}: {field} does not match calibration.json ({key})")


def write_csv(path: Path, rows: list[dict[str, Any]], *, fieldnames: list[str] | None = None) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def evidence_source(output: Path, path: Path) -> dict[str, str]:
    metadata = read_object(path)
    samples = path.parent / metadata["samples_file"]
    return {
        "source_json": path.resolve().relative_to(output.resolve()).as_posix(),
        "source_csv": samples.resolve().relative_to(output.resolve()).as_posix(),
    }


def evidence_link(label: str, path: str) -> str:
    return f"[{label}]({quote(path, safe='/')})"


def draw_charts(output: Path, summaries: list[dict[str, Any]], incomplete: bool) -> None:
    # Bundled DejaVu fonts keep charts portable and avoid macOS system font scans.
    os.environ.setdefault("MPL_IGNORE_SYSTEM_FONTS", "1")
    os.environ.setdefault("MPLCONFIGDIR", str(output / ".matplotlib"))
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    lookup = {(row["backend"], row["orders"], row["clients"], row["workload"]): row
              for row in summaries}
    workload_names = {"insert": "Create order", "recent": "Recent shop orders",
                      "aggregate": "All-shop analytics"}
    for metric, filename, ylabel in (("tps", "throughput", "Successful operations / s"),
                                      ("p95_ms", "p95", "p95 latency (ms)")):
        figure, axes = plt.subplots(3, 4, figsize=(16, 10), squeeze=False)
        for row_index, workload in enumerate(WORKLOADS):
            for column, (orders, clients) in enumerate((s, c) for s in SIZES for c in CLIENTS):
                axis = axes[row_index, column]
                for position, backend in enumerate(BACKENDS):
                    summary = lookup.get((backend, orders, clients, workload))
                    if summary is None:
                        continue
                    central = summary[f"{metric}_median"]
                    lower = central - summary[f"{metric}_min"]
                    upper = summary[f"{metric}_max"] - central
                    axis.bar(position, central, yerr=[[lower], [upper]], capsize=6,
                             width=.6, color=("#326690", "#e39234")[position])
                axis.set_xticks([0, 1], ["PostgreSQL", "Citus"])
                axis.set_xlim(-.7, 1.7)
                axis.set_ylim(bottom=0)
                axis.set_title(f"{workload_names[workload]}\n{orders:,} orders · {clients} client(s)",
                               fontsize=10)
                axis.set_ylabel(ylabel, fontsize=9)
                axis.grid(axis="y", alpha=.2)
                axis.set_axisbelow(True)
        prefix = "INCOMPLETE SMOKE DATA — " if incomplete else ""
        figure.suptitle(prefix + "Median of independent runs; error bars = min–max", fontsize=14)
        figure.tight_layout(rect=(0, 0, 1, .96))
        for extension in ("png", "svg"):
            figure.savefig(output / f"{filename}.{extension}", dpi=160)
        plt.close(figure)


def write_report(output: Path, runs: list[Run], summaries: list[dict[str, Any]],
                 incomplete: bool, sources: list[dict[str, Any]],
                 rejected: list[dict[str, Any]], resumed: bool) -> None:
    banner = ("**INCOMPLETE SMOKE DATA. This is not the final benchmark.** "
              "Smoke mode does not establish final environment, generator or provenance checks.\n\n"
              if incomplete else "Complete benchmark matrix. The completion record, calibration, "
              "configuration IDs and environment/generator acceptance flags were verified.\n\n")
    lines = ["# Citus / PostgreSQL measurements\n", banner,
             f"Measured runs: {len(runs)}. Scenario groups: {len(summaries)}.\n\n",
             "TPS = successful measured operations / measured wall-clock seconds. "
             "Latency describes successful measured operations in milliseconds. "
             "Per-run p95 uses linear interpolation at rank (n − 1) × 0.95 in the sorted samples "
             "(zero-based rank; Hyndman–Fan type 7). Median uses the middle sample or the "
             "arithmetic mean of the two middle samples.\n\n",
             "Each scenario reports the median of the independent per-run metrics and their "
             "minimum and maximum. Samples from different repeats are not pooled. "
             "The chart error bars show the repeat range, not confidence intervals.\n\n",
             "| Backend | Orders | Clients | Operation | Operations / warmup | Repeats | TPS median [min, max] | "
             "p95 ms median [min, max] |\n",
             "|---|---:|---:|---|---:|---:|---:|---:|\n"]
    for row in summaries:
        lines.append(f"| {row['backend']} | {row['orders']} | {row['clients']} | "
                     f"{row['workload']} | {row['operations']} / {row['warmup_operations']} | {row['repeats']} | "
                     f"{row['tps_median']:.3f} [{row['tps_min']:.3f}, {row['tps_max']:.3f}] | "
                     f"{row['p95_ms_median']:.3f} "
                     f"[{row['p95_ms_min']:.3f}, {row['p95_ms_max']:.3f}] |\n")
    lines.extend(["\n![Throughput](throughput.png)\n\n![p95 latency](p95.png)\n\n",
                  "Accepted measured source files are listed below. "
                  "Machine-readable tables: [runs](summary-runs.csv), [groups](summary.csv). "
                  "Vector charts: [throughput](throughput.svg), [p95](p95.svg).\n\n",
                  "These are measurements for the recorded scenarios, not a claim that either "
                  "database is universally faster. Resource allocation, data validity and query "
                  "plans must accompany any interpretation.\n"])
    if resumed:
        counts = Counter(row["kind"] for row in rejected)
        breakdown = "; ".join(f"{kind}: {count}" for kind, count in sorted(counts.items()))
        lines.append(f"\nRejected environmental attempts: {len(rejected)}"
                     + (f" ({breakdown})" if breakdown else "") + ".\n\n")
        lines.append("The [continuation manifest](resume-manifest.json) was validated. "
                     "Each scheduled slot uses its first admissible attempt; TPS and latency "
                     "are not selection criteria. Rejected attempts remain retained and are "
                     "excluded from the measured statistics above. Calibration probes are "
                     "also excluded from those statistics.\n\n")
        lines.append("All rejected attempts: [machine-readable table](rejected-attempts.csv).\n\n")
        if rejected:
            lines.append("| Kind | Slot | Attempt | Reason | Raw metadata | Raw samples |\n"
                         "|---|---|---:|---|---|---|\n")
            for row in rejected:
                reason = str(row["reason"]).replace("|", "\\|").replace("\n", " ")
                lines.append(f"| {row['kind']} | {row['slot']} | {row['attempt']} | {reason} | "
                             f"{evidence_link('JSON', row['source_json'])} | "
                             f"{evidence_link('CSV', row['source_csv'])} |\n")
    order_label = ", in schedule order" if resumed else ""
    lines.append(f"\nAccepted measured inputs{order_label}:\n\n"
                 "| Run | Raw metadata | Raw samples |\n|---|---|---|\n")
    for row in sources:
        lines.append(f"| {row['run_id']} | {evidence_link('JSON', row['source_json'])} | "
                     f"{evidence_link('CSV', row['source_csv'])} |\n")
    if not incomplete:
        lines.append("\nExperiment evidence: [completion](complete.json), "
                     "[configuration](configuration.json), [calibration](calibration.json).\n")
    (output / "results.md").write_text("".join(lines), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Directory containing runs/*.json and sample CSVs")
    parser.add_argument("--allow-incomplete", action="store_true", help="Allow smoke data; mark artifacts INCOMPLETE")
    arguments = parser.parse_args()
    try:
        resumed = (arguments.output / "resume-manifest.json").exists()
        if resumed:
            try:
                from resume_evidence import accepted_paths
                paths, rejected = accepted_paths(
                    arguments.output, require_complete=not arguments.allow_incomplete)
            except (ValueError, KeyError, OSError, ImportError, RuntimeError) as error:
                raise ValueError(f"resume-manifest.json: {error}") from error
        else:
            paths = sorted((arguments.output / "runs").glob("*.json"))
            rejected = []
        configuration_path = arguments.output / "configuration.json"
        configuration = json.loads(configuration_path.read_text()) if configuration_path.exists() else {}
        expected_protocol = configuration.get("generator_protocol")
        from generator_evidence import validate_generator_pair
        for path in paths:
            metadata = json.loads(path.read_text())
            if expected_protocol is not None or metadata.get("generator_protocol") is not None:
                try:
                    warmup = json.loads((path.parent.parent / "warmups" / path.name).read_text())
                    validate_generator_pair(metadata, warmup, expected_protocol)
                except (OSError, ValueError, KeyError, TypeError) as error:
                    raise ValueError(f"generator evidence {path.name}: {error}") from error
        runs = [read_run(path, smoke=arguments.allow_incomplete) for path in paths]
        if not runs:
            raise ValueError("No measured run JSON files found in runs/")
        summaries = summarize(runs)
        matrix_incomplete = len(summaries) != 24 or any(row["repeats"] < 5 for row in summaries)
        if matrix_incomplete and not arguments.allow_incomplete:
            raise ValueError("Incomplete benchmark: all 24 scenario groups need five independent repeats; "
                             "use --allow-incomplete only for smoke data")
        incomplete = arguments.allow_incomplete
        validate_evidence(arguments.output, runs, smoke=incomplete)
        sources = [{"run_id": run.run_id, **evidence_source(arguments.output, path)}
                   for run, path in zip(runs, paths)]
        rejected_rows = [{key: record[key] for key in ("kind", "slot", "attempt", "state", "reason")}
                         | evidence_source(arguments.output, arguments.output / record["path"])
                         for record in rejected]
        draw_charts(arguments.output, summaries, incomplete)
        write_csv(arguments.output / "summary-runs.csv",
                  [asdict(run) | source for run, source in zip(runs, sources)])
        write_csv(arguments.output / "summary.csv", summaries)
        if resumed:
            write_csv(arguments.output / "rejected-attempts.csv", rejected_rows,
                      fieldnames=["kind", "slot", "attempt", "state", "reason", "source_json", "source_csv"])
        write_report(arguments.output, runs, summaries, incomplete, sources, rejected_rows, resumed)
    except (ValueError, KeyError, OSError, ImportError, csv.Error) as error:
        print(f"Report failed: {error}", file=sys.stderr)
        return 1
    print(f"{'INCOMPLETE smoke report' if incomplete else 'Report'} written to {arguments.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
