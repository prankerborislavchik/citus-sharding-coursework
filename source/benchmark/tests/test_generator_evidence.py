"""File-only checks for generator provenance, CPU arithmetic, and persistent sessions."""
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from generator_evidence import validate_generator_pair, PROTOCOL


def phase(start, clients=8):
    metrics=[]
    for client in range(clients):
        local=start+client*.001
        metrics.append(dict(client_id=client,pid=1000+client,backend_pid=2000+client,
                            started_perf=local,finished_perf=local+2,
                            cpu_seconds=.4,elapsed_seconds=2,cpu_ratio=.2))
    elapsed=max(x["finished_perf"] for x in metrics)-start
    return dict(generator_protocol=PROTOCOL,started_perf=start,elapsed_seconds=elapsed,
                client_cpu_metrics=metrics,connection_backend_pids=[x["backend_pid"] for x in metrics],
                client_cpu_seconds=clients*.4,generator_cpu_ratio=.2,generator_cpu_ok=True,
                parent_cpu_seconds=elapsed*.1,parent_cpu_ratio=.1,parent_cpu_ok=True)


class GeneratorEvidenceTest(unittest.TestCase):
    def pair(self):
        measured,warm=phase(100),phase(90)
        measured["clients"]=8
        return measured,warm

    def test_parallel_cpu_sum_is_not_single_worker_headroom(self):
        measured,warm=self.pair()
        self.assertGreater(measured["client_cpu_seconds"]/measured["elapsed_seconds"],.8)
        validate_generator_pair(measured,warm,PROTOCOL)

    def test_rejects_lied_flags_and_arithmetic(self):
        changes=[("generator_cpu_ratio",.1),("client_cpu_seconds",.01),
                 ("parent_cpu_ratio",.01),("generator_cpu_ok",False),
                 ("elapsed_seconds",500),("started_perf",float("nan"))]
        for key,value in changes:
            with self.subTest(key=key):
                measured,warm=self.pair();measured[key]=value
                with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)

    def test_rejects_saturated_parent_and_worker(self):
        measured,warm=self.pair()
        measured.update(parent_cpu_seconds=measured["elapsed_seconds"]*.9,parent_cpu_ratio=.9,
                        parent_cpu_ok=False,generator_cpu_ok=False)
        with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)
        measured,warm=self.pair()
        measured["client_cpu_metrics"][0].update(cpu_seconds=1.8,cpu_ratio=.9)
        measured.update(client_cpu_seconds=4.6,generator_cpu_ratio=.9,generator_cpu_ok=False)
        with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)

    def test_rejects_missing_reused_or_changed_sessions(self):
        for change in ("missing","duplicate","changed"):
            with self.subTest(change=change):
                measured,warm=self.pair()
                if change=="missing":measured["client_cpu_metrics"].pop()
                if change=="duplicate":measured["client_cpu_metrics"][1]["pid"]=1000
                if change=="changed":
                    warm["client_cpu_metrics"][0]["backend_pid"]=9999
                    warm["connection_backend_pids"][0]=9999
                with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)

    def test_rejects_wrong_worker_clock_or_ratio(self):
        for key,value in (("cpu_ratio",.01),("started_perf",99),("elapsed_seconds",1),
                          ("cpu_seconds",float("nan"))):
            with self.subTest(key=key):
                measured,warm=self.pair();measured["client_cpu_metrics"][0][key]=value
                with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)

    def test_protocol_cannot_be_mixed_or_removed(self):
        measured,warm=self.pair()
        with self.assertRaises(ValueError):validate_generator_pair(measured,warm,None)
        warm.pop("generator_protocol")
        with self.assertRaises(ValueError):validate_generator_pair(measured,warm,PROTOCOL)

    def test_warmup_headroom_is_not_a_measured_acceptance_rule(self):
        measured,warm=self.pair()
        warm.update(parent_cpu_seconds=warm["elapsed_seconds"]*.9,parent_cpu_ratio=.9,
                    parent_cpu_ok=False,generator_cpu_ok=False)
        validate_generator_pair(measured,warm,PROTOCOL)

    def test_report_rejects_protocol_with_missing_worker_evidence(self):
        root=Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory);(output/"runs").mkdir()
            (output/"configuration.json").write_text(json.dumps({"generator_protocol":PROTOCOL}))
            (output/"runs/x.json").write_text(json.dumps({"generator_protocol":PROTOCOL,"clients":8}))
            result=subprocess.run([sys.executable,str(root/"report.py"),str(output)],
                                  capture_output=True,text=True,timeout=30)
            self.assertNotEqual(result.returncode,0)
            self.assertIn("generator",result.stderr.lower())


if __name__=="__main__":unittest.main()
