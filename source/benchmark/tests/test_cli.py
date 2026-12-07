"""Public CLI acceptance: the agreed workload matrix, independent of internals."""
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]

class PlanTest(unittest.TestCase):
    def test_default_plan_covers_agreed_matrix_without_touching_database(self):
        result = subprocess.run([sys.executable, str(ROOT / 'bench.py'), 'plan'], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(plan['orders'], [9600, 96000])
        self.assertEqual(plan['clients'], [1, 8])
        self.assertEqual(plan['workloads'], ['insert', 'recent', 'aggregate'])
        self.assertEqual(plan['repeats'], 5)
        self.assertEqual(plan['measured_series'], 120)
        self.assertEqual(plan['stores'], 32)
        self.assertEqual(len(plan['schedule']), 120)
        self.assertEqual([row['backend'] for row in plan['schedule'][:4]], ['postgres','citus','citus','postgres'])
        self.assertEqual(len({(r['backend'],r['orders'],r['clients'],r['workload'],r['repeat']) for r in plan['schedule']}),120)

if __name__ == '__main__':
    unittest.main()
