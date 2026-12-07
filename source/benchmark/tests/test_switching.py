"""Real restart regression for Citus 2PC identifiers; isolated benchmark only."""
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

@unittest.skipUnless(os.environ.get('BENCH_INTEGRATION') == '1', 'isolated database opt-in')
class SwitchingTest(unittest.TestCase):
    def test_repeated_restart_does_not_reuse_unresolved_transaction_ids(self):
        from database import up, prepare, activate, connect
        from runner import reset
        up()
        with tempfile.TemporaryDirectory() as proof:
            prepare('citus', 9600, Path(proof))
        for cycle in range(3):
            with self.subTest(cycle=cycle):
                activate('postgres')
                activate('citus')
                with connect('citus') as conn:
                    before = conn.execute('SELECT * FROM pg_dist_transaction').fetchall()
                    # This actual multi-shard reset failed with UniqueViolation
                    # after a postmaster restart reused both PID and tx counter.
                    reset(conn, 'citus', 9600)
                    self.assertEqual(before, [], 'old 2PC decisions survived activation')
                    self.assertEqual(conn.execute('SELECT count(*) AS n FROM shop.orders').fetchone()['n'], 9600)
        activate('postgres')

if __name__ == '__main__':
    unittest.main()
