from __future__ import annotations
import io
import unittest

from .db import Database, ROOT
from .migration import evidence_dir, fingerprint, invariant_counts, ordinary_baseline, plans, write_json


def snapshot():
    with Database().connect(preparation=True) as conn:
        return {'baseline': fingerprint(conn, 'baseline'), 'shop': fingerprint(conn, 'shop'),
                'baseline_ordinary': ordinary_baseline(conn),
                'pilot_rows': conn.execute('SELECT count(*) AS n FROM pilot.probe').fetchone()['n'],
                'pilot_nonce': conn.execute("SELECT nonce FROM pilot.persistence_probe WHERE store_id=1 AND probe_name='last-verify'").fetchone()['nonce']}


def verify():
    directory = evidence_dir('verification')
    report = {'success': False}
    try:
        before = snapshot()
        suite = unittest.defaultTestLoader.discover(str(ROOT / 'tests'), top_level_dir=str(ROOT))
        output = io.StringIO()
        result = unittest.TextTestRunner(stream=output, verbosity=2).run(suite)
        log = output.getvalue()
        print(log)
        (directory / 'integration-tests.txt').write_text(log)
        report['tests'] = {'run': result.testsRun, 'failures': len(result.failures), 'errors': len(result.errors), 'skipped': len(result.skipped)}
        after = snapshot()
        report['before'], report['after'] = before, after
        report['test_cleanup_preserved_data'] = before == after
        if before != after:
            raise RuntimeError('Integration test cleanup did not preserve the starting data.')
        if not result.wasSuccessful():
            raise RuntimeError('Integration tests failed; see evidence log.')
        with Database().connect(preparation=True) as conn:
            report['invariants'] = invariant_counts(conn, 'shop')
            report['plans'] = plans(conn, directory)
        report['success'] = True
        print('Verification passed. Evidence: ' + str(directory))
        return directory
    finally:
        write_json(directory / 'verification.json', report)
