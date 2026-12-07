"""Serialize new topology jobs and deliberate faults in this single-host lab."""
from contextlib import contextmanager
import fcntl
from .db import ROOT
from .service import ShopError

@contextmanager
def control_lock():
    path = ROOT / 'evidence' / 'integrated-control.lock'
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield

def require_stable_topology(db):
    with db.connect() as conn:
        if conn.execute("SELECT 1 FROM control.cluster_operations WHERE status IN ('queued','running')").fetchone():
            raise ShopError('topology_operation_in_progress', 'Дождитесь завершения операции с узлами перед внезапной остановкой.', 409)
