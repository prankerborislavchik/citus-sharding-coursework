import subprocess
import sys
import time
import unittest
from manage import process_identity

class ProcessIdentityTests(unittest.TestCase):
    def test_exited_unreaped_child_is_not_a_live_owned_process(self):
        child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
        try:
            self.assertIsNotNone(process_identity(child.pid))
            child.terminate()
            deadline=time.monotonic()+3
            identity=process_identity(child.pid)
            while identity is not None and time.monotonic()<deadline:
                time.sleep(0.05)
                identity=process_identity(child.pid)
            self.assertIsNone(identity, 'Exited child must not be mistaken for a reused or live PID')
        finally:
            if child.poll() is None: child.terminate()
            child.wait(timeout=5)
