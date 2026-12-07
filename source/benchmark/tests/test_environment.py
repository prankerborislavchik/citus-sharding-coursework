"""Quiet-window admission must reject swap pressure even when CPU is idle."""
from copy import deepcopy
import sys
from pathlib import Path
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from environment import quiet_pair, parse_container_stats


class QuietWindowTest(unittest.TestCase):
    def test_empty_successful_docker_snapshot_is_available_but_errors_are_not(self):
        self.assertEqual(parse_container_stats(''),([],True))
        self.assertEqual(parse_container_stats('unavailable: daemon stopped'),([],False))
        self.assertEqual(parse_container_stats('invalid response'),([],False))

    def snapshots(self):
        first={'utc':'2026-10-22T21:00:00+00:00','load':[0,0,0],
               'docker_stats_available':True,'background_cpu_percent':20,
               'vm_stat':'Swapins: 100.\nSwapouts: 100.'}
        last=deepcopy(first);last['utc']='2026-10-22T21:00:30+00:00'
        return first,last

    def test_idle_cpu_with_active_swap_is_not_a_quiet_window(self):
        first,last=self.snapshots()
        last['vm_stat']='Swapins: 30100.\nSwapouts: 30100.'
        self.assertFalse(quiet_pair(first,last))

    def test_stable_complete_observation_can_start_measurement(self):
        first,last=self.snapshots()
        self.assertTrue(quiet_pair(first,last))
        last['docker_stats_available']=False
        self.assertFalse(quiet_pair(first,last))

    def test_missing_or_reset_swap_counters_cannot_prove_quiet(self):
        first,last=self.snapshots()
        last['vm_stat']='unavailable'
        self.assertFalse(quiet_pair(first,last))
        last['vm_stat']='Swapins: 1.\nSwapouts: 1.'
        self.assertFalse(quiet_pair(first,last))
