"""Process-boundary checks without SQL, Docker or benchmark result files."""
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest

from process_clients import ClientProcessError, ProcessClients


@contextmanager
def fake_session(config, client):
    if config.get("connect_failure") == client:
        raise ValueError("fake connection failure")
    session = SimpleNamespace(client=client, count=0, config=config, prepared_at=0, prepare_count=0,
                              info=SimpleNamespace(backend_pid=os.getpid() + 100000))
    # Fault injection lives only in the spawned fake client. Leave the peer
    # alive halfway through a framed message, beyond select/ready checks.
    from multiprocessing.connection import Connection
    if config.get("stall_result") == client:
        original_send = Connection._send
        def stalled_send(pipe, payload, *args, **kwargs):
            if len(payload) > 65536:
                original_send(pipe, payload[:1024], *args, **kwargs)
                time.sleep(60)
                return original_send(pipe, payload[1024:], *args, **kwargs)
            return original_send(pipe, payload, *args, **kwargs)
        Connection._send = stalled_send
    if config.get("stall_input") == client:
        original_recv = Connection._recv
        def stalled_recv(pipe, size, *args, **kwargs):
            if size > 65536:
                original_recv(pipe, 1024, *args, **kwargs)
                Path(config["directory"], "input-stalled").write_text("partial frame")
                time.sleep(60)
            return original_recv(pipe, size, *args, **kwargs)
        Connection._recv = stalled_recv
    try:
        yield session
    finally:
        Path(config["directory"], f"closed-{client}").write_text("closed")


def fake_prepare(session):
    if session.config.get("prepare_failure") == session.client:
        raise ValueError("fake guard failure")
    session.prepare_count += 1
    session.prepared_at = time.perf_counter()


class SerializationProbe:
    def __init__(self, directory, clients):
        self.directory, self.clients = directory, clients

    def __reduce__(self):
        # This runs inside the sending child: bulk serialization must wait for
        # every client's final operation, even when this client finished first.
        ready = all(Path(self.directory, f"finished-{i}").exists() for i in range(self.clients))
        return bool, (ready,)


def fake_operation(session, item):
    mode = item.get("mode")
    if mode == "die":
        os._exit(9)
    if mode == "hang":
        time.sleep(60)
    if mode == "error":
        raise ValueError("fake SQL error")
    if mode == "large":
        return bytes(2 * 1024 * 1024)
    time.sleep(item.get("delay", 0))
    session.count += 1
    if mode == "serialization":
        Path(session.config["directory"], f"finished-{session.client}").write_text("done")
        return SerializationProbe(session.config["directory"], session.config["clients"])
    return {"pid": os.getpid(), "client": session.client, "count": session.count,
            "sequence": item["sequence"], "prepared_at": session.prepared_at,
            "prepare_count": session.prepare_count}


class ProcessClientsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def pool(self, clients=3, **options):
        config = {"directory": str(self.directory), "clients": clients}
        config.update(options.pop("config", {}))
        return ProcessClients(clients, fake_session, fake_operation, config,
                              prepare=fake_prepare, startup_timeout=10, phase_timeout=2, **options)

    def test_separate_processes_keep_their_sessions_and_input_order_across_phases(self):
        with self.pool() as pool:
            warm = pool.phase([{"sequence": i} for i in range(6)])
            measured = pool.phase([{"sequence": i} for i in range(12)])
        self.assertTrue(warm["ok"] and measured["ok"])
        pids = [client["pid"] for client in measured["clients"]]
        self.assertEqual(len(set(pids)), 3)
        self.assertNotIn(os.getpid(), pids)
        self.assertEqual(pids, [client["pid"] for client in warm["clients"]])
        self.assertEqual(warm["connection_backend_pids"], measured["connection_backend_pids"])
        for client in measured["clients"]:
            values = [row["value"] for row in client["samples"]]
            self.assertEqual([v["sequence"] for v in values], list(range(client["client_id"], 12, 3)))
            self.assertEqual([v["count"] for v in values], [3, 4, 5, 6])
            self.assertTrue(all(v["prepared_at"] < measured["started_perf"] for v in values))
            self.assertTrue(all(v["prepare_count"] == 2 for v in values))
            self.assertTrue((self.directory / f"closed-{client['client_id']}").exists())
        metrics = measured["client_cpu_metrics"]
        self.assertAlmostEqual(measured["client_cpu_seconds"], sum(m["cpu_seconds"] for m in metrics))
        self.assertAlmostEqual(measured["generator_cpu_ratio"], max(m["cpu_ratio"] for m in metrics))
        self.assertAlmostEqual(measured["elapsed_seconds"],
                               max(m["finished_perf"] for m in metrics) - measured["started_perf"])
        self.assertEqual(measured["generator_protocol"], "spawn-per-client/v1")
        self.assertEqual(measured["parent_cpu_ok"], measured["parent_cpu_ratio"] < .8)
        self.assertEqual(measured["generator_cpu_ok"],
                         max(m["cpu_ratio"] for m in metrics) < .8 and measured["parent_cpu_ok"])

    def test_one_and_eight_clients_use_the_same_protocol(self):
        for clients in (1, 8):
            with self.subTest(clients=clients), self.pool(clients) as pool:
                result = pool.phase([{"sequence": i} for i in range(clients * 2)])
                self.assertEqual(len(result["client_cpu_metrics"]), clients)
                self.assertEqual(len({c["pid"] for c in result["clients"]}), clients)
                self.assertTrue(result["ok"])

    def test_bulk_result_serialization_waits_until_all_clients_finish(self):
        with self.pool() as pool:
            result = pool.phase([{"sequence": i, "mode": "serialization", "delay": i * .05}
                                 for i in range(3)])
        self.assertTrue(all(client["samples"][0]["value"] is True for client in result["clients"]))

    def test_operation_error_is_retained_and_phase_is_not_successful(self):
        with self.pool() as pool:
            result = pool.phase([{"sequence": i, "mode": "error" if i == 1 else "ok"}
                                 for i in range(3)])
        self.assertFalse(result["ok"])
        sample = result["clients"][1]["samples"][0]
        self.assertEqual(sample["status"], "error")
        self.assertEqual(sample["error"], "ValueError:")

    def test_lost_worker_aborts_barriers_and_leaves_no_children(self):
        pool = self.pool()
        with pool:
            started = time.monotonic()
            with self.assertRaises(ClientProcessError):
                pool.phase([{"sequence": i, "mode": "die" if i == 1 else "ok"}
                            for i in range(3)])
            self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_hung_worker_times_out_and_leaves_no_children(self):
        pool = self.pool()
        pool.phase_timeout = .3
        with pool:
            with self.assertRaises(ClientProcessError):
                pool.phase([{"sequence": i, "mode": "hang" if i == 1 else "ok"}
                            for i in range(3)])
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_connection_failure_never_reaches_a_phase(self):
        pool = self.pool(config={"connect_failure": 1})
        with self.assertRaises(ClientProcessError):
            with pool:
                self.fail("unready client accepted")
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_guard_failure_aborts_waiting_clients_without_starting_work(self):
        pool = self.pool(config={"prepare_failure": 1})
        with pool:
            with self.assertRaises(ClientProcessError):
                pool.phase([{"sequence": i} for i in range(3)])
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_live_worker_stalled_mid_result_frame_cannot_bypass_deadline(self):
        pool = self.pool(1, config={"stall_result": 0})
        with pool:
            pool.startup_timeout = .3
            started = time.monotonic()
            with self.assertRaises(ClientProcessError):
                pool.phase([{"sequence": 0, "mode": "large"}])
            self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_live_worker_stalled_mid_input_frame_cannot_bypass_deadline(self):
        pool = self.pool(1, config={"stall_input": 0})
        with pool:
            pool.startup_timeout = .3
            started = time.monotonic()
            with self.assertRaises(ClientProcessError):
                pool.phase([{"sequence": 0, "payload": bytes(2 * 1024 * 1024)}])
            self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(any(process.is_alive() for process in pool.processes))

    def test_keyboard_interrupt_during_blocked_input_does_not_send_stop_into_full_pipe(self):
        pool = self.pool(1, config={"stall_input": 0})
        with pool:
            def interrupt_partial_frame():
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    if (self.directory / "input-stalled").exists():
                        signal.pthread_kill(threading.main_thread().ident, signal.SIGINT)
                        return
                    time.sleep(.01)
            interrupter = threading.Thread(target=interrupt_partial_frame, daemon=True)
            interrupter.start()
            started = time.monotonic()
            try:
                with self.assertRaises(KeyboardInterrupt):
                    pool.phase([{"sequence": 0, "payload": bytes(2 * 1024 * 1024)}])
            finally:
                interrupter.join(timeout=3)
            self.assertLess(time.monotonic() - started, 5)
        self.assertFalse(any(process.is_alive() for process in pool.processes))


if __name__ == "__main__":
    unittest.main()
