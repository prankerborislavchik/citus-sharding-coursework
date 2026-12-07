"""Persistent spawn clients with timed work separated from bulk IPC.

Factories and operations must be module-level, spawn-picklable callables. The
factory owns one session for the pool lifetime; every phase reuses that session.
Only this pool's children are stopped on failure. No database setup lives here.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import multiprocessing as mp
from multiprocessing.connection import wait
import threading
import time
from typing import Any


PROTOCOL = "spawn-per-client/v1"


class ClientProcessError(RuntimeError):
    """A client failed before delivering a complete, synchronized phase."""


def _client_main(client, pipe, factory, operation, config, prepare):
    try:
        with factory(config, client) as session:
            backend_pid = session.info.backend_pid
            pipe.send(("connected", backend_pid))
            while True:
                message = pipe.recv()
                if message[0] == "stop":
                    return
                if message[0] != "phase":
                    raise ValueError("Unknown process-client command")
                # Receive/deserialization and session setup precede readiness.
                items = message[1]
                if prepare is not None:
                    prepare(session)
                pipe.send(("ready", None))
                command = pipe.recv()[0]
                if command == "stop":
                    return
                if command != "go":
                    raise ValueError("Missing start-barrier release")
                started = time.perf_counter()
                cpu_before = time.process_time()
                samples = []
                for item in items:
                    before = time.perf_counter()
                    status, error, value = "ok", "", None
                    try:
                        value = operation(session, item)
                    except Exception as exc:
                        status = "error"
                        error = type(exc).__name__ + ":" + str(getattr(exc, "sqlstate", ""))
                    after = time.perf_counter()
                    samples.append({"latency_ms": (after - before) * 1000,
                                    "status": status, "error": error, "value": value})
                cpu_seconds = time.process_time() - cpu_before
                finished = time.perf_counter()
                # No result serialization while another client is still timed.
                pipe.send(("finished", None))
                command = pipe.recv()[0]
                if command == "stop":
                    return
                if command != "release":
                    raise ValueError("Missing finish-barrier release")
                pipe.send(("result", {
                    "client_id": client, "pid": mp.current_process().pid,
                    "backend_pid": backend_pid, "samples": samples,
                    "started_perf": started, "finished_perf": finished,
                    "cpu_seconds": cpu_seconds, "elapsed_seconds": finished - started,
                    "cpu_ratio": cpu_seconds / (finished - started),
                }))
    except BaseException as exc:
        try:
            pipe.send(("failed", type(exc).__name__))
        except (BrokenPipeError, EOFError, OSError):
            pass
    finally:
        pipe.close()


class ProcessClients:
    def __init__(self, clients: int, factory, operation, config: Any, *,
                 prepare=None, startup_timeout: float = 60, phase_timeout: float = 600):
        if clients < 1 or startup_timeout <= 0 or phase_timeout <= 0:
            raise ValueError("Positive client count and deadlines required")
        self.clients, self.factory, self.operation, self.config = clients, factory, operation, config
        self.prepare = prepare
        self.startup_timeout, self.phase_timeout = startup_timeout, phase_timeout
        self.context = mp.get_context("spawn")
        self.started_perf = 0.0
        self.started_wall = 0.0
        self.processes: list[Any] = []
        self.pipes: list[Any] = []
        self.stopping = threading.Event()
        self.watcher: threading.Thread | None = None
        self.failure: str | None = None
        self.idle = False
        self.watch_lock = threading.Lock()
        self.deadline: tuple[str, float] | None = None

    @contextmanager
    def _bounded(self, name: str, timeout: float):
        # A Connection.send/recv can block after select reports readiness (for
        # example halfway through a large frame). The independent watcher must
        # be able to kill that peer, not merely time out the preceding select.
        with self.watch_lock:
            if self.failure:
                raise ClientProcessError(self.failure)
            self.deadline = (name, time.monotonic() + timeout)
        try:
            yield
        finally:
            with self.watch_lock:
                self.deadline = None
        if self.failure:
            raise ClientProcessError(self.failure)

    def _watch(self):
        while not self.stopping.is_set():
            dead = wait([process.sentinel for process in self.processes], timeout=.05)
            with self.watch_lock:
                if self.stopping.is_set():
                    return
                expired = self.deadline is not None and time.monotonic() >= self.deadline[1]
                if expired:
                    self.failure = f"Timed out during client {self.deadline[0]}" if self.deadline else "Client timeout"
                elif dead:
                    self.failure = "A client process exited unexpectedly"
            if expired or dead:
                # Termination closes a stalled peer's pipe even when the main
                # thread is inside blocking send/recv. SIGKILL is a bounded
                # fallback for a peer that ignores SIGTERM or is suspended.
                self._terminate()
                return

    def _receive(self, expected: str, timeout: float):
        pending = set(range(self.clients))
        results: list[Any] = [None] * self.clients
        deadline = time.monotonic() + timeout
        while pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ClientProcessError(f"Timed out waiting for client {expected}")
            watched = [self.pipes[i] for i in pending] + [p.sentinel for p in self.processes]
            ready = wait(watched, timeout=remaining)
            if not ready:
                raise ClientProcessError(f"Timed out waiting for client {expected}")
            if any(process.sentinel in ready for process in self.processes):
                raise ClientProcessError("A client process exited unexpectedly")
            for client in list(pending):
                if self.pipes[client] in ready:
                    try:
                        kind, value = self.pipes[client].recv()
                    except (EOFError, OSError) as exc:
                        raise ClientProcessError("Client IPC closed before a complete phase") from exc
                    if kind != expected:
                        raise ClientProcessError(f"Client {client}: expected {expected}, received {kind}")
                    results[client] = value
                    pending.remove(client)
        return results

    def __enter__(self):
        try:
            for client in range(self.clients):
                parent, child = self.context.Pipe()
                process = self.context.Process(target=_client_main, args=(
                    client, child, self.factory, self.operation, self.config, self.prepare))
                try:
                    process.start()
                except BaseException:
                    parent.close()
                    child.close()
                    raise
                child.close()
                self.pipes.append(parent)
                self.processes.append(process)
            self.watcher = threading.Thread(target=self._watch, name="client-sentinels", daemon=True)
            self.watcher.start()
            with self._bounded("connection setup", self.startup_timeout):
                self._receive("connected", self.startup_timeout)
            self.idle = True
            return self
        except BaseException:
            self.close()
            raise

    def phase(self, prepared: list[Any]) -> dict[str, Any]:
        if len(prepared) < self.clients or len(prepared) % self.clients:
            raise ValueError("Operations must be a positive multiple of clients")
        try:
            if self.stopping.is_set() or self.failure:
                raise ClientProcessError(self.failure or "Client pool is closed")
            self.idle = False
            with self._bounded("input transfer and readiness", self.startup_timeout):
                for client, pipe in enumerate(self.pipes):
                    pipe.send(("phase", prepared[client::self.clients]))
                self._receive("ready", self.startup_timeout)
            with self._bounded("timed phase", self.phase_timeout):
                parent_cpu_before = time.process_time()
                # All inputs/guards are ready. This barrier uses framed control
                # messages, not a shared mutex a dead child could orphan. The
                # common TPS timer includes the short GO fan-out; individual
                # SQL timers start only after each client receives its release.
                self.started_wall = time.time()
                self.started_perf = time.perf_counter()
                for pipe in self.pipes:
                    pipe.send(("go",))
                self._receive("finished", self.phase_timeout)
                parent_cpu = time.process_time() - parent_cpu_before
            with self._bounded("result transfer", self.startup_timeout):
                # Every child has stopped both its wall and CPU timers. Only
                # now may anyone pickle or send the large read responses.
                for pipe in self.pipes:
                    pipe.send(("release",))
                results = self._receive("result", self.startup_timeout)
            self.idle = True
            elapsed = max(row["finished_perf"] for row in results) - self.started_perf
            metrics = [{key: value for key, value in row.items() if key != "samples"} for row in results]
            return {
                "ok": all(sample["status"] == "ok" for row in results for sample in row["samples"]),
                "clients": results, "client_cpu_metrics": metrics,
                "generator_protocol": PROTOCOL, "started_perf": self.started_perf,
                "connection_backend_pids": [row["backend_pid"] for row in results],
                "elapsed_seconds": elapsed,
                "client_cpu_seconds": sum(row["cpu_seconds"] for row in results),
                "generator_cpu_ratio": max(row["cpu_ratio"] for row in results),
                "parent_cpu_seconds": parent_cpu, "parent_cpu_ratio": parent_cpu / elapsed,
                "parent_cpu_ok": parent_cpu / elapsed < .8,
                "generator_cpu_ok": max(row["cpu_ratio"] for row in results) < .8 and parent_cpu / elapsed < .8,
                "measured_started_utc": datetime.fromtimestamp(self.started_wall, timezone.utc).isoformat(),
                "measured_finished_utc": datetime.fromtimestamp(self.started_wall + elapsed, timezone.utc).isoformat(),
            }
        except BaseException as exc:
            self.close()
            if isinstance(exc, (ClientProcessError, KeyboardInterrupt, SystemExit)):
                raise
            raise ClientProcessError(self.failure or f"Client phase failed: {type(exc).__name__}") from exc

    def _terminate(self):
        for process in self.processes:
            if process.is_alive():
                process.terminate()
        deadline = time.monotonic() + .2
        for process in self.processes:
            process.join(timeout=max(0, deadline - time.monotonic()))
        for process in self.processes:
            if process.is_alive():
                process.kill()

    def close(self):
        if self.stopping.is_set():
            return
        self.stopping.set()
        # Graceful control IPC is safe only after every result was drained (or
        # initial readiness). On interrupted partial input frames even a small
        # STOP could block in a full pipe after the watchdog has been disabled.
        if self.idle:
            for pipe in self.pipes:
                try:
                    pipe.send(("stop",))
                except (BrokenPipeError, EOFError, OSError):
                    pass
            deadline = time.monotonic() + 1
            for process in self.processes:
                process.join(timeout=max(0, deadline - time.monotonic()))
        self._terminate()
        deadline = time.monotonic() + 1
        for process in self.processes:
            process.join(timeout=max(0, deadline - time.monotonic()))
        for process in self.processes:
            if process.is_alive():
                process.kill()
                process.join(timeout=1)
        for pipe in self.pipes:
            pipe.close()
        if self.watcher:
            self.watcher.join(timeout=1)
        if any(process.is_alive() for process in self.processes):
            raise ClientProcessError("Could not stop every client process")

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
