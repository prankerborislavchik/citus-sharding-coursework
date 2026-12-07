#!/usr/bin/env python3
"""Local, isolated Citus diagnostic pilot. Python standard library only."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
IMAGE = "citusdata/citus:alpine@sha256:410947f51244ba74cb936c32653d3f6d94ac8c7dd0992a96de99c7298cf7d908"
SERVICES = ("coordinator", "worker-1", "worker-2")
LOG: Path | None = None
# Materialize rows before the global ordered aggregate. In this installed Citus
# version, mixing count(DISTINCT store_id) with the distributed ordered string_agg
# produced varying checksums despite exact row equality. This coordinator phase
# is deliberately separate from the distributed query demonstrations below.
FINGERPRINT_SQL = """
WITH collected AS MATERIALIZED (
    SELECT store_id, sample_id, amount_cents, payload FROM pilot.probe
)
SELECT json_build_object(
    'rows', count(*), 'stores', count(DISTINCT store_id),
    'amount_cents', sum(amount_cents),
    'checksum', md5(string_agg(
        store_id::text || ':' || sample_id::text || ':' || amount_cents::text || ':' || payload,
        E'\\n' ORDER BY store_id, sample_id)))
FROM collected;
"""


def run(command: list[str], *, stdin: str | None = None, echo: bool = True,
        timeout: int = 180, env: dict[str, str] | None = None) -> str:
    """Capture command output; callers never put credentials in argv or stdin."""
    result = subprocess.run(command, cwd=ROOT, input=stdin, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            timeout=timeout, env=env, check=False)
    if LOG:
        with LOG.open("a", encoding="utf-8") as stream:
            stream.write("$ " + shlex.join(command) + "\n")
            if stdin:
                stream.write(stdin + "\n")
            stream.write(result.stdout)
            stream.write(result.stderr)
            stream.write(f"\n[exit {result.returncode}]\n")
    if echo:
        print(result.stdout, end="")
        print(result.stderr, end="", file=sys.stderr)
    if result.returncode:
        if not echo:
            print(result.stderr, end="", file=sys.stderr)
        raise RuntimeError(f"Command failed ({result.returncode}): {shlex.join(command)}")
    return result.stdout


def compose(*args: str, **kwargs) -> str:
    environment = os.environ.copy()
    # Shell variables must not silently select another project or password.
    environment.pop("POSTGRES_PASSWORD", None)
    environment.pop("COMPOSE_PROJECT_NAME", None)
    return run(["docker", "compose", "--project-name", "coursework-citus",
                "--project-directory", str(ROOT), "--env-file", str(ROOT / ".env"),
                "--file", str(ROOT / "compose.yaml"), *args], env=environment, **kwargs)


def require_env(*, create: bool = False) -> None:
    path = ROOT / ".env"
    if not path.exists():
        if not create:
            raise RuntimeError("Local .env is missing. Restore its original password, or use up for a fresh pilot.")
        existing = set(run(["docker", "volume", "ls", "--format", "{{.Name}}"], echo=False).splitlines())
        owned = {f"coursework-citus-{name}-data" for name in SERVICES}
        if existing & owned:
            raise RuntimeError("Pilot volumes already exist but .env is missing. Restore the original .env/password; no new credential was generated.")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write("POSTGRES_PASSWORD=" + secrets.token_hex(32) + "\n")
        print("Created local .env with mode 0600; keep it together with these database volumes.")
    if path.stat().st_mode & 0o077:
        raise RuntimeError("Local .env must be private: chmod 600 .env")
    # Never print or copy the value into evidence.
    entries = [line for line in path.read_text().splitlines()
               if line.startswith("POSTGRES_PASSWORD=")]
    if len(entries) != 1 or not entries[0].partition("=")[2]:
        raise RuntimeError("Local .env must define one nonempty POSTGRES_PASSWORD.")


def sql(statement: str, *, service: str = "coordinator", quiet: bool = False) -> str:
    return compose("exec", "-T", service, "psql", "-X", "-h", "127.0.0.1",
                   "-U", "postgres", "-d", "citus_pilot", "-v", "ON_ERROR_STOP=1",
                   "-A", "-t", stdin=statement, echo=not quiet)


def start() -> None:
    require_env()
    compose("up", "-d", "--wait", "--wait-timeout", "150", timeout=210)


def stop() -> None:
    require_env()
    compose("stop", "--timeout", "30")


def bootstrap() -> None:
    require_env()
    sql((ROOT / "sql" / "bootstrap.sql").read_text(encoding="utf-8"))


def fingerprint() -> dict:
    return json.loads(sql(FINGERPRINT_SQL, quiet=True).strip())


def expected_fingerprint() -> dict:
    rows = sorted((((g - 1) % 100) + 1, g, (g * 37) % 100000,
                   hashlib.md5(str(g).encode()).hexdigest()) for g in range(1, 10001))
    serialized = "\n".join(f"{store}:{sample}:{amount}:{payload}"
                           for store, sample, amount, payload in rows)
    return {"rows": 10000, "stores": 100,
            "amount_cents": sum(row[2] for row in rows),
            "checksum": hashlib.md5(serialized.encode()).hexdigest()}


def explain() -> dict[str, str]:
    prefix = "SET citus.explain_all_tasks = on;\n"
    plans = {
        "one_store": sql(prefix + "EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) "
                         "SELECT count(*), sum(amount_cents) FROM pilot.probe WHERE store_id = 42;", quiet=True),
        "all_stores": sql(prefix + "EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) "
                          "SELECT store_id, count(*), sum(amount_cents) FROM pilot.probe "
                          "GROUP BY store_id ORDER BY store_id;", quiet=True),
    }
    # ANALYZE actually executes the query. Require both host names in its task plans;
    # a list of registered nodes alone does not prove distributed execution.
    for worker in ("worker-1", "worker-2"):
        if worker not in plans["all_stores"]:
            raise RuntimeError(f"EXPLAIN ANALYZE did not show execution on {worker}.")
    if not any(worker in plans["one_store"] for worker in ("worker-1", "worker-2")):
        raise RuntimeError("Store query did not show worker execution.")
    return plans


def check() -> dict:
    require_env()
    sql((ROOT / "sql" / "check.sql").read_text(encoding="utf-8"))
    actual = fingerprint()
    expected = expected_fingerprint()
    if actual != expected:
        raise RuntimeError(f"Diagnostic data differ: actual={actual}; expected={expected}")
    plans = explain()
    print("Data fingerprint: " + json.dumps(actual, ensure_ascii=False))
    print("EXPLAIN ANALYZE: store query executed on a worker; all-store query on both workers.")
    return {"fingerprint": actual, "plans": plans}


def up() -> dict:
    require_env(create=True)
    start()
    bootstrap()
    return check()


def marker() -> str:
    return sql("SELECT nonce FROM pilot.persistence_probe "
               "WHERE store_id = 1 AND probe_name = 'last-verify';", quiet=True).strip()


def snapshot() -> dict:
    return {"fingerprint": fingerprint(), "nonce": marker()}


def resources(directory: Path, label: str) -> None:
    ids = compose("ps", "-q", echo=False).split()
    (directory / f"{label}-compose-ps.json").write_text(
        compose("ps", "--format", "json", echo=False), encoding="utf-8")
    if ids:
        (directory / f"{label}-stats.jsonl").write_text(
            run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids], echo=False), encoding="utf-8")
        # Selected safe fields only: do not dump .Config.Env or docker compose config.
        template = '{{json .Name}} {{json .HostConfig.NanoCpus}} {{json .HostConfig.Memory}} {{json .Mounts}}'
        (directory / f"{label}-limits-mounts.txt").write_text(
            run(["docker", "inspect", "--format", template, *ids], echo=False), encoding="utf-8")
    versions = {}
    for service in SERVICES:
        versions[service] = sql("SELECT json_build_object('postgres', current_setting('server_version'), "
                                "'citus', citus_version(), 'database_bytes', pg_database_size(current_database()));",
                                service=service, quiet=True).strip()
    (directory / f"{label}-versions-sizes.json").write_text(
        json.dumps(versions, indent=2) + "\n", encoding="utf-8")


def verify() -> None:
    global LOG
    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    directory = ROOT / "evidence" / timestamp
    directory.mkdir(parents=True)
    LOG = directory / "commands.log"
    result = {"started_at_utc": timestamp, "image": IMAGE, "success": False}
    try:
        first = up()
        for name, plan in first["plans"].items():
            (directory / f"explain-{name}.txt").write_text(plan, encoding="utf-8")
        nonce = secrets.token_hex(24)
        # Generated hex contains no quotes. It is an evidence marker, not a credential.
        sql("INSERT INTO pilot.persistence_probe (store_id, probe_name, nonce) "
            f"VALUES (1, 'last-verify', '{nonce}') "
            "ON CONFLICT (store_id, probe_name) DO UPDATE SET nonce = EXCLUDED.nonce;")
        before = snapshot()
        result["before"] = before
        resources(directory, "before")
        stop()
        start()  # Intentionally no bootstrap or seed.
        check()
        after_restart = snapshot()
        result["after_stop_start"] = after_restart
        if after_restart != before:
            raise RuntimeError("Data or independent persistence marker changed after stop/start.")
        compose("down", "--timeout", "30")  # Named volumes are deliberately retained.
        start()  # Recreate containers from existing named volumes, without seeding.
        check()
        after_recreate = snapshot()
        result["after_container_recreation"] = after_recreate
        if after_recreate != before:
            raise RuntimeError("Data or independent persistence marker changed after container recreation.")
        resources(directory, "after")
        result["success"] = True
        print(f"PASS: fixture and random marker survived stop/start and container recreation. Evidence: {directory}")
    except Exception as error:
        result["error"] = str(error)
        raise
    finally:
        result["finished_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        (directory / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        LOG = None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("up", "bootstrap", "check", "status", "stop", "start", "verify", "sql"))
    parser.add_argument("sql_file", nargs="?", type=Path, help="SQL file for sql; otherwise read stdin")
    args = parser.parse_args()
    if args.sql_file is not None and args.command != "sql":
        parser.error("sql_file is only supported with sql")
    try:
        if args.command == "status":
            require_env()
            compose("ps", "--all")
        elif args.command == "sql":
            require_env()
            statement = args.sql_file.read_text(encoding="utf-8") if args.sql_file else sys.stdin.read()
            sql(statement)
        else:
            globals()[args.command]()
    except (OSError, RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
