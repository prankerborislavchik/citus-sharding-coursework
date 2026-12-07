#!/usr/bin/env python3
"""Управление независимым наблюдением; данные магазина и его контейнеры не меняются."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from typing import Any

ROOT = Path(__file__).resolve().parent
SCRIPT = ROOT / 'manage.py'
SHOP = ROOT.parent / 'citus-shop'
VENV = ROOT / '.venv'
STATE = ROOT / 'state'
ENV_FILE = ROOT / '.env'
PROJECT = 'coursework-observation-integrated'
SECRET_KEYS = ('OBS_DB_PASSWORD', 'OBS_GRAFANA_PASSWORD', 'GRAFANA_ADMIN_PASSWORD')
OWN_VOLUMES = {'coursework-observation-integrated-history-data', 'coursework-observation-integrated-grafana-data'}


def private_values(path: Path) -> dict[str, str]:
    if not path.is_file():
        raise RuntimeError(f'Нет файла {path}. Сначала выполните setup; существующие секреты нужно восстановить.')
    if path.stat().st_mode & 0o077:
        raise RuntimeError(f'Файл {path} должен иметь права 0600: chmod 600 "{path}"')
    return dict(line.split('=', 1) for line in path.read_text().splitlines()
                if line and not line.startswith('#') and '=' in line)


def secure_directory() -> None:
    STATE.mkdir(mode=0o700, parents=True, exist_ok=True)
    STATE.chmod(0o700)


def secure_write(path: Path, text: str, *, exclusive: bool = False) -> None:
    flags = os.O_WRONLY | os.O_CREAT | (os.O_EXCL if exclusive else os.O_TRUNC)
    flags |= getattr(os, 'O_NOFOLLOW', 0)
    descriptor = os.open(path, flags, 0o600)
    with os.fdopen(descriptor, 'w') as output:
        os.fchmod(output.fileno(), 0o600)
        output.write(text)


def load_environment() -> None:
    values = private_values(ENV_FILE)
    for key, value in values.items():
        os.environ.setdefault(key, value)
    missing = [key for key in SECRET_KEYS if not os.environ.get(key)]
    if missing:
        raise RuntimeError('В локальном .env отсутствуют параметры: ' + ', '.join(missing))
    os.environ.setdefault('CITUS_OBSERVATION_LOG', str(STATE / 'requests.jsonl'))
    os.environ.setdefault('OBS_SHOP_PORT', '8080')
    os.environ.setdefault('OBS_SHOP_URL', f"http://127.0.0.1:{os.environ['OBS_SHOP_PORT']}")


def command(args: list[str], *, capture: bool = False) -> str:
    result = subprocess.run(args, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, check=False)
    if result.returncode:
        # Subprocess arguments never contain secrets; stderr can include connection settings.
        raise RuntimeError(f'Команда {shlex.join(args)} завершилась с кодом {result.returncode}: {redact(result.stderr.strip())}')
    if not capture and result.stdout.strip():
        print(result.stdout.strip())
    return result.stdout


def compose(*args: str, capture: bool = False) -> str:
    return command(['docker', 'compose', '--project-name', PROJECT, '--env-file', str(ENV_FILE),
                    '-f', str(ROOT / 'compose.yaml'), *args], capture=capture)


def setup(dev: bool) -> None:
    if ENV_FILE.exists():
        values = private_values(ENV_FILE)
        if any(not values.get(key) for key in SECRET_KEYS):
            raise RuntimeError('Существующий .env неполон; восстановите исходные секреты. Автозамены нет.')
    else:
        volumes = set(command(['docker', 'volume', 'ls', '--format', '{{.Name}}'], capture=True).splitlines())
        if volumes & OWN_VOLUMES:
            raise RuntimeError('Есть сохранённый том наблюдения, но отсутствует .env. Восстановите исходный .env; новые пароли не создаются.')
        values = {key: secrets.token_urlsafe(32) for key in SECRET_KEYS}
        secure_write(ENV_FILE, ''.join(f'{key}={value}\n' for key, value in values.items()), exclusive=True)
    secure_directory()
    interpreter = VENV / 'bin' / 'python'
    if not interpreter.exists():
        python = shutil.which('python3.12')
        if python is None and sys.version_info >= (3, 12):
            python = sys.executable
        if python is None:
            raise RuntimeError('Нужен Python 3.12 или новее. Установите его и повторите setup.')
        command([python, '-m', 'venv', str(VENV)])
    requirement = 'requirements-dev.txt' if dev else 'requirements.txt'
    command([str(interpreter), '-m', 'pip', 'install', '-r', str(ROOT / requirement)])
    print('Окружение готово. Секреты сохранены в .env (0600), без вывода значений.')


def enter_venv() -> None:
    if Path(sys.prefix).resolve() == VENV.resolve():
        return
    interpreter = VENV / 'bin' / 'python'
    if not interpreter.exists():
        raise RuntimeError('Сначала выполните python3.12 manage.py setup.')
    os.execv(str(interpreter), [str(interpreter), str(SCRIPT), *sys.argv[1:]])


def process_identity(pid: int) -> tuple[str, str] | None:
    if pid < 2:
        return None
    result = subprocess.run(['ps', '-ww', '-p', str(pid), '-o', 'stat=', '-o', 'lstart=', '-o', 'command='],
                            text=True, capture_output=True, check=False)
    if result.returncode or not result.stdout.strip():
        return None
    # BSD ps truncates command unless it is the last column, even with -ww.
    parts = result.stdout.strip().split(None, 6)
    if len(parts) != 7 or 'Z' in parts[0]:
        return None
    return parts[6], ' '.join(parts[1:6])


def pid_path(service: str) -> Path:
    return STATE / f'{service}.pid.json'


def owned_process(service: str) -> dict[str, Any] | None:
    path = pid_path(service)
    if not path.exists():
        return None
    record = json.loads(path.read_text())
    identity = process_identity(int(record['pid']))
    if identity is None:
        path.unlink(missing_ok=True)
        return None
    current_command, started = identity
    try:
        tokens = shlex.split(current_command)
    except ValueError:
        tokens = []
    if (str(SCRIPT) not in tokens or service not in tokens
            or record.get('command') != current_command or record.get('started') != started):
        raise RuntimeError(f'PID из {path.name} принадлежит другому процессу. Он не будет остановлен; проверьте файл PID вручную.')
    return record


def port_open(port: int) -> bool:
    with socket.socket() as client:
        client.settimeout(0.25)
        return client.connect_ex(('127.0.0.1', port)) == 0


def wait_http(url: str, *, child: subprocess.Popen[bytes] | None = None,
              accept_error: bool = False, timeout: float = 40) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if child is not None and child.poll() is not None:
            raise RuntimeError('Сервис завершился при запуске. Подробности в защищённом журнале state/.')
        try:
            with urlopen(url, timeout=2) as response:
                if response.status == 200:
                    return
        except HTTPError:
            if accept_error:
                return
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(0.5)
    raise RuntimeError(f'Сервис не ответил вовремя: {url}. Проверьте защищённые журналы state/.')


def start_process(service: str, port: int, endpoint: str) -> None:
    current = owned_process(service)
    if current:
        print(f'{service}: уже запущен (PID {current["pid"]}).')
        return
    if port_open(port):
        raise RuntimeError(f'Порт {port} занят процессом, которым этот manager не управляет. Освободите порт или используйте up --no-shop для внешнего магазина.')
    log_path = STATE / f'{service}.log'
    descriptor = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    with os.fdopen(descriptor, 'ab') as log:
        os.fchmod(log.fileno(), 0o600)
        child = subprocess.Popen([str(VENV / 'bin' / 'python'), str(SCRIPT), service], cwd=ROOT,
                                 env=os.environ.copy(), stdout=log, stderr=subprocess.STDOUT,
                                 start_new_session=True)
    identity = process_identity(child.pid)
    if identity is None:
        raise RuntimeError(f'{service}: процесс завершился сразу после запуска, см. state/{service}.log.')
    secure_write(pid_path(service), json.dumps({'pid': child.pid, 'command': identity[0], 'started': identity[1]}) + '\n')
    try:
        wait_http(endpoint, child=child, accept_error=service == 'shop')
    finally:
        # macOS Python's launcher execs the framework binary during startup.
        # Capture its settled identity after readiness (also on startup failure).
        settled = process_identity(child.pid)
        if settled is not None:
            secure_write(pid_path(service), json.dumps({'pid': child.pid, 'command': settled[0], 'started': settled[1]}) + '\n')
    print(f'{service}: запущен (PID {child.pid}), журнал state/{service}.log.')


def stop_process(service: str) -> None:
    record = owned_process(service)
    if record is None:
        print(f'{service}: нет собственного запущенного процесса.')
        return
    pid = int(record['pid'])
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        if process_identity(pid) is None:
            pid_path(service).unlink(missing_ok=True)
            print(f'{service}: остановлен.')
            return
        time.sleep(0.25)
    # Recheck the exact command AND start time before a second signal to prevent PID reuse.
    current = owned_process(service)
    if current:
        os.kill(int(current['pid']), signal.SIGKILL)
        print(f'{service}: завершён после ожидания штатной остановки.')
    pid_path(service).unlink(missing_ok=True)


def initialize_history() -> None:
    from psycopg import sql
    from observer.config import Settings
    from observer.store import Store
    store = Store(Settings.load())
    store.initialize()
    with store.connect() as conn:
        if conn.execute('SELECT 1 FROM pg_roles WHERE rolname=%s', ('grafana_reader',)).fetchone() is None:
            conn.execute('CREATE ROLE grafana_reader')
        conn.execute(sql.SQL('ALTER ROLE grafana_reader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}').format(sql.Literal(os.environ['OBS_GRAFANA_PASSWORD'])))
        conn.execute('GRANT CONNECT ON DATABASE observations TO grafana_reader')
        conn.execute('REVOKE ALL ON SCHEMA observation FROM grafana_reader')
        conn.execute('GRANT USAGE ON SCHEMA observation TO grafana_reader')
        conn.execute('REVOKE ALL ON ALL TABLES IN SCHEMA observation FROM grafana_reader')
        conn.execute('GRANT SELECT ON observation.requests, observation.samples, observation.events, observation.queue_requests TO grafana_reader')
    print('История готова; Grafana имеет только чтение таблиц наблюдений.')


def up(no_shop: bool) -> None:
    secure_directory()
    # Check foreign listeners before changing either owned service.
    services = [('serve', 8018)]
    if not no_shop:
        services.append(('shop', int(os.environ['OBS_SHOP_PORT'])))
    for service, port in services:
        if not owned_process(service) and port_open(port):
            raise RuntimeError(f'Порт {port} уже занят чужим процессом; автоматическая остановка запрещена. Для существующего магазина используйте up --no-shop.')
    compose('up', '-d', '--wait', '--wait-timeout', '180', 'history')
    initialize_history()
    compose('up', '-d', 'grafana')
    wait_http('http://127.0.0.1:3008/api/health', timeout=180)
    start_process('serve', 8018, 'http://127.0.0.1:8018/api/status')
    if not no_shop:
        port = int(os.environ['OBS_SHOP_PORT'])
        start_process('shop', port, f'http://127.0.0.1:{port}/api/health')
    print('Наблюдение: http://127.0.0.1:8018 · Grafana: http://127.0.0.1:3008/d/citus-observation')


def status() -> None:
    for service in ('serve', 'shop'):
        try:
            record = owned_process(service)
            print(f'{service}: PID {record["pid"]}' if record else f'{service}: собственный процесс не запущен')
        except (RuntimeError, ValueError, KeyError) as exc:
            print(f'{service}: {exc}')
    compose('ps')


def shop() -> None:
    import psycopg
    import uvicorn
    if not os.environ.get('CITUS_DATABASE_URL'):
        pilot_env = Path(os.environ.get('OBS_PILOT_ENV', str(SHOP / '.env')))
        password = private_values(pilot_env).get('POSTGRES_PASSWORD')
        if not password:
            raise RuntimeError('В файле подключения Citus отсутствует POSTGRES_PASSWORD.')
        os.environ['CITUS_DATABASE_URL'] = psycopg.conninfo.make_conninfo(
            host='127.0.0.1', port=int(os.environ.get('OBS_CITUS_PORT', '61432')),
            dbname='citus_pilot', user='postgres', password=password, connect_timeout=3,
            application_name='coursework-citus-shop',
            options='-c timezone=UTC -c statement_timeout=10000 -c lock_timeout=3000')
    sys.path.insert(0, str(SHOP))
    uvicorn.run('shop.api:app', host='127.0.0.1', port=int(os.environ['OBS_SHOP_PORT']), reload=False)


def redact(text: str) -> str:
    for key in (*SECRET_KEYS, 'CITUS_DATABASE_URL', 'OBS_DSN'):
        value = os.environ.get(key)
        if value:
            text = text.replace(value, '<скрыто>')
    return text


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('setup', help='Подготовить .venv и локальные секреты').add_argument('--dev', action='store_true', help='Также установить инструменты проверки')
    commands.add_parser('up', help='Поднять независимое наблюдение и инструментированный магазин').add_argument('--no-shop', action='store_true', help='Не запускать магазин; наблюдать OBS_SHOP_URL')
    commands.add_parser('status', help='Показать только собственные процессы и контейнеры')
    commands.add_parser('stop', help='Остановить собственные процессы и контейнеры, сохранив тома')
    commands.add_parser('serve', help='Запустить API наблюдения и коллектор в переднем плане')
    commands.add_parser('shop', help='Запустить инструментированный магазин в переднем плане')
    commands.add_parser('collect-once', help='Однократный цикл наблюдения').add_argument('--journal-only', action='store_true', help='Только импортировать журнал HTTP, без проб')
    args = parser.parse_args()
    if args.command == 'setup':
        setup(args.dev)
        return
    if args.command in ('up', 'serve', 'shop', 'collect-once'):
        enter_venv()
    load_environment()
    if args.command == 'up':
        up(args.no_shop)
    elif args.command == 'status':
        status()
    elif args.command == 'stop':
        stop_process('shop')
        stop_process('serve')
        compose('stop')
        print('Тома истории, Grafana и данные магазина сохранены.')
    elif args.command == 'serve':
        import uvicorn
        uvicorn.run('observer.api:create_app', factory=True, host='127.0.0.1', port=8018, reload=False)
    elif args.command == 'shop':
        shop()
    else:
        from observer.config import Settings
        from observer.store import Store
        store = Store(Settings.load())
        store.initialize()
        if args.journal_only:
            from observer.ingest import ingest_journal
            print(ingest_journal(store))
        else:
            from observer.collector import Collector
            print(Collector(store).once())


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'Ошибка: {redact(str(exc))}', file=sys.stderr)
        sys.exit(1)
